// Package redisstore is the live poll state of SIS #1 in a real Redis: it decides whether a
// vote counts and serves the current counters.
//
// Keys of one poll share the hash tag {id}, so in a Redis Cluster they would live on one shard:
//
//	poll:{id}:meta    hash: creator, title, status, times, option texts
//	poll:{id}:counts  hash: option_id -> votes
//	poll:{id}:voters  hash: user_id -> option_id (1 vote per user)
//	poll:{id}:idem    hash: user + idempotency key -> option_id
//
// Only creating a poll with an idempotency key touches a key outside that tag. This project
// runs a single Redis node; a cluster would need that step to be split.
package redisstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"polls-service/internal/domain"
)

// retention is how long a poll stays in Redis after it expires. Afterwards it is read from
// PostgreSQL.
const retention = 24 * time.Hour

// Store implements service.LiveStore.
type Store struct {
	client *redis.Client
}

// New connects to Redis and checks that it answers.
//
// ContextTimeoutEnabled makes every command honour the caller's deadline (by default go-redis
// uses its own 3 s socket timeouts and ignores it), so the service's per-call timeouts work.
// PoolTimeout bounds the wait for a free connection when all 64 are busy.
func New(ctx context.Context, addr string) (*Store, error) {
	client := redis.NewClient(&redis.Options{Addr: addr, PoolSize: 64, MinIdleConns: 8,
		ContextTimeoutEnabled: true, DialTimeout: time.Second, PoolTimeout: 500 * time.Millisecond})
	if err := client.Ping(ctx).Err(); err != nil {
		_ = client.Close()
		return nil, err
	}
	return &Store{client: client}, nil
}

// Close releases the connections.
func (s *Store) Close() error { return s.client.Close() }

func key(pollID, part string) string { return "poll:{" + pollID + "}:" + part }

// scoped joins two client-chosen strings. The length prefix keeps ("a|b", "c") and
// ("a", "b|c") apart.
func scoped(owner, idempotencyKey string) string {
	return strconv.Itoa(len(owner)) + ":" + owner + idempotencyKey
}

type option struct {
	ID       int32  `json:"id"`
	Text     string `json:"text"`
	Position int16  `json:"position"`
}

// unavailable marks failures of Redis itself, which a client may retry.
func unavailable(err error) error { return fmt.Errorf("%w: redis: %w", domain.ErrUnavailable, err) }

// CreatePoll stores a new poll, or returns the one already created with the same key.
func (s *Store) CreatePoll(ctx context.Context, poll domain.Poll, idempotencyKey string) (domain.Poll, error) {
	options := make([]option, len(poll.Options))
	ids := make([]any, len(poll.Options))
	for i, o := range poll.Options {
		options[i], ids[i] = option{o.OptionID, o.Text, o.Position}, o.OptionID
	}
	encoded, err := json.Marshal(options)
	if err != nil {
		return domain.Poll{}, err
	}
	keys := []string{key(poll.PollID, "meta"), key(poll.PollID, "counts")}
	if idempotencyKey != "" {
		keys = append(keys, "idem:create:"+scoped(poll.CreatorID, idempotencyKey))
	}
	args := append([]any{poll.PollID, poll.CreatorID, poll.Title, poll.CreatedAt.UnixMilli(),
		poll.ExpiresAt.UnixMilli(), poll.ExpiresAt.Add(retention).UnixMilli(), string(encoded)}, ids...)
	storedID, err := createScript.Run(ctx, s.client, keys, args...).Text()
	if err != nil {
		return domain.Poll{}, unavailable(err)
	}
	stored, err := s.GetPoll(ctx, storedID, time.Now().UTC())
	if err != nil {
		return domain.Poll{}, err
	}
	if storedID != poll.PollID && !sameCreateRequest(stored, poll) {
		return domain.Poll{}, domain.ErrIdempotencyKeyReuse
	}
	return stored, nil
}

func sameCreateRequest(existing, incoming domain.Poll) bool {
	if existing.Title != incoming.Title || len(existing.Options) != len(incoming.Options) {
		return false
	}
	for i := range existing.Options {
		if existing.Options[i].Text != incoming.Options[i].Text {
			return false
		}
	}
	return true
}

// AtomicCheckAndVote counts a vote once. A repeat returns the current counters with
// IdempotentHit set.
func (s *Store) AtomicCheckAndVote(ctx context.Context, in domain.CastVoteInput, now time.Time) (domain.CastVoteOutput, error) {
	field := ""
	if in.IdempotencyKey != "" {
		field = scoped(in.UserID, in.IdempotencyKey)
	}
	reply, err := voteScript.Run(ctx, s.client,
		[]string{key(in.PollID, "meta"), key(in.PollID, "counts"), key(in.PollID, "voters"), key(in.PollID, "idem")},
		in.UserID, in.OptionID, field, now.UnixMilli()).Slice()
	if err != nil {
		return domain.CastVoteOutput{}, unavailable(err)
	}
	switch code, _ := reply[0].(string); code {
	case "OK":
	case "NOT_FOUND":
		return domain.CastVoteOutput{}, domain.ErrPollNotFound
	case "CLOSED":
		return domain.CastVoteOutput{}, domain.ErrPollClosed
	case "BAD_OPTION":
		return domain.CastVoteOutput{}, domain.ErrInvalidOption
	case "CONFLICT":
		return domain.CastVoteOutput{}, domain.ErrDuplicateConflict
	case "KEY_REUSE":
		return domain.CastVoteOutput{}, domain.ErrIdempotencyKeyReuse
	default:
		return domain.CastVoteOutput{}, unavailable(fmt.Errorf("unknown script reply %q", code))
	}
	replay, _ := reply[1].(int64)
	encoded, _ := reply[2].(string)
	pairs, _ := reply[3].([]any)
	counts := make(map[string]string, len(pairs)/2)
	for i := 0; i+1 < len(pairs); i += 2 {
		field, _ := pairs[i].(string)
		counts[field], _ = pairs[i+1].(string)
	}
	options, total, err := buildOptions(in.PollID, encoded, counts)
	if err != nil {
		return domain.CastVoteOutput{}, err
	}
	return domain.CastVoteOutput{PollID: in.PollID, OptionID: in.OptionID, TotalVotes: total,
		IdempotentHit: replay == 1, Options: options}, nil
}

func buildOptions(pollID, encoded string, counts map[string]string) ([]domain.PollOption, int64, error) {
	var stored []option
	if err := json.Unmarshal([]byte(encoded), &stored); err != nil {
		return nil, 0, fmt.Errorf("options of poll %s: %w", pollID, err)
	}
	var total int64
	out := make([]domain.PollOption, len(stored))
	for i, o := range stored {
		n, err := strconv.ParseInt(counts[strconv.Itoa(int(o.ID))], 10, 64)
		if err != nil {
			return nil, 0, fmt.Errorf("counter of poll %s: %w", pollID, err)
		}
		out[i] = domain.PollOption{OptionID: o.ID, PollID: pollID, Text: o.Text, Position: o.Position, VoteCount: n}
		total += n
	}
	return out, total, nil
}

// GetPoll reads a poll and its counters as one consistent snapshot (MULTI/EXEC).
func (s *Store) GetPoll(ctx context.Context, pollID string, now time.Time) (domain.Poll, error) {
	var metaCmd, countsCmd *redis.MapStringStringCmd
	if _, err := s.client.TxPipelined(ctx, func(p redis.Pipeliner) error {
		metaCmd = p.HGetAll(ctx, key(pollID, "meta"))
		countsCmd = p.HGetAll(ctx, key(pollID, "counts"))
		return nil
	}); err != nil {
		return domain.Poll{}, unavailable(err)
	}
	meta := metaCmd.Val()
	if len(meta) == 0 {
		return domain.Poll{}, domain.ErrPollNotFound
	}
	options, total, err := buildOptions(pollID, meta["options"], countsCmd.Val())
	if err != nil {
		return domain.Poll{}, err
	}
	createdMS, _ := strconv.ParseInt(meta["created_ms"], 10, 64)
	expiresMS, _ := strconv.ParseInt(meta["expires_ms"], 10, 64)
	poll := domain.Poll{PollID: pollID, CreatorID: meta["creator"], Title: meta["title"],
		CreatedAt: time.UnixMilli(createdMS).UTC(), ExpiresAt: time.UnixMilli(expiresMS).UTC(),
		TotalVotes: total, Options: options}
	if meta["status"] == "1" || poll.IsExpired(now) {
		poll.Status = domain.PollStatusCompleted
	}
	return poll, nil
}

// GetUserVote reads the caller's own vote.
func (s *Store) GetUserVote(ctx context.Context, pollID, userID string) (int32, bool, error) {
	if userID == "" {
		return 0, false, nil
	}
	value, err := s.client.HGet(ctx, key(pollID, "voters"), userID).Int()
	if errors.Is(err, redis.Nil) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, unavailable(err)
	}
	return int32(value), true, nil
}

// ClosePoll lets the creator close a poll.
func (s *Store) ClosePoll(ctx context.Context, pollID, userID string) (domain.Poll, error) {
	code, err := closeScript.Run(ctx, s.client, []string{key(pollID, "meta")}, userID).Text()
	if err != nil {
		return domain.Poll{}, unavailable(err)
	}
	switch code {
	case "NOT_FOUND":
		return domain.Poll{}, domain.ErrPollNotFound
	case "FORBIDDEN":
		return domain.Poll{}, domain.ErrUnauthorizedClose
	}
	return s.GetPoll(ctx, pollID, time.Now().UTC())
}
