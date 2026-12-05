package service

import (
	"context"
	"errors"
	"strings"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"golang.org/x/sync/singleflight"

	"polls-service/internal/domain"
	"polls-service/internal/obs"
	"polls-service/internal/storage"
)

// PollService implements both the "Poll Read Svc (L1 Cache + Singleflight)" and the
// "Voting Svc (Atomic Check + Async Kafka Event)" from the SIS #1 architecture diagram.
type PollService struct {
	durable      DurableStore // nil: no PostgreSQL, as in SIS #2
	live         LiveStore
	simulateRTT  bool // only the in-memory store needs a pretend network round trip
	l1Cache      *storage.LocalPollCache
	dbCache      *storage.LocalPollCache // polls read from PostgreSQL; nil until UseDurableStore
	requestGroup singleflight.Group
	publisher    VotePublisher // nil: votes are not persisted
	l1Hits       atomic.Int64
	l1Misses     atomic.Int64
	redisFetches atomic.Int64
}

// DurableStore is PostgreSQL (pgstore.Store). Redis stays the source of truth for the vote
// check of live polls; PostgreSQL keeps polls and votes and serves polls that Redis lost.
type DurableStore interface {
	SavePoll(ctx context.Context, poll domain.Poll) error
	ClosePoll(ctx context.Context, pollID string) error
	LoadPoll(ctx context.Context, pollID string) (domain.Poll, error)
	UserVote(ctx context.Context, pollID, userID string) (int32, bool, error)
}

// UseDurableStore connects PostgreSQL. Call it before the service handles requests.
//
// Polls read from PostgreSQL are cached for 2 s (SIS #1 allows results to be 1-2 s old). The
// cache matters most during a Redis outage, when every read falls back to PostgreSQL: with it,
// the database sees about one query per poll per 2 s per pod instead of every read.
func (s *PollService) UseDurableStore(d DurableStore) {
	s.durable = d
	s.dbCache = storage.NewNamedCache("db", 2*time.Second, 0)
}

// admitter is implemented by a publisher that can tell in advance that it would fail.
type admitter interface{ Admit() error }

// Simulated network round trips to Redis. The store lives in process memory, so without them
// an operation would cost nothing. They sit below the transport layer, so REST and gRPC pay
// exactly the same price and neither protocol gains from them.
const (
	simulatedVoteRTT = 400 * time.Microsecond
	simulatedReadRTT = 300 * time.Microsecond
)

// LiveStore holds the state that decides whether a vote counts: Redis (redisstore.Store),
// or the in-memory model of SIS #2 (storage.MemoryStore).
type LiveStore interface {
	CreatePoll(ctx context.Context, poll domain.Poll, idempotencyKey string) (domain.Poll, error)
	AtomicCheckAndVote(ctx context.Context, input domain.CastVoteInput, now time.Time) (domain.CastVoteOutput, error)
	GetPoll(ctx context.Context, pollID string, now time.Time) (domain.Poll, error)
	GetUserVote(ctx context.Context, pollID, userID string) (int32, bool, error)
	ClosePoll(ctx context.Context, pollID, userID string) (domain.Poll, error)
}

// VotePublisher hands a counted vote over to the Batch Aggregator Worker: Kafka
// (kafkabus.Publisher), or the in-process queue of SIS #2.
type VotePublisher interface {
	PublishVote(ctx context.Context, event domain.VoteEvent) error
	// RedeliversReplays reports whether a replayed vote must be published again. A publisher
	// that can fail needs it: the client's retry is what repairs a lost event. The database
	// ignores the duplicates.
	RedeliversReplays() bool
}

// NewPollService wires together the L1 cache, singleflight, the live store and the publisher.
func NewPollService(
	live LiveStore,
	l1Cache *storage.LocalPollCache,
	publisher VotePublisher,
) *PollService {
	_, simulated := live.(*storage.MemoryStore)
	return &PollService{
		live:        live,
		simulateRTT: simulated,
		l1Cache:     l1Cache,
		publisher:   publisher,
	}
}

// CreatePoll validates and creates a new poll (FR #1).
// Supports idempotency via IdempotencyKey so client retries never create duplicate polls.
func (s *PollService) CreatePoll(ctx context.Context, input domain.CreatePollInput) (domain.Poll, error) {
	if err := ctx.Err(); err != nil {
		return domain.Poll{}, err
	}

	now := time.Now().UTC()
	if err := validateCreatePoll(input, now); err != nil {
		return domain.Poll{}, err
	}

	expiresAt := input.ExpiresAt
	if expiresAt.IsZero() {
		expiresAt = now.Add(24 * time.Hour)
	}

	pollID := uuid.NewString()
	pollOptions := make([]domain.PollOption, len(input.Options))
	for idx, rawText := range input.Options {
		optionID := int32(idx + 1)
		pollOptions[idx] = domain.PollOption{
			OptionID:  optionID,
			PollID:    pollID,
			Text:      strings.TrimSpace(rawText),
			Position:  int16(idx + 1),
			VoteCount: 0,
		}
	}

	newPoll := domain.Poll{
		PollID:     pollID,
		CreatorID:  input.CreatorID,
		Title:      strings.TrimSpace(input.Title),
		Status:     domain.PollStatusActive,
		CreatedAt:  now,
		ExpiresAt:  expiresAt,
		TotalVotes: 0,
		Options:    pollOptions,
	}

	savedPoll, err := s.live.CreatePoll(ctx, newPoll, input.IdempotencyKey)
	if err != nil {
		return domain.Poll{}, err
	}
	// The poll must be in PostgreSQL before its votes (foreign key). If this fails, the client
	// retries with the same idempotency key, gets the same poll from Redis and saves it again.
	if s.durable != nil {
		if err := s.durable.SavePoll(ctx, savedPoll); err != nil {
			return domain.Poll{}, err
		}
	}
	s.l1Cache.Set(savedPoll)
	return savedPoll, nil
}

func validateCreatePoll(input domain.CreatePollInput, now time.Time) error {
	title := strings.TrimSpace(input.Title)
	if title == "" || utf8.RuneCountInString(title) > domain.MaxTitleLength {
		return domain.ErrInvalidPollInput
	}
	if input.CreatorID == "" || len(input.CreatorID) > domain.MaxIdentifierSize {
		return domain.ErrInvalidPollInput
	}
	if len(input.Options) < domain.MinPollOptions || len(input.Options) > domain.MaxPollOptions {
		return domain.ErrInvalidPollInput
	}
	for _, option := range input.Options {
		text := strings.TrimSpace(option)
		if text == "" || utf8.RuneCountInString(text) > domain.MaxOptionLength {
			return domain.ErrInvalidPollInput
		}
	}
	if !input.ExpiresAt.IsZero() && !input.ExpiresAt.After(now) {
		return domain.ErrInvalidPollInput
	}
	return nil
}

// CastVote executes an atomic vote check in Redis and emits an async VoteCast event to the batch worker (FR #2).
// Strict rule: 1 vote per user per poll.
//   - Same option selected again -> handled idempotently (returns current counts without incrementing).
//   - Different option selected -> rejected with ErrDuplicateConflict.
func (s *PollService) CastVote(ctx context.Context, input domain.CastVoteInput) (domain.CastVoteOutput, error) {
	if err := ctx.Err(); err != nil {
		return domain.CastVoteOutput{}, err
	}

	if input.PollID == "" || input.UserID == "" || len(input.UserID) > domain.MaxIdentifierSize {
		return domain.CastVoteOutput{}, domain.ErrInvalidVoteInput
	}

	// Kafka known to be down: refuse before Redis counts a vote that could not be published.
	if a, ok := s.publisher.(admitter); ok {
		if err := a.Admit(); err != nil {
			return domain.CastVoteOutput{}, err
		}
	}

	now := time.Now().UTC()
	output, err := s.live.AtomicCheckAndVote(ctx, input, now)
	if err != nil {
		return domain.CastVoteOutput{}, err
	}

	s.pause(simulatedVoteRTT)

	if s.publisher != nil && (!output.IdempotentHit || s.publisher.RedeliversReplays()) {
		// If this fails, the vote is counted but the client is told to retry. The retry is a
		// replay, which publishes the event again.
		if err := s.publisher.PublishVote(ctx, domain.VoteEvent{
			PollID:         input.PollID,
			UserID:         input.UserID,
			OptionID:       input.OptionID,
			IdempotencyKey: input.IdempotencyKey,
			CreatedAt:      now,
		}); err != nil {
			return domain.CastVoteOutput{}, err
		}
	}

	return output, nil
}

// GetPollResults implements the "Poll Read Svc (In-memory L1 Cache + Singleflight)" from SIS #1 (FR #3):
//   - Checks L1 cache first (100k active polls = ~100MB RAM, 1s TTL -> eventual consistency lag within 1-2s).
//   - On L1 cache miss, uses Singleflight so that even at 20,000 RPS only 1 request/sec hits Redis.
//   - Combines cached poll aggregate counts with strong-consistency user vote status (`user_voted_option_id`).
func (s *PollService) GetPollResults(ctx context.Context, pollID string, userID string) (domain.PollResultsView, error) {
	if err := ctx.Err(); err != nil {
		return domain.PollResultsView{}, err
	}

	poll, err := s.getPollWithSingleflight(ctx, pollID)
	if errors.Is(err, domain.ErrPollNotFound) && s.durable != nil {
		return s.resultsFromDatabase(ctx, pollID, userID)
	}
	if errors.Is(err, domain.ErrUnavailable) {
		// Redis cannot be used: degrade instead of failing (SIS #4).
		return s.degradedResults(ctx, pollID, err)
	}
	if err != nil {
		return domain.PollResultsView{}, err
	}

	votedOptionID, hasVoted, err := s.live.GetUserVote(ctx, pollID, userID)
	if errors.Is(err, domain.ErrUnavailable) {
		// The counters are fine (from L1); only the caller's own vote is unknown.
		obs.Degraded.WithLabelValues("no_user_vote").Inc()
		return resultsView(poll, false, 0, "no_user_vote"), nil
	}
	if err != nil {
		return domain.PollResultsView{}, err
	}
	s.pause(simulatedReadRTT)
	return resultsView(poll, hasVoted, votedOptionID, ""), nil
}

func resultsView(poll domain.Poll, voted bool, option int32, degraded string) domain.PollResultsView {
	if poll.IsExpired(time.Now().UTC()) {
		poll.Status = domain.PollStatusCompleted
	}
	return domain.PollResultsView{Poll: poll, HasVoted: voted, UserVotedOptionID: option,
		StatusText: poll.Status.String(), Degraded: degraded != "", DegradedSource: degraded}
}

// degradedResults answers a read while Redis is unavailable, from the best source left:
//  1. the L1 entry, up to its stale limit (no extra load anywhere);
//  2. PostgreSQL through the 2 s db cache and singleflight (counters lag by the batch interval).
//
// The caller's own vote is not looked up: during a Redis outage every read would otherwise
// become an exact query on the primary. If neither source works, the original error is returned.
func (s *PollService) degradedResults(ctx context.Context, pollID string, cause error) (domain.PollResultsView, error) {
	if poll, _, ok := s.l1Cache.GetStale(pollID); ok {
		obs.Degraded.WithLabelValues("l1_stale").Inc()
		return resultsView(poll, false, 0, "l1_stale"), nil
	}
	if s.durable == nil {
		return domain.PollResultsView{}, cause
	}
	poll, err := s.loadPollFromDatabase(ctx, pollID)
	if err != nil {
		if errors.Is(err, domain.ErrPollNotFound) {
			return domain.PollResultsView{}, err
		}
		return domain.PollResultsView{}, cause
	}
	obs.Degraded.WithLabelValues("postgres").Inc()
	return resultsView(poll, false, 0, "postgres"), nil
}

// loadPollFromDatabase reads a poll from PostgreSQL through the db cache and singleflight.
func (s *PollService) loadPollFromDatabase(ctx context.Context, pollID string) (domain.Poll, error) {
	if poll, ok := s.dbCache.Get(pollID); ok {
		return poll, nil
	}
	result, err, _ := s.requestGroup.Do("db:"+pollID, func() (any, error) {
		if poll, ok := s.dbCache.Get(pollID); ok {
			return poll, nil
		}
		fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		poll, err := s.durable.LoadPoll(fetchCtx, pollID)
		if err != nil {
			return domain.Poll{}, err
		}
		s.dbCache.Set(poll)
		return poll, nil
	})
	if err != nil {
		return domain.Poll{}, err
	}
	return result.(domain.Poll), nil
}

// ClosePoll allows the poll author to manually close an active poll (FR #4).
func (s *PollService) ClosePoll(ctx context.Context, pollID string, userID string) (domain.Poll, error) {
	if err := ctx.Err(); err != nil {
		return domain.Poll{}, err
	}

	closedPoll, err := s.live.ClosePoll(ctx, pollID, userID)
	if err != nil {
		return domain.Poll{}, err
	}
	if s.durable != nil {
		if err := s.durable.ClosePoll(ctx, pollID); err != nil {
			return domain.Poll{}, err
		}
	}
	s.l1Cache.Set(closedPoll)
	return closedPoll, nil
}

// resultsFromDatabase serves a poll that Redis does not have (older than its retention): the
// poll itself may come from a replica (Q1), the caller's own vote must come from the primary
// (Q2). It is not put into the L1 cache, which would make it look like a Redis poll for the
// next second; the separate db cache holds it instead.
func (s *PollService) resultsFromDatabase(ctx context.Context, pollID, userID string) (domain.PollResultsView, error) {
	poll, err := s.loadPollFromDatabase(ctx, pollID)
	if err != nil {
		return domain.PollResultsView{}, err
	}
	var option int32
	var voted bool
	if userID != "" {
		if option, voted, err = s.durable.UserVote(ctx, pollID, userID); err != nil {
			return domain.PollResultsView{}, err
		}
	}
	return resultsView(poll, voted, option, ""), nil
}

// CacheMetrics returns L1 cache hit/miss and Singleflight Redis fetch counters for verification.
func (s *PollService) CacheMetrics() (l1Hits int64, l1Misses int64, redisFetches int64) {
	return s.l1Hits.Load(), s.l1Misses.Load(), s.redisFetches.Load()
}

func (s *PollService) pause(d time.Duration) {
	if s.simulateRTT {
		time.Sleep(d)
	}
}

func (s *PollService) getPollWithSingleflight(ctx context.Context, pollID string) (domain.Poll, error) {
	if cachedPoll, found := s.l1Cache.Get(pollID); found {
		s.l1Hits.Add(1)
		return cachedPoll, nil
	}

	s.l1Misses.Add(1)

	result, err, _ := s.requestGroup.Do(pollID, func() (any, error) {
		// Double-check L1 cache inside singleflight
		if cachedPoll, found := s.l1Cache.Get(pollID); found {
			return cachedPoll, nil
		}
		s.redisFetches.Add(1)
		// The fetch is shared by every waiting request, so one of them giving up must not
		// cancel it for the others.
		fetchCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
		defer cancel()
		freshPoll, fetchErr := s.live.GetPoll(fetchCtx, pollID, time.Now().UTC())
		if fetchErr != nil {
			return domain.Poll{}, fetchErr
		}
		s.l1Cache.Set(freshPoll)
		return freshPoll, nil
	})
	if err != nil {
		return domain.Poll{}, err
	}

	return result.(domain.Poll), nil
}
