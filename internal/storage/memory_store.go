package storage

import (
	"context"
	"sync"
	"time"

	"polls-service/internal/domain"
)

// pollRedisBucket models the three Redis structures defined in SIS #1 for each poll:
//   - poll:{id}:meta   (Status, Expiration, Creator, Title)
//   - poll:{id}:counts (Hash: option_id -> fast atomic vote counter)
//   - poll:{id}:voters (Hash: user_id -> option_id, enforcing 1 vote per user)
type pollRedisBucket struct {
	meta   domain.Poll
	counts map[int32]int64
	voters map[string]int32
}

// MemoryStore implements the Redis Cluster state + PostgreSQL partitioned persistence layer
// in-memory so that the system runs self-contained with zero external daemon dependencies.
type MemoryStore struct {
	mu                sync.RWMutex
	polls             map[string]*pollRedisBucket
	createIdempotency map[string]string                // idempotency_key -> poll_id
	voteIdempotency   map[string]domain.CastVoteOutput // idempotency_key -> cached vote output
	persistedVotes    []domain.VoteEvent               // simulates PostgreSQL partitioned `votes` table
	persistedBatches  int64                            // count of batch writes flushed by the worker
}

// NewMemoryStore initializes an empty Redis + PostgreSQL simulation store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		polls:             make(map[string]*pollRedisBucket),
		createIdempotency: make(map[string]string),
		voteIdempotency:   make(map[string]domain.CastVoteOutput),
		persistedVotes:    make([]domain.VoteEvent, 0, 1024),
	}
}

// CreatePoll stores a new poll in `poll:{id}:meta` and initializes `poll:{id}:counts`.
// The idempotency key is scoped to the creator, so two users can never collide on it.
// A retry with the same key returns the existing poll; the same key with a different
// title or options is a client bug and returns ErrIdempotencyKeyReuse.
func (s *MemoryStore) CreatePoll(_ context.Context, poll domain.Poll, idempotencyKey string) (domain.Poll, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	scopedKey := poll.CreatorID + "|" + idempotencyKey
	if idempotencyKey != "" {
		if existingPollID, exists := s.createIdempotency[scopedKey]; exists {
			existingBucket := s.polls[existingPollID]
			if !sameCreateRequest(existingBucket.meta, poll) {
				return domain.Poll{}, domain.ErrIdempotencyKeyReuse
			}
			return s.snapshotPollLocked(existingBucket), nil
		}
	}

	countsMap := make(map[int32]int64, len(poll.Options))
	for _, opt := range poll.Options {
		countsMap[opt.OptionID] = opt.VoteCount
	}

	bucket := &pollRedisBucket{
		meta:   clonePoll(poll),
		counts: countsMap,
		voters: make(map[string]int32),
	}
	s.polls[poll.PollID] = bucket

	if idempotencyKey != "" {
		s.createIdempotency[scopedKey] = poll.PollID
	}

	return s.snapshotPollLocked(bucket), nil
}

// AtomicCheckAndVote emulates a Redis Lua script executing atomically on a single shard:
//  1. Checks idempotency_key cache (for network retries), scoped to (poll_id, user_id).
//  2. Validates `poll:{id}:meta` existence and active status / expiration.
//  3. Checks `poll:{id}:voters` (HGET poll:{id}:voters user_id):
//     - If user already voted for the SAME option -> returns idempotent success (no +1).
//     - If user already voted for a DIFFERENT option -> returns ErrDuplicateConflict.
//  4. Records HSET `poll:{id}:voters` user_id = option_id and HINCRBY `poll:{id}:counts` option_id +1.
func (s *MemoryStore) AtomicCheckAndVote(_ context.Context, input domain.CastVoteInput, now time.Time) (domain.CastVoteOutput, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	// 1. Check explicit request Idempotency-Key first. The key is scoped to (poll_id, user_id):
	// otherwise another user's request with the same key would get a false success and lose the vote.
	scopedKey := input.PollID + "|" + input.UserID + "|" + input.IdempotencyKey
	if input.IdempotencyKey != "" {
		if previousResult, found := s.voteIdempotency[scopedKey]; found {
			if previousResult.OptionID != input.OptionID {
				return domain.CastVoteOutput{}, domain.ErrIdempotencyKeyReuse
			}
			previousResult.IdempotentHit = true
			return previousResult, nil
		}
	}

	bucket, exists := s.polls[input.PollID]
	if !exists {
		return domain.CastVoteOutput{}, domain.ErrPollNotFound
	}

	// 2. Check status and expiration
	if bucket.meta.IsExpired(now) {
		bucket.meta.Status = domain.PollStatusCompleted
		return domain.CastVoteOutput{}, domain.ErrPollClosed
	}

	// Validate option_id exists in poll
	if _, validOption := bucket.counts[input.OptionID]; !validOption {
		return domain.CastVoteOutput{}, domain.ErrInvalidOption
	}

	// 3. Check if user has already voted in `poll:{id}:voters`
	if previousOptionID, hasVoted := bucket.voters[input.UserID]; hasVoted {
		if previousOptionID == input.OptionID {
			// FR #2: "handled idempotently if the same option is selected"
			snapshot := s.snapshotPollLocked(bucket)
			idempotentResult := domain.CastVoteOutput{
				PollID:        input.PollID,
				OptionID:      input.OptionID,
				TotalVotes:    snapshot.TotalVotes,
				IdempotentHit: true,
				Options:       snapshot.Options,
			}
			if input.IdempotencyKey != "" {
				s.voteIdempotency[scopedKey] = idempotentResult
			}
			return idempotentResult, nil
		}
		// User tried to vote for a different option
		return domain.CastVoteOutput{}, domain.ErrDuplicateConflict
	}

	// 4. First-time vote: record voter and increment option counter atomically
	bucket.voters[input.UserID] = input.OptionID
	bucket.counts[input.OptionID]++
	bucket.meta.TotalVotes++

	snapshot := s.snapshotPollLocked(bucket)
	output := domain.CastVoteOutput{
		PollID:        input.PollID,
		OptionID:      input.OptionID,
		TotalVotes:    snapshot.TotalVotes,
		IdempotentHit: false,
		Options:       snapshot.Options,
	}

	if input.IdempotencyKey != "" {
		s.voteIdempotency[scopedKey] = output
	}

	return output, nil
}

// GetPoll retrieves the current poll metadata and live option counts.
func (s *MemoryStore) GetPoll(_ context.Context, pollID string, now time.Time) (domain.Poll, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	bucket, exists := s.polls[pollID]
	if !exists {
		return domain.Poll{}, domain.ErrPollNotFound
	}

	snapshot := s.snapshotPollLocked(bucket)
	if snapshot.IsExpired(now) {
		snapshot.Status = domain.PollStatusCompleted
	}
	return snapshot, nil
}

// GetUserVote checks `poll:{id}:voters` to see if a specific user has already voted.
func (s *MemoryStore) GetUserVote(_ context.Context, pollID string, userID string) (int32, bool, error) {
	if userID == "" {
		return 0, false, nil
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	bucket, exists := s.polls[pollID]
	if !exists {
		return 0, false, nil
	}
	optionID, voted := bucket.voters[userID]
	return optionID, voted, nil
}

// ClosePoll marks a poll as completed if requested by its creator.
func (s *MemoryStore) ClosePoll(_ context.Context, pollID string, userID string) (domain.Poll, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	bucket, exists := s.polls[pollID]
	if !exists {
		return domain.Poll{}, domain.ErrPollNotFound
	}
	if bucket.meta.CreatorID != userID {
		return domain.Poll{}, domain.ErrUnauthorizedClose
	}

	bucket.meta.Status = domain.PollStatusCompleted
	return s.snapshotPollLocked(bucket), nil
}

// PersistVoteBatch simulates the Batch Aggregator Worker writing a batch of VoteEvents
// to the partitioned PostgreSQL `votes` and `poll_options` tables every 500ms.
func (s *MemoryStore) PersistVoteBatch(batch []domain.VoteEvent) {
	if len(batch) == 0 {
		return
	}
	s.mu.Lock()
	s.persistedVotes = append(s.persistedVotes, batch...)
	s.persistedBatches++
	s.mu.Unlock()
}

// GetPersistenceStats returns the total number of persisted vote rows and batch flushes in PostgreSQL.
func (s *MemoryStore) GetPersistenceStats() (persistedVoteCount int, batchFlushCount int64) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.persistedVotes), s.persistedBatches
}

// sameCreateRequest compares the fields a client sends. ExpiresAt is left out because
// the service fills in a default from the current time, which differs between retries.
func sameCreateRequest(existing domain.Poll, incoming domain.Poll) bool {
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

func (s *MemoryStore) snapshotPollLocked(bucket *pollRedisBucket) domain.Poll {
	pollCopy := clonePoll(bucket.meta)
	var total int64
	for i := range pollCopy.Options {
		optID := pollCopy.Options[i].OptionID
		cnt := bucket.counts[optID]
		pollCopy.Options[i].VoteCount = cnt
		total += cnt
	}
	pollCopy.TotalVotes = total
	return pollCopy
}
