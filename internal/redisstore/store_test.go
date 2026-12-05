package redisstore_test

// Integration tests against a real Redis, skipped without REDIS_TEST_ADDR.

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"polls-service/internal/domain"
	"polls-service/internal/redisstore"
)

func setup(t *testing.T) (*redisstore.Store, domain.Poll) {
	t.Helper()
	addr := os.Getenv("REDIS_TEST_ADDR")
	if addr == "" {
		t.Skip("REDIS_TEST_ADDR is not set")
	}
	store, err := redisstore.New(context.Background(), addr)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	poll, err := store.CreatePoll(context.Background(), newPoll(), "")
	if err != nil {
		t.Fatal(err)
	}
	return store, poll
}

func newPoll() domain.Poll {
	now := time.Now().UTC()
	return domain.Poll{PollID: uuid.NewString(), CreatorID: "alice", Title: "redis test",
		CreatedAt: now, ExpiresAt: now.Add(time.Minute),
		Options: []domain.PollOption{{OptionID: 1, Text: "A", Position: 1}, {OptionID: 2, Text: "B", Position: 2}}}
}

func cast(s *redisstore.Store, poll, user, key string, option int32) (domain.CastVoteOutput, error) {
	return s.AtomicCheckAndVote(context.Background(),
		domain.CastVoteInput{PollID: poll, UserID: user, OptionID: option, IdempotencyKey: key}, time.Now().UTC())
}

// parallel runs n votes at once and returns how many were counted as new.
func parallel(t *testing.T, n int, vote func(i int) (domain.CastVoteOutput, error)) int64 {
	var fresh atomic.Int64
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			out, err := vote(i)
			if err != nil {
				t.Error(err)
			} else if !out.IdempotentHit {
				fresh.Add(1)
			}
		}()
	}
	wg.Wait()
	return fresh.Load()
}

func TestConcurrentVoting(t *testing.T) {
	s, poll := setup(t)
	if n := parallel(t, 500, func(i int) (domain.CastVoteOutput, error) {
		return cast(s, poll.PollID, uuid.NewString(), "k", int32(1+i%2)) // users sharing a key
	}); n != 500 {
		t.Fatalf("%d new votes, want 500", n)
	}
	if n := parallel(t, 200, func(int) (domain.CastVoteOutput, error) {
		return cast(s, poll.PollID, "same-user", "", 1)
	}); n != 1 {
		t.Fatalf("one user counted %d times", n)
	}
	got, err := s.GetPoll(context.Background(), poll.PollID, time.Now().UTC())
	if err != nil {
		t.Fatal(err)
	}
	if got.TotalVotes != 501 || got.Options[0].VoteCount != 251 || got.Options[1].VoteCount != 250 {
		t.Fatalf("counters: %d %+v", got.TotalVotes, got.Options)
	}
}

func TestRulesAndErrors(t *testing.T) {
	s, poll := setup(t)
	ctx := context.Background()
	want := func(err, target error) {
		t.Helper()
		if !errors.Is(err, target) {
			t.Fatalf("err = %v, want %v", err, target)
		}
	}
	first, err := cast(s, poll.PollID, "bob", "k1", 2)
	if err != nil || first.IdempotentHit || first.TotalVotes != 1 || first.Options[1].Text != "B" {
		t.Fatalf("first vote: %+v %v", first, err)
	}
	replay, err := cast(s, poll.PollID, "bob", "k1", 2)
	if err != nil || !replay.IdempotentHit || replay.TotalVotes != 1 {
		t.Fatalf("replay: %+v %v", replay, err)
	}
	_, err = cast(s, poll.PollID, "bob", "k1", 1)
	want(err, domain.ErrIdempotencyKeyReuse)
	_, err = cast(s, poll.PollID, "bob", "", 1)
	want(err, domain.ErrDuplicateConflict)
	_, err = cast(s, poll.PollID, "carol", "", 9)
	want(err, domain.ErrInvalidOption)
	_, err = cast(s, uuid.NewString(), "carol", "", 1)
	want(err, domain.ErrPollNotFound)

	if option, voted, err := s.GetUserVote(ctx, poll.PollID, "bob"); err != nil || !voted || option != 2 {
		t.Fatalf("GetUserVote = %d %t %v", option, voted, err)
	}
	_, err = s.ClosePoll(ctx, poll.PollID, "mallory")
	want(err, domain.ErrUnauthorizedClose)
	closed, err := s.ClosePoll(ctx, poll.PollID, "alice")
	if err != nil || closed.Status != domain.PollStatusCompleted {
		t.Fatalf("close: %+v %v", closed, err)
	}
	_, err = cast(s, poll.PollID, "dave", "", 1)
	want(err, domain.ErrPollClosed)
}

func TestCreateIsIdempotent(t *testing.T) {
	s, _ := setup(t)
	ctx := context.Background()
	key := uuid.NewString()
	first, err := s.CreatePoll(ctx, newPoll(), key)
	if err != nil {
		t.Fatal(err)
	}
	again, err := s.CreatePoll(ctx, newPoll(), key) // a retry generates a new ID
	if err != nil || again.PollID != first.PollID {
		t.Fatalf("retry created %s, want %s (%v)", again.PollID, first.PollID, err)
	}
	other := newPoll()
	other.Title = "different"
	if _, err := s.CreatePoll(ctx, other, key); !errors.Is(err, domain.ErrIdempotencyKeyReuse) {
		t.Fatalf("err = %v", err)
	}
}
