package service_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"polls-service/internal/domain"
	"polls-service/internal/service"
	"polls-service/internal/storage"
)

func newTestService() *service.PollService {
	store := storage.NewMemoryStore()
	cache := storage.NewLocalPollCache(time.Second)
	return service.NewPollService(store, cache, nil)
}

func createTestPoll(t *testing.T, svc *service.PollService) domain.Poll {
	t.Helper()
	poll, err := svc.CreatePoll(context.Background(), domain.CreatePollInput{
		CreatorID: "creator-1",
		Title:     "Test poll",
		Options:   []string{"A", "B", "C"},
	})
	if err != nil {
		t.Fatalf("CreatePoll failed: %v", err)
	}
	return poll
}

func TestCreatePollRejectsInvalidInput(t *testing.T) {
	validOptions := []string{"A", "B"}
	future := time.Now().Add(time.Hour)
	past := time.Now().Add(-time.Hour)

	tests := []struct {
		name  string
		input domain.CreatePollInput
	}{
		{"empty title", domain.CreatePollInput{CreatorID: "c", Title: "  ", Options: validOptions}},
		{"title too long", domain.CreatePollInput{CreatorID: "c", Title: strings.Repeat("x", 201), Options: validOptions}},
		{"no creator", domain.CreatePollInput{Title: "T", Options: validOptions}},
		{"one option", domain.CreatePollInput{CreatorID: "c", Title: "T", Options: []string{"A"}}},
		{"eleven options", domain.CreatePollInput{CreatorID: "c", Title: "T", Options: make([]string, 11)}},
		{"blank option", domain.CreatePollInput{CreatorID: "c", Title: "T", Options: []string{"A", " "}}},
		{"option too long", domain.CreatePollInput{CreatorID: "c", Title: "T", Options: []string{"A", strings.Repeat("x", 101)}}},
		{"expiry in the past", domain.CreatePollInput{CreatorID: "c", Title: "T", Options: validOptions, ExpiresAt: past}},
	}

	svc := newTestService()
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			_, err := svc.CreatePoll(context.Background(), test.input)
			if !errors.Is(err, domain.ErrInvalidPollInput) {
				t.Fatalf("expected ErrInvalidPollInput, got %v", err)
			}
		})
	}

	valid := domain.CreatePollInput{CreatorID: "c", Title: "T", Options: validOptions, ExpiresAt: future}
	if _, err := svc.CreatePoll(context.Background(), valid); err != nil {
		t.Fatalf("valid poll rejected: %v", err)
	}
}

func TestCreatePollIdempotencyKey(t *testing.T) {
	ctx := context.Background()
	svc := newTestService()
	input := domain.CreatePollInput{IdempotencyKey: "key", CreatorID: "c", Title: "T", Options: []string{"A", "B"}}

	first, err := svc.CreatePoll(ctx, input)
	if err != nil {
		t.Fatalf("first CreatePoll failed: %v", err)
	}

	retried, err := svc.CreatePoll(ctx, input)
	if err != nil {
		t.Fatalf("retried CreatePoll failed: %v", err)
	}
	if retried.PollID != first.PollID {
		t.Fatalf("retry created a second poll: %s and %s", first.PollID, retried.PollID)
	}

	changed := input
	changed.Title = "Another title"
	if _, err := svc.CreatePoll(ctx, changed); !errors.Is(err, domain.ErrIdempotencyKeyReuse) {
		t.Fatalf("expected ErrIdempotencyKeyReuse, got %v", err)
	}

	otherCreator := input
	otherCreator.CreatorID = "another-creator"
	other, err := svc.CreatePoll(ctx, otherCreator)
	if err != nil {
		t.Fatalf("CreatePoll for another creator failed: %v", err)
	}
	if other.PollID == first.PollID {
		t.Fatal("two creators sharing a key must get separate polls")
	}
}

func TestCastVoteSameKeyDifferentUsersCountsBothVotes(t *testing.T) {
	ctx := context.Background()
	svc := newTestService()
	poll := createTestPoll(t, svc)

	alice := domain.CastVoteInput{IdempotencyKey: "shared", PollID: poll.PollID, UserID: "alice", OptionID: 1}
	if _, err := svc.CastVote(ctx, alice); err != nil {
		t.Fatalf("alice vote failed: %v", err)
	}

	bob := domain.CastVoteInput{IdempotencyKey: "shared", PollID: poll.PollID, UserID: "bob", OptionID: 2}
	output, err := svc.CastVote(ctx, bob)
	if err != nil {
		t.Fatalf("bob vote failed: %v", err)
	}
	if output.IdempotentHit || output.TotalVotes != 2 {
		t.Fatalf("bob's vote was lost: %+v", output)
	}
}

func TestCastVoteSameKeyDifferentOptionIsRejected(t *testing.T) {
	ctx := context.Background()
	svc := newTestService()
	poll := createTestPoll(t, svc)

	first := domain.CastVoteInput{IdempotencyKey: "k", PollID: poll.PollID, UserID: "alice", OptionID: 1}
	if _, err := svc.CastVote(ctx, first); err != nil {
		t.Fatalf("vote failed: %v", err)
	}

	changed := first
	changed.OptionID = 2
	if _, err := svc.CastVote(ctx, changed); !errors.Is(err, domain.ErrIdempotencyKeyReuse) {
		t.Fatalf("expected ErrIdempotencyKeyReuse, got %v", err)
	}
}

func TestCastVoteRejectsEmptyUser(t *testing.T) {
	svc := newTestService()
	poll := createTestPoll(t, svc)

	input := domain.CastVoteInput{PollID: poll.PollID, OptionID: 1}
	if _, err := svc.CastVote(context.Background(), input); !errors.Is(err, domain.ErrInvalidVoteInput) {
		t.Fatalf("expected ErrInvalidVoteInput, got %v", err)
	}
}

func TestConcurrentVotesFromDifferentUsersAreAllCounted(t *testing.T) {
	const voters = 500
	ctx := context.Background()
	svc := newTestService()
	poll := createTestPoll(t, svc)

	var wg sync.WaitGroup
	for i := range voters {
		wg.Add(1)
		go func() {
			defer wg.Done()
			input := domain.CastVoteInput{PollID: poll.PollID, UserID: fmt.Sprintf("user-%d", i), OptionID: int32(i%3) + 1}
			if _, err := svc.CastVote(ctx, input); err != nil {
				t.Errorf("vote %d failed: %v", i, err)
			}
		}()
	}
	wg.Wait()

	output, err := svc.CastVote(ctx, domain.CastVoteInput{PollID: poll.PollID, UserID: "last-voter", OptionID: 1})
	if err != nil {
		t.Fatalf("last vote failed: %v", err)
	}
	if output.TotalVotes != voters+1 {
		t.Fatalf("expected %d votes, got %d", voters+1, output.TotalVotes)
	}
}

func TestConcurrentVotesFromOneUserCountOnce(t *testing.T) {
	const attempts = 200
	ctx := context.Background()
	svc := newTestService()
	poll := createTestPoll(t, svc)

	var wg sync.WaitGroup
	for range attempts {
		wg.Add(1)
		go func() {
			defer wg.Done()
			input := domain.CastVoteInput{PollID: poll.PollID, UserID: "same-user", OptionID: 1}
			if _, err := svc.CastVote(ctx, input); err != nil {
				t.Errorf("repeated vote failed: %v", err)
			}
		}()
	}
	wg.Wait()

	output, err := svc.CastVote(ctx, domain.CastVoteInput{PollID: poll.PollID, UserID: "same-user", OptionID: 1})
	if err != nil {
		t.Fatalf("final vote failed: %v", err)
	}
	if output.TotalVotes != 1 {
		t.Fatalf("expected 1 vote, got %d", output.TotalVotes)
	}
}

func TestClosedPollRejectsVotes(t *testing.T) {
	ctx := context.Background()
	svc := newTestService()
	poll := createTestPoll(t, svc)

	if _, err := svc.ClosePoll(ctx, poll.PollID, "someone-else"); !errors.Is(err, domain.ErrUnauthorizedClose) {
		t.Fatalf("expected ErrUnauthorizedClose, got %v", err)
	}
	if _, err := svc.ClosePoll(ctx, poll.PollID, "creator-1"); err != nil {
		t.Fatalf("ClosePoll failed: %v", err)
	}

	input := domain.CastVoteInput{PollID: poll.PollID, UserID: "late-voter", OptionID: 1}
	if _, err := svc.CastVote(ctx, input); !errors.Is(err, domain.ErrPollClosed) {
		t.Fatalf("expected ErrPollClosed, got %v", err)
	}
}
