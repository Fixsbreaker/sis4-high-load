package pgstore_test

// Integration tests against a real PostgreSQL. They are skipped without PG_TEST_DSN:
//
//	PG_TEST_DSN=postgres://postgres@127.0.0.1:55432/polls_s2 go test ./internal/pgstore/

import (
	"context"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"

	"polls-service/internal/domain"
	"polls-service/internal/pgstore"
	"polls-service/internal/service"
	"polls-service/internal/storage"
	"polls-service/internal/worker"
)

func newStore(t *testing.T) *pgstore.Store {
	t.Helper()
	dsn := os.Getenv("PG_TEST_DSN")
	if dsn == "" {
		t.Skip("PG_TEST_DSN is not set")
	}
	pool, err := pgstore.NewPool(context.Background(), dsn, 8)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return &pgstore.Store{Router: &pgstore.Router{Primary: pool}}
}

// remove deletes the rows of a test poll, so the benchmark data set stays unchanged.
func remove(t *testing.T, s *pgstore.Store, pollID string) {
	t.Cleanup(func() {
		for _, table := range []string{"votes", "poll_options", "polls"} {
			if _, err := s.Router.Primary.Exec(context.Background(),
				"DELETE FROM "+table+" WHERE poll_id = $1", pgstore.DBID(pollID)); err != nil {
				t.Error(err)
			}
		}
	})
}

func savedPoll(t *testing.T, s *pgstore.Store) domain.Poll {
	t.Helper()
	now := time.Now().UTC()
	poll := domain.Poll{PollID: uuid.NewString(), CreatorID: "alice", Title: "integration test",
		CreatedAt: now, ExpiresAt: now.Add(time.Hour),
		Options: []domain.PollOption{{OptionID: 1, Text: "A", Position: 1}, {OptionID: 2, Text: "B", Position: 2}}}
	remove(t, s, poll.PollID)
	for range 2 { // the second call is a client retry
		if err := s.SavePoll(context.Background(), poll); err != nil {
			t.Fatal(err)
		}
	}
	return poll
}

func vote(pollID, user string, option int32) domain.VoteEvent {
	return domain.VoteEvent{PollID: pollID, UserID: user, OptionID: option, CreatedAt: time.Now().UTC()}
}

func wantCounts(t *testing.T, s *pgstore.Store, pollID string, total, first, second int64) {
	t.Helper()
	p, err := s.LoadPoll(context.Background(), pollID)
	if err != nil {
		t.Fatal(err)
	}
	if len(p.Options) != 2 || p.TotalVotes != total || p.Options[0].VoteCount != first || p.Options[1].VoteCount != second {
		t.Fatalf("total=%d options=%+v, want %d (%d, %d)", p.TotalVotes, p.Options, total, first, second)
	}
}

func TestRedeliveredBatchIsCountedOnce(t *testing.T) {
	s := newStore(t)
	poll := savedPoll(t, s)
	batch := []domain.VoteEvent{vote(poll.PollID, "u1", 1), vote(poll.PollID, "u2", 2),
		vote(poll.PollID, "u1", 2)} // a second vote of u1, inside the same batch
	first, err := s.SaveVoteBatch(context.Background(), batch)
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.SaveVoteBatch(context.Background(), batch)
	if err != nil {
		t.Fatal(err)
	}
	if first != 2 || second != 0 {
		t.Fatalf("inserted %d then %d, want 2 then 0", first, second)
	}
	p, err := s.LoadPoll(context.Background(), poll.PollID)
	if err != nil {
		t.Fatal(err)
	}
	if p.TotalVotes != 2 || p.Options[0].VoteCount+p.Options[1].VoteCount != 2 {
		t.Fatalf("counters %+v", p)
	}
}

// The database enforces "1 vote per user" even when writers race.
func TestConcurrentVotesOfOneUser(t *testing.T) {
	s := newStore(t)
	poll := savedPoll(t, s)
	var wg sync.WaitGroup
	for range 100 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := s.SaveVoteBatch(context.Background(), []domain.VoteEvent{vote(poll.PollID, "same", 1)}); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	wantCounts(t, s, poll.PollID, 1, 1, 0)
	option, voted, err := s.UserVote(context.Background(), poll.PollID, "same")
	if err != nil || !voted || option != 1 {
		t.Fatalf("UserVote = %d %t %v", option, voted, err)
	}
	if _, voted, err = s.UserVote(context.Background(), poll.PollID, "nobody"); err != nil || voted {
		t.Fatalf("unknown user: voted=%t err=%v", voted, err)
	}
}

// A vote of a poll that does not exist must not take the rest of the batch down with it.
func TestBadRowDoesNotPoisonTheBatch(t *testing.T) {
	s := newStore(t)
	poll := savedPoll(t, s)
	sink := pgstore.NewSink(s)
	sink.PersistVoteBatch([]domain.VoteEvent{vote(poll.PollID, "u1", 1), vote(uuid.NewString(), "x", 1),
		vote(poll.PollID, "u2", 1), vote(poll.PollID, "u3", 2)})
	wantCounts(t, s, poll.PollID, 3, 2, 1)
	if written, _, notWritten := sink.Stats(); written != 3 || notWritten != 1 {
		t.Fatalf("written=%d notWritten=%d", written, notWritten)
	}
}

func TestDeadReplicaFallsBackToPrimary(t *testing.T) {
	s := newStore(t)
	poll := savedPoll(t, s)
	cfg, err := pgstore.PoolConfig("postgres://postgres@127.0.0.1:1/polls_s2?connect_timeout=1", 2)
	if err != nil {
		t.Fatal(err)
	}
	cfg.MinConns = 0
	dead, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer dead.Close()
	s.Router.Replica = dead
	wantCounts(t, s, poll.PollID, 0, 0, 0)
	if s.Router.Fallbacks() != 1 {
		t.Fatalf("fallbacks = %d, want 1", s.Router.Fallbacks())
	}
	if _, err := s.LoadPoll(context.Background(), uuid.NewString()); !errors.Is(err, domain.ErrPollNotFound) {
		t.Fatalf("err = %v, want ErrPollNotFound", err)
	}
}

// The service of SIS #2 with PostgreSQL behind it, including a restart that empties "Redis".
func TestServiceKeepsPollsAcrossRestart(t *testing.T) {
	s := newStore(t)
	ctx := context.Background()
	start := func() (*service.PollService, *worker.BatchAggregatorWorker) {
		redis := storage.NewMemoryStore()
		w := worker.NewBatchAggregatorWorker(pgstore.NewSink(s), 100, 20*time.Millisecond, 50)
		w.Start()
		svc := service.NewPollService(redis, storage.NewLocalPollCache(time.Second), w)
		svc.UseDurableStore(s)
		return svc, w
	}
	svc, w := start()
	input := domain.CreatePollInput{IdempotencyKey: uuid.NewString(), CreatorID: "alice", Title: "restart", Options: []string{"A", "B"}}
	poll, err := svc.CreatePoll(ctx, input)
	if err != nil {
		t.Fatal(err)
	}
	remove(t, s, poll.PollID)
	if _, err := svc.CastVote(ctx, domain.CastVoteInput{PollID: poll.PollID, UserID: "bob", OptionID: 2}); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.ClosePoll(ctx, poll.PollID, "alice"); err != nil {
		t.Fatal(err)
	}
	w.Stop() // drains the queue into PostgreSQL

	restarted, w2 := start()
	defer w2.Stop()
	view, err := restarted.GetPollResults(ctx, poll.PollID, "bob")
	if err != nil {
		t.Fatal(err)
	}
	if view.Poll.TotalVotes != 1 || !view.HasVoted || view.UserVotedOptionID != 2 || view.StatusText != "completed" {
		t.Fatalf("view = %+v", view)
	}
}
