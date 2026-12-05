package service_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"polls-service/internal/domain"
	"polls-service/internal/resilience"
	"polls-service/internal/service"
	"polls-service/internal/storage"
)

// flakyLive is a MemoryStore whose availability and speed the test controls.
type flakyLive struct {
	*storage.MemoryStore
	down  atomic.Bool
	delay atomic.Int64 // nanoseconds added to every call
	calls atomic.Int64
}

func (f *flakyLive) gate(ctx context.Context) error {
	f.calls.Add(1)
	if d := time.Duration(f.delay.Load()); d > 0 {
		select {
		case <-time.After(d):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	if f.down.Load() {
		return domain.ErrUnavailable
	}
	return nil
}

func (f *flakyLive) GetPoll(ctx context.Context, id string, now time.Time) (domain.Poll, error) {
	if err := f.gate(ctx); err != nil {
		return domain.Poll{}, err
	}
	return f.MemoryStore.GetPoll(ctx, id, now)
}

func (f *flakyLive) GetUserVote(ctx context.Context, id, user string) (int32, bool, error) {
	if err := f.gate(ctx); err != nil {
		return 0, false, err
	}
	return f.MemoryStore.GetUserVote(ctx, id, user)
}

func (f *flakyLive) AtomicCheckAndVote(ctx context.Context, in domain.CastVoteInput, now time.Time) (domain.CastVoteOutput, error) {
	if err := f.gate(ctx); err != nil {
		return domain.CastVoteOutput{}, err
	}
	return f.MemoryStore.AtomicCheckAndVote(ctx, in, now)
}

// fakeDurable is PostgreSQL holding whatever polls the test puts in.
type fakeDurable struct {
	polls map[string]domain.Poll
	loads atomic.Int64
}

func (d *fakeDurable) SavePoll(_ context.Context, p domain.Poll) error {
	d.polls[p.PollID] = p
	return nil
}
func (d *fakeDurable) ClosePoll(context.Context, string) error { return nil }
func (d *fakeDurable) UserVote(context.Context, string, string) (int32, bool, error) {
	return 0, false, nil
}
func (d *fakeDurable) LoadPoll(_ context.Context, id string) (domain.Poll, error) {
	d.loads.Add(1)
	if p, ok := d.polls[id]; ok {
		return p, nil
	}
	return domain.Poll{}, domain.ErrPollNotFound
}

type fakePublisher struct {
	down      atomic.Bool
	published atomic.Int64
}

func (p *fakePublisher) PublishVote(context.Context, domain.VoteEvent) error {
	if p.down.Load() {
		return domain.ErrUnavailable
	}
	p.published.Add(1)
	return nil
}
func (p *fakePublisher) RedeliversReplays() bool { return true }

type rig struct {
	live    *flakyLive
	guarded *service.ResilientLive
	db      *fakeDurable
	kafka   *fakePublisher
	pub     *service.ResilientPublisher
	svc     *service.PollService
	poll    domain.Poll
}

func newRig(t *testing.T, l1TTL time.Duration) *rig {
	t.Helper()
	r := &rig{live: &flakyLive{MemoryStore: storage.NewMemoryStore()}, db: &fakeDurable{polls: map[string]domain.Poll{}},
		kafka: &fakePublisher{}}
	r.guarded = service.NewResilientLive(r.live, 50*time.Millisecond, 50*time.Millisecond)
	r.pub = service.NewResilientPublisher(r.kafka, 50*time.Millisecond)
	cache := storage.NewNamedCache("test", l1TTL, time.Minute)
	t.Cleanup(cache.Close)
	r.svc = service.NewPollService(r.guarded, cache, r.pub)
	r.svc.UseDurableStore(r.db)
	poll, err := r.svc.CreatePoll(context.Background(), domain.CreatePollInput{CreatorID: "c", Title: "T", Options: []string{"A", "B"}})
	if err != nil {
		t.Fatal(err)
	}
	r.poll = poll
	return r
}

func TestReadsServeStaleL1WhileRedisIsDown(t *testing.T) {
	r := newRig(t, 20*time.Millisecond)
	if _, err := r.svc.GetPollResults(context.Background(), r.poll.PollID, "u"); err != nil {
		t.Fatal(err)
	}
	time.Sleep(30 * time.Millisecond) // entry is no longer fresh, but within its stale limit
	r.live.down.Store(true)
	view, err := r.svc.GetPollResults(context.Background(), r.poll.PollID, "u")
	if err != nil {
		t.Fatalf("read must degrade, not fail: %v", err)
	}
	if !view.Degraded || view.DegradedSource != "l1_stale" || view.Poll.PollID != r.poll.PollID {
		t.Fatalf("got degraded=%v source=%q", view.Degraded, view.DegradedSource)
	}
}

func TestReadsFallBackToPostgresAndCacheIt(t *testing.T) {
	r := newRig(t, 0) // no L1: nothing stale to serve
	r.live.down.Store(true)
	for range 50 {
		view, err := r.svc.GetPollResults(context.Background(), r.poll.PollID, "u")
		if err != nil {
			t.Fatalf("read must fall back to PostgreSQL: %v", err)
		}
		if view.DegradedSource != "postgres" {
			t.Fatalf("source %q, want postgres", view.DegradedSource)
		}
	}
	if n := r.db.loads.Load(); n != 1 {
		t.Fatalf("50 degraded reads made %d PostgreSQL queries; the 2 s db cache should make 1", n)
	}
}

func TestOpenBreakerFailsFastInsteadOfWaitingForTimeouts(t *testing.T) {
	r := newRig(t, 0)
	r.live.delay.Store(int64(time.Second)) // Redis hangs: every call would wait for its 50 ms timeout
	var wg sync.WaitGroup
	for range 60 { // concurrent, as under load: 60 calls time out inside one window
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = r.svc.CastVote(context.Background(), domain.CastVoteInput{PollID: r.poll.PollID, UserID: "u", OptionID: 1})
		}()
	}
	wg.Wait()
	if r.guarded.Guard.Breaker.State() != resilience.Open {
		t.Fatalf("breaker %v after 60 timeouts, want open", r.guarded.Guard.Breaker.State())
	}
	before := r.live.calls.Load()
	start := time.Now()
	_, err := r.svc.CastVote(context.Background(), domain.CastVoteInput{PollID: r.poll.PollID, UserID: "u2", OptionID: 1})
	if !errors.Is(err, domain.ErrUnavailable) {
		t.Fatalf("err %v, want ErrUnavailable", err)
	}
	if took := time.Since(start); took > 5*time.Millisecond {
		t.Fatalf("open breaker took %v; it must not wait for the dependency", took)
	}
	if r.live.calls.Load() != before {
		t.Fatal("open breaker must not call Redis")
	}
}

func TestVoteRefusedBeforeCountingWhileKafkaIsDown(t *testing.T) {
	r := newRig(t, time.Second)
	r.kafka.down.Store(true)
	for i := range 60 { // trips the Kafka breaker; each of these votes was counted in Redis
		_, _ = r.svc.CastVote(context.Background(), domain.CastVoteInput{PollID: r.poll.PollID, UserID: fmt.Sprint("user-", i), OptionID: 1})
	}
	if r.pub.Guard.Breaker.State() != resilience.Open {
		t.Fatalf("kafka breaker %v, want open", r.pub.Guard.Breaker.State())
	}
	counted := func() int64 {
		p, err := r.live.MemoryStore.GetPoll(context.Background(), r.poll.PollID, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		return p.TotalVotes
	}
	before := counted()
	_, err := r.svc.CastVote(context.Background(), domain.CastVoteInput{PollID: r.poll.PollID, UserID: "late", OptionID: 1})
	if !errors.Is(err, domain.ErrUnavailable) {
		t.Fatalf("err %v, want ErrUnavailable", err)
	}
	if counted() != before {
		t.Fatal("a vote refused because Kafka is down must not be counted in Redis")
	}
}

func TestDomainAnswersDoNotOpenTheBreaker(t *testing.T) {
	r := newRig(t, 0)
	for range 100 {
		_, err := r.svc.GetPollResults(context.Background(), "no-such-poll", "u")
		if !errors.Is(err, domain.ErrPollNotFound) {
			t.Fatalf("err %v, want not found", err)
		}
	}
	if s := r.guarded.Guard.Breaker.State(); s != resilience.Closed {
		t.Fatalf("100 'not found' answers opened the breaker: %v", s)
	}
}

func TestShortStallDoesNotOpenTheBreaker(t *testing.T) {
	r := newRig(t, 0)
	read := func() { _, _ = r.svc.GetPollResults(context.Background(), r.poll.PollID, "u") }
	for range 400 {
		read()
	}
	// a stall: 20 reads in a row time out (5% of the window), then Redis is fine again
	r.live.delay.Store(int64(time.Second))
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() { defer wg.Done(); read() }()
	}
	wg.Wait()
	r.live.delay.Store(0)
	for range 100 {
		read()
	}
	if s := r.guarded.Guard.Breaker.State(); s != resilience.Closed {
		t.Fatalf("a 5%% burst of timeouts opened the breaker: %v", s)
	}
}
