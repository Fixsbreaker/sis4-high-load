package resilience

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

type clock struct{ t time.Time }

func (c *clock) now() time.Time      { return c.t }
func (c *clock) add(d time.Duration) { c.t = c.t.Add(d) }
func newClock() *clock               { return &clock{t: time.Unix(1_000_000, 0)} }
func always(error) bool              { return true }
func testBreaker(c *clock) *Breaker {
	b := NewBreaker(BreakerConfig{Name: "t", Window: 10 * time.Second, MinCalls: 10, FailureRatio: 0.5,
		ConsecutiveFailures: 5, Cooldown: 2 * time.Second, HalfOpenProbes: 2})
	b.now = c.now
	return b
}

var errDown = errors.New("down")

func TestBreakerOpensOnConsecutiveFailuresAndFailsFast(t *testing.T) {
	c := newClock()
	b := testBreaker(c)
	for range 5 {
		_ = b.Do(func() error { return errDown }, always)
	}
	if b.State() != Open {
		t.Fatalf("state %v after 5 consecutive failures, want open", b.State())
	}
	called := false
	if err := b.Do(func() error { called = true; return nil }, always); !errors.Is(err, ErrOpen) || called {
		t.Fatalf("open breaker must fail fast without calling: err=%v called=%v", err, called)
	}
}

func TestBreakerOpensOnFailureRatio(t *testing.T) {
	c := newClock()
	b := testBreaker(c)
	// alternate: never 5 in a row, but 50% of 10 calls
	for i := range 10 {
		fail := i%2 == 0
		_ = b.Do(func() error {
			if fail {
				return errDown
			}
			return nil
		}, always)
	}
	if b.State() != Open {
		t.Fatalf("state %v, want open at 50%% failures", b.State())
	}
}

func TestBreakerIgnoresDomainErrors(t *testing.T) {
	c := newClock()
	b := testBreaker(c)
	notFound := errors.New("not found")
	for range 50 {
		_ = b.Do(func() error { return notFound }, func(err error) bool { return !errors.Is(err, notFound) })
	}
	if b.State() != Closed {
		t.Fatalf("answers of a healthy dependency must not open the breaker, state %v", b.State())
	}
}

func TestBreakerHalfOpenRecoversOrReopens(t *testing.T) {
	c := newClock()
	b := testBreaker(c)
	for range 5 {
		_ = b.Do(func() error { return errDown }, always)
	}
	c.add(2 * time.Second)
	if b.State() != HalfOpen {
		t.Fatalf("state %v after cool-down, want half_open", b.State())
	}
	// a failed probe reopens it
	_ = b.Do(func() error { return errDown }, always)
	if b.State() != Open {
		t.Fatalf("failed probe: state %v, want open", b.State())
	}
	c.add(2 * time.Second)
	// only 2 probes are admitted at once
	if b.Allow() != nil || b.Allow() != nil {
		t.Fatal("2 probes must be admitted")
	}
	if b.Allow() == nil {
		t.Fatal("a 3rd concurrent probe must be rejected")
	}
	b.Record(false)
	b.Record(false)
	if b.State() != Closed {
		t.Fatalf("2 good probes: state %v, want closed", b.State())
	}
}

func TestBreakerReportsTransitions(t *testing.T) {
	c := newClock()
	var got []string
	b := NewBreaker(BreakerConfig{Name: "redis", Window: time.Second, MinCalls: 100, ConsecutiveFailures: 1,
		Cooldown: time.Second, HalfOpenProbes: 1,
		OnStateChange: func(name string, from, to State) { got = append(got, name+":"+from.String()+">"+to.String()) }})
	b.now = c.now
	_ = b.Do(func() error { return errDown }, always)
	c.add(time.Second)
	_ = b.Do(func() error { return nil }, always)
	want := []string{"redis:closed>open", "redis:open>half_open", "redis:half_open>closed"}
	if len(got) != len(want) {
		t.Fatalf("transitions %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("transitions %v, want %v", got, want)
		}
	}
}

func TestBulkheadShedsWhenFull(t *testing.T) {
	b := NewBulkhead("votes", 2, 20*time.Millisecond)
	r1, err1 := b.Acquire(context.Background())
	r2, err2 := b.Acquire(context.Background())
	if err1 != nil || err2 != nil {
		t.Fatal("first 2 must get a slot")
	}
	start := time.Now()
	if _, err := b.Acquire(context.Background()); !errors.Is(err, ErrShed) {
		t.Fatalf("3rd caller: %v, want ErrShed", err)
	}
	if waited := time.Since(start); waited < 15*time.Millisecond || waited > 500*time.Millisecond {
		t.Fatalf("waited %v, want about the 20 ms MaxWait", waited)
	}
	r1()
	r1() // a double release must not free a 2nd slot
	r3, err := b.Acquire(context.Background())
	if err != nil {
		t.Fatal("a released slot must be reusable")
	}
	if _, err := b.Acquire(context.Background()); !errors.Is(err, ErrShed) {
		t.Fatal("double release freed an extra slot")
	}
	r2()
	r3()
	if b.InFlight() != 0 || b.Shed() != 2 {
		t.Fatalf("in flight %d shed %d, want 0 and 2", b.InFlight(), b.Shed())
	}
}

func TestBulkheadNeverExceedsLimit(t *testing.T) {
	b := NewBulkhead("reads", 8, time.Second)
	var mu sync.Mutex
	cur, peak := 0, 0
	var wg sync.WaitGroup
	for range 200 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			release, err := b.Acquire(context.Background())
			if err != nil {
				return
			}
			mu.Lock()
			cur++
			peak = max(peak, cur)
			mu.Unlock()
			time.Sleep(time.Millisecond)
			mu.Lock()
			cur--
			mu.Unlock()
			release()
		}()
	}
	wg.Wait()
	if peak > 8 {
		t.Fatalf("peak concurrency %d, limit 8", peak)
	}
}

func TestRetryBudgetCapsAmplification(t *testing.T) {
	c := newClock()
	budget := NewRetryBudget(0.1)
	budget.now = c.now
	calls := 0
	for range 1000 {
		_ = Retry(context.Background(), budget, 3, 0, 0, always, func(context.Context) error {
			calls++
			return errDown
		})
	}
	// 1,000 first attempts in one second with no history: budget 0.1 × (1000+0)/2 = 50
	if calls > 1050 {
		t.Fatalf("%d calls for 1,000 requests: the budget allows at most 1,050", calls)
	}
	if calls < 1040 {
		t.Fatalf("%d calls: the budget should be used, not wasted", calls)
	}
}

func TestRetryStopsOnNonRetryable(t *testing.T) {
	calls := 0
	err := Retry(context.Background(), nil, 5, time.Millisecond, time.Millisecond,
		func(error) bool { return false }, func(context.Context) error { calls++; return errDown })
	if calls != 1 || !errors.Is(err, errDown) {
		t.Fatalf("calls %d err %v", calls, err)
	}
}

func TestBackoffIsBounded(t *testing.T) {
	for attempt := range 40 {
		if d := Backoff(attempt, 10*time.Millisecond, 200*time.Millisecond); d < 0 || d > 200*time.Millisecond {
			t.Fatalf("attempt %d: %v outside [0, 200ms]", attempt, d)
		}
	}
}
