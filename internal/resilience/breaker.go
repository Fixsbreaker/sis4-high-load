// Package resilience holds the fault-tolerance building blocks of SIS #4: a circuit breaker,
// a bulkhead that sheds load, and a retry budget. They have no dependencies, so the service,
// the worker and the tests use the same code.
package resilience

import (
	"errors"
	"sync"
	"time"
)

// ErrOpen is returned without calling the dependency while the breaker is open.
var ErrOpen = errors.New("circuit breaker open")

// State of a breaker.
type State int

const (
	Closed   State = iota // calls pass; failures are counted
	Open                  // calls fail at once until the cool-down ends
	HalfOpen              // a few probe calls decide whether to close again
)

func (s State) String() string {
	switch s {
	case Open:
		return "open"
	case HalfOpen:
		return "half_open"
	}
	return "closed"
}

// BreakerConfig sets when a breaker opens and how it recovers.
type BreakerConfig struct {
	Name string
	// The breaker opens when, inside Window, at least MinCalls calls were made and at least
	// FailureRatio of them failed, or when ConsecutiveFailures calls failed in a row.
	Window              time.Duration
	MinCalls            int
	FailureRatio        float64
	ConsecutiveFailures int
	// Cooldown is how long it stays open before letting HalfOpenProbes calls through.
	Cooldown       time.Duration
	HalfOpenProbes int
	// OnStateChange, if set, is called (outside the lock) after every transition.
	OnStateChange func(name string, from, to State)
}

// DefaultBreaker returns the settings used for Redis, Kafka and PostgreSQL in the service.
//
// It opens only on a failure *ratio*: at least half of at least 50 calls inside a 2 s window.
// A pod serves about 5,000 dependency calls/s, so a real outage (every call fails) opens it
// in well under a second, while a 100 ms stall of the pod itself (GC, CPU throttling, a
// cold start) fails about 5% of a window's calls and does not. An earlier version also opened
// after 10 consecutive failures; at 5,000 calls/s that is 2 ms of failures, and it opened
// four times during the HPA ramp although Redis was healthy (README §9.3).
func DefaultBreaker(name string) BreakerConfig {
	return BreakerConfig{
		Name: name, Window: 2 * time.Second, MinCalls: 50, FailureRatio: 0.5,
		Cooldown: 2 * time.Second, HalfOpenProbes: 3,
	}
}

// Breaker is a count-based circuit breaker with a tumbling window.
type Breaker struct {
	cfg BreakerConfig
	now func() time.Time

	mu          sync.Mutex
	state       State
	windowStart time.Time
	calls       int
	failures    int
	consecutive int
	openedAt    time.Time
	probes      int // probe calls admitted in HalfOpen
	probeOK     int
}

// NewBreaker creates a closed breaker.
func NewBreaker(cfg BreakerConfig) *Breaker {
	if cfg.HalfOpenProbes <= 0 {
		cfg.HalfOpenProbes = 1
	}
	return &Breaker{cfg: cfg, now: time.Now}
}

// State returns the current state, moving Open to HalfOpen when the cool-down has passed.
func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == Open && b.now().Sub(b.openedAt) >= b.cfg.Cooldown {
		return HalfOpen
	}
	return b.state
}

// Allow reports whether a call may go ahead. Every allowed call must be followed by exactly one
// Record with its outcome.
func (b *Breaker) Allow() error {
	b.mu.Lock()
	var change func()
	defer func() {
		b.mu.Unlock()
		if change != nil {
			change()
		}
	}()
	switch b.state {
	case Open:
		if b.now().Sub(b.openedAt) < b.cfg.Cooldown {
			return ErrOpen
		}
		change = b.setLocked(HalfOpen)
		fallthrough
	case HalfOpen:
		if b.probes >= b.cfg.HalfOpenProbes {
			return ErrOpen
		}
		b.probes++
	}
	return nil
}

// Record reports the outcome of a call admitted by Allow. failed should be true only for
// failures of the dependency itself (timeouts, connection errors), not for answers such as
// "poll not found".
func (b *Breaker) Record(failed bool) {
	b.mu.Lock()
	var change func()
	defer func() {
		b.mu.Unlock()
		if change != nil {
			change()
		}
	}()
	now := b.now()
	switch b.state {
	case HalfOpen:
		if failed {
			change = b.setLocked(Open)
			return
		}
		b.probeOK++
		if b.probeOK >= b.cfg.HalfOpenProbes {
			change = b.setLocked(Closed)
		}
		return
	case Open:
		return // a late answer of a call admitted before the breaker opened
	}
	if now.Sub(b.windowStart) >= b.cfg.Window {
		b.windowStart, b.calls, b.failures = now, 0, 0
	}
	b.calls++
	if failed {
		b.failures++
		b.consecutive++
	} else {
		b.consecutive = 0
	}
	if (b.cfg.ConsecutiveFailures > 0 && b.consecutive >= b.cfg.ConsecutiveFailures) ||
		(b.calls >= b.cfg.MinCalls && float64(b.failures) >= b.cfg.FailureRatio*float64(b.calls)) {
		change = b.setLocked(Open)
	}
}

// setLocked changes the state and returns the notification to run after unlocking.
func (b *Breaker) setLocked(to State) func() {
	from := b.state
	b.state = to
	now := b.now()
	switch to {
	case Open:
		b.openedAt = now
	case Closed:
		b.windowStart, b.calls, b.failures, b.consecutive = now, 0, 0, 0
	}
	b.probes, b.probeOK = 0, 0
	if b.cfg.OnStateChange == nil || from == to {
		return nil
	}
	return func() { b.cfg.OnStateChange(b.cfg.Name, from, to) }
}

// Do runs fn through the breaker. isFailure classifies fn's error.
func (b *Breaker) Do(fn func() error, isFailure func(error) bool) error {
	if err := b.Allow(); err != nil {
		return err
	}
	err := fn()
	b.Record(err != nil && isFailure(err))
	return err
}
