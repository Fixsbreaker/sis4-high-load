package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"polls-service/internal/domain"
	"polls-service/internal/obs"
	"polls-service/internal/resilience"
)

// Guard puts one dependency behind a timeout and a circuit breaker, and records its metrics.
//
//   - Timeout: a call that hangs holds a goroutine, a pooled connection and a bulkhead slot.
//     Bounding it bounds how much of the service one slow dependency can occupy.
//   - Breaker: once the dependency is clearly failing, calls fail in microseconds instead of
//     after the timeout, and the dependency gets room to recover.
type Guard struct {
	Dep     string
	Timeout time.Duration
	Breaker *resilience.Breaker
}

// NewGuard creates a guard with the default breaker settings.
func NewGuard(dep string, timeout time.Duration) *Guard {
	cfg := resilience.DefaultBreaker(dep)
	cfg.OnStateChange = func(name string, _, to resilience.State) {
		obs.BreakerState.WithLabelValues(name).Set(float64(map[resilience.State]int{resilience.Closed: 0, resilience.HalfOpen: 1, resilience.Open: 2}[to]))
		obs.BreakerTransitions.WithLabelValues(name, to.String()).Inc()
	}
	obs.BreakerState.WithLabelValues(dep).Set(0)
	return &Guard{Dep: dep, Timeout: timeout, Breaker: resilience.NewBreaker(cfg)}
}

// IsDependencyFailure separates failures of the dependency from its normal answers
// ("not found", "already voted"), which must never open a breaker.
func IsDependencyFailure(err error) bool {
	return errors.Is(err, domain.ErrUnavailable) || errors.Is(err, context.DeadlineExceeded)
}

// Call runs fn with the guard's timeout through the breaker.
func (g *Guard) Call(ctx context.Context, op string, fn func(context.Context) error) error {
	if err := g.Breaker.Allow(); err != nil {
		obs.DepCalls.WithLabelValues(g.Dep, op, "rejected").Inc()
		return fmt.Errorf("%w: %s: %w", domain.ErrUnavailable, g.Dep, err)
	}
	callCtx, cancel := context.WithTimeout(ctx, g.Timeout)
	start := time.Now()
	err := fn(callCtx)
	timedOut := callCtx.Err() == context.DeadlineExceeded && ctx.Err() == nil
	cancel()
	obs.DepDuration.WithLabelValues(g.Dep, op).Observe(time.Since(start).Seconds())
	// A caller that went away is not the dependency's fault.
	callerGone := ctx.Err() != nil
	failed := err != nil && !callerGone && (timedOut || IsDependencyFailure(err))
	g.Breaker.Record(failed)
	switch {
	case err == nil:
		obs.DepCalls.WithLabelValues(g.Dep, op, "ok").Inc()
	case timedOut:
		obs.DepCalls.WithLabelValues(g.Dep, op, "timeout").Inc()
		return fmt.Errorf("%w: %s %s timed out after %v", domain.ErrUnavailable, g.Dep, op, g.Timeout)
	case failed:
		obs.DepCalls.WithLabelValues(g.Dep, op, "error").Inc()
	default:
		obs.DepCalls.WithLabelValues(g.Dep, op, "ok").Inc() // a normal answer such as "not found"
	}
	return err
}

// Admit reports, without calling the dependency, whether the breaker would let a call through.
func (g *Guard) Admit() error {
	if g.Breaker.State() == resilience.Open {
		return fmt.Errorf("%w: %s: %w", domain.ErrUnavailable, g.Dep, resilience.ErrOpen)
	}
	return nil
}

// ResilientLive wraps Redis. Reads are idempotent and get one retry inside a 10% retry
// budget; writes are not retried here, because the client already retries them with the same
// idempotency key and two layers of retries would multiply.
type ResilientLive struct {
	Inner      LiveStore
	Guard      *Guard
	WriteGuard time.Duration // timeout of the vote script and other writes
	budget     *resilience.RetryBudget
}

// NewResilientLive guards inner with readTimeout for reads and writeTimeout for writes.
func NewResilientLive(inner LiveStore, readTimeout, writeTimeout time.Duration) *ResilientLive {
	return &ResilientLive{Inner: inner, Guard: NewGuard("redis", readTimeout), WriteGuard: writeTimeout,
		budget: resilience.NewRetryBudget(0.1)}
}

func (r *ResilientLive) write(ctx context.Context, op string, fn func(context.Context) error) error {
	g := *r.Guard
	g.Timeout = r.WriteGuard
	return g.Call(ctx, op, fn)
}

func (r *ResilientLive) read(ctx context.Context, op string, fn func(context.Context) error) error {
	return resilience.Retry(ctx, r.budget, 2, 2*time.Millisecond, 10*time.Millisecond,
		func(err error) bool { return IsDependencyFailure(err) && !errors.Is(err, resilience.ErrOpen) },
		func(ctx context.Context) error {
			return r.Guard.Call(ctx, op, fn)
		})
}

func (r *ResilientLive) CreatePoll(ctx context.Context, poll domain.Poll, key string) (out domain.Poll, err error) {
	err = r.write(ctx, "create", func(ctx context.Context) error {
		out, err = r.Inner.CreatePoll(ctx, poll, key)
		return err
	})
	return out, err
}

func (r *ResilientLive) AtomicCheckAndVote(ctx context.Context, in domain.CastVoteInput, now time.Time) (out domain.CastVoteOutput, err error) {
	err = r.write(ctx, "vote", func(ctx context.Context) error {
		out, err = r.Inner.AtomicCheckAndVote(ctx, in, now)
		return err
	})
	return out, err
}

func (r *ResilientLive) GetPoll(ctx context.Context, pollID string, now time.Time) (out domain.Poll, err error) {
	err = r.read(ctx, "get_poll", func(ctx context.Context) error {
		out, err = r.Inner.GetPoll(ctx, pollID, now)
		return err
	})
	return out, err
}

func (r *ResilientLive) GetUserVote(ctx context.Context, pollID, userID string) (opt int32, ok bool, err error) {
	err = r.read(ctx, "get_user_vote", func(ctx context.Context) error {
		opt, ok, err = r.Inner.GetUserVote(ctx, pollID, userID)
		return err
	})
	return opt, ok, err
}

func (r *ResilientLive) ClosePoll(ctx context.Context, pollID, userID string) (out domain.Poll, err error) {
	err = r.write(ctx, "close", func(ctx context.Context) error {
		out, err = r.Inner.ClosePoll(ctx, pollID, userID)
		return err
	})
	return out, err
}

// ResilientPublisher wraps the Kafka producer. Its breaker is also checked before a vote is
// counted in Redis (PollService.CastVote): while Kafka is known to be down, a vote is refused
// before it changes anything, instead of being counted and then failing to publish.
type ResilientPublisher struct {
	Inner VotePublisher
	Guard *Guard
}

// NewResilientPublisher guards inner with timeout.
func NewResilientPublisher(inner VotePublisher, timeout time.Duration) *ResilientPublisher {
	return &ResilientPublisher{Inner: inner, Guard: NewGuard("kafka", timeout)}
}

func (p *ResilientPublisher) PublishVote(ctx context.Context, e domain.VoteEvent) error {
	return p.Guard.Call(ctx, "publish", func(ctx context.Context) error { return p.Inner.PublishVote(ctx, e) })
}

func (p *ResilientPublisher) RedeliversReplays() bool { return p.Inner.RedeliversReplays() }

// Admit implements admitter.
func (p *ResilientPublisher) Admit() error { return p.Guard.Admit() }

// ResilientDurable wraps PostgreSQL reads and writes of the service, with a bulkhead: during a
// Redis outage reads fall back to PostgreSQL, and the bulkhead keeps that fallback from
// sending more concurrent queries than the database pool can serve.
type ResilientDurable struct {
	Inner    DurableStore
	Guard    *Guard
	Bulkhead *resilience.Bulkhead
}

// NewResilientDurable guards inner; at most concurrency calls run at once per process.
func NewResilientDurable(inner DurableStore, timeout time.Duration, concurrency int) *ResilientDurable {
	return &ResilientDurable{Inner: inner, Guard: NewGuard("postgres", timeout),
		Bulkhead: resilience.NewBulkhead("postgres", concurrency, 20*time.Millisecond)}
}

func (d *ResilientDurable) call(ctx context.Context, op string, fn func(context.Context) error) error {
	release, err := d.Bulkhead.Acquire(ctx)
	if err != nil {
		obs.DepCalls.WithLabelValues("postgres", op, "shed").Inc()
		return fmt.Errorf("%w: postgres: %w", domain.ErrUnavailable, err)
	}
	defer release()
	return d.Guard.Call(ctx, op, fn)
}

func (d *ResilientDurable) SavePoll(ctx context.Context, poll domain.Poll) error {
	return d.call(ctx, "save_poll", func(ctx context.Context) error { return d.Inner.SavePoll(ctx, poll) })
}

func (d *ResilientDurable) ClosePoll(ctx context.Context, pollID string) error {
	return d.call(ctx, "close_poll", func(ctx context.Context) error { return d.Inner.ClosePoll(ctx, pollID) })
}

func (d *ResilientDurable) LoadPoll(ctx context.Context, pollID string) (out domain.Poll, err error) {
	err = d.call(ctx, "load_poll", func(ctx context.Context) error {
		out, err = d.Inner.LoadPoll(ctx, pollID)
		return err
	})
	return out, err
}

func (d *ResilientDurable) UserVote(ctx context.Context, pollID, userID string) (opt int32, ok bool, err error) {
	err = d.call(ctx, "user_vote", func(ctx context.Context) error {
		opt, ok, err = d.Inner.UserVote(ctx, pollID, userID)
		return err
	})
	return opt, ok, err
}
