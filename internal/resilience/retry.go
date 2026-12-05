package resilience

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"
)

// RetryBudget caps retries at a fraction of first attempts, measured over a sliding second.
// Without it, a dependency that slows down receives up to attempts× its normal load exactly
// when it can least take it (retry amplification). With a ratio of 0.1 it never sees more
// than 1.1× the normal call rate from this process.
type RetryBudget struct {
	ratio float64
	now   func() time.Time

	mu             sync.Mutex
	second         int64
	calls, retries float64
	prevCalls      float64
}

// NewRetryBudget allows retries up to ratio × calls.
func NewRetryBudget(ratio float64) *RetryBudget {
	return &RetryBudget{ratio: ratio, now: time.Now}
}

func (b *RetryBudget) roll() {
	sec := b.now().Unix()
	if sec == b.second {
		return
	}
	if sec == b.second+1 {
		b.prevCalls = b.calls
	} else {
		b.prevCalls = 0
	}
	b.second, b.calls, b.retries = sec, 0, 0
}

// RecordCall counts a first attempt.
func (b *RetryBudget) RecordCall() {
	b.mu.Lock()
	b.roll()
	b.calls++
	b.mu.Unlock()
}

// TryRetry reports whether one more retry fits into the budget, and spends it if so. The
// budget is ratio × the mean of this and the previous second's calls, so it is not empty at
// the start of each second and still never exceeds ratio × the call rate.
func (b *RetryBudget) TryRetry() bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.roll()
	if b.retries+1 > b.ratio*(b.calls+b.prevCalls)/2 {
		return false
	}
	b.retries++
	return true
}

// Backoff returns a delay with "full jitter": uniform in [0, base·2^attempt], capped at max.
// Jitter spreads the retries of many clients that failed at the same moment.
func Backoff(attempt int, base, max time.Duration) time.Duration {
	ceiling := base << attempt
	if ceiling > max || ceiling <= 0 {
		ceiling = max
	}
	return time.Duration(rand.Int64N(int64(ceiling) + 1))
}

// Retry runs fn up to attempts times while retryable(err) holds and the budget allows it.
func Retry(ctx context.Context, budget *RetryBudget, attempts int, base, max time.Duration,
	retryable func(error) bool, fn func(context.Context) error) error {
	if budget != nil {
		budget.RecordCall()
	}
	var err error
	for attempt := 0; attempt < attempts; attempt++ {
		if err = fn(ctx); err == nil || !retryable(err) || attempt == attempts-1 {
			return err
		}
		if budget != nil && !budget.TryRetry() {
			return err
		}
		select {
		case <-time.After(Backoff(attempt, base, max)):
		case <-ctx.Done():
			return err
		}
	}
	return err
}
