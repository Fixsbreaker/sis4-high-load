package resilience

import (
	"context"
	"log"
	"time"
)

// WaitFor calls connect until it succeeds, ctx ends or limit passes, with capped exponential
// backoff. In Kubernetes the dependencies start in any order; waiting here replaces a crash
// loop, whose restart delay grows to minutes.
func WaitFor(ctx context.Context, name string, limit time.Duration, connect func(context.Context) error) error {
	deadline := time.Now().Add(limit)
	for attempt := 0; ; attempt++ {
		attemptCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := connect(attemptCtx)
		cancel()
		if err == nil || ctx.Err() != nil || time.Now().After(deadline) {
			return err
		}
		delay := min(250*time.Millisecond<<attempt, 5*time.Second)
		log.Printf("[startup] %s not ready (%v), retrying in %v", name, err, delay)
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}
