package main

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"
)

// closedLoop runs op from a fixed number of workers, each starting the next operation as soon
// as the previous one ends. It measures capacity and per-query latency.
func closedLoop(ctx context.Context, workers int, warmup, measure time.Duration,
	op func(ctx context.Context, r *rand.Rand, record bool)) {
	start := time.Now()
	measureFrom, deadline := start.Add(warmup), start.Add(warmup+measure)
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(42, uint64(w))) // fixed seed: same parameters on every run
			for ctx.Err() == nil {
				begin := time.Now()
				if begin.After(deadline) {
					return
				}
				op(ctx, r, begin.After(measureFrom))
			}
		}()
	}
	wg.Wait()
}

// openLoop starts operations on a fixed schedule, whatever the database does. Latency is
// counted from the planned start, so time spent waiting behind a slow system is included
// (no coordinated omission). Operations that do not finish within their timeout, or that find
// the backlog full, are errors.
func openLoop(ctx context.Context, rate, workers int, warmup, measure, timeout time.Duration,
	op func(ctx context.Context, r *rand.Rand) (int, error), done func(kind int, d time.Duration, err error)) {
	type job struct {
		planned time.Time
		record  bool
	}
	jobs := make(chan job, rate*2) // at most about 2 s of backlog
	var wg sync.WaitGroup
	for w := range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(7, uint64(w)))
			for j := range jobs {
				opCtx, cancel := context.WithDeadline(ctx, j.planned.Add(timeout))
				kind, err := op(opCtx, r)
				cancel()
				if j.record {
					done(kind, time.Since(j.planned), err)
				}
			}
		}()
	}
	interval := time.Second / time.Duration(rate)
	start := time.Now()
	total := int((warmup + measure) / interval)
	for i := range total {
		planned := start.Add(time.Duration(i) * interval)
		if wait := time.Until(planned); wait > 0 {
			time.Sleep(wait)
		}
		record := planned.Sub(start) >= warmup
		select {
		case jobs <- job{planned, record}:
		default:
			if record {
				done(-1, 0, errBacklog)
			}
		}
	}
	close(jobs)
	wg.Wait()
}
