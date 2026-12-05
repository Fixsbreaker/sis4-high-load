package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"polls-service/internal/pgstore"
)

var errBacklog = errors.New("load generator backlog full: the system cannot keep up")

// queriesExperiment measures every query on its own, with a fixed concurrency.
func queriesExperiment(ctx context.Context, o options) error {
	pool, err := pgstore.NewPool(ctx, o.dsn, int32(o.workers))
	if err != nil {
		return err
	}
	defer pool.Close()
	for _, q := range readQueries {
		rec := &recorder{}
		closedLoop(ctx, o.workers, o.warmup, o.duration, func(ctx context.Context, r *rand.Rand, record bool) {
			args := q.args(r)
			begin := time.Now()
			err := run(ctx, pool, q.sql, args)
			if record {
				rec.add(time.Since(begin), err)
			}
		})
		if err := save(o.out, o.run, rec.result("queries", o.variant, q.name, o.duration)); err != nil {
			return err
		}
	}
	return nil
}

// mixedExperiment offers the whole read mix at a fixed rate.
func mixedExperiment(ctx context.Context, o options) error {
	pool, err := pgstore.NewPool(ctx, o.dsn, int32(o.pool))
	if err != nil {
		return err
	}
	defer pool.Close()
	all := &recorder{}
	per := make([]*recorder, len(readQueries))
	for i := range per {
		per[i] = &recorder{}
	}
	openLoop(ctx, o.rate, o.pool, o.warmup, o.duration, 2*time.Second,
		func(ctx context.Context, r *rand.Rand) (int, error) {
			i := pickWeighted(r)
			return i, run(ctx, pool, readQueries[i].sql, readQueries[i].args(r))
		},
		func(kind int, d time.Duration, err error) {
			all.add(d, err)
			if kind >= 0 {
				per[kind].add(d, err)
			}
		})
	results := []result{all.result("mixed", o.variant, "ALL", o.duration)}
	for i, q := range readQueries {
		results = append(results, per[i].result("mixed", o.variant, q.name, o.duration))
	}
	return save(o.out, o.run, results...)
}

// replicaExperiment compares the read capacity with the lag-tolerant reads on the primary
// against the same reads on the replica. Optionally the vote batches of SIS #1 are written to
// the primary at the same time (2 batches of 1,500 votes per second).
func replicaExperiment(ctx context.Context, o options) error {
	primary, err := pgstore.NewPool(ctx, o.dsn, int32(o.pool))
	if err != nil {
		return fmt.Errorf("primary: %w", err)
	}
	router := &pgstore.Router{Primary: primary}
	if o.replica != "" {
		if router.Replica, err = pgstore.NewPool(ctx, o.replica, int32(o.pool)); err != nil {
			return fmt.Errorf("replica: %w", err)
		}
	}
	defer router.Close()

	// Only the lag-tolerant queries can move. The exact ones stay on the primary, so the
	// measured gain is the gain of the real routing rule and not of "all reads elsewhere".
	rec, staleRec, exactRec := &recorder{}, &recorder{}, &recorder{}
	closedLoop(ctx, o.workers, o.warmup, o.duration, func(ctx context.Context, r *rand.Rand, record bool) {
		q := readQueries[pickWeighted(r)]
		args := q.args(r)
		begin := time.Now()
		var err error
		if q.stale {
			err = router.ReadStale(ctx, func(p *pgxpool.Pool) error { return run(ctx, p, q.sql, args) })
		} else {
			err = run(ctx, router.Primary, q.sql, args)
		}
		if record {
			d := time.Since(begin)
			rec.add(d, err)
			if q.stale {
				staleRec.add(d, err)
			} else {
				exactRec.add(d, err)
			}
		}
	})
	fmt.Printf("  reads repeated on the primary: %d\n", router.Fallbacks())
	return save(o.out, o.run,
		rec.result("replica", o.variant, "ALL", o.duration),
		staleRec.result("replica", o.variant, "lag_tolerant", o.duration),
		exactRec.result("replica", o.variant, "primary_only", o.duration))
}
