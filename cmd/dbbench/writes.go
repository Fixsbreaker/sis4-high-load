package main

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"polls-service/internal/domain"
	"polls-service/internal/pgstore"
)

const peakBatch = 1500 // 3,000 votes/s flushed every 500 ms (SIS #1)

// newVotes makes votes of new users for active polls. Half go to the 500 hot polls, which
// creates the row contention on counters that a popular poll causes. Their created_at is
// after datasetNow, which is how cleanup finds them.
func newVotes(r *rand.Rand, n int) []domain.VoteEvent {
	out := make([]domain.VoteEvent, n)
	now := datasetNow.Add(time.Second + time.Duration(time.Now().UnixNano()%int64(24*time.Hour)))
	for i := range out {
		poll := 1000 * (1 + r.IntN(hotPolls))
		if r.IntN(2) == 0 {
			poll = 5 * (1 + r.IntN(pollCount/5))
		}
		out[i] = domain.VoteEvent{PollID: pollID(poll).String(), UserID: uuid.NewString(),
			OptionID: int32(1 + r.IntN(5)), CreatedAt: now}
	}
	return out
}

func saveOneByOne(ctx context.Context, pool *pgxpool.Pool, e domain.VoteEvent) error {
	return pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		tag, err := tx.Exec(ctx, pgstore.QInsertVote, e.PollID, e.UserID, e.OptionID, e.CreatedAt)
		if err != nil || tag.RowsAffected() == 0 {
			return err
		}
		if _, err := tx.Exec(ctx, pgstore.QBumpOption, e.PollID, e.OptionID); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, pgstore.QBumpPoll, e.PollID)
		return err
	})
}

// writesExperiment measures the three ways of writing votes:
//
//	row_by_row   one transaction per vote, o.workers concurrent writers, as fast as possible
//	batch_max    one writer, batches of 1,500, as fast as possible: capacity of the worker
//	batch_paced  2 batches per second, the SIS #1 peak of 3,000 votes/s
func writesExperiment(ctx context.Context, o options) error {
	pool, err := pgstore.NewPool(ctx, o.dsn, int32(o.workers))
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := cleanup(ctx, pool); err != nil {
		return err
	}
	store := &pgstore.Store{Router: &pgstore.Router{Primary: pool}}

	rec := &recorder{}
	closedLoop(ctx, o.workers, o.warmup, o.duration, func(ctx context.Context, r *rand.Rand, record bool) {
		e := newVotes(r, 1)[0]
		begin := time.Now()
		err := saveOneByOne(ctx, pool, e)
		if record {
			rec.add(time.Since(begin), err)
		}
	})
	rowResult := rec.result("writes", o.variant, "row_by_row_votes", o.duration)
	if err := save(o.out, o.run, rowResult); err != nil {
		return err
	}
	if err := cleanup(ctx, pool); err != nil {
		return err
	}

	batchRec := &recorder{}
	closedLoop(ctx, 1, o.warmup, o.duration, func(ctx context.Context, r *rand.Rand, record bool) {
		batch := newVotes(r, peakBatch)
		begin := time.Now()
		n, err := store.SaveVoteBatch(ctx, batch)
		if err == nil && n != peakBatch {
			err = fmt.Errorf("inserted %d of %d votes", n, peakBatch)
		}
		if record {
			batchRec.add(time.Since(begin), err)
		}
	})
	batchResult := batchRec.result("writes", o.variant, "batch_max_batches", o.duration)
	votes := batchResult
	votes.name, votes.rate = "batch_max_votes", batchResult.rate*peakBatch
	if err := save(o.out, o.run, batchResult, votes); err != nil {
		return err
	}
	if err := cleanup(ctx, pool); err != nil {
		return err
	}

	paced := &recorder{}
	r := rand.New(rand.NewPCG(1, 2))
	openLoop(ctx, 2, 1, 2*time.Second, o.duration, 10*time.Second,
		func(ctx context.Context, _ *rand.Rand) (int, error) {
			_, err := store.SaveVoteBatch(ctx, newVotes(r, peakBatch))
			return 0, err
		},
		func(_ int, d time.Duration, err error) { paced.add(d, err) })
	if err := save(o.out, o.run, paced.result("writes", o.variant, "batch_paced_2_per_s", o.duration)); err != nil {
		return err
	}
	return cleanup(ctx, pool)
}

// cleanup removes the votes added by the benchmark and restores the counters, so that every
// experiment sees the same data. VACUUM removes the dead tuples.
func cleanup(ctx context.Context, pool *pgxpool.Pool) error {
	const undo = `WITH gone AS (
    DELETE FROM votes WHERE created_at > $1 RETURNING poll_id, option_id
), per_option AS (
    SELECT poll_id, option_id, count(*) AS n FROM gone GROUP BY 1, 2
), o AS (
    UPDATE poll_options x SET vote_count = x.vote_count - d.n FROM per_option d
    WHERE x.poll_id = d.poll_id AND x.option_id = d.option_id
), p AS (
    UPDATE polls x SET total_votes = x.total_votes - d.n
    FROM (SELECT poll_id, sum(n) AS n FROM per_option GROUP BY 1) d WHERE x.poll_id = d.poll_id
)
SELECT count(*) FROM gone`
	var removed int64
	if err := pool.QueryRow(ctx, undo, datasetNow).Scan(&removed); err != nil {
		return fmt.Errorf("cleanup: %w", err)
	}
	if removed == 0 {
		return nil
	}
	for _, table := range []string{"votes", "poll_options", "polls"} {
		if _, err := pool.Exec(ctx, "VACUUM (ANALYZE) "+table); err != nil {
			return fmt.Errorf("vacuum %s: %w", table, err)
		}
	}
	_, err := pool.Exec(ctx, "CHECKPOINT")
	return err
}

// lagExperiment measures how long a committed vote takes to become visible on the replica,
// while the primary receives the peak write load. SIS #1 allows 1-2 s.
func lagExperiment(ctx context.Context, o options) error {
	primary, err := pgstore.NewPool(ctx, o.dsn, 4)
	if err != nil {
		return err
	}
	defer primary.Close()
	replica, err := pgstore.NewPool(ctx, o.replica, 2)
	if err != nil {
		return err
	}
	defer replica.Close()
	if err := cleanup(ctx, primary); err != nil {
		return err
	}
	store := &pgstore.Store{Router: &pgstore.Router{Primary: primary}}

	loadCtx, stop := context.WithTimeout(ctx, o.duration)
	defer stop()
	var wg sync.WaitGroup
	wg.Add(1)
	var written, failed int
	go func() { // the Batch Aggregator Worker at peak
		defer wg.Done()
		r := rand.New(rand.NewPCG(3, 4))
		tick := time.NewTicker(500 * time.Millisecond)
		defer tick.Stop()
		for {
			select {
			case <-loadCtx.Done():
				return
			case <-tick.C:
				if _, err := store.SaveVoteBatch(ctx, newVotes(r, peakBatch)); err != nil {
					failed++
				} else {
					written += peakBatch
				}
			}
		}
	}()

	rec := &recorder{}
	r := rand.New(rand.NewPCG(5, 6))
	for loadCtx.Err() == nil {
		probe := newVotes(r, 1)
		if _, err := store.SaveVoteBatch(ctx, probe); err != nil {
			return err
		}
		committed := time.Now()
		for {
			var option int32
			err := replica.QueryRow(ctx, pgstore.QHasVoted, probe[0].PollID, probe[0].UserID).Scan(&option)
			if err == nil {
				rec.add(time.Since(committed), nil)
				break
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return err
			}
			if time.Since(committed) > 10*time.Second {
				rec.add(0, errors.New("vote not visible on the replica after 10 s"))
				break
			}
			time.Sleep(200 * time.Microsecond)
		}
		time.Sleep(50 * time.Millisecond)
	}
	wg.Wait()
	fmt.Printf("  background load: %d votes written, %d failed batches\n", written, failed)
	if err := save(o.out, o.run, rec.result("lag", o.variant, "commit_to_replica_visible", o.duration)); err != nil {
		return err
	}
	return cleanup(ctx, primary)
}
