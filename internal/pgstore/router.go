package pgstore

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

// PoolConfig builds a pgx pool of a fixed size. A fixed size means that no request pays for
// opening a connection, and that the database never sees more than size backends from here.
func PoolConfig(dsn string, size int32) (*pgxpool.Config, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse dsn: %w", err)
	}
	cfg.MaxConns = size
	cfg.MinConns = size
	cfg.MaxConnLifetime = time.Hour
	return cfg, nil
}

// NewPool opens a pool and checks that the database answers.
func NewPool(ctx context.Context, dsn string, size int32) (*pgxpool.Pool, error) {
	cfg, err := PoolConfig(dsn, size)
	if err != nil {
		return nil, err
	}
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, err
	}
	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, err
	}
	return pool, nil
}

// Router splits the traffic between the primary and a streaming replica.
//
//   - Primary: every write, and every read that must see the latest commit (has-voted,
//     recount, the closer job).
//   - Replica: reads that SIS #1 allows to be 1-2 s old (results, lists, history).
type Router struct {
	Primary *pgxpool.Pool
	Replica *pgxpool.Pool // nil means that everything goes to the primary

	fallbacks atomic.Int64
}

// Stale returns the pool for a read that tolerates replication lag.
func (r *Router) Stale() *pgxpool.Pool {
	if r.Replica != nil {
		return r.Replica
	}
	return r.Primary
}

// ReadStale runs a lag-tolerant read on the replica. If the replica cannot be reached, or
// cancels the query because of a conflict with replay, the read is repeated on the primary.
// Errors that the primary would also return (bad SQL, no rows) are not retried.
func (r *Router) ReadStale(ctx context.Context, read func(*pgxpool.Pool) error) error {
	pool := r.Stale()
	err := read(pool)
	if err == nil || pool == r.Primary || ctx.Err() != nil || !isReplicaFailure(err) {
		return err
	}
	r.fallbacks.Add(1)
	return read(r.Primary)
}

// Fallbacks counts the reads that had to be repeated on the primary.
func (r *Router) Fallbacks() int64 { return r.fallbacks.Load() }

// Close releases both pools.
func (r *Router) Close() {
	r.Primary.Close()
	if r.Replica != nil {
		r.Replica.Close()
	}
}

// isReplicaFailure reports whether the primary could succeed where the replica failed. Reads are
// idempotent, so every transport error qualifies. Of the errors reported by the server only
// connectivity problems and recovery conflicts do: anything else would fail on the primary too.
func isReplicaFailure(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		// 40001: query cancelled by a recovery conflict. 57P01-57P03: server stopping or starting.
		return pgErr.Code == "40001" || pgErr.Code == "57P01" || pgErr.Code == "57P02" || pgErr.Code == "57P03"
	}
	return true
}
