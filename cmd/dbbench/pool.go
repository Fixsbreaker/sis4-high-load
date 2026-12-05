package main

import (
	"context"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"

	"polls-service/internal/pgstore"
)

// The pooling experiments use only the two hot-path queries (2/3 results, 1/3 has-voted),
// because the cost of a connection matters most when the query itself is cheap.
func hotQuery(r *rand.Rand) (string, []any) {
	i := 0
	if r.IntN(3) == 0 {
		i = 1
	}
	return readQueries[i].sql, readQueries[i].args(r)
}

// connectEachExperiment opens a new connection for every request: no pooling in the client.
func connectEachExperiment(ctx context.Context, o options) error {
	cfg, err := pgx.ParseConfig(o.dsn)
	if err != nil {
		return err
	}
	// A prepared statement would die with the connection, so send each query in one round trip.
	cfg.DefaultQueryExecMode = pgx.QueryExecModeExec
	// A fixed number of connections, not a fixed time. Every closed TCP connection keeps its
	// client port in TIME_WAIT for 30 s on macOS, and there are only 16,384 ports: a faster
	// configuration run for a fixed time uses them all up and then measures nothing but that.
	rec := &recorder{}
	var next atomic.Int64
	var wg sync.WaitGroup
	start := time.Now()
	for w := range o.workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := rand.New(rand.NewPCG(42, uint64(w)))
			for ctx.Err() == nil && next.Add(1) <= int64(o.ops) {
				sql, args := hotQuery(r)
				begin := time.Now()
				err := func() error {
					conn, err := pgx.ConnectConfig(ctx, cfg.Copy())
					if err != nil {
						return err
					}
					defer conn.Close(ctx)
					rows, err := conn.Query(ctx, sql, args...)
					if err != nil {
						return err
					}
					for rows.Next() {
					}
					rows.Close()
					return rows.Err()
				}()
				rec.add(time.Since(begin), err)
			}
		}()
	}
	wg.Wait()
	return save(o.out, o.run, rec.result("pool", o.variant, "connect_per_request", time.Since(start)))
}

// poolSizeExperiment keeps the offered concurrency fixed (o.workers) and changes only the
// number of database connections. Time spent waiting for a free connection is included.
func poolSizeExperiment(ctx context.Context, o options) error {
	pool, err := pgstore.NewPool(ctx, o.dsn, int32(o.pool))
	if err != nil {
		return err
	}
	defer pool.Close()
	rec := &recorder{}
	closedLoop(ctx, o.workers, o.warmup, o.duration, func(ctx context.Context, r *rand.Rand, record bool) {
		sql, args := hotQuery(r)
		begin := time.Now()
		err := run(ctx, pool, sql, args)
		if record {
			rec.add(time.Since(begin), err)
		}
	})
	return save(o.out, o.run, rec.result("pool", o.variant, "hot_reads", o.duration))
}

// manyClientsExperiment models many application instances: o.workers clients, each holding
// its own connection. Direct to PostgreSQL this needs one backend per client.
func manyClientsExperiment(ctx context.Context, o options) error {
	cfg, err := pgx.ParseConfig(o.dsn)
	if err != nil {
		return err
	}
	conns := make([]*pgx.Conn, o.workers)
	rec := &recorder{}
	// Clients connect at most 32 at a time: the port proxy of Docker Desktop drops a burst of
	// hundreds of simultaneous connects before they reach any server.
	dialing := make(chan struct{}, 32)
	var wg sync.WaitGroup
	for i := range conns {
		wg.Add(1)
		go func() {
			defer wg.Done()
			dialing <- struct{}{}
			defer func() { <-dialing }()
			connectCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
			defer cancel()
			conn, err := pgx.ConnectConfig(connectCtx, cfg.Copy())
			if err != nil {
				rec.add(0, err) // a refused client counts as an error
				return
			}
			conns[i] = conn
		}()
	}
	wg.Wait()
	connected := make(chan *pgx.Conn, len(conns))
	for _, c := range conns {
		if c != nil {
			connected <- c
			defer c.Close(context.Background())
		}
	}
	accepted, refused := len(connected), o.workers-len(connected)

	deadlineStart := time.Now()
	var clients sync.WaitGroup
	for w := range accepted {
		conn := <-connected
		clients.Add(1)
		go func() {
			defer clients.Done()
			r := rand.New(rand.NewPCG(11, uint64(w)))
			for time.Since(deadlineStart) < o.warmup+o.duration {
				sql, args := hotQuery(r)
				begin := time.Now()
				rows, err := conn.Query(ctx, sql, args...)
				if err == nil {
					for rows.Next() {
					}
					rows.Close()
					err = rows.Err()
				}
				if begin.Sub(deadlineStart) > o.warmup {
					rec.add(time.Since(begin), err)
				}
				if conn.IsClosed() {
					return
				}
			}
		}()
	}
	clients.Wait()
	res := rec.result("pool", o.variant, "many_clients", o.duration)
	res.errors = refused + max(res.errors-refused, 0)
	return save(o.out, o.run, res)
}
