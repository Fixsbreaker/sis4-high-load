package main

import (
	"context"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"polls-service/internal/pgstore"
)

// query is one read of the workload.
type query struct {
	name  string
	sql   string
	args  func(r *rand.Rand) []any
	stale bool // true: may be served by a replica
	// share of the mixed read workload, in 1/1000
	weight int
}

// The mix is an assumption, stated in the report: of the 15,000-30,000 result reads per second
// in SIS #1, about 10 % are assumed to miss Redis and reach PostgreSQL, i.e. ~3,000 queries/s.
var readQueries = []query{
	{name: "Q1_results", sql: pgstore.QResults, stale: true, weight: 600, args: func(r *rand.Rand) []any {
		p, _ := existingVote(r)
		return []any{pollID(p)}
	}},
	{name: "Q2_has_voted", sql: pgstore.QHasVoted, weight: 300, args: func(r *rand.Rand) []any {
		p, u := existingVote(r)
		return []any{pollID(p), userID(u)}
	}},
	{name: "Q3_recount", sql: pgstore.QRecount, weight: 14, args: func(r *rand.Rand) []any {
		p, _ := existingVote(r)
		return []any{pollID(p)}
	}},
	{name: "Q4_user_history", sql: pgstore.QUserHistory, stale: true, weight: 50, args: func(r *rand.Rand) []any {
		_, u := existingVote(r)
		return []any{userID(u)}
	}},
	{name: "Q5_expired", sql: pgstore.QExpired, weight: 1, args: func(*rand.Rand) []any {
		return []any{datasetNow}
	}},
	{name: "Q6_creator_polls", sql: pgstore.QCreatorPolls, stale: true, weight: 34, args: func(r *rand.Rand) []any {
		return []any{userID(r.IntN(creatorCount))}
	}},
	{name: "Q7_recent_activity", sql: pgstore.QRecentActivity, stale: true, weight: 1, args: func(r *rand.Rand) []any {
		end := datasetNow.Add(-time.Duration(r.IntN(24*3600)) * time.Second)
		return []any{end.Add(-5 * time.Minute), end}
	}},
}

func pickWeighted(r *rand.Rand) int {
	n := r.IntN(1000)
	for i, q := range readQueries {
		if n -= q.weight; n < 0 {
			return i
		}
	}
	return 0
}

// run executes the query and reads the whole result, as a real caller would.
func run(ctx context.Context, pool *pgxpool.Pool, sql string, args []any) error {
	rows, err := pool.Query(ctx, sql, args...)
	if err != nil {
		return err
	}
	for rows.Next() {
		_ = rows.RawValues()
	}
	rows.Close()
	return rows.Err()
}
