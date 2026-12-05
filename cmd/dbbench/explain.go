package main

import (
	"context"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"

	"github.com/jackc/pgx/v5"

	"polls-service/internal/pgstore"
)

// explainExperiment writes EXPLAIN (ANALYZE, BUFFERS) of every workload statement to
// results/plans/<variant>.txt. The parameters are fixed, so the stages are comparable.
// Parameters are passed as bind values with a custom plan, as the application does.
func explainExperiment(ctx context.Context, o options) error {
	conn, err := pgx.Connect(ctx, o.dsn)
	if err != nil {
		return err
	}
	defer conn.Close(ctx)

	var out strings.Builder
	plan := func(title, sql string, args []any, write bool) error {
		explain := "EXPLAIN (ANALYZE, BUFFERS, SETTINGS) " + sql
		// A write is really executed by EXPLAIN ANALYZE, so it is rolled back. A read runs
		// twice and only the second plan is kept, so that cache state does not differ.
		tx, err := conn.Begin(ctx)
		if err != nil {
			return err
		}
		defer tx.Rollback(ctx)
		var lines []string
		attempts := 2
		if write {
			attempts = 1
		}
		for range attempts {
			rows, err := tx.Query(ctx, explain, append([]any{pgx.QueryExecModeExec}, args...)...)
			if err != nil {
				return fmt.Errorf("%s: %w", title, err)
			}
			if lines, err = pgx.CollectRows(rows, pgx.RowTo[string]); err != nil {
				return fmt.Errorf("%s: %w", title, err)
			}
		}
		fmt.Fprintf(&out, "==================== %s ====================\n%s\n\n%s\n\n", title, sql, strings.Join(lines, "\n"))
		return nil
	}

	// Fixed parameters: a hot poll and one of its voters.
	const hot = 1000
	voter := userID(int((int64(hot)*7919 + 104729) % userCount))
	r := rand.New(rand.NewPCG(1, 1))
	fixed := map[string][]any{
		"Q1_results":         {pollID(hot)},
		"Q2_has_voted":       {pollID(hot), voter},
		"Q3_recount":         {pollID(hot)},
		"Q4_user_history":    {voter},
		"Q5_expired":         {datasetNow},
		"Q6_creator_polls":   {userID(1000)},
		"Q7_recent_activity": {datasetNow.Add(-5 * 60e9), datasetNow},
	}
	for _, q := range readQueries {
		if err := plan(q.name, q.sql, encodeArgs(fixed[q.name]), false); err != nil {
			return err
		}
	}

	// W1: arrays are sent as text literals, which the ::type[] casts of the statement parse.
	batch := newVotes(r, peakBatch)
	var polls, users, opts, times []string
	for _, e := range batch {
		polls, users = append(polls, e.PollID), append(users, e.UserID)
		opts = append(opts, fmt.Sprint(e.OptionID))
		times = append(times, `"`+e.CreatedAt.Format("2006-01-02 15:04:05.999999Z07:00")+`"`)
	}
	array := func(v []string) any { return "{" + strings.Join(v, ",") + "}" }
	err = plan("W1_save_vote_batch_1500", pgstore.QSaveVoteBatch,
		[]any{array(polls), array(users), array(opts), array(times)}, true)
	if err != nil {
		return err
	}

	path := filepath.Join(o.out, "plans", o.variant+".txt")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	fmt.Println("  wrote", path)
	return os.WriteFile(path, []byte(out.String()), 0o644)
}

// encodeArgs turns UUIDs into strings, which the simple exec mode can send without a prepare.
func encodeArgs(args []any) []any {
	out := make([]any, len(args))
	for i, a := range args {
		if s, ok := a.(fmt.Stringer); ok {
			if _, isTime := a.(interface{ Unix() int64 }); !isTime {
				out[i] = s.String()
				continue
			}
		}
		out[i] = a
	}
	return out
}
