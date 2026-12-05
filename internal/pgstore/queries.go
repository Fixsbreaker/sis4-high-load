// Package pgstore is the PostgreSQL layer of the polls service. The SQL in this file is the
// whole database workload: the service, the benchmark and EXPLAIN ANALYZE all use it, so the
// plans in the report are the plans of the queries that are really executed.
package pgstore

const (
	// QResults (Q1) loads a poll with its options. Runs when Redis does not have the poll.
	QResults = `SELECT p.creator_id, p.title, p.status, p.created_at, p.expires_at, p.total_votes,
       o.option_id, o.text, o.position, o.vote_count
FROM polls p
JOIN poll_options o ON o.poll_id = p.poll_id
WHERE p.poll_id = $1
ORDER BY o.position`

	// QHasVoted (Q2) is the durable "1 vote per user" check. It must read the primary.
	QHasVoted = `SELECT option_id FROM votes WHERE poll_id = $1 AND user_id = $2`

	// QRecount (Q3) rebuilds the counters of a poll from the votes, to reconcile Redis.
	QRecount = `SELECT option_id, count(*) FROM votes WHERE poll_id = $1 GROUP BY option_id`

	// QUserHistory (Q4) lists the latest votes of one user.
	QUserHistory = `SELECT poll_id, option_id, created_at FROM votes
WHERE user_id = $1 ORDER BY created_at DESC LIMIT 20`

	// QExpired (Q5) is used by the job that closes polls at expires_at (FR #4).
	QExpired = `SELECT poll_id FROM polls WHERE status = 0 AND expires_at <= $1
ORDER BY expires_at LIMIT 500`

	// QCreatorPolls (Q6) lists the latest polls of one creator.
	QCreatorPolls = `SELECT poll_id, title, status, total_votes, created_at FROM polls
WHERE creator_id = $1 ORDER BY created_at DESC LIMIT 20`

	// QRecentActivity (Q7) counts the votes of a recent time window, for monitoring.
	QRecentActivity = `SELECT count(*) FROM votes WHERE created_at >= $1 AND created_at < $2`

	// QSaveVoteBatch (W1) is the write of the Batch Aggregator Worker: one statement, so one
	// transaction and one WAL flush. ON CONFLICT makes a redelivered batch harmless, and the
	// counters grow only by the rows that were really inserted. The ORDER BY clauses make
	// concurrent writers take row locks in the same order.
	QSaveVoteBatch = `WITH incoming AS (
    SELECT * FROM unnest($1::uuid[], $2::uuid[], $3::int[], $4::timestamptz[])
        AS t(poll_id, user_id, option_id, created_at)
), inserted AS (
    INSERT INTO votes (poll_id, user_id, option_id, created_at)
    SELECT poll_id, user_id, option_id, created_at FROM incoming ORDER BY poll_id, user_id
    ON CONFLICT (poll_id, user_id) DO NOTHING
    RETURNING poll_id, option_id
), per_option AS (
    SELECT poll_id, option_id, count(*) AS n FROM inserted GROUP BY poll_id, option_id
), updated_options AS (
    UPDATE poll_options o SET vote_count = o.vote_count + d.n
    FROM per_option d WHERE o.poll_id = d.poll_id AND o.option_id = d.option_id
), updated_polls AS (
    UPDATE polls p SET total_votes = p.total_votes + d.n
    FROM (SELECT poll_id, sum(n) AS n FROM per_option GROUP BY poll_id) d
    WHERE p.poll_id = d.poll_id
)
SELECT count(*) FROM inserted`

	// The three statements of the naive write path: one transaction per vote.
	QInsertVote  = `INSERT INTO votes (poll_id, user_id, option_id, created_at) VALUES ($1, $2, $3, $4) ON CONFLICT (poll_id, user_id) DO NOTHING`
	QBumpOption  = `UPDATE poll_options SET vote_count = vote_count + 1 WHERE poll_id = $1 AND option_id = $2`
	QBumpPoll    = `UPDATE polls SET total_votes = total_votes + 1 WHERE poll_id = $1`
	QInsertPoll  = `INSERT INTO polls (poll_id, creator_id, title, status, created_at, expires_at) VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (poll_id) DO NOTHING`
	QInsertOpts  = `INSERT INTO poll_options (poll_id, option_id, text, position) SELECT $1, * FROM unnest($2::int[], $3::text[], $4::smallint[])`
	QClosePollDB = `UPDATE polls SET status = 1 WHERE poll_id = $1`
)
