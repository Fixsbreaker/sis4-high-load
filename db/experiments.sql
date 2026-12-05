-- Measurements behind the design decisions, run on polls_s2 after the benchmarks have
-- finished. Every temporary object is dropped again (the ROLLBACKs).
\pset pager off
\timing off

\echo '=== 1. BRIN vs B-tree on votes.created_at (Q7) ==='
BEGIN;
CREATE INDEX exp_votes_created_btree ON votes (created_at);
SELECT kind, pg_size_pretty(sum(pg_relation_size(i.indexrelid))) AS size
FROM (SELECT indexrelid, CASE WHEN c.relname LIKE 'exp\_%' OR c.relname ~ '^votes_p\d\d_created_at_idx1' THEN 'b-tree' ELSE am.amname END AS kind
      FROM pg_index x JOIN pg_class c ON c.oid = x.indexrelid JOIN pg_am am ON am.oid = c.relam
      JOIN pg_class t ON t.oid = x.indrelid
      WHERE t.relname ~ '^votes_p\d\d$' AND x.indkey[0] = 4 AND x.indnkeyatts = 1) i
GROUP BY kind ORDER BY kind;
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, SUMMARY)
SELECT count(*) FROM votes WHERE created_at >= '2026-10-31 23:55+00' AND created_at < '2026-11-01 00:00+00';
ROLLBACK;

\echo '=== 2. Partial vs full index for the closer job (Q5) ==='
BEGIN;
CREATE INDEX exp_polls_status_expiry ON polls (status, expires_at);
SELECT relname, pg_size_pretty(pg_relation_size(oid)) AS size FROM pg_class
WHERE relname IN ('polls_active_expiry_idx', 'exp_polls_status_expiry') ORDER BY relname;
ROLLBACK;

\echo '=== 3. Why votes cannot be partitioned by time: 1 vote per user would be lost ==='
\set ON_ERROR_STOP off
BEGIN;
CREATE TABLE exp_votes_by_time (poll_id uuid, user_id uuid, option_id int, created_at timestamptz,
    PRIMARY KEY (poll_id, user_id)) PARTITION BY RANGE (created_at);
ROLLBACK;
\set ON_ERROR_STOP on

\echo '=== 4. Partition pruning: a hot-path query touches 1 partition of 16 ==='
EXPLAIN (COSTS OFF) SELECT option_id, count(*) FROM votes WHERE poll_id = md5('poll:1000')::uuid GROUP BY option_id;
