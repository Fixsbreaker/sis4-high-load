-- Stage s1: indexes designed query by query (Q numbers as in internal/pgstore/queries.go).
\set ON_ERROR_STOP on

-- Q1 results, W1 counter update: the natural key replaces the surrogate key.
ALTER TABLE poll_options DROP COLUMN id;
ALTER TABLE poll_options ADD PRIMARY KEY (poll_id, option_id);
-- vote_count and total_votes are updated constantly and are deliberately NOT indexed.
-- With free space in each page the new row version stays on the same page (HOT update),
-- so no index has to be touched.
ALTER TABLE poll_options SET (fillfactor = 80, autovacuum_vacuum_scale_factor = 0.05);
ALTER TABLE polls        SET (fillfactor = 80, autovacuum_vacuum_scale_factor = 0.05);

-- Q2 "has this user voted" and Q3 "recount a poll": option_id rides in the PK leaf pages,
-- so both become index-only scans. This reuses the PK instead of adding a second index.
ALTER TABLE votes DROP CONSTRAINT votes_pkey;
ALTER TABLE votes ADD CONSTRAINT votes_pkey PRIMARY KEY (poll_id, user_id) INCLUDE (option_id);

-- Q4 a user's latest votes: equality column first, then the sort column.
CREATE INDEX votes_user_history_idx ON votes (user_id, created_at DESC) INCLUDE (poll_id, option_id);

-- Q5 the closer job only ever looks at active polls: a partial index skips the 80% that are completed.
CREATE INDEX polls_active_expiry_idx ON polls (expires_at) WHERE status = 0;

-- Q6 a creator's latest polls.
CREATE INDEX polls_creator_idx ON polls (creator_id, created_at DESC);

-- Q7 recent activity. votes is append-only and physically ordered by time, so a BRIN index
-- (one min/max pair per block range) does the job at a tiny fraction of a B-tree.
CREATE INDEX votes_created_brin ON votes USING brin (created_at) WITH (pages_per_range = 32, autosummarize = on);

-- Index-only scans need an up-to-date visibility map, so vacuum insert-heavy tables more often.
ALTER TABLE votes SET (autovacuum_vacuum_insert_scale_factor = 0.02);

VACUUM (FULL, ANALYZE) polls;
VACUUM (FULL, ANALYZE) poll_options;
VACUUM (ANALYZE) votes;
