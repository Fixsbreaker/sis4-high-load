-- Stage s0, the "before" state: only what correctness needs.
-- PostgreSQL creates indexes for primary keys, and does NOT create them for foreign keys.
\set ON_ERROR_STOP on
ALTER TABLE polls        ADD PRIMARY KEY (poll_id);
ALTER TABLE poll_options ADD PRIMARY KEY (id);
ALTER TABLE poll_options ADD FOREIGN KEY (poll_id) REFERENCES polls (poll_id);
ALTER TABLE votes        ADD CONSTRAINT votes_pkey PRIMARY KEY (poll_id, user_id);  -- 1 vote per user
ALTER TABLE votes        ADD FOREIGN KEY (poll_id) REFERENCES polls (poll_id);
-- The UPDATEs of the seed leave dead tuples behind. Rewrite so that no stage starts bloated.
VACUUM (FULL, ANALYZE) polls;
VACUUM (FULL, ANALYZE) poll_options;
VACUUM (ANALYZE) votes;
