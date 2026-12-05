-- Stage s2: votes PARTITION BY HASH (poll_id), as planned in SIS #1. Same indexes as s1.
-- Hash on poll_id because:
--   * a unique constraint on a partitioned table must contain the partition key, so only
--     poll_id or user_id keep PRIMARY KEY (poll_id, user_id), i.e. 1 vote per user;
--   * the hot paths (vote, has-voted, recount) all filter by poll_id and are pruned to 1 partition.
-- Cost: Q4 (by user_id) and Q7 (by time) cannot be pruned and must visit all 16 partitions.
\set ON_ERROR_STOP on
SET maintenance_work_mem = '256MB';

ALTER TABLE votes RENAME TO votes_old;

CREATE TABLE votes (
    poll_id    uuid        NOT NULL,
    user_id    uuid        NOT NULL,
    option_id  int         NOT NULL,
    created_at timestamptz NOT NULL
) PARTITION BY HASH (poll_id);

SELECT format(
    'CREATE TABLE votes_p%s PARTITION OF votes FOR VALUES WITH (MODULUS 16, REMAINDER %s) '
    'WITH (autovacuum_vacuum_insert_scale_factor = 0.02)', lpad(r::text, 2, '0'), r)
FROM generate_series(0, 15) AS r \gexec

-- Time order is kept inside each partition, which the BRIN index depends on.
INSERT INTO votes SELECT * FROM votes_old ORDER BY created_at;
DROP TABLE votes_old;

ALTER TABLE votes ADD CONSTRAINT votes_pkey PRIMARY KEY (poll_id, user_id) INCLUDE (option_id);
ALTER TABLE votes ADD FOREIGN KEY (poll_id) REFERENCES polls (poll_id);
CREATE INDEX votes_user_history_idx ON votes (user_id, created_at DESC) INCLUDE (poll_id, option_id);
CREATE INDEX votes_created_brin ON votes USING brin (created_at) WITH (pages_per_range = 32, autosummarize = on);

VACUUM (ANALYZE) votes;
