-- Deterministic data set: no random(), so every run and every machine gets the same rows.
-- cmd/dbbench/dataset.go uses the same formulas to pick query parameters.
--
--   polls   500,000   every 5th is active -> 100,000 active polls (SIS #1)
--   options 2,500,000 5 per poll
--   votes   9,945,000 skewed: 500 hot polls x 5,000 + 5,000 warm x 500 + 494,500 x 10
\set ON_ERROR_STOP on
SET work_mem = '512MB';
SET synchronous_commit = off;

INSERT INTO polls (poll_id, creator_id, title, status, created_at, expires_at)
SELECT md5('poll:' || i)::uuid,
       md5('user:' || (i % 50000))::uuid,
       'Poll number ' || i || ': which option do you prefer?',
       CASE WHEN i % 5 = 0 THEN 0 ELSE 1 END,
       c.created_at,
       CASE
           WHEN i % 1000 = 15 THEN a.now - make_interval(secs => 1 + i % 3600)   -- expired, not yet closed
           WHEN i % 5 = 0     THEN a.now + make_interval(secs => 3600 + i % 86400)
           ELSE LEAST(c.created_at + interval '1 day', a.now - interval '1 second')
       END
FROM (SELECT timestamptz '2026-11-01 00:00:00+00' AS now) a,
     generate_series(1, 500000) AS i,
     LATERAL (SELECT a.now - make_interval(secs => 1 + (i::bigint * 97) % 2592000) AS created_at) c;

INSERT INTO poll_options (poll_id, option_id, text, position)
SELECT md5('poll:' || i)::uuid, o, 'Option ' || o || ' of poll ' || i, o
FROM generate_series(1, 500000) AS i, generate_series(1, 5) AS o;

-- Rows are inserted in time order, as a live system would append them.
INSERT INTO votes (poll_id, user_id, option_id, created_at)
SELECT md5('poll:' || i)::uuid,
       md5('user:' || ((i::bigint * 7919 + j::bigint * 104729) % 2000000))::uuid,
       1 + (i + j) % 5,
       timestamptz '2026-11-01 00:00:00+00'
           - make_interval(secs => 1 + (i::bigint * 7907 + j::bigint * 6101) % 2592000)
           - make_interval(secs => ((i + j) % 1000) / 1000.0) AS created_at
FROM generate_series(1, 500000) AS i,
     LATERAL generate_series(1, CASE WHEN i % 1000 = 0 THEN 5000 WHEN i % 100 = 5 THEN 500 ELSE 10 END) AS j
ORDER BY created_at;

UPDATE poll_options o SET vote_count = c.n
FROM (SELECT poll_id, option_id, count(*) AS n FROM votes GROUP BY 1, 2) c
WHERE o.poll_id = c.poll_id AND o.option_id = c.option_id;

UPDATE polls p SET total_votes = c.n
FROM (SELECT poll_id, count(*) AS n FROM votes GROUP BY 1) c
WHERE p.poll_id = c.poll_id;
