-- Tables of the SIS #1 data model, without any constraint: the seed loads them first.
CREATE TABLE polls (
    poll_id     uuid         NOT NULL,
    creator_id  uuid         NOT NULL,
    title       varchar(200) NOT NULL,
    status      smallint     NOT NULL,          -- 0 active, 1 completed
    created_at  timestamptz  NOT NULL,
    expires_at  timestamptz  NOT NULL,
    total_votes bigint       NOT NULL DEFAULT 0
);

CREATE TABLE poll_options (
    id         bigserial,                       -- global surrogate key, as drawn in SIS #1
    poll_id    uuid         NOT NULL,
    option_id  int          NOT NULL,           -- 1..10 inside one poll (what the API returns)
    text       varchar(100) NOT NULL,
    position   smallint     NOT NULL,
    vote_count bigint       NOT NULL DEFAULT 0
);

CREATE TABLE votes (
    poll_id    uuid        NOT NULL,
    user_id    uuid        NOT NULL,
    option_id  int         NOT NULL,
    created_at timestamptz NOT NULL
);
