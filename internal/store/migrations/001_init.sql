-- Where emails come from (the dataset archive).
CREATE TABLE sources (
    id  bigserial PRIMARY KEY,
    uri text NOT NULL UNIQUE
);

-- One row per unique email. The hash primary key does the deduplication.
-- The body is not stored; path points at one copy inside the source.
CREATE TABLE emails (
    hash      bytea PRIMARY KEY,
    sender    text,
    sent_at   timestamptz,
    subject   text NOT NULL,
    source_id bigint NOT NULL REFERENCES sources (id),
    path      text NOT NULL
);

-- Unique emails per sender, incremented only when an email row is actually inserted.
CREATE TABLE sender_counts (
    sender text PRIMARY KEY,
    emails bigint NOT NULL
);
CREATE INDEX sender_counts_top ON sender_counts (emails DESC, sender);

-- One row per ingestion attempt.
CREATE TABLE runs (
    id              bigserial PRIMARY KEY,
    state           text NOT NULL CHECK (state IN ('running', 'finished', 'failed')),
    source_id       bigint NOT NULL REFERENCES sources (id),
    started_at      timestamptz NOT NULL DEFAULT now(),
    finished_at     timestamptz,
    heartbeat_at    timestamptz NOT NULL DEFAULT now(),
    total_files     bigint,
    files_processed bigint NOT NULL DEFAULT 0,
    skipped         bigint NOT NULL DEFAULT 0,
    error           text
);

-- At most one running ingestion across all replicas.
CREATE UNIQUE INDEX runs_one_running ON runs ((true)) WHERE state = 'running';
