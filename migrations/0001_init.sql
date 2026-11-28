CREATE TABLE jobs (
    request_id   TEXT PRIMARY KEY NOT NULL,
    requester    TEXT NOT NULL,
    job_id       TEXT NOT NULL,
    schedule_at  INTEGER NOT NULL,
    event_id     TEXT NOT NULL,
    event_kind   INTEGER NOT NULL,
    event_author TEXT NOT NULL,
    relays       TEXT NOT NULL,
    source       TEXT NOT NULL,
    state        TEXT NOT NULL CHECK (state IN ('scheduled', 'publishing', 'published', 'failed', 'cancelled')),
    state_at     INTEGER NOT NULL,
    published_at INTEGER,
    last_error   TEXT,
    received_at  INTEGER NOT NULL,
    -- State whose 7000 feedback is stored. Behind `state` after a crash, caught up at boot.
    notified     TEXT,
    UNIQUE (requester, job_id)
);

CREATE INDEX jobs_state_schedule ON jobs (state, schedule_at);
CREATE INDEX jobs_requester ON jobs (requester);

CREATE TABLE deliveries (
    request_id TEXT NOT NULL REFERENCES jobs (request_id) ON DELETE CASCADE,
    relay      TEXT NOT NULL,
    attempt    INTEGER NOT NULL,
    outcome    TEXT NOT NULL CHECK (outcome IN ('accepted', 'rejected', 'unreachable', 'timeout')),
    message    TEXT,
    latency_ms INTEGER,
    at         INTEGER NOT NULL
);

CREATE INDEX deliveries_request ON deliveries (request_id);

CREATE TABLE settings (
    key   TEXT PRIMARY KEY NOT NULL,
    value TEXT NOT NULL
);
