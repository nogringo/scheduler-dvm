-- Publication time minus schedule_at, in ms. Set when the first relay accepts.
ALTER TABLE jobs ADD COLUMN lateness_ms INTEGER;

CREATE TABLE bans (
    kind   TEXT NOT NULL CHECK (kind IN ('pubkey', 'event', 'ip')),
    value  TEXT NOT NULL,
    reason TEXT,
    at     INTEGER NOT NULL,
    PRIMARY KEY (kind, value)
);

CREATE TABLE audit (
    id      INTEGER PRIMARY KEY,
    at      INTEGER NOT NULL,
    admin   TEXT NOT NULL,
    action  TEXT NOT NULL,
    target  TEXT,
    details TEXT
);

CREATE INDEX audit_at ON audit (at);

-- Only a hash of each session token is stored.
CREATE TABLE admin_sessions (
    token_hash TEXT PRIMARY KEY NOT NULL,
    admin      TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL
);
