-- Up to when each intake relay is known to have delivered everything.
CREATE TABLE intake_cursors (
    relay     TEXT PRIMARY KEY NOT NULL,
    last_seen INTEGER NOT NULL
);
