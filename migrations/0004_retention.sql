-- Jobs removed by the retention purge, by final state.
CREATE TABLE purged_jobs (
    state TEXT PRIMARY KEY NOT NULL,
    count INTEGER NOT NULL
);

-- The purge looks up 7000 feedback by job_id alone (it is the `r` tag).
CREATE INDEX jobs_job_id ON jobs (job_id);
