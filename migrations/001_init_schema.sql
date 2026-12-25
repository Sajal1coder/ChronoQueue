-- ChronoQueue initial schema: ACID job state machine + immutable side-effect ledger.

CREATE TABLE IF NOT EXISTS jobs (
    id               UUID        PRIMARY KEY,
    idempotency_key  TEXT        UNIQUE,
    job_type         TEXT        NOT NULL,
    payload          JSONB       NOT NULL DEFAULT '{}'::jsonb,
    status           TEXT        NOT NULL DEFAULT 'pending'
                                 CHECK (status IN ('pending', 'running', 'completed', 'dead_letter')),
    attempt_number   INT         NOT NULL DEFAULT 0
                                 CHECK (attempt_number >= 0),
    max_attempts     INT         NOT NULL DEFAULT 5
                                 CHECK (max_attempts > 0),
    run_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    lease_expires_at TIMESTAMPTZ,
    worker_id        TEXT,
    last_error       TEXT,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    started_at       TIMESTAMPTZ,
    completed_at     TIMESTAMPTZ,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Immutable side-effect ledger guaranteeing exactly-once committed side effects per job.
CREATE TABLE IF NOT EXISTS job_executions (
    job_id          UUID        PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
    attempt_number  INT         NOT NULL CHECK (attempt_number > 0),
    worker_id       TEXT        NOT NULL,
    completed_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Partial index for O(log N) FOR UPDATE SKIP LOCKED claiming of due pending jobs.
CREATE INDEX IF NOT EXISTS idx_jobs_claimable
    ON jobs (run_at, id)
    WHERE status = 'pending';

-- Partial index for fast lease-reaper scans of running jobs with expired leases.
CREATE INDEX IF NOT EXISTS idx_jobs_expired_leases
    ON jobs (lease_expires_at)
    WHERE status = 'running';
