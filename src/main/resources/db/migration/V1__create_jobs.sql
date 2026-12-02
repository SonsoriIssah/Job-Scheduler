-- Jobs table: PostgreSQL is both the queue and the source of truth.
CREATE TABLE jobs (
    id                UUID        PRIMARY KEY DEFAULT gen_random_uuid(),
    idempotency_key   TEXT        NOT NULL,
    request_hash      TEXT        NOT NULL,
    type              TEXT        NOT NULL,
    payload           JSONB       NOT NULL,
    state             TEXT        NOT NULL,
    attempt           INTEGER     NOT NULL DEFAULT 0,
    max_attempts      INTEGER     NOT NULL,
    run_at            TIMESTAMPTZ NOT NULL,
    lease_owner       TEXT,
    lease_expires_at  TIMESTAMPTZ,
    last_error        TEXT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),

    CONSTRAINT jobs_idempotency_key_uk UNIQUE (idempotency_key),
    CONSTRAINT jobs_state_ck CHECK (state IN ('QUEUED', 'RUNNING', 'SUCCEEDED', 'DEAD')),
    CONSTRAINT jobs_attempt_ck CHECK (attempt >= 0 AND max_attempts >= 1),
    -- A RUNNING job always has a lease; no other state does.
    CONSTRAINT jobs_lease_ck CHECK (
        (state = 'RUNNING') = (lease_owner IS NOT NULL AND lease_expires_at IS NOT NULL)
    )
);

-- Claim query: QUEUED jobs ordered by (run_at, id).
CREATE INDEX jobs_queued_run_at_idx ON jobs (run_at, id) WHERE state = 'QUEUED';

-- Reaper query: RUNNING jobs whose lease has expired.
CREATE INDEX jobs_running_lease_idx ON jobs (lease_expires_at) WHERE state = 'RUNNING';

-- One row per attempt, written in the same transaction as the state change.
CREATE TABLE job_attempts (
    job_id      UUID        NOT NULL REFERENCES jobs (id),
    attempt     INTEGER     NOT NULL,
    worker_id   TEXT        NOT NULL,
    started_at  TIMESTAMPTZ NOT NULL,
    ended_at    TIMESTAMPTZ,
    outcome     TEXT,
    error       TEXT,

    PRIMARY KEY (job_id, attempt),
    CONSTRAINT job_attempts_outcome_ck CHECK (outcome IN ('SUCCEEDED', 'FAILED', 'LEASE_EXPIRED'))
);

-- Demo side effect. The primary key makes a second effect for the same job impossible.
CREATE TABLE effects (
    job_id      UUID        PRIMARY KEY REFERENCES jobs (id),
    value       TEXT        NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
