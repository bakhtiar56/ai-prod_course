-- Application schema (database `harness`). Idempotent: applied at API and worker start-up.
-- Temporal keeps the authoritative execution history in its own databases; these tables are
-- the queryable job record, API-level deduplication state, and observability data.

CREATE TABLE IF NOT EXISTS jobs (
    job_id               uuid        PRIMARY KEY,
    tenant_id            text        NOT NULL,
    status               text        NOT NULL CHECK (status IN
                           ('QUEUED','RUNNING','WAITING_EVENT','SUCCEEDED','FAILED','CANCELLED','TIMED_OUT')),
    priority             smallint    NOT NULL CHECK (priority BETWEEN 0 AND 9),
    created_at           timestamptz NOT NULL,
    deadline             timestamptz NOT NULL,
    updated_at           timestamptz NOT NULL DEFAULT now(),
    current_step         text,
    input                jsonb       NOT NULL,
    result               jsonb,
    error                text,
    cancel_requested_at  timestamptz,
    CHECK (deadline > created_at)
);
-- Part 1 columns (ADD COLUMN IF NOT EXISTS keeps existing dev databases working).
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS max_decision_steps int NOT NULL DEFAULT 5;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS max_tokens         int NOT NULL DEFAULT 20000;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS decision_steps     int NOT NULL DEFAULT 0;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS tokens_used        int NOT NULL DEFAULT 0;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS scope_violations   int NOT NULL DEFAULT 0;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS failure_reason     text;
CREATE INDEX IF NOT EXISTS jobs_tenant_status_idx ON jobs (tenant_id, status);

-- One row per (tenant, Idempotency-Key): a repeated POST /jobs maps to the same logical job.
CREATE TABLE IF NOT EXISTS idempotency_keys (
    tenant_id        text        NOT NULL,
    idempotency_key  text        NOT NULL,
    request_hash     text        NOT NULL,
    job_id           uuid        NOT NULL REFERENCES jobs (job_id) DEFERRABLE INITIALLY DEFERRED,
    created_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, idempotency_key)
);

-- External events. event_id is the sender-chosen dedup key.
CREATE TABLE IF NOT EXISTS job_events (
    event_id        uuid        PRIMARY KEY,
    job_id          uuid        NOT NULL REFERENCES jobs (job_id),
    type            text        NOT NULL,
    payload         jsonb       NOT NULL DEFAULT '{}'::jsonb,
    received_at     timestamptz NOT NULL DEFAULT now(),
    delivery_count  int         NOT NULL DEFAULT 1,
    outcome         text        NOT NULL DEFAULT 'received'
);
CREATE INDEX IF NOT EXISTS job_events_job_idx ON job_events (job_id, received_at);

-- Completed step results, written by the workflow AFTER Temporal has durably recorded the
-- activity completion. Mirror of history for status queries and observability.
-- (job_id, seq) is unique: a replayed/retried record_step does not add a second row.
CREATE TABLE IF NOT EXISTS step_results (
    job_id       uuid        NOT NULL REFERENCES jobs (job_id),
    seq          int         NOT NULL,     -- step sequence number within the job
    step         text        NOT NULL,
    attempt      int         NOT NULL,     -- activity attempt that produced the result
    result_json  jsonb       NOT NULL,
    finished_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (job_id, seq)
);

-- One row per physical activity attempt (LLM call, tool call, publish request).
-- outcome: started (worker died without reporting) | ok | transient | permanent | crashed | cancelled
CREATE TABLE IF NOT EXISTS calls (
    call_id     bigserial   PRIMARY KEY,
    job_id      uuid        NOT NULL,
    step        text        NOT NULL,
    seq         int         NOT NULL,
    attempt     int         NOT NULL,
    kind        text        NOT NULL CHECK (kind IN ('llm','tool','publish')),
    tokens_in   int         NOT NULL DEFAULT 0,
    tokens_out  int         NOT NULL DEFAULT 0,
    started_at  timestamptz NOT NULL DEFAULT clock_timestamp(),
    ended_at    timestamptz,
    outcome     text        NOT NULL DEFAULT 'started',
    error       text,
    worker      text
);
ALTER TABLE calls ADD COLUMN IF NOT EXISTS tokens_estimated boolean NOT NULL DEFAULT false;  -- no API usage field
ALTER TABLE calls ADD COLUMN IF NOT EXISTS model text;   -- LLM model id (sim-llm-v1 = simulator)
CREATE INDEX IF NOT EXISTS calls_job_idx ON calls (job_id, seq, attempt);

-- Crash injection fires at most once per (job, kind, step).
CREATE TABLE IF NOT EXISTS crash_markers (
    job_id      uuid        NOT NULL,
    kind        text        NOT NULL CHECK (kind IN ('after','during')),
    step        text        NOT NULL,
    crashed_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (job_id, kind, step)
);
