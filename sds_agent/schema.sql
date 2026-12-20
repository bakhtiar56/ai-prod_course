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

-- Part 2 columns
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS require_approval  boolean NOT NULL DEFAULT false;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS approval_id       text;     -- "<job_id>:approval:<n>"
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS approval_reason   text;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS approval_forced   boolean NOT NULL DEFAULT false;

-- External events (approve, reject, cancel, note). event_id is the sender-chosen dedup key.
-- A repeated event_id is not inserted again: delivery_count is incremented and the original
-- outcome is returned. delivered_at IS NULL = recorded but never handed to the workflow (the API
-- died in between): the next delivery of the same event_id delivers it.
DROP TABLE IF EXISTS job_events;   -- Part 1 placeholder, replaced by `events`
CREATE TABLE IF NOT EXISTS events (
    event_id        uuid        NOT NULL UNIQUE,
    job_id          uuid        NOT NULL REFERENCES jobs (job_id),
    type            text        NOT NULL CHECK (type IN ('approve','reject','cancel','note')),
    payload         jsonb       NOT NULL DEFAULT '{}'::jsonb,
    received_at     timestamptz NOT NULL DEFAULT clock_timestamp(),
    delivery_count  int         NOT NULL DEFAULT 1,
    delivered_at    timestamptz,
    -- received | delivered | accepted | superseded | rejected | late
    outcome         text        NOT NULL DEFAULT 'received',
    reason          text,
    state           text,                      -- job state when the outcome was decided
    applied_at      timestamptz,               -- when the transition it caused was written
    http_status     int
);
CREATE INDEX IF NOT EXISTS events_job_idx ON events (job_id, received_at);

-- Every state transition, written by the workflow (the source of truth) through set_status.
-- seq is the workflow's transition counter: a retried/replayed write is a no-op.
-- `at` is workflow.now() (Temporal server time of the workflow task); recorded_at is the DB clock.
CREATE TABLE IF NOT EXISTS transitions (
    job_id       uuid        NOT NULL REFERENCES jobs (job_id),
    seq          int         NOT NULL,
    from_status  text,
    to_status    text        NOT NULL,
    cause        text        NOT NULL,
    event_id     uuid,
    at           timestamptz NOT NULL,
    recorded_at  timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (job_id, seq)
);

-- Updates attempted on a job that is already terminal: rejected by the trigger below and logged
-- here. Must stay empty.
CREATE TABLE IF NOT EXISTS invalid_transitions (
    id            bigserial   PRIMARY KEY,
    job_id        uuid        NOT NULL,
    from_status   text        NOT NULL,
    to_status     text,
    attempted_at  timestamptz NOT NULL DEFAULT clock_timestamp(),
    detail        text
);

CREATE OR REPLACE FUNCTION jobs_reject_terminal_update() RETURNS trigger AS $$
BEGIN
    IF OLD.status IN ('SUCCEEDED','FAILED','CANCELLED','TIMED_OUT') THEN
        INSERT INTO invalid_transitions (job_id, from_status, to_status, detail)
        VALUES (OLD.job_id, OLD.status, NEW.status, 'update of a terminal job rejected by trigger');
        RAISE WARNING 'job % is % (terminal): update rejected', OLD.job_id, OLD.status;
        RETURN NULL;   -- skip the update; the log row above is kept
    END IF;
    RETURN NEW;
END $$ LANGUAGE plpgsql;
DROP TRIGGER IF EXISTS jobs_terminal_guard ON jobs;
CREATE TRIGGER jobs_terminal_guard BEFORE UPDATE ON jobs
    FOR EACH ROW EXECUTE FUNCTION jobs_reject_terminal_update();

-- Test hook for the Part 2 race experiment (SIM_HOLD_STEP): a held step completes when its row appears.
CREATE TABLE IF NOT EXISTS step_releases (
    job_id       uuid        NOT NULL,
    step         text        NOT NULL,
    released_at  timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (job_id, step)
);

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

-- =========================================================================== Part 3: scheduling

-- Part 3 columns. task_queue = the worker pool the job runs on; admission limits and slot caps
-- are per pool. job_class (short|long) selects the simulated step duration (load experiments).
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS task_queue text;
ALTER TABLE jobs ADD COLUMN IF NOT EXISTS job_class  text;
CREATE INDEX IF NOT EXISTS jobs_queue_active_idx ON jobs (task_queue, tenant_id)
    WHERE status IN ('QUEUED','RUNNING','WAITING_EVENT');

-- Execution slots. One row per slot request: the workflow inserts it (request_slot activity) before
-- every LLM/tool step; it is granted inline (queue empty, caps free) or later by the scheduler, which
-- then signals the workflow; release_slot frees it after the step. A granted slot holds a lease that
-- the step activity's heartbeat extends; an expired lease is reclaimed (state 'expired').
--   pending -> granted -> released | expired;   pending -> cancelled (job stopped while queued)
CREATE TABLE IF NOT EXISTS slot_requests (
    request_id        text        PRIMARY KEY,           -- "<job_id>:<seq>:<n>", deterministic
    task_queue        text        NOT NULL,
    job_id            uuid        NOT NULL,
    tenant_id         text        NOT NULL,
    step              text        NOT NULL,
    seq               int         NOT NULL,
    job_class         text,
    priority          smallint    NOT NULL DEFAULT 5,
    state             text        NOT NULL DEFAULT 'pending'
                        CHECK (state IN ('pending','granted','released','expired','cancelled')),
    requested_at      timestamptz NOT NULL DEFAULT clock_timestamp(),
    granted_at        timestamptz,
    grant_path        text,                              -- inline | scheduler
    policy            text,                              -- policy of the scheduler that granted it
    lease_expires_at  timestamptz,
    signaled_at       timestamptz,                       -- slot_granted signal delivered
    started_at        timestamptz,                       -- first step attempt claimed the slot
    released_at       timestamptz,                       -- also set for expired / cancelled
    end_reason        text
);
CREATE INDEX IF NOT EXISTS slot_requests_queue_state_idx ON slot_requests (task_queue, state, requested_at);
CREATE INDEX IF NOT EXISTS slot_requests_job_idx ON slot_requests (job_id, seq);

-- Admission control decisions of POST /jobs (accepted and rejected), per pool (task_queue).
CREATE TABLE IF NOT EXISTS admissions (
    id               bigserial   PRIMARY KEY,
    at               timestamptz NOT NULL DEFAULT clock_timestamp(),
    task_queue       text        NOT NULL,
    tenant_id        text        NOT NULL,
    decision         text        NOT NULL CHECK (decision IN ('accepted','rejected')),
    reason           text,                               -- max_accepted_jobs | tenant_max_accepted
    job_id           uuid,
    active_total     int         NOT NULL,               -- non-terminal jobs of the pool before this request
    active_tenant    int         NOT NULL,
    limit_total      int         NOT NULL,
    limit_tenant     int         NOT NULL,
    retry_after_s    int,
    job_class        text
);
CREATE INDEX IF NOT EXISTS admissions_queue_idx ON admissions (task_queue, at);
