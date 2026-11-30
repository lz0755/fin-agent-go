CREATE TABLE research_runs (
    run_id text PRIMARY KEY,
    account_id text NOT NULL,
    binding_hash text NOT NULL CHECK (binding_hash ~ '^[0-9a-f]{64}$'),
    spec jsonb NOT NULL,
    slot smallint NOT NULL CHECK (slot BETWEEN 1 AND 2),
    started_at timestamptz NOT NULL,
    deadline_at timestamptz NOT NULL,
    finished_at timestamptz,
    cancel_requested boolean NOT NULL DEFAULT false,
    status text NOT NULL CHECK (status IN ('RUNNING','COMPLETED','INSUFFICIENT_EVIDENCE','FAILED','BUDGET_EXHAUSTED','CANCELLED','TIMED_OUT','INTERRUPTED')),
    reason text NOT NULL DEFAULT '',
    result jsonb,
    CHECK ((status='RUNNING')=(finished_at IS NULL))
);
CREATE UNIQUE INDEX research_active_slot ON research_runs(slot) WHERE status='RUNNING';

CREATE TABLE research_calls (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id text NOT NULL REFERENCES research_runs(run_id),
    actor text NOT NULL,
    kind text NOT NULL CHECK (kind IN ('model','tool')),
    name text NOT NULL,
    started_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    budget_day date NOT NULL,
    finished_at timestamptz,
    status text NOT NULL DEFAULT 'RESERVED' CHECK (status IN ('RESERVED','OK','ERROR','UNKNOWN')),
    reason text NOT NULL DEFAULT '',
    estimate_input bigint NOT NULL CHECK (estimate_input>=0),
    output_cap bigint NOT NULL CHECK (output_cap>=0),
    actual_input bigint CHECK (actual_input>=0),
    actual_output bigint CHECK (actual_output>=0),
    reserved_nusd bigint NOT NULL CHECK (reserved_nusd>=0),
    accounted_nusd bigint NOT NULL CHECK (accounted_nusd>=0),
    usage_basis text NOT NULL CHECK (usage_basis IN ('RESERVED','PROVIDER','ESTIMATED','LOCAL_TOOL')),
    detail jsonb,
    CHECK ((actual_input IS NULL)=(actual_output IS NULL)),
    CHECK ((status='RESERVED')=(finished_at IS NULL))
);
CREATE INDEX research_calls_run ON research_calls(run_id,id);
CREATE INDEX research_calls_budget_day ON research_calls(budget_day);
