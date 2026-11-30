CREATE TABLE calculation_jobs (
    worker_id text NOT NULL CHECK (worker_id ~ '^[0-9a-f]{64}$'),
    run_id text NOT NULL CHECK (run_id ~ '^[0-9a-f]{32}$'),
    job_id text,
    dataset_id text CHECK (dataset_id ~ '^[0-9a-f]{64}$'),
    tool_id text,
    image_digest text,
    deadline timestamptz,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    started_at timestamptz,
    finished_at timestamptz,
    state text NOT NULL CHECK (state IN ('QUEUED','PREPARING','RUNNING','SUCCEEDED','FAILED','TIMED_OUT','CANCELLED')),
    error_code text NOT NULL DEFAULT '',
    cancel_requested boolean NOT NULL DEFAULT false,
    result jsonb,
    docker_planned boolean NOT NULL DEFAULT false,
    container_id text NOT NULL DEFAULT '',
    cleanup_status text NOT NULL DEFAULT 'PENDING' CHECK (cleanup_status IN ('PENDING','CLEAN','QUARANTINED')),
    cleanup_attempts integer NOT NULL DEFAULT 0,
    cleanup_failures integer NOT NULL DEFAULT 0,
    last_cleanup_error text NOT NULL DEFAULT '',
    cleanup_at timestamptz,
    kill_sent boolean NOT NULL DEFAULT false,
    exit_observed boolean NOT NULL DEFAULT false,
    container_absent boolean NOT NULL DEFAULT false,
    PRIMARY KEY (worker_id,run_id),
    CHECK ((state='SUCCEEDED') = (result IS NOT NULL)),
    CHECK ((state IN ('QUEUED','PREPARING','RUNNING')) = (finished_at IS NULL)),
    CHECK (state NOT IN ('QUEUED','PREPARING','RUNNING') OR
           (job_id IS NOT NULL AND dataset_id IS NOT NULL AND tool_id IS NOT NULL AND image_digest IS NOT NULL AND deadline IS NOT NULL))
);
CREATE UNIQUE INDEX calculation_jobs_active ON calculation_jobs(worker_id,job_id)
    WHERE state IN ('QUEUED','PREPARING','RUNNING');
CREATE INDEX calculation_jobs_latest ON calculation_jobs(worker_id,job_id,created_at DESC,run_id);
CREATE INDEX calculation_jobs_unclean ON calculation_jobs(worker_id,created_at) WHERE cleanup_status <> 'CLEAN';
