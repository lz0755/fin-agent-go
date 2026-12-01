-- Measurements are nullable for older attempts, short runs and pre-start failures.
ALTER TABLE calculation_jobs
    ADD COLUMN preparing_at timestamptz,
    ADD COLUMN input_sha256 text CHECK (input_sha256 ~ '^[0-9a-f]{64}$'),
    ADD COLUMN input_rows integer CHECK (input_rows BETWEEN 1 AND 10000),
    ADD COLUMN input_bytes bigint CHECK (input_bytes BETWEEN 1 AND 16777216),
    ADD COLUMN stdout_bytes bigint CHECK (stdout_bytes BETWEEN 0 AND 262144),
    ADD COLUMN stderr_bytes bigint CHECK (stderr_bytes BETWEEN 0 AND 65536),
    ADD COLUMN output_limit_stream text CHECK (output_limit_stream IN ('stdout','stderr')),
    ADD COLUMN exit_code bigint,
    ADD COLUMN oom_killed boolean,
    ADD COLUMN memory_peak_bytes bigint CHECK (memory_peak_bytes > 0),
    ADD COLUMN memory_sample_max_bytes bigint CHECK (memory_sample_max_bytes > 0);
