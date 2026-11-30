-- Existing manual proposals and research runs keep their original meaning.
ALTER TABLE proposal_heads ADD COLUMN research_run_id text UNIQUE REFERENCES research_runs(run_id);
ALTER TABLE proposal_heads ADD UNIQUE(proposal_id,research_run_id);

CREATE TABLE research_approval_handoffs (
    run_id text PRIMARY KEY REFERENCES research_runs(run_id),
    proposal_id text NOT NULL UNIQUE,
    initial_version bigint NOT NULL CHECK (initial_version=1),
    initial_hash text NOT NULL,
    report_hash text NOT NULL CHECK (report_hash ~ '^[a-f0-9]{64}$'),
    requested_usdt numeric NOT NULL CHECK (requested_usdt>0 AND requested_usdt<'Infinity'::numeric),
    workflow_version text NOT NULL,
    checkpoint_id text NOT NULL UNIQUE,
    interrupt_id text NOT NULL UNIQUE,
    checkpoint_hash text NOT NULL CHECK (checkpoint_hash ~ '^[a-f0-9]{64}$'),
    resumed_at timestamptz,
    resolved_version bigint,
    resolved_hash text,
    resolution text,
    UNIQUE(proposal_id,run_id),
    FOREIGN KEY(proposal_id,run_id) REFERENCES proposal_heads(proposal_id,research_run_id),
    FOREIGN KEY(proposal_id,initial_version,initial_hash) REFERENCES proposal_versions(proposal_id,version,payload_hash),
    FOREIGN KEY(proposal_id,resolved_version,resolved_hash) REFERENCES proposal_versions(proposal_id,version,payload_hash),
    FOREIGN KEY(workflow_version,checkpoint_id) REFERENCES research_checkpoints(workflow_version,checkpoint_id),
    CHECK (num_nonnulls(resumed_at,resolved_version,resolved_hash,resolution) IN (0,4))
);
ALTER TABLE proposal_heads ADD FOREIGN KEY(proposal_id,research_run_id)
    REFERENCES research_approval_handoffs(proposal_id,run_id) DEFERRABLE INITIALLY DEFERRED;
