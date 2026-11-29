CREATE TABLE research_checkpoints (
    workflow_version text NOT NULL,
    checkpoint_id text NOT NULL,
    payload bytea NOT NULL,
    PRIMARY KEY (workflow_version, checkpoint_id)
);
