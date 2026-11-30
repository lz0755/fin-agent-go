-- Old snapshots keep the version times known at upgrade. New publications pin
-- the then-known first observation for each version in the same transaction.
ALTER TABLE artifacts ADD COLUMN news_times_pinned boolean NOT NULL DEFAULT false;
ALTER TABLE artifacts ALTER COLUMN news_times_pinned SET DEFAULT true;
ALTER TABLE evidence_versions ADD COLUMN upgrade_first_seen_at bigint;
UPDATE evidence_versions SET upgrade_first_seen_at=first_seen_at;

CREATE TABLE news_observation_times (
    snapshot_id text NOT NULL REFERENCES artifacts(id),
    evidence_id text NOT NULL CHECK (evidence_id ~ '^[0-9a-f]{64}$'),
    first_seen_at bigint NOT NULL CHECK (first_seen_at > 0),
    PRIMARY KEY(snapshot_id,evidence_id)
);
