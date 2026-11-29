CREATE TABLE evidence_versions (
    venue text NOT NULL, evidence_id text NOT NULL CHECK(evidence_id ~ '^[0-9a-f]{64}$'),
    source text NOT NULL, source_url text NOT NULL, content_hash text NOT NULL,
    first_seen_at bigint NOT NULL CHECK(first_seen_at > 0),
    PRIMARY KEY(venue,evidence_id)
);
