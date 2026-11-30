-- Every pre-013 event was recorded by the HTTP page reader.
ALTER TABLE replay_order_events ADD COLUMN received_via text NOT NULL DEFAULT 'HTTP'
    CHECK(received_via IN ('HTTP','WEBSOCKET'));

-- Last observed connection state is independent from the authoritative account check.
CREATE TABLE replay_stream_status (
    epoch bigint PRIMARY KEY REFERENCES account_epochs,
    state text NOT NULL CHECK(state IN ('CONNECTED','DISCONNECTED','QUARANTINED','STOPPED')),
    reason text NOT NULL,
    observed_at bigint NOT NULL CHECK(observed_at>0),
    connections bigint NOT NULL CHECK(connections>=0),
    failures bigint NOT NULL CHECK(failures>=0),
    retry_after_ms bigint NOT NULL CHECK(retry_after_ms BETWEEN 0 AND 15000),
    ready_cursor bigint CHECK(ready_cursor>=0)
);
-- The receiver's epoch names the diagnostic context. Suspect content is never inserted as an order event.
CREATE TABLE replay_stream_quarantine (
    receiver_epoch bigint NOT NULL REFERENCES account_epochs,
    reason text NOT NULL,
    payload bytea NOT NULL CHECK(octet_length(payload)<=262144),
    fingerprint bytea GENERATED ALWAYS AS (sha256(payload)) STORED,
    first_seen_at bigint NOT NULL CHECK(first_seen_at>0),
    PRIMARY KEY(receiver_epoch,reason,fingerprint)
);
CREATE TRIGGER replay_quarantine_history BEFORE UPDATE OR DELETE ON replay_stream_quarantine
    FOR EACH ROW EXECUTE FUNCTION immutable_replay_fact();
