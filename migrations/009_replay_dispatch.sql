-- One durable claim per intent, even when the venue permits reuse of a filled ClientOrderID.
CREATE TABLE replay_dispatch_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    intent_id bigint NOT NULL REFERENCES order_intents(intent_id),
    from_state text NOT NULL,
    to_state text NOT NULL,
    reason text NOT NULL,
    recorded_at bigint NOT NULL CHECK(recorded_at>0),
    portfolio_version bigint NOT NULL CHECK(portfolio_version>0),
    facts jsonb,
    released_asset text,
    released_amount numeric,
    UNIQUE(intent_id,to_state),
    CHECK ((from_state='READY' AND to_state IN ('DISPATCHING','ABORTED')) OR
           (from_state='DISPATCHING' AND to_state IN ('SUBMISSION_UNKNOWN','ACKNOWLEDGED','REJECTED','ABORTED')) OR
           (from_state='SUBMISSION_UNKNOWN' AND to_state='ACKNOWLEDGED')),
    CHECK ((released_asset IS NOT NULL)=(to_state IN ('ABORTED','REJECTED'))),
    CHECK ((released_amount IS NOT NULL)=(released_asset IS NOT NULL)),
    CHECK (released_amount>0)
);
CREATE INDEX replay_dispatching_intents ON order_intents(approval_id) WHERE state='DISPATCHING';
