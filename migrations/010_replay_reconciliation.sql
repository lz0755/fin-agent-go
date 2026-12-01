-- Preserve the first possible submission time across process downtime and upgrades.
LOCK TABLE order_intents, replay_dispatch_events IN SHARE ROW EXCLUSIVE MODE;

CREATE TABLE replay_unknown_schedule (
    intent_id bigint PRIMARY KEY REFERENCES order_intents,
    epoch bigint NOT NULL REFERENCES account_epochs(epoch),
    unknown_since bigint NOT NULL CHECK (unknown_since>0),
    next_lookup_at bigint NOT NULL CHECK (next_lookup_at>unknown_since),
    attempts bigint NOT NULL DEFAULT 0 CHECK (attempts>=0),
    last_attempt_at bigint,
    last_result text NOT NULL DEFAULT 'WAITING' CHECK (last_result IN
        ('WAITING','STARTED','NOT_FOUND','UNAVAILABLE','CONFLICT','FOUND')),
    escalated_at bigint CHECK (escalated_at>unknown_since+60000),
    resolved_at bigint,
    CHECK ((attempts=0)=(last_attempt_at IS NULL)),
    CHECK (last_attempt_at>=unknown_since AND next_lookup_at>last_attempt_at),
    CHECK (resolved_at>=unknown_since AND (last_attempt_at IS NULL OR resolved_at>=last_attempt_at)),
    CHECK ((last_result='FOUND')=(resolved_at IS NOT NULL))
);
CREATE INDEX replay_unknown_due ON replay_unknown_schedule(epoch,next_lookup_at,intent_id) WHERE resolved_at IS NULL;
CREATE INDEX replay_unknown_alert ON replay_unknown_schedule(epoch,unknown_since) WHERE escalated_at IS NULL AND resolved_at IS NULL;

CREATE TABLE replay_startup_checks (
    check_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    epoch bigint NOT NULL REFERENCES account_epochs(epoch),
    checked_at bigint NOT NULL CHECK (checked_at>0),
    portfolio_version bigint NOT NULL,
    snapshot_at bigint NOT NULL,
    result text NOT NULL,
    inventory jsonb
);
CREATE INDEX replay_startup_latest ON replay_startup_checks(epoch,check_id DESC);

-- The audit transition and its schedule always commit or roll back together.
CREATE FUNCTION track_replay_lookup() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE since_ms bigint;
DECLARE account_epoch bigint;
BEGIN
    IF NEW.to_state='SUBMISSION_UNKNOWN' THEN
        SELECT h.epoch, CASE WHEN NEW.reason='ABANDONED_DISPATCH'
            THEN LEAST(NEW.recorded_at,COALESCE(d.recorded_at,a.approved_at))
            ELSE NEW.recorded_at END INTO STRICT account_epoch,since_ms
        FROM order_intents i JOIN approvals a USING(approval_id) JOIN proposal_heads h USING(proposal_id)
        LEFT JOIN replay_dispatch_events d ON d.intent_id=i.intent_id AND d.to_state='DISPATCHING'
        WHERE i.intent_id=NEW.intent_id AND h.mode='replay';
        INSERT INTO replay_unknown_schedule(intent_id,epoch,unknown_since,next_lookup_at)
        VALUES(NEW.intent_id,account_epoch,since_ms,since_ms+1000);
    ELSIF NEW.from_state='SUBMISSION_UNKNOWN' AND NEW.to_state='ACKNOWLEDGED' THEN
        UPDATE replay_unknown_schedule SET resolved_at=NEW.recorded_at,last_result='FOUND'
        WHERE intent_id=NEW.intent_id RETURNING epoch INTO account_epoch;
        IF NOT FOUND THEN RAISE EXCEPTION 'unknown submission has no lookup schedule'; END IF;
        INSERT INTO replay_startup_checks(epoch,checked_at,portfolio_version,snapshot_at,result)
        SELECT account_epoch,NEW.recorded_at,NEW.portfolio_version+1,max(observed_at),'ACCOUNT_RECHECK_REQUIRED'
        FROM account_snapshots WHERE epoch=account_epoch;
    END IF;
    RETURN NULL;
END; $$;
CREATE TRIGGER replay_lookup_transition AFTER INSERT ON replay_dispatch_events
FOR EACH ROW EXECUTE FUNCTION track_replay_lookup();

WITH pending AS (
    SELECT i.intent_id,h.epoch,CASE WHEN u.reason='ABANDONED_DISPATCH'
        THEN LEAST(u.recorded_at,COALESCE(d.recorded_at,a.approved_at))
        ELSE COALESCE(u.recorded_at,d.recorded_at,a.approved_at) END AS since_ms
    FROM order_intents i JOIN approvals a USING(approval_id) JOIN proposal_heads h USING(proposal_id)
    LEFT JOIN replay_dispatch_events u ON u.intent_id=i.intent_id AND u.to_state='SUBMISSION_UNKNOWN'
    LEFT JOIN replay_dispatch_events d ON d.intent_id=i.intent_id AND d.to_state='DISPATCHING'
    WHERE i.state='SUBMISSION_UNKNOWN' AND h.mode='replay'
)
INSERT INTO replay_unknown_schedule(intent_id,epoch,unknown_since,next_lookup_at)
SELECT intent_id,epoch,since_ms,since_ms+1000 FROM pending;
