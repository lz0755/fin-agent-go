-- An epoch may breach again after an explicit resume. Keep every original trip and release proof.
-- Historical backfills in older migrations may have queued deferred snapshot checks in this transaction.
SET CONSTRAINTS ALL IMMEDIATE;
LOCK TABLE account_epochs, replay_drawdown_halts, replay_drawdown_aborts, replay_dispatch_events IN SHARE ROW EXCLUSIVE MODE;
ALTER TABLE replay_drawdown_aborts ADD COLUMN halt_at bigint;
UPDATE replay_drawdown_aborts a SET halt_at=h.triggered_at FROM replay_drawdown_halts h WHERE a.epoch=h.epoch;
ALTER TABLE replay_drawdown_aborts ALTER COLUMN halt_at SET NOT NULL, DROP CONSTRAINT replay_drawdown_aborts_epoch_fkey;
ALTER TABLE replay_drawdown_halts DROP CONSTRAINT replay_drawdown_halts_pkey, ADD PRIMARY KEY(epoch,triggered_at),
    ADD COLUMN resumed_observation bigint CHECK (resumed_observation>triggered_at);
CREATE UNIQUE INDEX replay_one_active_drawdown ON replay_drawdown_halts(epoch) WHERE resumed_observation IS NULL;
ALTER TABLE replay_drawdown_aborts ADD FOREIGN KEY(epoch,halt_at) REFERENCES replay_drawdown_halts(epoch,triggered_at);

CREATE TABLE replay_risk_reviews (
    review_hash text PRIMARY KEY CHECK (review_hash ~ '^[0-9a-f]{64}$'),
    mode text NOT NULL CHECK(mode='replay'),
    account_id text NOT NULL,
    epoch bigint NOT NULL,
    halt_at bigint NOT NULL,
    actor text NOT NULL,
    observed_at bigint NOT NULL,
    checked_at bigint NOT NULL CHECK (checked_at>=observed_at),
    facts jsonb NOT NULL,
    inventory jsonb NOT NULL,
    UNIQUE(epoch,halt_at,actor,review_hash),
    FOREIGN KEY(mode,account_id,epoch,observed_at) REFERENCES account_snapshots(mode,account_id,epoch,observed_at),
    FOREIGN KEY(epoch,halt_at) REFERENCES replay_drawdown_halts(epoch,triggered_at)
);
CREATE TABLE replay_risk_resumes (
    mode text NOT NULL CHECK(mode='replay'),
    account_id text NOT NULL,
    actor text NOT NULL,
    request_key text NOT NULL,
    epoch bigint NOT NULL,
    halt_at bigint NOT NULL,
    review_hash text NOT NULL,
    observed_at bigint NOT NULL,
    checked_at bigint NOT NULL CHECK(checked_at>=observed_at),
    portfolio_version bigint NOT NULL CHECK(portfolio_version>0),
    PRIMARY KEY(mode,account_id,actor,request_key),
    UNIQUE(epoch,halt_at),
    UNIQUE(epoch,halt_at,observed_at),
    FOREIGN KEY(epoch,halt_at,actor,review_hash) REFERENCES replay_risk_reviews(epoch,halt_at,actor,review_hash),
    FOREIGN KEY(mode,account_id,epoch,observed_at) REFERENCES account_snapshots(mode,account_id,epoch,observed_at)
);
ALTER TABLE replay_drawdown_halts ADD FOREIGN KEY(epoch,triggered_at,resumed_observation)
    REFERENCES replay_risk_resumes(epoch,halt_at,observed_at) DEFERRABLE INITIALLY DEFERRED;
-- Only the first receipt may close an episode. Preserve its original trigger and UTC baseline forever.
CREATE FUNCTION preserve_replay_halt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP='UPDATE' THEN
        IF OLD.resumed_observation IS NULL AND NEW.resumed_observation IS NOT NULL AND
            (NEW.mode,NEW.account_id,NEW.epoch,NEW.utc_day,NEW.triggered_at)=
            (OLD.mode,OLD.account_id,OLD.epoch,OLD.utc_day,OLD.triggered_at) THEN
            RETURN NEW;
        END IF;
    END IF;
    RAISE EXCEPTION 'immutable drawdown history';
END; $$;
CREATE TRIGGER replay_halt_history BEFORE UPDATE OR DELETE ON replay_drawdown_halts FOR EACH ROW EXECUTE FUNCTION preserve_replay_halt();
CREATE TRIGGER replay_risk_review_history BEFORE UPDATE OR DELETE ON replay_risk_reviews FOR EACH ROW EXECUTE FUNCTION immutable_replay_fact();
CREATE TRIGGER replay_risk_resume_history BEFORE UPDATE OR DELETE ON replay_risk_resumes FOR EACH ROW EXECUTE FUNCTION immutable_replay_fact();

CREATE OR REPLACE FUNCTION abort_replay_ready_buys(halted_epoch bigint) RETURNS void
LANGUAGE sql AS $$
    WITH aborted AS (
        UPDATE order_intents i SET state='ABORTED'
        FROM approvals a JOIN proposal_heads h USING(proposal_id)
        JOIN proposal_versions v ON (v.proposal_id,v.version,v.payload_hash)=(a.proposal_id,a.version,a.payload_hash)
        JOIN replay_drawdown_halts halt ON (halt.mode,halt.account_id,halt.epoch)=(h.mode,h.account_id,h.epoch)
        WHERE i.approval_id=a.approval_id AND h.epoch=halted_epoch AND halt.resumed_observation IS NULL AND i.state='READY'
        AND convert_from(v.payload,'UTF8')::jsonb->>'side'='BUY'
        AND EXISTS (SELECT 1 FROM reservations r WHERE r.intent_id=i.intent_id AND r.asset='USDT' AND NOT r.reflected)
        AND NOT EXISTS (SELECT 1 FROM intent_order_mappings m WHERE m.intent_id=i.intent_id)
        RETURNING i.intent_id
    ), released AS (
        DELETE FROM reservations r USING aborted a WHERE r.intent_id=a.intent_id
        RETURNING r.intent_id,r.amount,r.fee_buffer_usdt,r.exposure_usdt
    )
    INSERT INTO replay_drawdown_aborts(intent_id,epoch,released_usdt,fee_buffer_usdt,exposure_usdt,halt_at)
    SELECT intent_id,halted_epoch,amount,fee_buffer_usdt,exposure_usdt,h.triggered_at FROM released CROSS JOIN replay_drawdown_halts h
    WHERE h.epoch=halted_epoch AND h.resumed_observation IS NULL
$$;

CREATE OR REPLACE FUNCTION enqueue_halted_replay_buys(halted_epoch bigint, target_intent bigint) RETURNS void
LANGUAGE sql AS $$
    INSERT INTO replay_cancel_requests(intent_id,epoch,symbol,external_order_id,origin,actor,request_key,reason,requested_at,updated_at)
    SELECT m.intent_id,m.epoch,m.symbol,m.external_order_id,'DRAWDOWN','drawdown','halt-' || h.triggered_at::text,'DRAWDOWN_HALT',
        greatest(h.triggered_at,d.recorded_at),greatest(h.triggered_at,d.recorded_at)
    FROM replay_drawdown_halts h JOIN account_epochs e USING(mode,account_id,epoch)
    JOIN intent_order_mappings m USING(mode,account_id,epoch)
    JOIN order_intents i USING(intent_id) JOIN reservations r USING(intent_id)
    JOIN replay_dispatch_events d ON d.intent_id=i.intent_id AND d.to_state='ACKNOWLEDGED'
    WHERE h.epoch=halted_epoch AND h.resumed_observation IS NULL AND e.active AND i.state='ACKNOWLEDGED'
        AND (target_intent IS NULL OR i.intent_id=target_intent)
        AND d.facts->>'side'='BUY' AND d.facts->>'status' IN ('NEW','PENDING_NEW','PARTIALLY_FILLED')
        AND NOT EXISTS(SELECT 1 FROM replay_order_terminals t WHERE t.intent_id=i.intent_id)
    ON CONFLICT DO NOTHING
$$;
CREATE OR REPLACE VIEW account_risk_observations AS
SELECT s.*, COALESCE(b.start_at,0) AS baseline_at, COALESCE(trim_scale(b.nav)::text,'') AS baseline_nav,
    COALESCE(h.triggered_at,0) AS halt_at, COALESCE(hb.start_at,0) AS halt_baseline_at,
    COALESCE(trim_scale(hb.nav)::text,'') AS halt_baseline_nav, COALESCE(trim_scale(hs.managed_nav)::text,'') AS halt_nav
FROM account_snapshots s
LEFT JOIN daily_baselines b ON (b.mode,b.account_id,b.epoch)=(s.mode,s.account_id,s.epoch)
    AND b.utc_day=(to_timestamp(s.observed_at/1000.0) AT TIME ZONE 'UTC')::date AND b.start_at<=s.observed_at AND b.nav>0
LEFT JOIN replay_drawdown_halts h ON (h.mode,h.account_id,h.epoch)=(s.mode,s.account_id,s.epoch) AND h.triggered_at<=s.observed_at
    AND (h.resumed_observation IS NULL OR s.observed_at<h.resumed_observation)
LEFT JOIN daily_baselines hb ON (hb.mode,hb.account_id,hb.epoch,hb.utc_day)=(h.mode,h.account_id,h.epoch,h.utc_day)
LEFT JOIN account_snapshots hs ON (hs.mode,hs.account_id,hs.epoch,hs.observed_at)=(h.mode,h.account_id,h.epoch,h.triggered_at);
