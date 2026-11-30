-- The active epoch row serializes user requests, drawdown, dispatch, and settlement.
LOCK TABLE replay_drawdown_halts, replay_dispatch_events IN SHARE ROW EXCLUSIVE MODE;
CREATE TABLE replay_cancel_requests (
    request_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    intent_id bigint NOT NULL,
    epoch bigint NOT NULL,
    symbol text NOT NULL,
    external_order_id bigint NOT NULL,
    origin text NOT NULL CHECK(origin IN ('MANUAL','DRAWDOWN')),
    actor text NOT NULL,
    request_key text NOT NULL,
    state text NOT NULL DEFAULT 'REQUESTED' CHECK(state IN ('REQUESTED','UNKNOWN','CONFIRMED','REJECTED')),
    reason text NOT NULL,
    requested_at bigint NOT NULL CHECK(requested_at>0),
    claimed_at bigint CHECK(claimed_at>=requested_at),
    updated_at bigint NOT NULL CHECK(updated_at>=requested_at AND updated_at>=claimed_at),
    reply jsonb,
    CHECK (reply IS NULL OR state='CONFIRMED'),
    UNIQUE(intent_id,origin,request_key),
    FOREIGN KEY(intent_id,epoch,symbol,external_order_id)
        REFERENCES intent_order_mappings(intent_id,epoch,symbol,external_order_id)
);
CREATE UNIQUE INDEX replay_one_live_cancel ON replay_cancel_requests(intent_id) WHERE state<>'REJECTED';
CREATE INDEX replay_due_cancels ON replay_cancel_requests(epoch,request_id) WHERE state='REQUESTED' AND claimed_at IS NULL;
CREATE TABLE replay_cancel_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    request_id bigint NOT NULL REFERENCES replay_cancel_requests,
    state text NOT NULL,
    reason text NOT NULL,
    recorded_at bigint NOT NULL,
    reply jsonb
);
CREATE FUNCTION audit_replay_cancel() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO replay_cancel_events(request_id,state,reason,recorded_at,reply)
        VALUES(NEW.request_id,NEW.state,NEW.reason,NEW.updated_at,NEW.reply);
    RETURN NULL;
END; $$;
CREATE TRIGGER replay_cancel_change AFTER INSERT OR UPDATE ON replay_cancel_requests
    FOR EACH ROW EXECUTE FUNCTION audit_replay_cancel();
CREATE TRIGGER replay_cancel_history BEFORE UPDATE OR DELETE ON replay_cancel_events
    FOR EACH ROW EXECUTE FUNCTION immutable_replay_fact();

-- Only an independent full order and trade inventory can establish the first terminal observation.
CREATE TABLE replay_order_terminals (
    intent_id bigint PRIMARY KEY,
    epoch bigint NOT NULL,
    symbol text NOT NULL,
    external_order_id bigint NOT NULL,
    status text NOT NULL CHECK(status IN ('FILLED','CANCELED','EXPIRED','EXPIRED_IN_MATCH')),
    executed_quantity numeric NOT NULL CHECK(executed_quantity>=0),
    seen_at bigint NOT NULL CHECK(seen_at>0),
    check_id bigint NOT NULL,
    UNIQUE(intent_id,epoch),
    FOREIGN KEY(intent_id,epoch,symbol,external_order_id)
        REFERENCES intent_order_mappings(intent_id,epoch,symbol,external_order_id),
    FOREIGN KEY(check_id,epoch) REFERENCES replay_startup_checks(check_id,epoch)
);
CREATE TRIGGER replay_terminal_history BEFORE UPDATE OR DELETE ON replay_order_terminals
    FOR EACH ROW EXECUTE FUNCTION immutable_replay_fact();
CREATE TABLE replay_terminal_releases (
    intent_id bigint PRIMARY KEY,
    epoch bigint NOT NULL,
    asset text NOT NULL CHECK(asset IN ('BTC','ETH','USDT')),
    amount numeric NOT NULL CHECK(amount>=0),
    fee_buffer_usdt numeric NOT NULL CHECK(fee_buffer_usdt>=0),
    exposure_usdt numeric NOT NULL CHECK(exposure_usdt>=0),
    check_id bigint NOT NULL,
    FOREIGN KEY(intent_id,epoch) REFERENCES replay_order_terminals(intent_id,epoch),
    FOREIGN KEY(check_id,epoch) REFERENCES replay_startup_checks(check_id,epoch)
);
CREATE TRIGGER replay_release_history BEFORE UPDATE OR DELETE ON replay_terminal_releases
    FOR EACH ROW EXECUTE FUNCTION immutable_replay_fact();

CREATE FUNCTION enqueue_halted_replay_buys(halted_epoch bigint, target_intent bigint) RETURNS void
LANGUAGE sql AS $$
    INSERT INTO replay_cancel_requests(intent_id,epoch,symbol,external_order_id,origin,actor,request_key,reason,requested_at,updated_at)
    SELECT m.intent_id,m.epoch,m.symbol,m.external_order_id,'DRAWDOWN','drawdown','halt','DRAWDOWN_HALT',
        greatest(h.triggered_at,d.recorded_at),greatest(h.triggered_at,d.recorded_at)
    FROM replay_drawdown_halts h JOIN account_epochs e USING(mode,account_id,epoch)
    JOIN intent_order_mappings m USING(mode,account_id,epoch)
    JOIN order_intents i USING(intent_id) JOIN reservations r USING(intent_id)
    JOIN replay_dispatch_events d ON d.intent_id=i.intent_id AND d.to_state='ACKNOWLEDGED'
    WHERE h.epoch=halted_epoch AND e.active AND i.state='ACKNOWLEDGED'
        AND (target_intent IS NULL OR i.intent_id=target_intent)
        AND d.facts->>'side'='BUY' AND d.facts->>'status' IN ('NEW','PENDING_NEW','PARTIALLY_FILLED')
        AND NOT EXISTS(SELECT 1 FROM replay_order_terminals t WHERE t.intent_id=i.intent_id)
    ON CONFLICT DO NOTHING
$$;
CREATE FUNCTION queue_cancels_on_replay_halt() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM enqueue_halted_replay_buys(NEW.epoch,NULL);
    RETURN NULL;
END; $$;
CREATE FUNCTION queue_cancel_on_replay_ack() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM enqueue_halted_replay_buys(m.epoch,NEW.intent_id) FROM intent_order_mappings m WHERE m.intent_id=NEW.intent_id;
    RETURN NULL;
END; $$;
CREATE TRIGGER replay_halt_cancels AFTER INSERT ON replay_drawdown_halts
    FOR EACH ROW EXECUTE FUNCTION queue_cancels_on_replay_halt();
CREATE TRIGGER replay_ack_cancel AFTER INSERT ON replay_dispatch_events
    FOR EACH ROW WHEN(NEW.to_state='ACKNOWLEDGED') EXECUTE FUNCTION queue_cancel_on_replay_ack();
SELECT enqueue_halted_replay_buys(h.epoch,NULL) FROM replay_drawdown_halts h JOIN account_epochs e USING(epoch) WHERE e.active;
