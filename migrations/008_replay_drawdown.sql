-- The same exact boundary is used for new observations and replay ledgers upgraded from 007.
LOCK TABLE account_epochs IN EXCLUSIVE MODE;

CREATE FUNCTION replay_drawdown_reached(baseline numeric, nav numeric) RETURNS boolean
LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT baseline > 0 AND nav * 100 <= baseline * 95
$$;

-- The triggering snapshot is inserted later in the same account transaction.
CREATE TABLE replay_drawdown_halts (
    mode text NOT NULL CHECK (mode='replay'),
    account_id text NOT NULL,
    epoch bigint PRIMARY KEY,
    utc_day date NOT NULL,
    triggered_at bigint NOT NULL,
    FOREIGN KEY(mode,account_id,epoch,utc_day) REFERENCES daily_baselines(mode,account_id,epoch,utc_day),
    FOREIGN KEY(mode,account_id,epoch,triggered_at) REFERENCES account_snapshots(mode,account_id,epoch,observed_at)
        DEFERRABLE INITIALLY DEFERRED
);

CREATE TABLE replay_drawdown_aborts (
    intent_id bigint PRIMARY KEY REFERENCES order_intents(intent_id),
    epoch bigint NOT NULL REFERENCES replay_drawdown_halts(epoch),
    released_usdt numeric NOT NULL CHECK(released_usdt > 0),
    fee_buffer_usdt numeric NOT NULL CHECK(fee_buffer_usdt >= 0),
    exposure_usdt numeric NOT NULL CHECK(exposure_usdt >= 0)
);

-- Keep the approval and outbox history. The READY compare-and-set is the authority to release.
CREATE FUNCTION abort_replay_ready_buys(halted_epoch bigint) RETURNS void
LANGUAGE sql AS $$
    WITH aborted AS (
        UPDATE order_intents i SET state='ABORTED'
        FROM approvals a JOIN proposal_heads h USING(proposal_id)
        JOIN proposal_versions v ON (v.proposal_id,v.version,v.payload_hash)=(a.proposal_id,a.version,a.payload_hash)
        JOIN replay_drawdown_halts halt ON (halt.mode,halt.account_id,halt.epoch)=(h.mode,h.account_id,h.epoch)
        WHERE i.approval_id=a.approval_id AND h.epoch=halted_epoch AND i.state='READY'
        AND convert_from(v.payload,'UTF8')::jsonb->>'side'='BUY'
        AND EXISTS (SELECT 1 FROM reservations r WHERE r.intent_id=i.intent_id AND r.asset='USDT' AND NOT r.reflected)
        AND NOT EXISTS (SELECT 1 FROM intent_order_mappings m WHERE m.intent_id=i.intent_id)
        RETURNING i.intent_id
    ), released AS (
        DELETE FROM reservations r USING aborted a WHERE r.intent_id=a.intent_id
        RETURNING r.intent_id,r.amount,r.fee_buffer_usdt,r.exposure_usdt
    )
    INSERT INTO replay_drawdown_aborts(intent_id,epoch,released_usdt,fee_buffer_usdt,exposure_usdt)
    SELECT intent_id,halted_epoch,amount,fee_buffer_usdt,exposure_usdt FROM released
$$;

-- A rebound before an upgrade does not erase a previously recorded breach.
INSERT INTO replay_drawdown_halts(mode,account_id,epoch,utc_day,triggered_at)
SELECT DISTINCT ON (s.epoch) s.mode,s.account_id,s.epoch,b.utc_day,s.observed_at
FROM account_snapshots s JOIN daily_baselines b USING(mode,account_id,epoch)
WHERE s.mode='replay' AND b.utc_day=(to_timestamp(s.observed_at/1000.0) AT TIME ZONE 'UTC')::date
AND s.observed_at>=b.start_at AND replay_drawdown_reached(b.nav,s.managed_nav)
ORDER BY s.epoch,s.observed_at;

UPDATE account_epochs e SET portfolio_version=portfolio_version+1
FROM replay_drawdown_halts h WHERE e.epoch=h.epoch AND e.active;
SELECT abort_replay_ready_buys(h.epoch) FROM replay_drawdown_halts h JOIN account_epochs e USING(epoch) WHERE e.active;

-- Read the observation, its daily baseline and the original trip from one MVCC snapshot.
CREATE VIEW account_risk_observations AS
SELECT s.*, COALESCE(b.start_at,0) AS baseline_at, COALESCE(trim_scale(b.nav)::text,'') AS baseline_nav,
    COALESCE(h.triggered_at,0) AS halt_at, COALESCE(hb.start_at,0) AS halt_baseline_at,
    COALESCE(trim_scale(hb.nav)::text,'') AS halt_baseline_nav, COALESCE(trim_scale(hs.managed_nav)::text,'') AS halt_nav
FROM account_snapshots s
LEFT JOIN daily_baselines b ON (b.mode,b.account_id,b.epoch)=(s.mode,s.account_id,s.epoch)
    AND b.utc_day=(to_timestamp(s.observed_at/1000.0) AT TIME ZONE 'UTC')::date AND b.start_at<=s.observed_at AND b.nav>0
LEFT JOIN replay_drawdown_halts h ON (h.mode,h.account_id,h.epoch)=(s.mode,s.account_id,s.epoch) AND h.triggered_at<=s.observed_at
LEFT JOIN daily_baselines hb ON (hb.mode,hb.account_id,hb.epoch,hb.utc_day)=(h.mode,h.account_id,h.epoch,h.utc_day)
LEFT JOIN account_snapshots hs ON (hs.mode,hs.account_id,hs.epoch,hs.observed_at)=(h.mode,h.account_id,h.epoch,h.triggered_at);
