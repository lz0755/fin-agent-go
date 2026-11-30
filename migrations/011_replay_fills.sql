-- A server-generated epoch is globally unique and already binds the venue and account.
ALTER TABLE intent_order_mappings ADD UNIQUE(intent_id,epoch,symbol,external_order_id);

CREATE TABLE replay_fills (
    booking_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    epoch bigint NOT NULL,
    symbol text NOT NULL,
    trade_id bigint NOT NULL CHECK (trade_id>0),
    intent_id bigint NOT NULL,
    external_order_id bigint NOT NULL,
    side text NOT NULL CHECK (side IN ('BUY','SELL')),
    price numeric NOT NULL CHECK (price>0 AND price<'Infinity'::numeric),
    quantity numeric NOT NULL CHECK (quantity>0 AND quantity<'Infinity'::numeric),
    commission numeric NOT NULL CHECK (commission>=0 AND commission<'Infinity'::numeric),
    commission_asset text NOT NULL CHECK (commission_asset ~ '^[A-Z0-9]{1,32}$'),
    trade_time bigint CHECK (trade_time>0),
    booked_at bigint NOT NULL CHECK (booked_at>0 AND trade_time<=booked_at),
    UNIQUE(epoch,symbol,trade_id),
    FOREIGN KEY (intent_id,epoch,symbol,external_order_id)
        REFERENCES intent_order_mappings(intent_id,epoch,symbol,external_order_id)
);
CREATE INDEX replay_fills_intent ON replay_fills(intent_id);

-- A trade contributes two signed spot legs and one fee leg, exactly once.
-- Preserve the original fee asset even when it is outside the managed portfolio.
CREATE VIEW replay_fill_postings AS
SELECT f.epoch,f.booking_id,f.intent_id,legs.asset,sum(legs.delta) AS delta
FROM replay_fills f CROSS JOIN LATERAL (VALUES
    (left(f.symbol,-4),CASE WHEN f.side='BUY' THEN f.quantity ELSE -f.quantity END),
    ('USDT',CASE WHEN f.side='BUY' THEN -f.price*f.quantity ELSE f.price*f.quantity END),
    (f.commission_asset,-f.commission)
) AS legs(asset,delta)
GROUP BY f.epoch,f.booking_id,f.intent_id,legs.asset;

-- Each economic reduction keeps its own proof, including the final release.
ALTER TABLE replay_startup_checks ADD UNIQUE(check_id,epoch);
CREATE TABLE replay_fill_settlements (
    intent_id bigint NOT NULL,
    epoch bigint NOT NULL,
    symbol text NOT NULL,
    external_order_id bigint NOT NULL,
    original_quantity numeric NOT NULL CHECK (original_quantity>0),
    original_fee_usdt numeric NOT NULL CHECK (original_fee_usdt>=0),
    settled_quantity numeric NOT NULL CHECK (settled_quantity>0 AND settled_quantity<=original_quantity),
    asset text NOT NULL CHECK (asset IN ('USDT','BTC','ETH')),
    previous_amount numeric NOT NULL,
    remaining_amount numeric NOT NULL CHECK (remaining_amount>=0 AND remaining_amount<previous_amount),
    remaining_fee_usdt numeric NOT NULL CHECK (remaining_fee_usdt>=0),
    check_id bigint NOT NULL,
    PRIMARY KEY(intent_id,settled_quantity),
    CHECK ((remaining_amount=0)=(settled_quantity=original_quantity)),
    FOREIGN KEY(intent_id,epoch,symbol,external_order_id)
        REFERENCES intent_order_mappings(intent_id,epoch,symbol,external_order_id),
    FOREIGN KEY(check_id,epoch) REFERENCES replay_startup_checks(check_id,epoch)
);
CREATE TABLE replay_order_events (
    epoch bigint NOT NULL REFERENCES account_epochs,
    event_id bigint NOT NULL CHECK (event_id>0),
    first_cursor bigint NOT NULL CHECK (first_cursor>0),
    received_at bigint NOT NULL CHECK (received_at>0),
    payload jsonb NOT NULL,
    PRIMARY KEY(epoch,event_id)
);
CREATE TABLE replay_event_cursors (
    epoch bigint PRIMARY KEY REFERENCES account_epochs,
    last_cursor bigint NOT NULL CHECK (last_cursor>0)
);
CREATE FUNCTION immutable_replay_fact() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'replay facts are immutable' USING ERRCODE = '55000';
END; $$;
CREATE TRIGGER replay_fill_history BEFORE UPDATE OR DELETE ON replay_fills
    FOR EACH ROW EXECUTE FUNCTION immutable_replay_fact();
CREATE TRIGGER replay_settlement_history BEFORE UPDATE OR DELETE ON replay_fill_settlements
    FOR EACH ROW EXECUTE FUNCTION immutable_replay_fact();
CREATE TRIGGER replay_event_history BEFORE UPDATE OR DELETE ON replay_order_events
    FOR EACH ROW EXECUTE FUNCTION immutable_replay_fact();
