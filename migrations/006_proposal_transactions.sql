-- Reservations and observed balance changes advance the same per-epoch version.
ALTER TABLE account_epochs ADD COLUMN portfolio_version bigint NOT NULL DEFAULT 0 CHECK (portfolio_version >= 0);
UPDATE account_epochs e SET portfolio_version = COALESCE((
    SELECT s.portfolio_version FROM account_snapshots s
    WHERE (s.mode,s.account_id,s.epoch) = (e.mode,e.account_id,e.epoch)
    ORDER BY s.observed_at DESC LIMIT 1
), 0);

CREATE TABLE proposal_heads (
    proposal_id text PRIMARY KEY,
    mode text NOT NULL,
    account_id text NOT NULL,
    epoch bigint NOT NULL,
    owner_id text NOT NULL,
    current_version bigint NOT NULL CHECK (current_version > 0),
    state text NOT NULL CHECK (state IN ('PENDING_APPROVAL','APPROVED')),
    FOREIGN KEY (mode,account_id,epoch) REFERENCES account_epochs(mode,account_id,epoch)
);

CREATE TABLE proposal_versions (
    proposal_id text NOT NULL REFERENCES proposal_heads(proposal_id),
    version bigint NOT NULL CHECK (version > 0),
    payload bytea NOT NULL,
    payload_hash text NOT NULL CHECK (payload_hash = encode(sha256(payload),'hex')),
    PRIMARY KEY (proposal_id,version),
    UNIQUE (proposal_id,version,payload_hash)
);
ALTER TABLE proposal_heads ADD FOREIGN KEY (proposal_id,current_version)
    REFERENCES proposal_versions(proposal_id,version) DEFERRABLE INITIALLY DEFERRED;

CREATE FUNCTION immutable_proposal_version() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'proposal versions are immutable' USING ERRCODE = '55000';
END;
$$;
CREATE TRIGGER proposal_version_history BEFORE UPDATE OR DELETE ON proposal_versions
    FOR EACH ROW EXECUTE FUNCTION immutable_proposal_version();

CREATE TABLE approvals (
    approval_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    proposal_id text NOT NULL UNIQUE,
    version bigint NOT NULL,
    payload_hash text NOT NULL,
    actor text NOT NULL,
    approved_at bigint NOT NULL,
    policy_version text NOT NULL,
    reviewed_portfolio_version bigint NOT NULL CHECK (reviewed_portfolio_version > 0),
    account_as_of bigint NOT NULL,
    quote_as_of bigint NOT NULL,
    FOREIGN KEY (proposal_id,version,payload_hash) REFERENCES proposal_versions(proposal_id,version,payload_hash)
);

CREATE TABLE order_intents (
    intent_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    approval_id bigint NOT NULL UNIQUE REFERENCES approvals(approval_id),
    client_order_id text NOT NULL UNIQUE DEFAULT ('fa_' || replace(gen_random_uuid()::text,'-',''))
        CHECK (client_order_id ~ '^[A-Za-z0-9_-]{1,36}$'),
    state text NOT NULL CHECK (state IN ('READY','DISPATCHING','SUBMISSION_UNKNOWN','ACKNOWLEDGED','REJECTED','ABORTED'))
);

CREATE TABLE reservations (
    intent_id bigint PRIMARY KEY REFERENCES order_intents(intent_id),
    asset text NOT NULL CHECK (asset IN ('USDT','BTC','ETH')),
    amount numeric NOT NULL CHECK (amount > 0 AND amount < 'Infinity'::numeric),
    fee_buffer_usdt numeric NOT NULL CHECK (fee_buffer_usdt >= 0 AND fee_buffer_usdt < 'Infinity'::numeric),
    exposure_usdt numeric NOT NULL CHECK (exposure_usdt >= 0 AND exposure_usdt < 'Infinity'::numeric),
    reflected boolean NOT NULL DEFAULT false
);

CREATE TABLE outbox (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    intent_id bigint NOT NULL REFERENCES order_intents(intent_id),
    kind text NOT NULL CHECK (kind = 'INTENT_READY'),
    created_at bigint NOT NULL,
    UNIQUE (intent_id,kind)
);

CREATE TABLE audit_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    proposal_id text NOT NULL,
    version bigint NOT NULL,
    action text NOT NULL CHECK (action IN ('CREATED','AMOUNT_REVISED','APPROVED')),
    actor text NOT NULL,
    recorded_at bigint NOT NULL,
    intent_id bigint UNIQUE REFERENCES order_intents(intent_id),
    CHECK ((action = 'APPROVED') = (intent_id IS NOT NULL)),
    UNIQUE (proposal_id,version,action),
    FOREIGN KEY (proposal_id,version) REFERENCES proposal_versions(proposal_id,version)
);
