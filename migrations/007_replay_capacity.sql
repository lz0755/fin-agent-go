-- A mapping identifies the order. A dated reconciliation additionally binds reflection
-- to one archived account observation. Reconciliation writers maintain it under the epoch lock.
CREATE TABLE intent_order_mappings (
    intent_id bigint PRIMARY KEY REFERENCES order_intents(intent_id),
    mode text NOT NULL,
    account_id text NOT NULL,
    epoch bigint NOT NULL,
    symbol text NOT NULL CHECK (symbol IN ('BTCUSDT','ETHUSDT')),
    external_order_id bigint NOT NULL CHECK (external_order_id > 0),
    reflected_at bigint,
    UNIQUE (mode,account_id,epoch,symbol,external_order_id),
    FOREIGN KEY (mode,account_id,epoch) REFERENCES account_epochs(mode,account_id,epoch),
    FOREIGN KEY (mode,account_id,epoch,reflected_at) REFERENCES account_snapshots(mode,account_id,epoch,observed_at)
);
CREATE INDEX proposal_heads_account ON proposal_heads(mode,account_id,epoch);

CREATE TABLE risk_decisions (
    decision_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    proposal_id text NOT NULL,
    version bigint NOT NULL,
    payload_hash text NOT NULL,
    policy_version text NOT NULL,
    portfolio_version bigint NOT NULL CHECK (portfolio_version > 0),
    account_as_of bigint NOT NULL,
    quote_as_of bigint NOT NULL,
    reviewed_at bigint NOT NULL,
    reason text NOT NULL,
    facts jsonb NOT NULL,
    intent_id bigint UNIQUE REFERENCES order_intents(intent_id),
    CHECK ((reason='ALLOW') = (intent_id IS NOT NULL)),
    FOREIGN KEY (proposal_id,version,payload_hash) REFERENCES proposal_versions(proposal_id,version,payload_hash)
);
CREATE INDEX risk_decisions_proposal ON risk_decisions(proposal_id,version,decision_id);
