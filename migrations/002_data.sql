CREATE TABLE artifacts (
    id text PRIMARY KEY CHECK (id ~ '^[0-9a-f]{64}$'),
    kind text NOT NULL CHECK (kind IN ('dataset','news')),
    schema_version text NOT NULL,
    venue text NOT NULL CHECK (venue IN ('fixture_spot','binance_spot_testnet')),
    symbol text NOT NULL,
    timeframe text NOT NULL,
    as_of bigint NOT NULL CHECK (as_of > 0),
    row_count int NOT NULL CHECK (row_count >= 0),
    storage_ref text NOT NULL UNIQUE CHECK (storage_ref = id || '.json'),
    sha256 text NOT NULL CHECK (sha256 = id)
);
CREATE INDEX artifacts_lookup ON artifacts(venue,kind,symbol,as_of DESC,id);
CREATE TABLE account_epochs (
    mode text NOT NULL CHECK(mode IN ('replay','integration_testnet')),
    account_id text NOT NULL,
    epoch bigint GENERATED ALWAYS AS IDENTITY,
    PRIMARY KEY (mode,account_id),
    UNIQUE (mode,account_id,epoch)
);
CREATE TABLE account_snapshots (
    mode text NOT NULL, account_id text NOT NULL, epoch bigint NOT NULL,
    observed_at bigint NOT NULL, portfolio_version bigint NOT NULL CHECK (portfolio_version > 0),
    state_hash text NOT NULL, payload jsonb NOT NULL, managed_nav numeric NOT NULL,
    PRIMARY KEY (mode,account_id,epoch,observed_at),
    FOREIGN KEY (mode,account_id,epoch) REFERENCES account_epochs(mode,account_id,epoch)
);
CREATE TABLE daily_baselines (
    mode text NOT NULL, account_id text NOT NULL, epoch bigint NOT NULL,
    utc_day date NOT NULL, start_at bigint NOT NULL, nav numeric NOT NULL,
    PRIMARY KEY(mode,account_id,epoch,utc_day),
    FOREIGN KEY(mode,account_id,epoch,start_at) REFERENCES account_snapshots(mode,account_id,epoch,observed_at)
);
