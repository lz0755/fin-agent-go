CREATE TABLE market_quotes (
    venue text NOT NULL CHECK (venue IN ('fixture_spot','binance_spot_testnet')),
    symbol text NOT NULL CHECK (symbol IN ('BTCUSDT','ETHUSDT')),
    received_at bigint NOT NULL, source_time bigint NOT NULL, payload jsonb NOT NULL,
    PRIMARY KEY(venue,symbol,received_at)
);
