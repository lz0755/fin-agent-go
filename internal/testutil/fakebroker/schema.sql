-- Install only in the dedicated test exchange database, outside application migrations.
CREATE TABLE fake_broker_books (
    venue text NOT NULL CHECK (venue = 'fixture_spot'),
    account_id text NOT NULL,
    account_epoch bigint NOT NULL CHECK (account_epoch > 0),
    script jsonb NOT NULL,
    ledger jsonb NOT NULL,
    PRIMARY KEY (venue, account_id, account_epoch)
);
