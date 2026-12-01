-- A canceled query may close a worker's pinned session. Only its own last stream
-- observation may be marked stopped through a separate diagnostic connection.
ALTER TABLE replay_stream_status ADD COLUMN worker_instance text;

-- A candidate exists before it can receive an account snapshot or an order.
ALTER TABLE account_epochs ADD COLUMN reset_paused boolean NOT NULL DEFAULT false;
ALTER TABLE account_epochs ADD COLUMN opening_receipt text;
ALTER TABLE proposal_heads DROP CONSTRAINT proposal_heads_state_check;
ALTER TABLE proposal_heads ADD CHECK (state IN ('PENDING_APPROVAL','APPROVED','INVALIDATED_BY_RESTORE','INVALIDATED_BY_RESET'));
ALTER TABLE audit_events DROP CONSTRAINT audit_events_action_check;
ALTER TABLE audit_events ADD CHECK (action IN ('CREATED','AMOUNT_REVISED','APPROVED','RESTORE_INVALIDATED','RESET_INVALIDATED'));

CREATE TABLE replay_epoch_resets (
    mode text NOT NULL CHECK (mode='replay'),
    account_id text NOT NULL,
    request_key text NOT NULL,
    actor text NOT NULL,
    old_epoch bigint NOT NULL UNIQUE,
    new_epoch bigint NOT NULL UNIQUE,
    paused_at bigint NOT NULL CHECK (paused_at>0),
    old_version bigint NOT NULL CHECK (old_version>0),
    old_ledger jsonb NOT NULL,
    review_hash text CHECK (review_hash ~ '^[0-9a-f]{64}$'),
    reviewed_at bigint,
    evidence jsonb,
    confirmed_at bigint,
    PRIMARY KEY(mode,account_id,request_key),
    FOREIGN KEY(mode,account_id,old_epoch) REFERENCES account_epochs(mode,account_id,epoch),
    FOREIGN KEY(mode,account_id,new_epoch) REFERENCES account_epochs(mode,account_id,epoch),
    CHECK (old_epoch<>new_epoch),
    CHECK ((review_hash IS NULL)=(reviewed_at IS NULL) AND (evidence IS NULL)=(reviewed_at IS NULL)),
    CHECK (reviewed_at>=paused_at),
    CHECK (confirmed_at IS NULL OR (reviewed_at IS NOT NULL AND confirmed_at>=reviewed_at))
);

CREATE TABLE replay_epoch_reviews (
    review_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    old_epoch bigint NOT NULL REFERENCES replay_epoch_resets(old_epoch),
    review_hash text NOT NULL,
    reviewed_at bigint NOT NULL,
    evidence jsonb NOT NULL
);
CREATE INDEX replay_epoch_reviews_history ON replay_epoch_reviews(old_epoch,review_id);
CREATE TRIGGER replay_epoch_review_history BEFORE UPDATE OR DELETE ON replay_epoch_reviews
    FOR EACH ROW EXECUTE FUNCTION immutable_replay_fact();
