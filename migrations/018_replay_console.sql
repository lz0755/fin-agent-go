ALTER TABLE proposal_heads DROP CONSTRAINT proposal_heads_state_check;
ALTER TABLE proposal_heads ADD CHECK(state IN ('PENDING_APPROVAL','APPROVED','REJECTED','INVALIDATED_BY_RESTORE','INVALIDATED_BY_RESET'));
ALTER TABLE audit_events DROP CONSTRAINT audit_events_action_check;
ALTER TABLE audit_events ADD CHECK(action IN ('CREATED','AMOUNT_REVISED','APPROVED','REJECTED','RESTORE_INVALIDATED','RESET_INVALIDATED'));

CREATE TABLE replay_proposal_previews (
    proposal_id text NOT NULL, version bigint NOT NULL, payload_hash text NOT NULL,
    facts jsonb NOT NULL, PRIMARY KEY(proposal_id,version),
    FOREIGN KEY(proposal_id,version,payload_hash) REFERENCES proposal_versions(proposal_id,version,payload_hash)
);
CREATE TABLE replay_console_actions (
    mode text NOT NULL CHECK(mode='replay'), account_id text NOT NULL, epoch bigint NOT NULL, actor text NOT NULL,
    request_key text NOT NULL, action text NOT NULL, request_hash text NOT NULL CHECK(request_hash ~ '^[0-9a-f]{64}$'),
    reply jsonb NOT NULL, recorded_at bigint NOT NULL,
    PRIMARY KEY(mode,account_id,actor,request_key),
    FOREIGN KEY(mode,account_id,epoch) REFERENCES account_epochs(mode,account_id,epoch)
);
CREATE TRIGGER replay_console_preview_history BEFORE UPDATE OR DELETE ON replay_proposal_previews
    FOR EACH ROW EXECUTE FUNCTION immutable_replay_fact();
CREATE TRIGGER replay_console_action_history BEFORE UPDATE OR DELETE ON replay_console_actions
    FOR EACH ROW EXECUTE FUNCTION immutable_replay_fact();
