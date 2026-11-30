-- An old backup has lost the proof that a READY intent has never reached the venue.
ALTER TABLE replay_dispatch_events DROP CONSTRAINT replay_dispatch_events_check;
ALTER TABLE replay_dispatch_events ADD CONSTRAINT replay_dispatch_transition CHECK (
    (from_state='READY' AND to_state IN ('DISPATCHING','ABORTED')) OR
    (from_state='READY' AND to_state='SUBMISSION_UNKNOWN' AND reason='RESTORED_FROM_BACKUP') OR
    (from_state='DISPATCHING' AND to_state IN ('SUBMISSION_UNKNOWN','ACKNOWLEDGED','REJECTED','ABORTED')) OR
    (from_state='SUBMISSION_UNKNOWN' AND to_state='ACKNOWLEDGED')
);

ALTER TABLE proposal_heads DROP CONSTRAINT proposal_heads_state_check;
ALTER TABLE proposal_heads ADD CHECK (state IN ('PENDING_APPROVAL','APPROVED','INVALIDATED_BY_RESTORE'));
ALTER TABLE audit_events DROP CONSTRAINT audit_events_action_check;
ALTER TABLE audit_events ADD CHECK (action IN ('CREATED','AMOUNT_REVISED','APPROVED','RESTORE_INVALIDATED'));

-- Each review retains the independent inventory and explicit unresolved identities.
ALTER TABLE replay_startup_checks ADD COLUMN restore_gaps jsonb;
