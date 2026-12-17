ALTER TABLE flektor_batch_recovery_audit_events
    DROP CONSTRAINT flektor_batch_recovery_audit_events_event_kind_check;

ALTER TABLE flektor_batch_recovery_audit_events
    ADD CONSTRAINT flektor_batch_recovery_audit_events_event_kind_check
    CHECK (event_kind IN (
        'batch_started', 'batch_paused', 'batch_resumed', 'batch_cancelled', 'batch_tripped',
        'batch_completed', 'item_completed'
    ));
