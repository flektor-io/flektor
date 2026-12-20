ALTER TABLE flektor_quarantined_ingress
    DROP CONSTRAINT flektor_quarantined_ingress_reprocess_state_check;

ALTER TABLE flektor_quarantined_ingress
    ADD CONSTRAINT flektor_quarantined_ingress_reprocess_state_check
        CHECK (reprocess_state IN ('quarantined', 'processing', 'reprocessed', 'failed')),
    ADD COLUMN reprocess_revision BIGINT NOT NULL DEFAULT 0 CHECK (reprocess_revision >= 0),
    ADD COLUMN reprocess_command_id TEXT;

CREATE INDEX flektor_quarantined_ingress_reprocess_command_idx
    ON flektor_quarantined_ingress (reprocess_command_id, quarantine_id)
    WHERE reprocess_command_id IS NOT NULL;
