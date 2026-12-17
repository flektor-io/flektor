ALTER TABLE flektor_internal_job_outbox
    ADD COLUMN attempts INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    ADD COLUMN quarantined_at TIMESTAMPTZ,
    ADD COLUMN quarantine_reason TEXT;

CREATE INDEX flektor_internal_job_outbox_quarantined_idx
    ON flektor_internal_job_outbox (quarantined_at)
    WHERE quarantined_at IS NOT NULL;

CREATE INDEX flektor_internal_job_outbox_delivery_ready_idx
    ON flektor_internal_job_outbox (available_at, created_at, job_id)
    WHERE published_at IS NULL AND acknowledged_at IS NULL AND quarantined_at IS NULL;
