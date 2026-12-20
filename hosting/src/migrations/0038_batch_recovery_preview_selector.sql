ALTER TABLE flektor_batch_recovery_previews
    ADD COLUMN selector JSONB NOT NULL DEFAULT '{}'::JSONB;
