ALTER TABLE flektor_batch_recovery_previews
    DROP CONSTRAINT flektor_batch_recovery_previews_action_check;

ALTER TABLE flektor_batch_recovery_previews
    ALTER COLUMN action TYPE JSONB USING jsonb_build_object('type', action);

ALTER TABLE flektor_batch_recovery_batches
    DROP CONSTRAINT flektor_batch_recovery_batches_action_check;

ALTER TABLE flektor_batch_recovery_batches
    ALTER COLUMN action TYPE JSONB USING jsonb_build_object('type', action);

ALTER TABLE flektor_batch_recovery_batch_items
    DROP CONSTRAINT flektor_batch_recovery_batch_items_outcome_check;

ALTER TABLE flektor_batch_recovery_batch_items
    ADD CONSTRAINT flektor_batch_recovery_batch_items_outcome_check
    CHECK (outcome IN (
        'pending', 'processing', 'restarted', 'migrated', 'cancelled', 'terminated',
        'blocked', 'skipped', 'conflict', 'ineligible', 'failed'
    ));

ALTER TABLE flektor_batch_recovery_previews
    ADD COLUMN by_plan_class JSONB NOT NULL DEFAULT '{}'::JSONB;

ALTER TABLE flektor_batch_recovery_preview_items
    ADD COLUMN plan_class TEXT,
    ADD COLUMN blocker_codes JSONB NOT NULL DEFAULT '[]'::JSONB,
    ADD COLUMN unblocks_at TIMESTAMPTZ;

ALTER TABLE flektor_batch_recovery_batches
    ADD COLUMN deadline_at TIMESTAMPTZ;

UPDATE flektor_batch_recovery_batches
SET deadline_at = created_at + INTERVAL '15 minutes'
WHERE deadline_at IS NULL;

ALTER TABLE flektor_batch_recovery_batches
    ALTER COLUMN deadline_at SET NOT NULL;

ALTER TABLE flektor_batch_recovery_batch_items
    ADD COLUMN plan_class TEXT,
    ADD COLUMN migration_receipt_id TEXT,
    ADD COLUMN blocker_codes JSONB NOT NULL DEFAULT '[]'::JSONB,
    ADD COLUMN unblocks_at TIMESTAMPTZ;

UPDATE flektor_batch_recovery_commands AS command
SET receipt = jsonb_set(
    jsonb_set(command.receipt, '{batch,action}', batch.action, TRUE),
    '{batch,deadlineAt}',
    to_jsonb(batch.deadline_at::TEXT),
    TRUE
)
FROM flektor_batch_recovery_batches AS batch
WHERE batch.organization_id = command.organization_id
  AND batch.project_id = command.project_id
  AND batch.environment = command.environment
  AND batch.batch_id = command.batch_id;
