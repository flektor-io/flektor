-- This migration copies no rows, so it stops when a table that it drops still has data.
DO $$
DECLARE
    dropped_table TEXT;
    has_rows BOOLEAN;
BEGIN
    FOREACH dropped_table IN ARRAY ARRAY[
        'flektor_workflow_schedule_receipts',
        'flektor_rollout_command_receipts',
        'flektor_build_state_command_receipts',
        'flektor_scope_retention_policy_receipts',
        'flektor_retention_hold_receipts',
        'flektor_archive_purge_receipts',
        'flektor_archive_restore_receipts',
        'flektor_execution_outbox',
        'flektor_execution_outbox_reconciliation_log',
        'flektor_workflow_registry_version_lifecycle'
    ]
    LOOP
        EXECUTE format('LOCK TABLE %I IN ACCESS EXCLUSIVE MODE', dropped_table);
        EXECUTE format('SELECT EXISTS (SELECT 1 FROM %I)', dropped_table) INTO has_rows;
        IF has_rows THEN
            RAISE EXCEPTION 'table % contains data', dropped_table;
        END IF;
    END LOOP;
END;
$$;

DROP FUNCTION flektor_reconcile_execution_outbox(INTEGER);
DROP SEQUENCE flektor_execution_outbox_reconciliation_seq;
DROP TABLE
    flektor_workflow_schedule_receipts,
    flektor_rollout_command_receipts,
    flektor_build_state_command_receipts,
    flektor_scope_retention_policy_receipts,
    flektor_retention_hold_receipts,
    flektor_archive_purge_receipts,
    flektor_archive_restore_receipts,
    flektor_execution_outbox,
    flektor_execution_outbox_reconciliation_log,
    flektor_workflow_registry_version_lifecycle;

-- `target_key` holds the execution and run when a command ID is unique only inside one execution.
CREATE TABLE flektor_command_receipts (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    kind TEXT NOT NULL CHECK (kind IN (
        'workflow_schedule',
        'rollout_policy',
        'build_state',
        'retention_policy',
        'retention_hold',
        'archive_purge',
        'archive_restore'
    )),
    target_key TEXT NOT NULL,
    command_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    receipt_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, kind, target_key, command_id)
);

ALTER TABLE flektor_workflow_registry
    ADD COLUMN disabled_reason TEXT,
    ADD COLUMN disabled_actor TEXT,
    ADD COLUMN disabled_at TIMESTAMPTZ,
    ADD CONSTRAINT flektor_workflow_registry_disabled_check
        CHECK (num_nonnulls(disabled_reason, disabled_actor, disabled_at) IN (0, 3));
