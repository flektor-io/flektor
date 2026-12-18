CREATE SEQUENCE IF NOT EXISTS flektor_execution_outbox_reconciliation_seq;

CREATE TABLE IF NOT EXISTS flektor_execution_outbox_reconciliation_log (
    reconciliation_id BIGINT NOT NULL,
    row_kind TEXT NOT NULL,
    deleted_rows BIGINT NOT NULL CHECK (deleted_rows >= 0),
    kept_rows BIGINT NOT NULL CHECK (kept_rows >= 0),
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (reconciliation_id, row_kind)
);

CREATE OR REPLACE FUNCTION flektor_reconcile_execution_outbox(batch_size INTEGER DEFAULT 500)
RETURNS BIGINT
LANGUAGE plpgsql
AS $$
DECLARE
    current_reconciliation_id BIGINT;
    migration_0020_at TIMESTAMPTZ;
    execution_group RECORD;
    updated_kinds BIGINT;
BEGIN
    IF batch_size < 1 OR batch_size > 10000 THEN
        RAISE EXCEPTION 'execution outbox reconciliation batch size is out of range';
    END IF;

    LOCK TABLE flektor_execution_outbox IN SHARE ROW EXCLUSIVE MODE;
    SELECT applied_at INTO migration_0020_at
    FROM flektor_schema_migrations
    WHERE version = 20;
    current_reconciliation_id := nextval('flektor_execution_outbox_reconciliation_seq');

    INSERT INTO flektor_execution_outbox_reconciliation_log
        (reconciliation_id, row_kind, deleted_rows, kept_rows)
    SELECT current_reconciliation_id,
           CASE payload ->> 'kind'
               WHEN 'runtimeEvent' THEN 'runtime_event'
               WHEN 'flowControlRelease' THEN 'flow_control_release'
               ELSE 'job_or_outbox_message'
           END,
           0,
           COUNT(*)
    FROM flektor_execution_outbox
    GROUP BY 2;

    FOR execution_group IN
        SELECT DISTINCT execution_id, run_id
        FROM flektor_execution_outbox
        ORDER BY execution_id, run_id
    LOOP
        LOOP
            WITH candidates AS (
                SELECT outbox.ctid AS row_tid
                FROM flektor_execution_outbox AS outbox
                WHERE outbox.execution_id = execution_group.execution_id
                  AND outbox.run_id = execution_group.run_id
                  AND (
                      (
                          COALESCE(outbox.payload ->> 'kind', '') NOT IN
                              ('runtimeEvent', 'flowControlRelease')
                          AND migration_0020_at IS NOT NULL
                          AND outbox.created_at > migration_0020_at
                          AND NOT EXISTS (
                              SELECT 1
                              FROM flektor_internal_job_outbox AS job
                              WHERE job.execution_id = outbox.execution_id
                                AND job.run_id = outbox.run_id
                                AND job.transition_id = outbox.transition_id
                                AND job.item_index = outbox.item_index
                          )
                      )
                      OR (
                          outbox.payload ->> 'kind' = 'flowControlRelease'
                          AND EXISTS (
                              SELECT 1
                              FROM flektor_flow_control_releases AS release
                              WHERE release.execution_id = outbox.execution_id
                                AND release.run_id = outbox.run_id
                                AND release.transition_id =
                                    outbox.payload #>> '{release,transitionId}'
                                AND release.acknowledged_at IS NOT NULL
                          )
                      )
                  )
                ORDER BY outbox.transition_id, outbox.item_index
                LIMIT batch_size
                FOR UPDATE SKIP LOCKED
            ), deleted AS (
                DELETE FROM flektor_execution_outbox AS outbox
                USING candidates
                WHERE outbox.ctid = candidates.row_tid
                RETURNING outbox.payload
            ), tally AS (
                SELECT CASE payload ->> 'kind'
                           WHEN 'runtimeEvent' THEN 'runtime_event'
                           WHEN 'flowControlRelease' THEN 'flow_control_release'
                           ELSE 'job_or_outbox_message'
                       END AS row_kind,
                       COUNT(*) AS deleted_rows
                FROM deleted
                GROUP BY 1
            )
            UPDATE flektor_execution_outbox_reconciliation_log AS log
            SET deleted_rows = log.deleted_rows + tally.deleted_rows,
                kept_rows = log.kept_rows - tally.deleted_rows
            FROM tally
            WHERE log.reconciliation_id = current_reconciliation_id
              AND log.row_kind = tally.row_kind;

            GET DIAGNOSTICS updated_kinds = ROW_COUNT;
            EXIT WHEN updated_kinds = 0;
        END LOOP;
    END LOOP;

    RETURN current_reconciliation_id;
END;
$$;

DO $$
BEGIN
    PERFORM flektor_reconcile_execution_outbox(500);
END;
$$;
