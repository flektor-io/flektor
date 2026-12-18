ALTER TABLE flektor_batch_recovery_batches
    ADD COLUMN principal_context JSONB
    CHECK (
        principal_context IS NULL OR (
            jsonb_typeof(principal_context) = 'object'
            AND jsonb_typeof(principal_context->'subject') = 'string'
            AND length(principal_context->>'subject') BETWEEN 1 AND 256
            AND jsonb_typeof(principal_context->'kind') = 'string'
            AND principal_context->>'kind' IN ('system', 'user', 'service', 'delegated')
            AND (
                principal_context->'onBehalfOf' IS NULL
                OR (
                    jsonb_typeof(principal_context->'onBehalfOf') = 'string'
                    AND length(principal_context->>'onBehalfOf') BETWEEN 1 AND 256
                )
            )
        )
    );

CREATE INDEX flektor_batch_recovery_batches_startup_idx
    ON flektor_batch_recovery_batches (updated_at, batch_id)
    WHERE state = 'running' AND principal_context IS NOT NULL;
