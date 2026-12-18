CREATE TABLE IF NOT EXISTS public.flektor_load_receipts (
    batch_key text PRIMARY KEY,
    destination text NOT NULL,
    target_table text NOT NULL,
    fencing_token bigint NOT NULL CHECK (fencing_token >= 0),
    schema_fingerprint text NOT NULL,
    content_digest text NOT NULL,
    bytes_written bigint NOT NULL CHECK (bytes_written >= 0),
    rows_written bigint NOT NULL CHECK (rows_written >= 0),
    committed_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS public.flektor_load_staging_batches (
    batch_key text PRIMARY KEY,
    destination text NOT NULL,
    target_table text NOT NULL,
    fencing_token bigint NOT NULL CHECK (fencing_token >= 0),
    schema_fingerprint text NOT NULL,
    content_digest text NOT NULL,
    bytes_written bigint NOT NULL CHECK (bytes_written >= 0),
    rows_written bigint NOT NULL CHECK (rows_written >= 0),
    staged_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS public.flektor_load_staging_rows (
    batch_key text NOT NULL REFERENCES public.flektor_load_staging_batches(batch_key) ON DELETE CASCADE,
    row_ordinal bigint NOT NULL CHECK (row_ordinal >= 0),
    row_data jsonb NOT NULL CHECK (jsonb_typeof(row_data) = 'object'),
    PRIMARY KEY (batch_key, row_ordinal)
);

CREATE INDEX IF NOT EXISTS flektor_load_staging_batches_age_idx
    ON public.flektor_load_staging_batches (staged_at);

CREATE TABLE IF NOT EXISTS public.flektor_data_plane_fencing (
    destination text NOT NULL,
    target_table text NOT NULL,
    max_fencing_token bigint NOT NULL CHECK (max_fencing_token >= 0),
    PRIMARY KEY (destination, target_table)
);

CREATE TABLE IF NOT EXISTS public.flektor_cdc_retention_gaps (
    gap_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    subscription_id text NOT NULL,
    pipeline_id text NOT NULL,
    shard text NOT NULL,
    source_profile text NOT NULL,
    start_lsn pg_lsn NOT NULL,
    restart_lsn pg_lsn NOT NULL,
    policy text NOT NULL CHECK (policy IN ('fail', 'skip_with_record', 'reseed_from_snapshot')),
    pending_recovery boolean NOT NULL DEFAULT true,
    recorded_at timestamptz NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS flektor_cdc_retention_gaps_pending_scope_idx
    ON public.flektor_cdc_retention_gaps (subscription_id, pipeline_id, shard, source_profile)
    WHERE pending_recovery;

CREATE TABLE IF NOT EXISTS public.flektor_cdc_windows (
    batch_key text PRIMARY KEY,
    subscription_id text NOT NULL,
    pipeline_id text NOT NULL,
    shard text NOT NULL,
    source_profile text NOT NULL,
    destination text NOT NULL,
    start_lsn pg_lsn NOT NULL,
    end_lsn pg_lsn NOT NULL,
    cdc_epoch bigint NOT NULL CHECK (cdc_epoch > 0),
    expected_state_revision bigint NOT NULL CHECK (expected_state_revision >= 0),
    lag_ms bigint NOT NULL CHECK (lag_ms >= 0),
    lag_bytes bigint NOT NULL CHECK (lag_bytes >= 0),
    change_count bigint NOT NULL CHECK (change_count >= 0),
    empty_window_outcome text CHECK (empty_window_outcome IN ('suspend', 'complete')),
    checkpoint_revision bigint NOT NULL DEFAULT 0 CHECK (checkpoint_revision >= 0),
    window_result jsonb NOT NULL,
    checkpointed_at timestamptz,
    slot_advanced_at timestamptz
);
