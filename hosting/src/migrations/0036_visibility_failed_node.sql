ALTER TABLE flektor_execution_index
    ADD COLUMN failed_node TEXT;

CREATE INDEX flektor_execution_index_failed_node_idx
    ON flektor_execution_index (
        organization_id,
        project_id,
        environment,
        failed_node,
        updated_at DESC,
        execution_id,
        run_id
    ) WHERE failed_node IS NOT NULL AND archived_at IS NULL;

CREATE TABLE flektor_batch_recovery_previews (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    preview_id TEXT NOT NULL CHECK (length(preview_id) BETWEEN 1 AND 128),
    action TEXT NOT NULL CHECK (action IN ('rerun_from_failed_node', 'restart_as_new')),
    digest TEXT,
    expires_at TIMESTAMPTZ NOT NULL,
    total BIGINT NOT NULL DEFAULT 0 CHECK (total >= 0),
    eligible BIGINT NOT NULL DEFAULT 0 CHECK (eligible >= 0),
    ineligible BIGINT NOT NULL DEFAULT 0 CHECK (ineligible >= 0),
    indexed_through BIGINT,
    read_at TIMESTAMPTZ,
    lag_ms BIGINT,
    completed BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (organization_id, project_id, environment, preview_id),
    CHECK ((completed = FALSE) OR (digest IS NOT NULL AND indexed_through IS NOT NULL
                                   AND read_at IS NOT NULL AND lag_ms IS NOT NULL)),
    CHECK ((completed = FALSE) OR total = eligible + ineligible)
);

CREATE INDEX flektor_batch_recovery_previews_expiry_idx
    ON flektor_batch_recovery_previews (organization_id, project_id, environment, expires_at);

CREATE TABLE flektor_batch_recovery_preview_items (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    preview_id TEXT NOT NULL,
    ordinal BIGINT NOT NULL CHECK (ordinal >= 0),
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    observed_revision BIGINT NOT NULL CHECK (observed_revision >= 0),
    eligible BOOLEAN NOT NULL,
    reason TEXT CHECK (reason IS NULL OR reason IN (
        'purged', 'stateless', 'active_lease', 'revision_changed',
        'version_not_registered', 'no_reusable_prefix', 'not_failed'
    )),
    action JSONB,
    warnings JSONB NOT NULL DEFAULT '[]'::JSONB,
    PRIMARY KEY (organization_id, project_id, environment, preview_id, ordinal),
    UNIQUE (organization_id, project_id, environment, preview_id, execution_id, run_id),
    FOREIGN KEY (organization_id, project_id, environment, preview_id)
        REFERENCES flektor_batch_recovery_previews (
            organization_id, project_id, environment, preview_id
        ) ON DELETE CASCADE,
    CHECK ((eligible = TRUE AND reason IS NULL AND action IS NOT NULL)
        OR (eligible = FALSE AND reason IS NOT NULL))
);
