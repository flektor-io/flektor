CREATE TABLE flektor_execution_index (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    workflow_id TEXT NOT NULL,
    workflow_version TEXT NOT NULL,
    workflow_digest TEXT NOT NULL,
    status TEXT NOT NULL,
    source_revision BIGINT NOT NULL,
    started_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    parent_execution_id TEXT,
    parent_run_id TEXT,
    error_class TEXT,
    error_code TEXT,
    schema_version INTEGER NOT NULL,
    attributes JSONB NOT NULL DEFAULT '{}'::jsonb,
    indexed_at TIMESTAMPTZ NOT NULL,
    archived_at TIMESTAMPTZ,
    failed_node TEXT,
    pinned_workflow_version TEXT NOT NULL,
    pinned_build_id TEXT,
    PRIMARY KEY (organization_id, project_id, environment, execution_id, run_id),
    CHECK ((parent_execution_id IS NULL) = (parent_run_id IS NULL)),
    CHECK ((error_class IS NULL) = (error_code IS NULL)),
    CHECK (schema_version > 0),
    CHECK (source_revision >= 0),
    FOREIGN KEY (organization_id, project_id, environment, execution_id, run_id)
        REFERENCES flektor_executions (organization_id, project_id, environment, execution_id, run_id)
        ON DELETE CASCADE
);

CREATE INDEX flektor_execution_index_attributes_idx
    ON flektor_execution_index USING gin (attributes jsonb_path_ops);

CREATE INDEX flektor_execution_index_error_idx
    ON flektor_execution_index (organization_id, project_id, environment, error_class, error_code, updated_at DESC, execution_id, run_id)
    WHERE error_class IS NOT NULL;

CREATE INDEX flektor_execution_index_failed_node_idx
    ON flektor_execution_index (organization_id, project_id, environment, failed_node, updated_at DESC, execution_id, run_id)
    WHERE (failed_node IS NOT NULL) AND (archived_at IS NULL);

CREATE INDEX flektor_execution_index_finished_idx
    ON flektor_execution_index (organization_id, project_id, environment, finished_at DESC, execution_id, run_id)
    WHERE finished_at IS NOT NULL;

CREATE INDEX flektor_execution_index_live_updated_idx
    ON flektor_execution_index (organization_id, project_id, environment, updated_at DESC, execution_id, run_id)
    WHERE archived_at IS NULL;

CREATE INDEX flektor_execution_index_parent_idx
    ON flektor_execution_index (organization_id, project_id, environment, parent_execution_id, parent_run_id, updated_at DESC, execution_id, run_id)
    WHERE parent_execution_id IS NOT NULL;

CREATE INDEX flektor_execution_index_started_idx
    ON flektor_execution_index (organization_id, project_id, environment, started_at DESC, execution_id, run_id)
    WHERE started_at IS NOT NULL;

CREATE INDEX flektor_execution_index_status_idx
    ON flektor_execution_index (organization_id, project_id, environment, status, updated_at DESC, execution_id, run_id);

CREATE INDEX flektor_execution_index_updated_idx
    ON flektor_execution_index (organization_id, project_id, environment, updated_at DESC, execution_id, run_id);

CREATE INDEX flektor_execution_index_workflow_idx
    ON flektor_execution_index (organization_id, project_id, environment, workflow_id, workflow_version, workflow_digest, updated_at DESC, execution_id, run_id);

CREATE TABLE flektor_visibility_scopes (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT false,
    next_sequence BIGINT NOT NULL DEFAULT 1,
    indexed_through BIGINT NOT NULL DEFAULT 0,
    last_indexed_at TIMESTAMPTZ,
    lag_threshold_ms BIGINT NOT NULL DEFAULT 30000,
    rebuild_rate_per_second INTEGER NOT NULL DEFAULT 100,
    max_attributes INTEGER NOT NULL DEFAULT 16,
    max_attribute_bytes INTEGER NOT NULL DEFAULT 256,
    max_cardinality INTEGER NOT NULL DEFAULT 1000,
    rebuild_tokens BIGINT NOT NULL DEFAULT 100,
    rebuild_refilled_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    schema_revision BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (organization_id, project_id, environment),
    CHECK (indexed_through >= 0),
    CHECK ((lag_threshold_ms >= 1) AND (lag_threshold_ms <= 3600000)),
    CHECK ((max_attribute_bytes >= 1) AND (max_attribute_bytes <= 256)),
    CHECK ((max_attributes >= 1) AND (max_attributes <= 16)),
    CHECK ((max_cardinality >= 1) AND (max_cardinality <= 1000)),
    CHECK (next_sequence > 0),
    CHECK ((rebuild_rate_per_second >= 1) AND (rebuild_rate_per_second <= 10000)),
    CHECK (rebuild_tokens >= 0),
    CHECK (schema_revision >= 0)
);

CREATE TABLE flektor_visibility_attribute_schemas (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    workflow_id TEXT NOT NULL,
    schema_version INTEGER NOT NULL,
    schema_json JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, workflow_id),
    CHECK (schema_version > 0),
    FOREIGN KEY (organization_id, project_id, environment)
        REFERENCES flektor_visibility_scopes (organization_id, project_id, environment)
        ON DELETE CASCADE
);

CREATE TABLE flektor_visibility_index_updates (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    sequence BIGINT NOT NULL,
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    source_revision BIGINT NOT NULL,
    schema_version INTEGER NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    lease_owner TEXT,
    lease_fence BIGINT NOT NULL DEFAULT 0,
    lease_expires_at TIMESTAMPTZ,
    indexed_at TIMESTAMPTZ,
    PRIMARY KEY (organization_id, project_id, environment, sequence),
    UNIQUE (organization_id, project_id, environment, execution_id, run_id, source_revision),
    CHECK ((lease_owner IS NULL) = (lease_expires_at IS NULL)),
    CHECK (lease_fence >= 0),
    CHECK (schema_version > 0),
    CHECK (sequence > 0),
    CHECK (source_revision >= 0),
    FOREIGN KEY (organization_id, project_id, environment, execution_id, run_id)
        REFERENCES flektor_executions (organization_id, project_id, environment, execution_id, run_id)
        ON DELETE CASCADE,
    FOREIGN KEY (organization_id, project_id, environment)
        REFERENCES flektor_visibility_scopes (organization_id, project_id, environment)
        ON DELETE CASCADE
);

CREATE INDEX flektor_visibility_index_updates_indexed_idx
    ON flektor_visibility_index_updates (indexed_at, organization_id, project_id, environment, sequence)
    WHERE indexed_at IS NOT NULL;

CREATE INDEX flektor_visibility_index_updates_pending_idx
    ON flektor_visibility_index_updates (organization_id, project_id, environment, sequence)
    WHERE indexed_at IS NULL;
