ALTER TABLE flektor_executions
    ADD CONSTRAINT flektor_executions_scoped_identity_unique
    UNIQUE (organization_id, project_id, environment, execution_id, run_id);

CREATE TABLE flektor_visibility_scopes (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    next_sequence BIGINT NOT NULL DEFAULT 1 CHECK (next_sequence > 0),
    indexed_through BIGINT NOT NULL DEFAULT 0 CHECK (indexed_through >= 0),
    last_indexed_at TIMESTAMPTZ,
    lag_threshold_ms BIGINT NOT NULL DEFAULT 30000 CHECK (lag_threshold_ms BETWEEN 1 AND 3600000),
    rebuild_rate_per_second INTEGER NOT NULL DEFAULT 100 CHECK (rebuild_rate_per_second BETWEEN 1 AND 10000),
    max_attributes INTEGER NOT NULL DEFAULT 16 CHECK (max_attributes BETWEEN 1 AND 16),
    max_attribute_bytes INTEGER NOT NULL DEFAULT 256 CHECK (max_attribute_bytes BETWEEN 1 AND 256),
    max_cardinality INTEGER NOT NULL DEFAULT 1000 CHECK (max_cardinality BETWEEN 1 AND 1000),
    rebuild_tokens BIGINT NOT NULL DEFAULT 100 CHECK (rebuild_tokens >= 0),
    rebuild_refilled_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (organization_id, project_id, environment)
);

CREATE TABLE flektor_visibility_attribute_schemas (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    workflow_id TEXT NOT NULL,
    schema_version INTEGER NOT NULL CHECK (schema_version > 0),
    schema_json JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, workflow_id),
    FOREIGN KEY (organization_id, project_id, environment)
        REFERENCES flektor_visibility_scopes (organization_id, project_id, environment)
        ON DELETE CASCADE
);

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
    source_revision BIGINT NOT NULL CHECK (source_revision >= 0),
    started_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    parent_execution_id TEXT,
    parent_run_id TEXT,
    error_class TEXT,
    error_code TEXT,
    schema_version INTEGER NOT NULL CHECK (schema_version > 0),
    attributes JSONB NOT NULL DEFAULT '{}'::jsonb,
    indexed_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (
        organization_id,
        project_id,
        environment,
        execution_id,
        run_id
    ),
    FOREIGN KEY (organization_id, project_id, environment, execution_id, run_id)
        REFERENCES flektor_executions (
            organization_id,
            project_id,
            environment,
            execution_id,
            run_id
        )
        ON DELETE CASCADE,
    CHECK ((parent_execution_id IS NULL) = (parent_run_id IS NULL)),
    CHECK ((error_class IS NULL) = (error_code IS NULL))
);

CREATE INDEX flektor_execution_index_updated_idx
    ON flektor_execution_index (
        organization_id,
        project_id,
        environment,
        updated_at DESC,
        execution_id,
        run_id
    );
CREATE INDEX flektor_execution_index_started_idx
    ON flektor_execution_index (
        organization_id,
        project_id,
        environment,
        started_at DESC,
        execution_id,
        run_id
    ) WHERE started_at IS NOT NULL;
CREATE INDEX flektor_execution_index_finished_idx
    ON flektor_execution_index (
        organization_id,
        project_id,
        environment,
        finished_at DESC,
        execution_id,
        run_id
    ) WHERE finished_at IS NOT NULL;
CREATE INDEX flektor_execution_index_workflow_idx
    ON flektor_execution_index (
        organization_id,
        project_id,
        environment,
        workflow_id,
        workflow_version,
        workflow_digest,
        updated_at DESC,
        execution_id,
        run_id
    );
CREATE INDEX flektor_execution_index_status_idx
    ON flektor_execution_index (
        organization_id,
        project_id,
        environment,
        status,
        updated_at DESC,
        execution_id,
        run_id
    );
CREATE INDEX flektor_execution_index_parent_idx
    ON flektor_execution_index (
        organization_id,
        project_id,
        environment,
        parent_execution_id,
        parent_run_id,
        updated_at DESC,
        execution_id,
        run_id
    ) WHERE parent_execution_id IS NOT NULL;
CREATE INDEX flektor_execution_index_error_idx
    ON flektor_execution_index (
        organization_id,
        project_id,
        environment,
        error_class,
        error_code,
        updated_at DESC,
        execution_id,
        run_id
    ) WHERE error_class IS NOT NULL;
CREATE INDEX flektor_execution_index_attributes_idx
    ON flektor_execution_index USING GIN (attributes jsonb_path_ops);

CREATE TABLE flektor_visibility_index_updates (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    sequence BIGINT NOT NULL CHECK (sequence > 0),
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    source_revision BIGINT NOT NULL CHECK (source_revision >= 0),
    schema_version INTEGER NOT NULL CHECK (schema_version > 0),
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    lease_owner TEXT,
    lease_fence BIGINT NOT NULL DEFAULT 0 CHECK (lease_fence >= 0),
    lease_expires_at TIMESTAMPTZ,
    indexed_at TIMESTAMPTZ,
    PRIMARY KEY (organization_id, project_id, environment, sequence),
    UNIQUE (
        organization_id,
        project_id,
        environment,
        execution_id,
        run_id,
        source_revision
    ),
    FOREIGN KEY (organization_id, project_id, environment)
        REFERENCES flektor_visibility_scopes (organization_id, project_id, environment)
        ON DELETE CASCADE,
    FOREIGN KEY (organization_id, project_id, environment, execution_id, run_id)
        REFERENCES flektor_executions (
            organization_id,
            project_id,
            environment,
            execution_id,
            run_id
        )
        ON DELETE CASCADE,
    CHECK ((lease_owner IS NULL) = (lease_expires_at IS NULL))
);

CREATE INDEX flektor_visibility_index_updates_pending_idx
    ON flektor_visibility_index_updates (
        organization_id,
        project_id,
        environment,
        sequence
    ) WHERE indexed_at IS NULL;
