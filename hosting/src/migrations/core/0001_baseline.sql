CREATE TABLE flektor_executions (
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    workflow_id TEXT NOT NULL,
    status TEXT NOT NULL,
    revision BIGINT NOT NULL,
    view_json JSONB NOT NULL,
    definition_json JSONB NOT NULL,
    started_at TIMESTAMPTZ,
    finished_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL,
    parent_execution_id TEXT,
    parent_run_id TEXT,
    workflow_call_child BOOLEAN NOT NULL DEFAULT false,
    PRIMARY KEY (execution_id, run_id),
    CONSTRAINT flektor_executions_scoped_identity_unique UNIQUE (organization_id, project_id, environment, execution_id, run_id),
    CHECK (revision >= 0),
    CONSTRAINT flektor_executions_workflow_call_parent_pair CHECK ((parent_execution_id IS NULL) = (parent_run_id IS NULL))
);

CREATE INDEX flektor_executions_event_catalog_events_gin_idx
    ON flektor_executions USING gin (((definition_json #> '{event_catalog,catalog,events}'::text[])) jsonb_path_ops)
    WHERE definition_json ? 'event_catalog';

CREATE INDEX flektor_executions_event_catalog_scope_idx
    ON flektor_executions (project_id, environment)
    WHERE definition_json ? 'event_catalog';

CREATE INDEX flektor_executions_finished_idx
    ON flektor_executions (workflow_id, finished_at DESC, execution_id DESC, run_id DESC)
    WHERE (status = 'succeeded') AND (finished_at IS NOT NULL);

CREATE INDEX flektor_executions_scope_status_updated_idx
    ON flektor_executions (organization_id, project_id, environment, status, updated_at DESC);

CREATE INDEX flektor_executions_scope_workflow_updated_idx
    ON flektor_executions (organization_id, project_id, environment, workflow_id, updated_at DESC);

CREATE INDEX flektor_executions_workflow_call_child_idx
    ON flektor_executions (organization_id, project_id, environment, parent_execution_id, parent_run_id, execution_id, run_id)
    WHERE (workflow_call_child = true) AND (parent_execution_id IS NOT NULL);

-- `patched_bytes` holds the encoded bytes of the changes stored since the last complete event,
-- including this event. Zero marks a complete event.
CREATE TABLE flektor_execution_events (
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    sequence BIGINT NOT NULL,
    transition_id TEXT NOT NULL,
    revision BIGINT NOT NULL,
    event_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    patched_bytes BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (execution_id, run_id, sequence),
    UNIQUE (execution_id, run_id, transition_id),
    CHECK (patched_bytes >= 0),
    CHECK (revision >= 0),
    CHECK (sequence >= 0),
    FOREIGN KEY (execution_id, run_id) REFERENCES flektor_executions (execution_id, run_id)
        ON DELETE CASCADE
);

CREATE TABLE flektor_execution_idempotency (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    fingerprint TEXT,
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    expires_at TIMESTAMPTZ,
    PRIMARY KEY (organization_id, project_id, environment, idempotency_key),
    FOREIGN KEY (execution_id, run_id) REFERENCES flektor_executions (execution_id, run_id)
        ON DELETE CASCADE
);

CREATE TABLE flektor_execution_fence_counters (
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    next_fence BIGINT NOT NULL,
    PRIMARY KEY (execution_id, run_id),
    CHECK (next_fence > 0),
    FOREIGN KEY (execution_id, run_id) REFERENCES flektor_executions (execution_id, run_id)
        ON DELETE CASCADE
);

-- Receipts of the signals and updates that an execution accepted. `status` is null for a signal,
-- which is complete when its receipt is stored.
CREATE TABLE flektor_execution_messages (
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    kind TEXT NOT NULL,
    request_id TEXT NOT NULL,
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    sequence BIGINT NOT NULL,
    accepted_at TIMESTAMPTZ NOT NULL,
    accepted_revision BIGINT NOT NULL,
    status TEXT,
    claimed_until TIMESTAMPTZ,
    result_json JSONB,
    error TEXT,
    completed_at TIMESTAMPTZ,
    PRIMARY KEY (execution_id, run_id, kind, request_id),
    UNIQUE (execution_id, run_id, kind, sequence),
    CHECK ((kind = 'update') = (status IS NOT NULL)),
    CHECK (kind IN ('signal', 'update')),
    CHECK (sequence > 0),
    CHECK (status IN ('accepted', 'completed', 'failed')),
    FOREIGN KEY (execution_id, run_id) REFERENCES flektor_executions (execution_id, run_id)
        ON DELETE CASCADE
);

CREATE INDEX flektor_execution_messages_in_flight_idx
    ON flektor_execution_messages (organization_id, project_id, environment)
    WHERE status = 'accepted';

CREATE TABLE flektor_node_claims (
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    invocation_id TEXT NOT NULL,
    node TEXT NOT NULL,
    generation BIGINT NOT NULL,
    owner_id TEXT NOT NULL,
    engine_instance_id TEXT,
    engine_epoch BIGINT,
    fencing_token BIGINT NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (execution_id, run_id, invocation_id),
    CHECK (fencing_token > 0),
    FOREIGN KEY (execution_id, run_id) REFERENCES flektor_executions (execution_id, run_id)
        ON DELETE CASCADE
);

CREATE INDEX flektor_node_claims_expiry_idx
    ON flektor_node_claims (expires_at);

CREATE TABLE flektor_scoped_control_receipts (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    command_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    owner_id TEXT NOT NULL,
    fence BIGINT NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    receipt BYTEA,
    applied_revision BIGINT,
    applied_at TIMESTAMPTZ,
    PRIMARY KEY (organization_id, project_id, environment, execution_id, run_id, command_id),
    CHECK (fence > 0),
    FOREIGN KEY (execution_id, run_id) REFERENCES flektor_executions (execution_id, run_id)
        ON DELETE CASCADE
);

CREATE INDEX flektor_control_receipts_completed_idx
    ON flektor_scoped_control_receipts (organization_id, project_id, environment, applied_at DESC)
    WHERE receipt IS NOT NULL;

CREATE TABLE flektor_internal_job_outbox (
    job_id TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    transition_id TEXT NOT NULL,
    item_index INTEGER NOT NULL,
    job_json JSONB NOT NULL,
    available_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    lease_owner TEXT,
    lease_token TEXT,
    lease_expires_at TIMESTAMPTZ,
    published_at TIMESTAMPTZ,
    published_topic TEXT,
    published_partition INTEGER,
    published_offset BIGINT,
    acknowledged_at TIMESTAMPTZ,
    attempts INTEGER NOT NULL DEFAULT 0,
    quarantined_at TIMESTAMPTZ,
    quarantine_reason TEXT,
    PRIMARY KEY (job_id),
    CHECK (attempts >= 0),
    CHECK ((lease_owner IS NULL) = (lease_token IS NULL)),
    CHECK ((lease_owner IS NULL) = (lease_expires_at IS NULL)),
    CHECK ((published_at IS NULL) = (published_topic IS NULL)),
    CHECK ((published_at IS NULL) = (published_partition IS NULL)),
    CHECK ((published_at IS NULL) = (published_offset IS NULL)),
    CHECK (item_index >= 0),
    FOREIGN KEY (execution_id, run_id) REFERENCES flektor_executions (execution_id, run_id)
        ON DELETE CASCADE
);

CREATE INDEX flektor_internal_job_outbox_acknowledged_idx
    ON flektor_internal_job_outbox (acknowledged_at)
    WHERE acknowledged_at IS NOT NULL;

CREATE INDEX flektor_internal_job_outbox_delivery_ready_idx
    ON flektor_internal_job_outbox (available_at, created_at, job_id)
    WHERE (published_at IS NULL) AND (acknowledged_at IS NULL) AND (quarantined_at IS NULL);

CREATE INDEX flektor_internal_job_outbox_quarantined_idx
    ON flektor_internal_job_outbox (quarantined_at)
    WHERE quarantined_at IS NOT NULL;

CREATE TABLE flektor_flow_control_releases (
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    transition_id TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    leased_until TIMESTAMPTZ,
    attempts BIGINT NOT NULL DEFAULT 0,
    acknowledged_at TIMESTAMPTZ,
    last_error TEXT,
    PRIMARY KEY (execution_id, run_id, transition_id),
    CHECK (attempts >= 0)
);

CREATE INDEX flektor_flow_control_releases_acknowledged_idx
    ON flektor_flow_control_releases (acknowledged_at, execution_id, run_id, transition_id)
    WHERE acknowledged_at IS NOT NULL;

CREATE INDEX flektor_flow_control_releases_ready_idx
    ON flektor_flow_control_releases (created_at, execution_id, run_id, transition_id)
    WHERE acknowledged_at IS NULL;

-- `target_key` holds the execution and run when a command ID is unique only inside one execution.
CREATE TABLE flektor_command_receipts (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    kind TEXT NOT NULL,
    target_key TEXT NOT NULL,
    command_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    receipt_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, kind, target_key, command_id),
    CHECK (kind IN ('workflow_schedule', 'rollout_policy', 'build_state', 'retention_policy', 'retention_hold', 'archive_purge', 'archive_restore'))
);

CREATE TABLE flektor_migration_receipts (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    migration_id TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    command_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    receipt_json JSONB NOT NULL,
    applied_revision BIGINT NOT NULL,
    applied_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, migration_id),
    UNIQUE (organization_id, project_id, environment, execution_id, run_id, command_id),
    CHECK (applied_revision >= 0)
);

CREATE INDEX flektor_migration_receipts_execution_idx
    ON flektor_migration_receipts (organization_id, project_id, environment, execution_id, run_id, applied_at);

-- `module_versions` maps each installed module to its schema version.
CREATE TABLE flektor_storage_backup_points (
    backup_id TEXT NOT NULL,
    wal_lsn TEXT NOT NULL,
    module_versions JSONB NOT NULL,
    captured_at TIMESTAMPTZ NOT NULL,
    restored_at TIMESTAMPTZ,
    reconciled_at TIMESTAMPTZ,
    PRIMARY KEY (backup_id)
);

CREATE TABLE flektor_circuit_breaker_admissions (
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    invocation_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    allowed BOOLEAN NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (execution_id, run_id, invocation_id),
    CHECK (fingerprint ~ '^sha256:[0-9a-f]{64}$'),
    FOREIGN KEY (execution_id, run_id) REFERENCES flektor_executions (execution_id, run_id)
        ON DELETE CASCADE
);

CREATE TABLE flektor_external_execution_journal (
    claim_id BIGSERIAL,
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    invocation_id TEXT NOT NULL,
    connector TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    status TEXT NOT NULL,
    receipt BYTEA,
    created_at TIMESTAMPTZ NOT NULL,
    completed_at TIMESTAMPTZ,
    PRIMARY KEY (claim_id),
    UNIQUE (organization_id, project_id, environment, execution_id, run_id, invocation_id, connector),
    CHECK (((status = 'claimed') AND (receipt IS NULL) AND (completed_at IS NULL))
        OR ((status = 'completed') AND (receipt IS NOT NULL) AND (completed_at IS NOT NULL))),
    CHECK (status IN ('claimed', 'completed'))
);
