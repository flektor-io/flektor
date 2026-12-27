CREATE TABLE flektor_workflow_registry (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    definition_id TEXT NOT NULL,
    version TEXT NOT NULL,
    version_major BIGINT NOT NULL,
    version_minor BIGINT NOT NULL,
    version_patch BIGINT NOT NULL,
    record_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    disabled_reason TEXT,
    disabled_actor TEXT,
    disabled_at TIMESTAMPTZ,
    PRIMARY KEY (organization_id, project_id, environment, definition_id, version),
    CONSTRAINT flektor_workflow_registry_disabled_check CHECK (num_nonnulls(disabled_reason, disabled_actor, disabled_at) = ANY (ARRAY[0, 3])),
    CHECK (version_major >= 0),
    CHECK (version_minor >= 0),
    CHECK (version_patch >= 0)
);

CREATE INDEX flektor_workflow_registry_latest_idx
    ON flektor_workflow_registry (organization_id, project_id, environment, definition_id, version_major DESC, version_minor DESC, version_patch DESC);

CREATE TABLE flektor_workflow_registry_revisions (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    definition_id TEXT NOT NULL,
    revision BIGINT NOT NULL DEFAULT 0,
    PRIMARY KEY (organization_id, project_id, environment, definition_id),
    CHECK (revision >= 0)
);

CREATE TABLE flektor_workflow_registry_tags (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    definition_id TEXT NOT NULL,
    tag TEXT NOT NULL,
    version TEXT NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, definition_id, tag),
    FOREIGN KEY (organization_id, project_id, environment, definition_id, version)
        REFERENCES flektor_workflow_registry (organization_id, project_id, environment, definition_id, version)
        ON DELETE CASCADE
);

CREATE INDEX flektor_workflow_registry_tag_version_idx
    ON flektor_workflow_registry_tags (organization_id, project_id, environment, definition_id, version);

CREATE TABLE flektor_workflow_registry_tag_history (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    definition_id TEXT NOT NULL,
    tag TEXT NOT NULL,
    revision BIGINT NOT NULL,
    previous_version TEXT,
    current_version TEXT NOT NULL,
    actor TEXT NOT NULL,
    reason TEXT NOT NULL,
    changed_at TIMESTAMPTZ NOT NULL,
    command_id TEXT NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, definition_id, tag, revision),
    CHECK (revision > 0),
    FOREIGN KEY (organization_id, project_id, environment, definition_id, current_version)
        REFERENCES flektor_workflow_registry (organization_id, project_id, environment, definition_id, version)
        ON DELETE CASCADE
);

CREATE INDEX flektor_workflow_registry_tag_history_recent_idx
    ON flektor_workflow_registry_tag_history (organization_id, project_id, environment, definition_id, tag, revision DESC);
