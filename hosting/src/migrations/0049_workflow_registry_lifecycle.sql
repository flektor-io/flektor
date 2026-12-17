CREATE TABLE flektor_workflow_registry_revisions (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    definition_id TEXT NOT NULL,
    revision BIGINT NOT NULL DEFAULT 0 CHECK (revision >= 0),
    PRIMARY KEY (organization_id, project_id, environment, definition_id)
);

CREATE TABLE flektor_workflow_registry_version_lifecycle (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    definition_id TEXT NOT NULL,
    version TEXT NOT NULL,
    disabled_reason TEXT NOT NULL,
    disabled_actor TEXT NOT NULL,
    disabled_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, definition_id, version),
    FOREIGN KEY (organization_id, project_id, environment, definition_id, version)
        REFERENCES flektor_workflow_registry (
            organization_id,
            project_id,
            environment,
            definition_id,
            version
        ) ON DELETE CASCADE
);

CREATE TABLE flektor_workflow_registry_tag_history (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    definition_id TEXT NOT NULL,
    tag TEXT NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    previous_version TEXT,
    current_version TEXT NOT NULL,
    actor TEXT NOT NULL,
    reason TEXT NOT NULL,
    changed_at TIMESTAMPTZ NOT NULL,
    command_id TEXT NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, definition_id, tag, revision),
    FOREIGN KEY (organization_id, project_id, environment, definition_id, current_version)
        REFERENCES flektor_workflow_registry (
            organization_id,
            project_id,
            environment,
            definition_id,
            version
        ) ON DELETE CASCADE
);

CREATE INDEX flektor_workflow_registry_tag_history_recent_idx
    ON flektor_workflow_registry_tag_history (
        organization_id,
        project_id,
        environment,
        definition_id,
        tag,
        revision DESC
    );
