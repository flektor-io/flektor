CREATE TABLE flektor_workflow_registry (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    definition_id TEXT NOT NULL,
    version TEXT NOT NULL,
    version_major BIGINT NOT NULL CHECK (version_major >= 0),
    version_minor BIGINT NOT NULL CHECK (version_minor >= 0),
    version_patch BIGINT NOT NULL CHECK (version_patch >= 0),
    record_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (organization_id, project_id, environment, definition_id, version)
);

CREATE INDEX flektor_workflow_registry_latest_idx
    ON flektor_workflow_registry (
        organization_id,
        project_id,
        environment,
        definition_id,
        version_major DESC,
        version_minor DESC,
        version_patch DESC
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
        REFERENCES flektor_workflow_registry (
            organization_id,
            project_id,
            environment,
            definition_id,
            version
        ) ON DELETE CASCADE
);

CREATE INDEX flektor_workflow_registry_tag_version_idx
    ON flektor_workflow_registry_tags (
        organization_id,
        project_id,
        environment,
        definition_id,
        version
    );
