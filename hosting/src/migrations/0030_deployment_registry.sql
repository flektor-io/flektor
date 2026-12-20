CREATE TABLE flektor_deployments (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    deployment_name TEXT NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, deployment_name)
);

CREATE TABLE flektor_deployment_builds (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    deployment_name TEXT NOT NULL,
    build_id TEXT NOT NULL,
    contract_digest TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('registered', 'ready', 'draining', 'retired')),
    revision BIGINT NOT NULL CHECK (revision > 0),
    build_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (
        organization_id, project_id, environment, deployment_name, build_id
    ),
    UNIQUE (organization_id, project_id, environment, build_id),
    FOREIGN KEY (organization_id, project_id, environment, deployment_name)
        REFERENCES flektor_deployments (
            organization_id, project_id, environment, deployment_name
        ) ON DELETE CASCADE
);

CREATE INDEX flektor_deployment_builds_scope_state_idx
    ON flektor_deployment_builds (
        organization_id, project_id, environment, deployment_name, state, build_id
    );

CREATE TABLE flektor_deployment_workers (
    worker_id TEXT PRIMARY KEY REFERENCES flektor_worker_placements(worker_id) ON DELETE CASCADE,
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    deployment_name TEXT NOT NULL,
    build_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    engine_instance_id TEXT NOT NULL,
    engine_epoch BIGINT NOT NULL CHECK (engine_epoch > 0),
    updated_at TIMESTAMPTZ NOT NULL,
    FOREIGN KEY (
        organization_id, project_id, environment, deployment_name, build_id
    ) REFERENCES flektor_deployment_builds (
        organization_id, project_id, environment, deployment_name, build_id
    ) ON DELETE CASCADE
);

CREATE INDEX flektor_deployment_workers_build_idx
    ON flektor_deployment_workers (
        organization_id, project_id, environment, deployment_name, build_id, worker_id
    );

CREATE TABLE flektor_rollout_policies (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    workflow_id TEXT NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    policy_json JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, workflow_id)
);

CREATE TABLE flektor_rollout_command_receipts (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    command_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    receipt_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, command_id)
);
