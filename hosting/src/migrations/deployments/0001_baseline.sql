CREATE TABLE flektor_deployments (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    deployment_name TEXT NOT NULL,
    revision BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, deployment_name),
    CHECK (revision > 0)
);

CREATE TABLE flektor_deployment_builds (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    deployment_name TEXT NOT NULL,
    build_id TEXT NOT NULL,
    contract_digest TEXT NOT NULL,
    state TEXT NOT NULL,
    revision BIGINT NOT NULL,
    build_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, deployment_name, build_id),
    UNIQUE (organization_id, project_id, environment, build_id),
    CHECK (revision > 0),
    CHECK (state IN ('registered', 'ready', 'draining', 'retired')),
    FOREIGN KEY (organization_id, project_id, environment, deployment_name)
        REFERENCES flektor_deployments (organization_id, project_id, environment, deployment_name)
        ON DELETE CASCADE
);

CREATE INDEX flektor_deployment_builds_scope_state_idx
    ON flektor_deployment_builds (organization_id, project_id, environment, deployment_name, state, build_id);

CREATE TABLE flektor_rollout_policies (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    workflow_id TEXT NOT NULL,
    revision BIGINT NOT NULL,
    policy_json JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, workflow_id),
    CHECK (revision > 0)
);

CREATE TABLE flektor_worker_placements (
    worker_id TEXT NOT NULL,
    generation BIGINT NOT NULL,
    state TEXT NOT NULL,
    last_observed_at TIMESTAMPTZ NOT NULL,
    descriptor_json JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    engine_instance_id TEXT,
    engine_epoch BIGINT,
    PRIMARY KEY (worker_id),
    CONSTRAINT flektor_worker_placements_engine_membership_check CHECK (((engine_instance_id IS NULL)
        AND (engine_epoch IS NULL)) OR ((engine_instance_id IS NOT NULL)
        AND (engine_instance_id <> '') AND (engine_epoch IS NOT NULL) AND (engine_epoch > 0))),
    CHECK (generation > 0),
    CHECK (state IN ('active', 'draining', 'unavailable', 'stale'))
);

CREATE INDEX flektor_worker_placements_membership_idx
    ON flektor_worker_placements (engine_instance_id, engine_epoch, state, worker_id);

CREATE INDEX flektor_worker_placements_observed_idx
    ON flektor_worker_placements (state, last_observed_at, worker_id);

CREATE TABLE flektor_deployment_workers (
    worker_id TEXT NOT NULL,
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    deployment_name TEXT NOT NULL,
    build_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    engine_instance_id TEXT NOT NULL,
    engine_epoch BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (worker_id),
    CHECK (engine_epoch > 0),
    FOREIGN KEY (organization_id, project_id, environment, deployment_name, build_id)
        REFERENCES flektor_deployment_builds (organization_id, project_id, environment, deployment_name, build_id)
        ON DELETE CASCADE,
    FOREIGN KEY (worker_id) REFERENCES flektor_worker_placements (worker_id) ON DELETE CASCADE
);

CREATE INDEX flektor_deployment_workers_build_idx
    ON flektor_deployment_workers (organization_id, project_id, environment, deployment_name, build_id, worker_id);
