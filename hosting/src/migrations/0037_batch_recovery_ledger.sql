CREATE TABLE flektor_batch_recovery_batches (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    batch_id TEXT NOT NULL CHECK (length(batch_id) BETWEEN 1 AND 128),
    principal TEXT NOT NULL CHECK (length(principal) BETWEEN 1 AND 256),
    command_id TEXT NOT NULL CHECK (length(command_id) BETWEEN 1 AND 128),
    fingerprint TEXT NOT NULL CHECK (length(fingerprint) = 71),
    preview_id TEXT NOT NULL,
    preview_digest TEXT NOT NULL CHECK (length(preview_digest) = 71),
    selector JSONB NOT NULL,
    action TEXT NOT NULL CHECK (action IN ('rerun_from_failed_node', 'restart_as_new')),
    state TEXT NOT NULL CHECK (state IN ('running', 'paused', 'tripped', 'completed', 'cancelled')),
    total BIGINT NOT NULL CHECK (total >= 0),
    eligible BIGINT NOT NULL CHECK (eligible >= 0),
    restarted BIGINT NOT NULL DEFAULT 0 CHECK (restarted >= 0),
    skipped BIGINT NOT NULL DEFAULT 0 CHECK (skipped >= 0),
    conflicts BIGINT NOT NULL DEFAULT 0 CHECK (conflicts >= 0),
    ineligible BIGINT NOT NULL DEFAULT 0 CHECK (ineligible >= 0),
    failed BIGINT NOT NULL DEFAULT 0 CHECK (failed >= 0),
    consecutive_failures BIGINT NOT NULL DEFAULT 0 CHECK (consecutive_failures >= 0),
    revision BIGINT NOT NULL DEFAULT 1 CHECK (revision > 0),
    lease_owner TEXT,
    lease_fence BIGINT NOT NULL DEFAULT 0 CHECK (lease_fence >= 0),
    lease_expires_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, batch_id),
    UNIQUE (organization_id, project_id, environment, command_id),
    CHECK (eligible + ineligible = total),
    CHECK ((lease_owner IS NULL) = (lease_expires_at IS NULL))
);

CREATE INDEX flektor_batch_recovery_batches_state_idx
    ON flektor_batch_recovery_batches (organization_id, project_id, environment, state, updated_at);

CREATE TABLE flektor_batch_recovery_batch_items (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    batch_id TEXT NOT NULL,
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
    outcome TEXT NOT NULL CHECK (outcome IN (
        'pending', 'processing', 'restarted', 'skipped', 'conflict', 'ineligible', 'failed'
    )),
    error_code TEXT,
    PRIMARY KEY (organization_id, project_id, environment, batch_id, ordinal),
    UNIQUE (organization_id, project_id, environment, batch_id, execution_id, run_id),
    FOREIGN KEY (organization_id, project_id, environment, batch_id)
        REFERENCES flektor_batch_recovery_batches (
            organization_id, project_id, environment, batch_id
        ) ON DELETE CASCADE,
    CHECK ((eligible = TRUE AND reason IS NULL AND action IS NOT NULL)
        OR (eligible = FALSE AND reason IS NOT NULL)),
    CHECK ((outcome IN ('pending', 'processing') AND eligible = TRUE)
        OR (outcome = 'ineligible' AND eligible = FALSE)
        OR (outcome NOT IN ('pending', 'processing', 'ineligible')))
);

CREATE INDEX flektor_batch_recovery_batch_items_pending_idx
    ON flektor_batch_recovery_batch_items (organization_id, project_id, environment, batch_id, ordinal)
    WHERE outcome IN ('pending', 'processing');

CREATE TABLE flektor_batch_recovery_commands (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    command_id TEXT NOT NULL CHECK (length(command_id) BETWEEN 1 AND 128),
    batch_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL CHECK (length(fingerprint) = 71),
    receipt JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, command_id),
    FOREIGN KEY (organization_id, project_id, environment, batch_id)
        REFERENCES flektor_batch_recovery_batches (
            organization_id, project_id, environment, batch_id
        ) ON DELETE CASCADE
);

CREATE TABLE flektor_batch_recovery_audit_events (
    event_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    batch_id TEXT NOT NULL,
    command_id TEXT NOT NULL,
    principal TEXT NOT NULL,
    event_kind TEXT NOT NULL CHECK (event_kind IN (
        'batch_started', 'batch_paused', 'batch_resumed', 'batch_cancelled', 'batch_tripped',
        'item_completed'
    )),
    execution_id TEXT,
    run_id TEXT,
    outcome TEXT,
    error_code TEXT,
    occurred_at TIMESTAMPTZ NOT NULL,
    FOREIGN KEY (organization_id, project_id, environment, batch_id)
        REFERENCES flektor_batch_recovery_batches (
            organization_id, project_id, environment, batch_id
        ) ON DELETE CASCADE,
    CHECK ((execution_id IS NULL) = (run_id IS NULL))
);

CREATE INDEX flektor_batch_recovery_audit_scope_idx
    ON flektor_batch_recovery_audit_events (
        organization_id, project_id, environment, batch_id, event_id
    );
