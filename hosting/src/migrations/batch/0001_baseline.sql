CREATE TABLE flektor_batch_recovery_batches (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    batch_id TEXT NOT NULL,
    principal TEXT NOT NULL,
    command_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    preview_id TEXT NOT NULL,
    preview_digest TEXT NOT NULL,
    selector JSONB NOT NULL,
    action JSONB NOT NULL,
    state TEXT NOT NULL,
    total BIGINT NOT NULL,
    eligible BIGINT NOT NULL,
    restarted BIGINT NOT NULL DEFAULT 0,
    skipped BIGINT NOT NULL DEFAULT 0,
    conflicts BIGINT NOT NULL DEFAULT 0,
    ineligible BIGINT NOT NULL DEFAULT 0,
    failed BIGINT NOT NULL DEFAULT 0,
    consecutive_failures BIGINT NOT NULL DEFAULT 0,
    revision BIGINT NOT NULL DEFAULT 1,
    lease_owner TEXT,
    lease_fence BIGINT NOT NULL DEFAULT 0,
    lease_expires_at TIMESTAMPTZ,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    principal_context JSONB,
    deadline_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, batch_id),
    UNIQUE (organization_id, project_id, environment, command_id),
    CHECK ((length(batch_id) >= 1) AND (length(batch_id) <= 128)),
    CHECK ((eligible + ineligible) = total),
    CHECK ((lease_owner IS NULL) = (lease_expires_at IS NULL)),
    CHECK ((length(command_id) >= 1) AND (length(command_id) <= 128)),
    CHECK (conflicts >= 0),
    CHECK (consecutive_failures >= 0),
    CHECK (eligible >= 0),
    CHECK (failed >= 0),
    CHECK (length(fingerprint) = 71),
    CHECK (ineligible >= 0),
    CHECK (lease_fence >= 0),
    CHECK (length(preview_digest) = 71),
    CHECK ((length(principal) >= 1) AND (length(principal) <= 256)),
    CHECK ((principal_context IS NULL) OR ((jsonb_typeof(principal_context) = 'object')
        AND (jsonb_typeof((principal_context -> 'subject')) = 'string')
        AND ((length((principal_context ->> 'subject')) >= 1)
        AND (length((principal_context ->> 'subject')) <= 256))
        AND (jsonb_typeof((principal_context -> 'kind')) = 'string')
        AND ((principal_context ->> 'kind') = ANY (ARRAY['system', 'user', 'service', 'delegated']))
        AND (((principal_context -> 'onBehalfOf') IS NULL)
        OR ((jsonb_typeof((principal_context -> 'onBehalfOf')) = 'string')
        AND ((length((principal_context ->> 'onBehalfOf')) >= 1)
        AND (length((principal_context ->> 'onBehalfOf')) <= 256)))))),
    CHECK (restarted >= 0),
    CHECK (revision > 0),
    CHECK (skipped >= 0),
    CHECK (state IN ('running', 'paused', 'tripped', 'completed', 'cancelled')),
    CHECK (total >= 0)
);

CREATE INDEX flektor_batch_recovery_batches_startup_idx
    ON flektor_batch_recovery_batches (updated_at, batch_id)
    WHERE (state = 'running') AND (principal_context IS NOT NULL);

CREATE INDEX flektor_batch_recovery_batches_state_idx
    ON flektor_batch_recovery_batches (organization_id, project_id, environment, state, updated_at);

CREATE TABLE flektor_batch_recovery_commands (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    command_id TEXT NOT NULL,
    batch_id TEXT NOT NULL,
    fingerprint TEXT NOT NULL,
    receipt JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, command_id),
    CHECK ((length(command_id) >= 1) AND (length(command_id) <= 128)),
    CHECK (length(fingerprint) = 71),
    FOREIGN KEY (organization_id, project_id, environment, batch_id)
        REFERENCES flektor_batch_recovery_batches (organization_id, project_id, environment, batch_id)
        ON DELETE CASCADE
);

CREATE TABLE flektor_batch_recovery_previews (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    preview_id TEXT NOT NULL,
    action JSONB NOT NULL,
    digest TEXT,
    expires_at TIMESTAMPTZ NOT NULL,
    total BIGINT NOT NULL DEFAULT 0,
    eligible BIGINT NOT NULL DEFAULT 0,
    ineligible BIGINT NOT NULL DEFAULT 0,
    indexed_through BIGINT,
    read_at TIMESTAMPTZ,
    lag_ms BIGINT,
    completed BOOLEAN NOT NULL DEFAULT false,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    selector JSONB NOT NULL DEFAULT '{}'::jsonb,
    by_plan_class JSONB NOT NULL DEFAULT '{}'::jsonb,
    PRIMARY KEY (organization_id, project_id, environment, preview_id),
    CHECK ((completed = false) OR ((digest IS NOT NULL) AND (indexed_through IS NOT NULL)
        AND (read_at IS NOT NULL) AND (lag_ms IS NOT NULL))),
    CHECK ((completed = false) OR (total = (eligible + ineligible))),
    CHECK (eligible >= 0),
    CHECK (ineligible >= 0),
    CHECK ((length(preview_id) >= 1) AND (length(preview_id) <= 128)),
    CHECK (total >= 0)
);

CREATE INDEX flektor_batch_recovery_previews_expiry_idx
    ON flektor_batch_recovery_previews (organization_id, project_id, environment, expires_at);

CREATE TABLE flektor_batch_recovery_audit_events (
    event_id BIGINT NOT NULL GENERATED ALWAYS AS IDENTITY,
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    batch_id TEXT NOT NULL,
    command_id TEXT NOT NULL,
    principal TEXT NOT NULL,
    event_kind TEXT NOT NULL,
    execution_id TEXT,
    run_id TEXT,
    outcome TEXT,
    error_code TEXT,
    occurred_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (event_id),
    CHECK ((execution_id IS NULL) = (run_id IS NULL)),
    CONSTRAINT flektor_batch_recovery_audit_events_event_kind_check CHECK (event_kind IN ('batch_started', 'batch_paused', 'batch_resumed', 'batch_cancelled', 'batch_tripped', 'batch_completed', 'item_completed')),
    FOREIGN KEY (organization_id, project_id, environment, batch_id)
        REFERENCES flektor_batch_recovery_batches (organization_id, project_id, environment, batch_id)
        ON DELETE CASCADE
);

CREATE INDEX flektor_batch_recovery_audit_scope_idx
    ON flektor_batch_recovery_audit_events (organization_id, project_id, environment, batch_id, event_id);

CREATE TABLE flektor_batch_recovery_batch_items (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    batch_id TEXT NOT NULL,
    ordinal BIGINT NOT NULL,
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    observed_revision BIGINT NOT NULL,
    eligible BOOLEAN NOT NULL,
    reason TEXT,
    action JSONB,
    warnings JSONB NOT NULL DEFAULT '[]'::jsonb,
    outcome TEXT NOT NULL,
    error_code TEXT,
    plan_class TEXT,
    migration_receipt_id TEXT,
    blocker_codes JSONB NOT NULL DEFAULT '[]'::jsonb,
    unblocks_at TIMESTAMPTZ,
    PRIMARY KEY (organization_id, project_id, environment, batch_id, ordinal),
    UNIQUE (organization_id, project_id, environment, batch_id, execution_id, run_id),
    CHECK (((eligible = true) AND (reason IS NULL) AND (action IS NOT NULL)) OR ((eligible = false)
        AND (reason IS NOT NULL))),
    CHECK (((outcome IN ('pending', 'processing')) AND (eligible = true))
        OR ((outcome = 'ineligible') AND (eligible = false))
        OR (outcome NOT IN ('pending', 'processing', 'ineligible'))),
    CHECK (observed_revision >= 0),
    CHECK (ordinal >= 0),
    CONSTRAINT flektor_batch_recovery_batch_items_outcome_check CHECK (outcome IN ('pending', 'processing', 'restarted', 'migrated', 'cancelled', 'terminated', 'blocked', 'skipped', 'conflict', 'ineligible', 'failed')),
    CHECK ((reason IS NULL)
        OR (reason IN ('purged', 'stateless', 'active_lease', 'revision_changed', 'version_not_registered', 'no_reusable_prefix', 'not_failed'))),
    FOREIGN KEY (organization_id, project_id, environment, batch_id)
        REFERENCES flektor_batch_recovery_batches (organization_id, project_id, environment, batch_id)
        ON DELETE CASCADE
);

CREATE INDEX flektor_batch_recovery_batch_items_pending_idx
    ON flektor_batch_recovery_batch_items (organization_id, project_id, environment, batch_id, ordinal)
    WHERE outcome IN ('pending', 'processing');

CREATE TABLE flektor_batch_recovery_preview_items (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    preview_id TEXT NOT NULL,
    ordinal BIGINT NOT NULL,
    execution_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    observed_revision BIGINT NOT NULL,
    eligible BOOLEAN NOT NULL,
    reason TEXT,
    action JSONB,
    warnings JSONB NOT NULL DEFAULT '[]'::jsonb,
    plan_class TEXT,
    blocker_codes JSONB NOT NULL DEFAULT '[]'::jsonb,
    unblocks_at TIMESTAMPTZ,
    PRIMARY KEY (organization_id, project_id, environment, preview_id, ordinal),
    UNIQUE (organization_id, project_id, environment, preview_id, execution_id, run_id),
    CHECK (((eligible = true) AND (reason IS NULL) AND (action IS NOT NULL)) OR ((eligible = false)
        AND (reason IS NOT NULL))),
    CHECK (observed_revision >= 0),
    CHECK (ordinal >= 0),
    CHECK ((reason IS NULL)
        OR (reason IN ('purged', 'stateless', 'active_lease', 'revision_changed', 'version_not_registered', 'no_reusable_prefix', 'not_failed'))),
    FOREIGN KEY (organization_id, project_id, environment, preview_id)
        REFERENCES flektor_batch_recovery_previews (organization_id, project_id, environment, preview_id)
        ON DELETE CASCADE
);
