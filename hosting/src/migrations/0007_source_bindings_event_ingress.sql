CREATE TABLE flektor_source_bindings (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    binding_id TEXT NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    enabled BOOLEAN NOT NULL,
    record_json JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, binding_id)
);

CREATE INDEX flektor_source_bindings_enabled_idx
    ON flektor_source_bindings (organization_id, project_id, environment, binding_id)
    WHERE enabled;

CREATE TABLE flektor_event_ingress_events (
    namespace TEXT NOT NULL,
    environment TEXT NOT NULL,
    event_id TEXT NOT NULL,
    source_key TEXT,
    request_digest TEXT NOT NULL,
    request_json JSONB NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    buffered BOOLEAN NOT NULL DEFAULT TRUE,
    PRIMARY KEY (namespace, environment, event_id)
);

CREATE UNIQUE INDEX flektor_event_ingress_source_idx
    ON flektor_event_ingress_events (namespace, environment, source_key)
    WHERE source_key IS NOT NULL;

CREATE INDEX flektor_event_ingress_buffer_idx
    ON flektor_event_ingress_events (namespace, environment, expires_at, event_id)
    WHERE buffered;

CREATE TABLE flektor_event_ingress_wakes (
    delivery_id TEXT PRIMARY KEY,
    namespace TEXT NOT NULL,
    environment TEXT NOT NULL,
    event_id TEXT NOT NULL,
    wake_json JSONB NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('pending', 'leased', 'delivered')),
    lease_expires_at TIMESTAMPTZ,
    FOREIGN KEY (namespace, environment, event_id)
        REFERENCES flektor_event_ingress_events(namespace, environment, event_id)
        ON DELETE CASCADE
);

CREATE INDEX flektor_event_ingress_wakes_lease_idx
    ON flektor_event_ingress_wakes (lease_expires_at, delivery_id)
    WHERE state IN ('pending', 'leased');
