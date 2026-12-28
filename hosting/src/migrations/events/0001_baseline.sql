CREATE TABLE flektor_source_bindings (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    binding_id TEXT NOT NULL,
    revision BIGINT NOT NULL,
    enabled BOOLEAN NOT NULL,
    record_json JSONB NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, environment, binding_id),
    CHECK (revision > 0)
);

CREATE INDEX flektor_source_bindings_enabled_idx
    ON flektor_source_bindings (organization_id, project_id, environment, binding_id) WHERE enabled;

-- organization_id is empty when the publisher did not state its organization.
CREATE TABLE flektor_event_ingress_events (
    namespace TEXT NOT NULL,
    environment TEXT NOT NULL,
    organization_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    source_key TEXT,
    request_digest TEXT NOT NULL,
    request_json JSONB NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    buffered BOOLEAN NOT NULL DEFAULT true,
    PRIMARY KEY (namespace, environment, organization_id, event_id)
);

CREATE INDEX flektor_event_ingress_buffer_idx
    ON flektor_event_ingress_events (namespace, environment, expires_at, event_id) WHERE buffered;

CREATE INDEX flektor_event_ingress_buffer_match_idx
    ON flektor_event_ingress_events (namespace, environment, ((request_json #>> '{event,eventType}'::text[])), ((request_json #>> '{event,correlationKey}'::text[])), expires_at, event_id) WHERE buffered;

CREATE UNIQUE INDEX flektor_event_ingress_source_idx
    ON flektor_event_ingress_events (namespace, environment, organization_id, source_key)
    WHERE source_key IS NOT NULL;

-- Event wakes are durable work items and may outlive the event-ID deduplication window. They keep their
-- snapshots after the event row expires, so queued delivery can still settle.
CREATE TABLE flektor_event_ingress_wakes (
    delivery_id TEXT NOT NULL,
    namespace TEXT NOT NULL,
    environment TEXT NOT NULL,
    organization_id TEXT NOT NULL,
    event_id TEXT NOT NULL,
    wake_json JSONB NOT NULL,
    state TEXT NOT NULL,
    lease_expires_at TIMESTAMPTZ,
    PRIMARY KEY (delivery_id),
    CHECK (state IN ('pending', 'leased', 'delivered'))
);

CREATE INDEX flektor_event_ingress_wakes_lease_idx
    ON flektor_event_ingress_wakes (lease_expires_at, delivery_id)
    WHERE state IN ('pending', 'leased');
