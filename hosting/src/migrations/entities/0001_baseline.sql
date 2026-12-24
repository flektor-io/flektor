CREATE TABLE flektor_entities (
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    namespace TEXT NOT NULL,
    environment TEXT NOT NULL,
    service TEXT NOT NULL,
    entity_key TEXT NOT NULL,
    revision BIGINT NOT NULL,
    entity_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (organization_id, project_id, namespace, environment, service, entity_key),
    CHECK (revision >= 0)
);

CREATE INDEX flektor_entities_inbox_command_idx
    ON flektor_entities USING gin (((entity_json -> 'inbox')));

CREATE TABLE flektor_entity_command_outbox (
    event_id TEXT NOT NULL,
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    namespace TEXT NOT NULL,
    environment TEXT NOT NULL,
    service TEXT NOT NULL,
    entity_key TEXT NOT NULL,
    record_json JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (event_id),
    FOREIGN KEY (organization_id, project_id, namespace, environment, service, entity_key)
        REFERENCES flektor_entities (organization_id, project_id, namespace, environment, service, entity_key)
        ON DELETE CASCADE
);

CREATE INDEX flektor_entity_command_outbox_delivery_idx
    ON flektor_entity_command_outbox (created_at, event_id);
