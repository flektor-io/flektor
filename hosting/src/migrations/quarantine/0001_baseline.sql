CREATE TABLE flektor_quarantined_ingress (
    quarantine_id TEXT NOT NULL,
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    binding_id TEXT NOT NULL,
    binding_revision BIGINT NOT NULL,
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    poison_code TEXT NOT NULL,
    payload_digest TEXT NOT NULL,
    payload_size BIGINT NOT NULL,
    payload_reference TEXT NOT NULL,
    payload BYTEA,
    payload_expires_at TIMESTAMPTZ NOT NULL,
    quarantined_at TIMESTAMPTZ NOT NULL,
    reprocess_state TEXT NOT NULL DEFAULT 'quarantined',
    last_failure_code TEXT,
    last_reprocessed_at TIMESTAMPTZ,
    reprocess_revision BIGINT NOT NULL DEFAULT 0,
    reprocess_command_id TEXT,
    PRIMARY KEY (quarantine_id),
    UNIQUE (organization_id, project_id, environment, binding_id, topic, partition_id, kafka_offset),
    CHECK (binding_revision > 0),
    CHECK ((reprocess_state = 'failed') = (last_failure_code IS NOT NULL)),
    CHECK (kafka_offset >= 0),
    CHECK (partition_id >= 0),
    CHECK (payload_size >= 0),
    CHECK (poison_code IN ('INVALID_ENVELOPE', 'SCHEMA_MISMATCH', 'PAYLOAD_TOO_LARGE', 'DIGEST_CONFLICT', 'UNDECODABLE')),
    CHECK (reprocess_revision >= 0),
    CONSTRAINT flektor_quarantined_ingress_reprocess_state_check CHECK (reprocess_state IN ('quarantined', 'processing', 'reprocessed', 'failed'))
);

CREATE INDEX flektor_quarantined_ingress_expiry_idx
    ON flektor_quarantined_ingress (payload_expires_at, quarantine_id)
    WHERE payload IS NOT NULL;

CREATE INDEX flektor_quarantined_ingress_reprocess_command_idx
    ON flektor_quarantined_ingress (reprocess_command_id, quarantine_id)
    WHERE reprocess_command_id IS NOT NULL;

CREATE INDEX flektor_quarantined_ingress_state_idx
    ON flektor_quarantined_ingress (organization_id, project_id, environment, reprocess_state, quarantined_at);
