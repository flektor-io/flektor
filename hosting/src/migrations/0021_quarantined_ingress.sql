CREATE TABLE flektor_quarantined_ingress (
    quarantine_id TEXT PRIMARY KEY,
    organization_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    binding_id TEXT NOT NULL,
    binding_revision BIGINT NOT NULL CHECK (binding_revision > 0),
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL CHECK (partition_id >= 0),
    kafka_offset BIGINT NOT NULL CHECK (kafka_offset >= 0),
    poison_code TEXT NOT NULL CHECK (poison_code IN (
        'INVALID_ENVELOPE', 'SCHEMA_MISMATCH', 'PAYLOAD_TOO_LARGE',
        'DIGEST_CONFLICT', 'UNDECODABLE'
    )),
    payload_digest TEXT NOT NULL,
    payload_size BIGINT NOT NULL CHECK (payload_size >= 0),
    payload_reference TEXT NOT NULL,
    payload BYTEA,
    payload_expires_at TIMESTAMPTZ NOT NULL,
    quarantined_at TIMESTAMPTZ NOT NULL,
    reprocess_state TEXT NOT NULL DEFAULT 'quarantined' CHECK (
        reprocess_state IN ('quarantined', 'reprocessed', 'failed')
    ),
    last_failure_code TEXT,
    last_reprocessed_at TIMESTAMPTZ,
    UNIQUE (
        organization_id, project_id, environment, binding_id,
        topic, partition_id, kafka_offset
    ),
    CHECK ((reprocess_state = 'failed') = (last_failure_code IS NOT NULL))
);

CREATE INDEX flektor_quarantined_ingress_expiry_idx
    ON flektor_quarantined_ingress (payload_expires_at, quarantine_id)
    WHERE payload IS NOT NULL;

CREATE INDEX flektor_quarantined_ingress_state_idx
    ON flektor_quarantined_ingress (
        organization_id, project_id, environment, reprocess_state, quarantined_at
    );
