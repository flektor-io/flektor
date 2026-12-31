CREATE TABLE flektor_audit_sequences (
    tenant_id TEXT NOT NULL,
    last_sequence BIGINT NOT NULL,
    PRIMARY KEY (tenant_id),
    CHECK (last_sequence >= 0)
);

CREATE TABLE flektor_audit_events (
    tenant_id TEXT NOT NULL,
    sequence BIGINT NOT NULL,
    event_type TEXT NOT NULL,
    resource_type TEXT NOT NULL,
    resource_id TEXT NOT NULL,
    execution_id TEXT,
    run_id TEXT,
    -- Canonical UTC RFC 3339 with nine fractional digits, so byte order is time order.
    occurred_at TEXT COLLATE "C" NOT NULL,
    event_json TEXT NOT NULL,
    PRIMARY KEY (tenant_id, sequence),
    CHECK (sequence > 0)
);

CREATE INDEX flektor_audit_events_resource_idx
    ON flektor_audit_events (tenant_id, resource_type, resource_id, sequence);

CREATE INDEX flektor_audit_events_execution_idx
    ON flektor_audit_events (tenant_id, execution_id, run_id, sequence);

CREATE INDEX flektor_audit_events_type_idx
    ON flektor_audit_events (tenant_id, event_type, sequence);

CREATE INDEX flektor_audit_events_occurred_idx
    ON flektor_audit_events (tenant_id, occurred_at, sequence);

CREATE TABLE flektor_audit_keys (
    tenant_id TEXT NOT NULL,
    producer_id TEXT NOT NULL,
    event_key TEXT NOT NULL,
    content_digest BYTEA NOT NULL,
    event_id TEXT NOT NULL,
    sequence BIGINT NOT NULL,
    PRIMARY KEY (tenant_id, producer_id, event_key)
);

CREATE FUNCTION flektor_audit_reject_mutation() RETURNS trigger LANGUAGE plpgsql AS $reject$
BEGIN
    RAISE EXCEPTION 'flektor business audit records are append-only';
END
$reject$;

CREATE TRIGGER flektor_audit_events_append_only
    BEFORE UPDATE OR DELETE OR TRUNCATE ON flektor_audit_events
    FOR EACH STATEMENT EXECUTE FUNCTION flektor_audit_reject_mutation();

CREATE TRIGGER flektor_audit_keys_append_only
    BEFORE UPDATE OR DELETE OR TRUNCATE ON flektor_audit_keys
    FOR EACH STATEMENT EXECUTE FUNCTION flektor_audit_reject_mutation();
