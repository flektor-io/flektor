CREATE TABLE flektor_state_scopes (
    scope_key TEXT NOT NULL,
    revision BIGINT NOT NULL,
    PRIMARY KEY (scope_key),
    CHECK (revision >= 0)
);

CREATE TABLE flektor_state_entries (
    scope_key TEXT NOT NULL,
    key_json TEXT NOT NULL,
    namespace_order SMALLINT NOT NULL,
    namespace_id TEXT NOT NULL,
    key_name TEXT NOT NULL,
    value_json JSONB NOT NULL,
    revision BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (scope_key, key_json),
    CHECK ((namespace_order >= 0) AND (namespace_order <= 2)),
    CHECK (revision > 0),
    FOREIGN KEY (scope_key) REFERENCES flektor_state_scopes (scope_key) ON DELETE CASCADE
);

CREATE INDEX flektor_state_entries_scope_order_idx
    ON flektor_state_entries (scope_key, namespace_order, namespace_id, key_name);
