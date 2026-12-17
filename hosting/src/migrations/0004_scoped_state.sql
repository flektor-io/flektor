CREATE TABLE flektor_state_scopes (
    scope_key TEXT PRIMARY KEY,
    revision BIGINT NOT NULL CHECK (revision >= 0)
);

CREATE TABLE flektor_state_key_revisions (
    scope_key TEXT NOT NULL REFERENCES flektor_state_scopes(scope_key) ON DELETE CASCADE,
    key_json TEXT NOT NULL,
    namespace_order SMALLINT NOT NULL CHECK (namespace_order BETWEEN 0 AND 2),
    namespace_id TEXT COLLATE "C" NOT NULL,
    key_name TEXT COLLATE "C" NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    PRIMARY KEY (scope_key, key_json)
);

CREATE INDEX flektor_state_key_revisions_namespace_idx
    ON flektor_state_key_revisions (scope_key, namespace_order, namespace_id, key_name);

CREATE TABLE flektor_state_entries (
    scope_key TEXT NOT NULL,
    key_json TEXT NOT NULL,
    namespace_order SMALLINT NOT NULL CHECK (namespace_order BETWEEN 0 AND 2),
    namespace_id TEXT COLLATE "C" NOT NULL,
    key_name TEXT COLLATE "C" NOT NULL,
    value_json JSONB NOT NULL,
    revision BIGINT NOT NULL CHECK (revision > 0),
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (scope_key, key_json),
    FOREIGN KEY (scope_key, key_json)
        REFERENCES flektor_state_key_revisions(scope_key, key_json) ON DELETE CASCADE
);

CREATE INDEX flektor_state_entries_scope_order_idx
    ON flektor_state_entries (scope_key, namespace_order, namespace_id, key_name);
