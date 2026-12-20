ALTER TABLE flektor_visibility_scopes
    ADD COLUMN schema_revision BIGINT NOT NULL DEFAULT 0 CHECK (schema_revision >= 0);
