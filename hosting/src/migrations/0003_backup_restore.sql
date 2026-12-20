CREATE TABLE flektor_storage_backup_points (
    backup_id TEXT PRIMARY KEY,
    wal_lsn TEXT NOT NULL,
    schema_version BIGINT NOT NULL,
    captured_at TIMESTAMPTZ NOT NULL,
    restored_at TIMESTAMPTZ,
    reconciled_at TIMESTAMPTZ
);
