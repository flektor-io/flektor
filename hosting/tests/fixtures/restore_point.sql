INSERT INTO flektor_storage_backup_points
    (backup_id, wal_lsn, schema_version, captured_at)
SELECT 'restore-fixture-v1', pg_current_wal_lsn()::text, MAX(version), clock_timestamp()
FROM flektor_schema_migrations;
