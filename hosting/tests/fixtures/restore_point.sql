INSERT INTO flektor_storage_backup_points
    (backup_id, wal_lsn, module_versions, captured_at)
SELECT 'restore-fixture-v1', pg_current_wal_lsn()::text,
    (SELECT jsonb_object_agg(module, version) FROM flektor_schema_migrations), clock_timestamp();
