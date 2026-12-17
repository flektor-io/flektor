-- Event wakes are durable work items and may outlive the event-ID deduplication window.
-- Keep their snapshots after the event row expires so queued delivery can still settle.
ALTER TABLE flektor_event_ingress_wakes
    DROP CONSTRAINT IF EXISTS flektor_event_ingress_wakes_namespace_environment_event_id_fkey;
