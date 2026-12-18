CREATE INDEX IF NOT EXISTS flektor_flow_control_releases_acknowledged_idx
    ON flektor_flow_control_releases (acknowledged_at, execution_id, run_id, transition_id)
    WHERE acknowledged_at IS NOT NULL;

CREATE INDEX IF NOT EXISTS flektor_visibility_index_updates_indexed_idx
    ON flektor_visibility_index_updates (indexed_at, organization_id, project_id, environment, sequence)
    WHERE indexed_at IS NOT NULL;
