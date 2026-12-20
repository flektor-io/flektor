CREATE INDEX flektor_executions_event_catalog_scope_idx
    ON flektor_executions (project_id, environment)
    WHERE definition_json ? 'event_catalog';

CREATE INDEX flektor_executions_event_catalog_events_gin_idx
    ON flektor_executions USING GIN
        ((definition_json #> '{event_catalog,catalog,events}') jsonb_path_ops)
    WHERE definition_json ? 'event_catalog';

CREATE INDEX flektor_event_ingress_buffer_match_idx
    ON flektor_event_ingress_events
        (namespace, environment, (request_json #>> '{event,eventType}'),
         (request_json #>> '{event,correlationKey}'), expires_at, event_id)
    WHERE buffered;
