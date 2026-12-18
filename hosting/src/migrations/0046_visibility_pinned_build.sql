ALTER TABLE flektor_execution_index
    ADD COLUMN pinned_workflow_version TEXT,
    ADD COLUMN pinned_build_id TEXT;

UPDATE flektor_execution_index AS visibility
SET pinned_workflow_version = visibility.workflow_version,
    pinned_build_id = execution.view_json #>> '{pins,deployment,buildId}'
FROM flektor_executions AS execution
WHERE execution.organization_id = visibility.organization_id
  AND execution.project_id = visibility.project_id
  AND execution.environment = visibility.environment
  AND execution.execution_id = visibility.execution_id
  AND execution.run_id = visibility.run_id;

UPDATE flektor_execution_index
SET pinned_workflow_version = workflow_version
WHERE pinned_workflow_version IS NULL;

ALTER TABLE flektor_execution_index
    ALTER COLUMN pinned_workflow_version SET NOT NULL;
