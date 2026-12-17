ALTER TABLE flektor_executions
    ADD COLUMN parent_execution_id TEXT,
    ADD COLUMN parent_run_id TEXT,
    ADD COLUMN workflow_call_child BOOLEAN NOT NULL DEFAULT FALSE,
    ADD CONSTRAINT flektor_executions_workflow_call_parent_pair
        CHECK ((parent_execution_id IS NULL) = (parent_run_id IS NULL));

UPDATE flektor_executions
SET parent_execution_id = view_json #>> '{metadata,parentExecution,executionId}',
    parent_run_id = view_json #>> '{metadata,parentExecution,runId}',
    workflow_call_child = COALESCE(view_json #>> '{metadata,invocationId}', '')
        LIKE 'workflow-call:%';

UPDATE flektor_executions child
SET workflow_call_child = TRUE
FROM flektor_executions parent
WHERE child.organization_id = parent.organization_id
  AND child.project_id = parent.project_id
  AND child.environment = parent.environment
  AND child.parent_execution_id = parent.execution_id
  AND child.parent_run_id = parent.run_id
  AND COALESCE(child.view_json #>> '{metadata,workflowCallDepth}', '0')::integer
      > COALESCE(parent.view_json #>> '{metadata,workflowCallDepth}', '0')::integer;

CREATE INDEX flektor_executions_workflow_call_child_idx
    ON flektor_executions (
        organization_id,
        project_id,
        environment,
        parent_execution_id,
        parent_run_id,
        execution_id,
        run_id
    )
    WHERE workflow_call_child = TRUE AND parent_execution_id IS NOT NULL;
