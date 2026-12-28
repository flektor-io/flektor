use super::runtime::ConnectorKey;
use crate::domain::context::WorkerSelector;
use crate::domain::deployment::RolloutDecision;
use crate::domain::error::CoreError;
use crate::domain::node::{NodeDispatch, NodeDispatchMode};
use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::BTreeSet;

pub const GRAPH_NODE_CONTRACT_KIND: &str = "graph-node-v1";
pub const GRAPH_NODE_ACTIVATION_CAPABILITY: &str = "graph-node-activation-v1";

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GraphNodeTask {
    pub kind: String,
    pub workflow_id: String,
    pub workflow_version: String,
    pub workflow_digest: String,
    pub execution_id: String,
    pub run_id: String,
    pub node_id: String,
    pub node_digest: String,
    pub operation: String,
    pub input: Value,
    pub attempt: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline_at: Option<i64>,
    #[serde(default)]
    pub required_capabilities: BTreeSet<String>,
}

impl GraphNodeTask {
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.kind != GRAPH_NODE_CONTRACT_KIND {
            return Err(CoreError::InvalidCommand {
                reason: format!("unsupported graph node task kind: {}", self.kind),
            });
        }
        for (label, value) in [
            ("workflow_id", self.workflow_id.as_str()),
            ("workflow_version", self.workflow_version.as_str()),
            ("workflow_digest", self.workflow_digest.as_str()),
            ("execution_id", self.execution_id.as_str()),
            ("run_id", self.run_id.as_str()),
            ("node_id", self.node_id.as_str()),
            ("node_digest", self.node_digest.as_str()),
            ("operation", self.operation.as_str()),
        ] {
            if value.trim().is_empty() {
                return Err(CoreError::InvalidCommand {
                    reason: format!("graph node task {label} must not be empty"),
                });
            }
            if value.len() > 1024 {
                return Err(CoreError::InvalidCommand {
                    reason: format!("graph node task {label} is too large"),
                });
            }
        }
        if self.attempt == 0 {
            return Err(CoreError::InvalidCommand {
                reason: "graph node task attempt must be greater than zero".into(),
            });
        }
        if self.required_capabilities.len() > 64 {
            return Err(CoreError::InvalidCommand {
                reason: "graph node task declares too many capabilities".into(),
            });
        }
        for capability in &self.required_capabilities {
            if capability.trim().is_empty() || capability.len() > 128 {
                return Err(CoreError::InvalidCommand {
                    reason: "graph node task capability is invalid".into(),
                });
            }
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GraphNodeError {
    pub code: String,
    pub message: String,
    #[serde(default)]
    pub retryable: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub details: Option<Value>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct GraphNodeResult {
    pub kind: String,
    pub workflow_id: String,
    pub execution_id: String,
    pub run_id: String,
    pub node_id: String,
    pub node_digest: String,
    pub operation: String,
    pub activation_id: String,
    pub fence: u64,
    pub attempt: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<GraphNodeError>,
}

impl GraphNodeResult {
    pub fn validate_for(
        &self,
        task: &GraphNodeTask,
        activation_id: &str,
        fence: u64,
    ) -> Result<(), CoreError> {
        if self.kind != GRAPH_NODE_CONTRACT_KIND
            || self.workflow_id != task.workflow_id
            || self.execution_id != task.execution_id
            || self.run_id != task.run_id
            || self.node_id != task.node_id
            || self.node_digest != task.node_digest
            || self.operation != task.operation
            || self.activation_id != activation_id
            || self.fence != fence
            || self.attempt != task.attempt
        {
            return Err(CoreError::InvalidCommand {
                reason: "graph node completion does not match its task lease".into(),
            });
        }
        if self.output.is_some() == self.error.is_some() {
            return Err(CoreError::InvalidCommand {
                reason: "graph node completion must contain exactly one output or error".into(),
            });
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct GraphNodeActivationRequest {
    pub task: GraphNodeTask,
    pub activation_id: String,
    pub queue: String,
    pub deadline_ms: u64,
    pub required_ports: BTreeSet<String>,
}

impl GraphNodeActivationRequest {
    pub fn from_dispatch(
        task: GraphNodeTask,
        dispatch: Option<&NodeDispatch>,
        placement: Option<&WorkerSelector>,
    ) -> Result<Self, CoreError> {
        task.validate()?;
        let mut required_capabilities = task.required_capabilities.clone();
        let mut required_ports = BTreeSet::new();
        if let Some(dispatch) = dispatch {
            dispatch.validate()?;
            if dispatch.mode != NodeDispatchMode::Remote {
                return Err(CoreError::InvalidCommand {
                    reason: "graph node activation requires remote dispatch".into(),
                });
            }
            required_capabilities.extend(dispatch.capabilities.iter().cloned());
        }
        if let Some(placement) = placement {
            placement.validate()?;
            required_capabilities.extend(
                placement
                    .required_capabilities
                    .iter()
                    .map(|capability| capability.as_str().to_owned()),
            );
            required_ports.extend(placement.required_ports.iter().cloned());
        }
        let mut task = task;
        task.required_capabilities = required_capabilities;
        task.validate()?;
        let activation_id = format!(
            "graph-node:{}:{}:{}:{}",
            task.execution_id, task.run_id, task.node_id, task.attempt
        );
        if activation_id.len() > 256 {
            return Err(CoreError::InvalidCommand {
                reason: "graph node activation identity is too large".into(),
            });
        }
        Ok(Self {
            task,
            activation_id,
            queue: "default".into(),
            deadline_ms: 0,
            required_ports,
        })
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct GraphNodeActivationResponse {
    pub result: GraphNodeResult,
    pub delivery_attempt: u32,
}

#[async_trait]
pub trait GraphNodeActivationPort: Send + Sync {
    async fn activate(
        &self,
        request: GraphNodeActivationRequest,
    ) -> Result<GraphNodeActivationResponse, CoreError>;

    async fn activate_with_deployment_pin(
        &self,
        request: GraphNodeActivationRequest,
        deployment_pin: Option<RolloutDecision>,
    ) -> Result<GraphNodeActivationResponse, CoreError> {
        if deployment_pin.is_some() {
            return Err(CoreError::AdapterNotConfigured {
                adapter: "deployment-pinned graph node activation".into(),
            });
        }
        self.activate(request).await
    }
}

pub struct GraphNodeActivationConnectorKey;

impl ConnectorKey for GraphNodeActivationConnectorKey {
    type Port = dyn GraphNodeActivationPort;

    const NAME: &'static str = "graph_node_activation";
}

pub fn output_map(result: GraphNodeResult) -> Result<Map<String, Value>, CoreError> {
    match result.output {
        Some(Value::Object(output)) => Ok(output),
        Some(output) => Ok(Map::from_iter([(String::from("value"), output)])),
        None => Err(CoreError::InvalidCommand {
            reason: result
                .error
                .map(|error| error.message)
                .unwrap_or_else(|| "remote graph node failed".into()),
        }),
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::{Capability, WorkerSelector};
    use crate::domain::node::{NodeDispatch, NodeDispatchMode};
    use crate::ports::graph_node::{
        GRAPH_NODE_CONTRACT_KIND, GraphNodeActivationRequest, GraphNodeResult, GraphNodeTask,
    };

    use serde_json::json;

    use std::collections::BTreeSet;

    fn task() -> GraphNodeTask {
        GraphNodeTask {
            kind: GRAPH_NODE_CONTRACT_KIND.into(),
            workflow_id: "workflow".into(),
            workflow_version: "1.0.0".into(),
            workflow_digest: "sha256:workflow".into(),
            execution_id: "execution".into(),
            run_id: "run".into(),
            node_id: "fetch".into(),
            node_digest: "sha256:node".into(),
            operation: "FLEKTOR.HTTP:REQUEST".into(),
            input: json!({"url": "http://127.0.0.1/User/1"}),
            attempt: 1,
            deadline_at: Some(1_700_000_000_000),
            required_capabilities: BTreeSet::new(),
        }
    }

    #[test]
    fn task_uses_versioned_camel_case_contract_and_rejects_unknown_fields() {
        let encoded = serde_json::to_value(task()).expect("task serializes");
        assert_eq!(encoded["kind"], GRAPH_NODE_CONTRACT_KIND);
        assert_eq!(encoded["workflowId"], "workflow");
        assert_eq!(encoded["nodeId"], "fetch");
        assert!(
            serde_json::from_value::<GraphNodeTask>(json!({
                "kind": GRAPH_NODE_CONTRACT_KIND,
                "workflowId": "workflow",
                "workflowVersion": "1.0.0",
                "workflowDigest": "sha256:workflow",
                "executionId": "execution",
                "runId": "run",
                "nodeId": "fetch",
                "nodeDigest": "sha256:node",
                "operation": "core.mapping",
                "input": {},
                "attempt": 1,
                "unexpected": true,
            }))
            .is_err()
        );
    }

    #[test]
    fn activation_merges_dispatch_and_placement_requirements() {
        let dispatch = NodeDispatch {
            mode: NodeDispatchMode::Remote,
            capabilities: BTreeSet::from(["flektor.http.request.v1".into()]),
        };
        let selector = WorkerSelector {
            required_capabilities: BTreeSet::from([
                Capability::new("egress.public").expect("valid capability")
            ]),
            required_ports: BTreeSet::from(["http".into()]),
            ..WorkerSelector::default()
        };
        let request =
            GraphNodeActivationRequest::from_dispatch(task(), Some(&dispatch), Some(&selector))
                .expect("activation request");

        assert_eq!(request.activation_id, "graph-node:execution:run:fetch:1");
        assert!(
            request
                .task
                .required_capabilities
                .contains("flektor.http.request.v1")
        );
        assert!(request.task.required_capabilities.contains("egress.public"));
        assert!(request.required_ports.contains("http"));
    }

    #[test]
    fn completion_rejects_stale_fence_and_accepts_exact_lease() {
        let task = task();
        let result = GraphNodeResult {
            kind: GRAPH_NODE_CONTRACT_KIND.into(),
            workflow_id: task.workflow_id.clone(),
            execution_id: task.execution_id.clone(),
            run_id: task.run_id.clone(),
            node_id: task.node_id.clone(),
            node_digest: task.node_digest.clone(),
            operation: task.operation.clone(),
            activation_id: "graph-node:execution:run:fetch:1".into(),
            fence: 7,
            attempt: 1,
            output: Some(json!({"statusCode": 200})),
            error: None,
        };

        assert!(
            result
                .validate_for(&task, "graph-node:execution:run:fetch:1", 6)
                .is_err()
        );
        result
            .validate_for(&task, "graph-node:execution:run:fetch:1", 7)
            .expect("matching fence is accepted");
    }
}
