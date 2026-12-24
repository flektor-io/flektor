use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};

use crate::domain::context::{ExecutionRef, InvocationTarget};
use crate::domain::error::CoreError;
use crate::domain::runtime::IdempotencyKey;
use crate::domain::state::ExecutionView;
use crate::domain::utils::{Component, JsonMap};
use crate::domain::workflow::{ValueExpression, WorkflowStatus};

pub const DEFAULT_MAX_DEFER_FAN_OUT: u32 = 64;
pub const MAX_DEFER_DEPTH: u32 = 64;
pub const DEFER_RECEIPTS_STATE_KEY: &str = "__flektor_defer_receipts";
pub const DEFER_DEPTH_METADATA_KEY: &str = "__flektor_defer_depth";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DeferRunOn {
    Success,
    Failure,
    Cancelled,
}

impl DeferRunOn {
    pub const fn matches(self, status: WorkflowStatus) -> bool {
        match self {
            Self::Success => matches!(
                status,
                WorkflowStatus::Succeeded | WorkflowStatus::Compensated
            ),
            Self::Failure => matches!(status, WorkflowStatus::Failed),
            Self::Cancelled => matches!(status, WorkflowStatus::Cancelled),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DeferSpec {
    pub id: String,
    pub target: InvocationTarget,
    pub run_on: BTreeSet<DeferRunOn>,
    pub input: ValueExpression,
    pub idempotency: ValueExpression,
    pub max_depth: u32,
}

impl DeferSpec {
    pub fn validate(&self) -> Result<(), CoreError> {
        Component::validate(&self.id, "defer id")?;
        if self.run_on.is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "defer runOn must contain at least one outcome".into(),
            });
        }
        if !matches!(&self.target, InvocationTarget::WorkflowRun { .. }) {
            return Err(CoreError::UnsupportedTarget {
                target: self.target.canonical(),
            });
        }
        self.target.ensure_invokable()?;
        Self::validate_expression(&self.input, "defer input", false)?;
        Self::validate_expression(&self.idempotency, "defer idempotency", true)?;
        if !(1..=MAX_DEFER_DEPTH).contains(&self.max_depth) {
            return Err(CoreError::InvalidCommand {
                reason: format!("defer maxDepth must be between 1 and {MAX_DEFER_DEPTH}"),
            });
        }
        Ok(())
    }

    pub fn matches(&self, status: WorkflowStatus) -> bool {
        status.is_terminal() && self.run_on.iter().any(|outcome| outcome.matches(status))
    }

    pub fn evaluate_input(&self, context: &Value) -> Result<Value, CoreError> {
        self.input.evaluate(context)
    }

    pub fn idempotency_key(
        &self,
        parent: &ExecutionRef,
        evaluated: &str,
    ) -> Result<IdempotencyKey, CoreError> {
        let material = json!({
            "parent": parent,
            "deferId": self.id,
            "target": self.target.canonical(),
            "idempotency": evaluated,
        });
        let bytes = serde_json::to_vec(&material).map_err(|_error| CoreError::Message {
            message: format!("serialize defer identity: {error}", error = "<redacted>"),
        })?;
        let mut digest = Sha256::new();
        digest.update(b"flektor.defer.v1\0");
        digest.update(bytes);
        IdempotencyKey::new(format!("defer_{}", hex::encode(digest.finalize()))).map_err(|error| {
            CoreError::InvalidCommand {
                reason: error.to_string(),
            }
        })
    }

    fn validate_expression(
        expression: &ValueExpression,
        field: &str,
        require_string: bool,
    ) -> Result<(), CoreError> {
        match expression {
            ValueExpression::Literal(value) if require_string && !value.is_string() => {
                Err(CoreError::InvalidCommand {
                    reason: format!("{field} literal must produce a string"),
                })
            }
            ValueExpression::Path(path) if path.trim().is_empty() || !path.starts_with('$') => {
                Err(CoreError::InvalidCommand {
                    reason: format!("{field} path must start with $"),
                })
            }
            ValueExpression::Path(path) if path == "$" => Err(CoreError::InvalidCommand {
                reason: format!("{field} path must select a value"),
            }),
            _ => Ok(()),
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeferReceiptStatus {
    #[default]
    Pending,
    Scheduled,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeferReceipt {
    pub parent_execution_id: String,
    pub defer_id: String,
    pub child_execution_id: String,
    pub idempotency_key: String,
    pub status: DeferReceiptStatus,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_message: Option<String>,
}

impl DeferReceipt {
    pub fn pending(
        parent: &ExecutionRef,
        defer_id: impl Into<String>,
        child: &ExecutionRef,
        idempotency: &IdempotencyKey,
    ) -> Self {
        Self {
            parent_execution_id: parent.execution_id.to_string(),
            defer_id: defer_id.into(),
            child_execution_id: child.execution_id.to_string(),
            idempotency_key: idempotency.as_str().into(),
            status: DeferReceiptStatus::Pending,
            error_code: None,
            error_message: None,
        }
    }

    pub fn scheduled(mut self) -> Self {
        self.status = DeferReceiptStatus::Scheduled;
        self.error_code = None;
        self.error_message = None;
        self
    }

    pub fn failed(mut self, code: impl Into<String>, message: impl Into<String>) -> Self {
        self.status = DeferReceiptStatus::Failed;
        self.error_code = Some(code.into());
        self.error_message = Some(message.into());
        self
    }
}

pub fn defer_receipts(state: &JsonMap) -> Result<BTreeMap<String, DeferReceipt>, CoreError> {
    let Some(value) = state.get(DEFER_RECEIPTS_STATE_KEY) else {
        return Ok(BTreeMap::new());
    };
    serde_json::from_value(value.clone()).map_err(|_error| CoreError::InvalidCommand {
        reason: format!("invalid defer receipts: {error}", error = "<redacted>"),
    })
}

pub fn store_defer_receipts(
    state: &mut JsonMap,
    receipts: &BTreeMap<String, DeferReceipt>,
) -> Result<(), CoreError> {
    state.insert(
        DEFER_RECEIPTS_STATE_KEY.into(),
        serde_json::to_value(receipts).map_err(|_error| CoreError::Message {
            message: format!("serialize defer receipts: {error}", error = "<redacted>"),
        })?,
    );
    Ok(())
}

pub fn terminal_context(view: &ExecutionView) -> Value {
    let output = view
        .definition
        .resolve_terminal_with_variables(&view.nodes, &view.variables)
        .ok()
        .flatten()
        .map(|terminal| Value::Object(terminal.payload))
        .unwrap_or_else(|| Value::Object((*view.variables).clone()));
    json!({
        "execution": {
            "id": view.execution.execution_id,
            "runId": view.execution.run_id,
            "status": view.status,
            "input": view.event,
            "context": view.context,
            "variables": view.variables,
            "output": output,
            "error": view.termination_error,
        }
    })
}

pub fn depth_from_metadata(view: &ExecutionView) -> u32 {
    match view.metadata.metadata.get(DEFER_DEPTH_METADATA_KEY) {
        None => 0,
        Some(Value::Number(value)) => value
            .as_u64()
            .and_then(|value| u32::try_from(value).ok())
            .unwrap_or(u32::MAX),
        Some(_) => u32::MAX,
    }
}

#[cfg(test)]
mod tests {
    use super::{DEFER_DEPTH_METADATA_KEY, DeferReceipt, MAX_DEFER_DEPTH, ValueExpression};
    use crate::domain::context::{ExecutionContext, ExecutionRef, InvocationTarget};
    use crate::domain::runtime::IdempotencyKey;
    use crate::domain::state::{
        ExecutionView, FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot,
    };
    use crate::domain::utils::Version;
    use crate::domain::workflow::WorkflowStatus;
    use crate::domain::workflow::{
        DeferReceiptStatus, DeferRunOn, DeferSpec, depth_from_metadata, terminal_context,
    };
    use serde_json::json;
    use std::collections::BTreeSet;

    fn spec(run_on: DeferRunOn) -> DeferSpec {
        DeferSpec {
            id: "notify".into(),
            target: InvocationTarget::WorkflowRun {
                workflow_id: "notifications".into(),
                version: Version::init(),
                scope: None,
            },
            run_on: BTreeSet::from([run_on]),
            input: ValueExpression::Path("$.execution".into()),
            idempotency: ValueExpression::Literal(json!("notify")),
            max_depth: 3,
        }
    }

    #[test]
    fn defer_selection_is_terminal_and_outcome_specific() {
        let success = spec(DeferRunOn::Success);
        let failure = spec(DeferRunOn::Failure);
        let cancelled = spec(DeferRunOn::Cancelled);

        assert!(success.matches(WorkflowStatus::Succeeded));
        assert!(!success.matches(WorkflowStatus::Failed));
        assert!(failure.matches(WorkflowStatus::Failed));
        assert!(cancelled.matches(WorkflowStatus::Cancelled));
        assert!(!cancelled.matches(WorkflowStatus::Running));
    }

    #[test]
    fn defer_validation_rejects_empty_outcomes_and_non_workflow_targets() {
        let mut invalid = spec(DeferRunOn::Success);
        invalid.run_on.clear();
        assert!(invalid.validate().is_err());

        invalid = spec(DeferRunOn::Success);
        invalid.target = InvocationTarget::Service {
            service: "notifications".into(),
            handler: "run".into(),
            scope: None,
        };
        assert!(invalid.validate().is_err());
    }

    #[test]
    fn defer_identity_is_stable_and_includes_the_target_version() {
        let parent = ExecutionRef::new("parent", "run-0").expect("parent");
        let first = spec(DeferRunOn::Success);
        let key = first.idempotency_key(&parent, "notify").expect("first key");
        let repeated = first
            .idempotency_key(&parent, "notify")
            .expect("repeated key");
        let mut newer = first;
        newer.target = InvocationTarget::WorkflowRun {
            workflow_id: "notifications".into(),
            version: Version::new(1, 0, 1),
            scope: None,
        };
        let newer_key = newer.idempotency_key(&parent, "notify").expect("newer key");

        assert_eq!(key, repeated);
        assert_ne!(key, newer_key);
    }

    #[test]
    fn defer_validation_rejects_depth_outside_the_supported_range() {
        let mut invalid = spec(DeferRunOn::Success);
        invalid.max_depth = 0;
        assert!(invalid.validate().is_err());

        invalid.max_depth = MAX_DEFER_DEPTH + 1;
        assert!(invalid.validate().is_err());
    }

    #[test]
    fn terminal_context_contains_stable_execution_fields() {
        let mut view: ExecutionView = serde_json::from_value(json!({
            "schema_version": 1,
            "execution": {"executionId": "parent", "runId": "run-0"},
            "event": {"order": 7},
            "context": {},
            "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty())
                .expect("feature snapshot"),
            "metadata": serde_json::to_value(ExecutionContext::default())
                .expect("execution metadata"),
            "state": {},
            "status": "succeeded",
            "revision": 1,
            "pending_invocations": {}
        }))
        .expect("view");
        view.metadata
            .metadata
            .insert(DEFER_DEPTH_METADATA_KEY.into(), json!(2));

        let context = terminal_context(&view);

        assert_eq!(context["execution"]["id"], "parent");
        assert_eq!(context["execution"]["status"], "succeeded");
        assert_eq!(depth_from_metadata(&view), 2);
    }

    #[test]
    fn invalid_depth_metadata_fails_closed() {
        let mut view: ExecutionView = serde_json::from_value(json!({
            "schema_version": 1,
            "execution": {"executionId": "parent", "runId": "run-0"},
            "event": {},
            "context": {},
            "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot": serde_json::to_value(FeatureDecisionSnapshot::empty())
                .expect("feature snapshot"),
            "metadata": serde_json::to_value(ExecutionContext::default())
                .expect("execution metadata"),
            "state": {},
            "status": "succeeded",
            "revision": 1,
            "pending_invocations": {}
        }))
        .expect("view");
        view.metadata.metadata.insert(
            DEFER_DEPTH_METADATA_KEY.into(),
            json!(u64::from(u32::MAX) + 1),
        );

        assert_eq!(depth_from_metadata(&view), u32::MAX);
    }

    #[test]
    fn receipt_status_builders_are_deterministic() {
        let parent = ExecutionRef::new("parent", "run-0").expect("parent");
        let child = ExecutionRef::new("child", "run-0").expect("child");
        let key = IdempotencyKey::new("key").expect("key");
        let receipt = DeferReceipt::pending(&parent, "notify", &child, &key);

        assert_eq!(receipt.status, DeferReceiptStatus::Pending);
        assert_eq!(
            receipt.clone().scheduled().status,
            DeferReceiptStatus::Scheduled
        );
        assert_eq!(
            receipt.failed("NOT_FOUND", "missing").status,
            DeferReceiptStatus::Failed
        );
    }
}
