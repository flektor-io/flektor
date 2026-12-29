use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{ExecutionRef, FlektorError, Worker};
use flektor_contracts::domain::error;
use flektor_contracts::domain::error::ErrorPhase;

const MIGRATION_SERVICE: &str = "/flektor.control.v1.ControlService";
const MIGRATION_CAPABILITY: &str = "execution_migration.v1";

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Workflow version identity bound to its canonical content digest.
#[allow(missing_docs)]
pub struct MigrationVersionDigest {
    pub workflow_id: String,
    pub version: String,
    pub digest: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Classification and outcome of migrating one workflow node.
#[allow(missing_docs)]
pub struct MigrationPlanStep {
    pub node: String,
    pub source_node: String,
    pub status: String,
    pub classification: String,
    pub code: String,
    pub explanation: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Wait or timer state considered by a migration plan.
#[allow(missing_docs)]
pub struct MigrationWaitSummary {
    pub node: String,
    pub kind: String,
    pub deadline: String,
    pub preserved: bool,
    pub code: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Active worker lease considered by a migration plan.
#[allow(missing_docs)]
pub struct MigrationActivationSummary {
    pub node: String,
    pub lease_expires_at: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Condition that prevents a migration from being applied immediately.
#[allow(missing_docs)]
pub struct MigrationBlocker {
    pub code: String,
    pub node: String,
    pub unblocks_at: String,
    pub explanation: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Revision-bound migration proposal and the state that the Host will preserve or change.
#[allow(missing_docs)]
pub struct MigrationPlan {
    pub revision: i64,
    pub source: Option<MigrationVersionDigest>,
    pub target: Option<MigrationVersionDigest>,
    pub transform_digest: String,
    pub classification: String,
    #[serde(default)]
    pub steps: Vec<MigrationPlanStep>,
    #[serde(default)]
    pub waits: Vec<MigrationWaitSummary>,
    #[serde(default)]
    pub timers: Vec<MigrationWaitSummary>,
    #[serde(default)]
    pub activations: Vec<MigrationActivationSummary>,
    #[serde(default)]
    pub required_values: Vec<String>,
    #[serde(default)]
    pub blockers: Vec<MigrationBlocker>,
    #[serde(default)]
    pub pin_digest_before: String,
    #[serde(default)]
    pub pin_digest_after: String,
    pub expires_at: String,
    pub plan_digest: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
/// Durable receipt describing an applied or previously completed migration command.
#[allow(missing_docs)]
pub struct MigrationReceipt {
    pub migration_id: String,
    pub execution: Option<ExecutionRef>,
    pub source: Option<MigrationVersionDigest>,
    pub target: Option<MigrationVersionDigest>,
    pub plan_digest: String,
    #[serde(default)]
    pub pin_digest_before: String,
    #[serde(default)]
    pub pin_digest_after: String,
    pub transform_id: String,
    pub transform_version: u32,
    pub duplicate: bool,
    pub applied_at: String,
    pub applied_revision: i64,
    pub command_id: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
/// Optional idempotency settings for applying a migration plan.
#[allow(missing_docs)]
pub struct MigrationApplyOptions {
    pub command_id: Option<String>,
}

/// Durable execution migration operations borrowed from an authenticated session.
#[non_exhaustive]
pub struct Migrations<'a> {
    worker: &'a Worker,
}

impl<'a> Migrations<'a> {
    pub(super) fn new(worker: &'a Worker) -> Self {
        Self { worker }
    }

    /// Plans a migration to a workflow version without applying it.
    ///
    /// The returned plan is tied to the current execution revision and expires at `expires_at`.
    pub async fn plan(
        &self,
        execution: &ExecutionRef,
        target_version: &str,
        transform_digest: Option<&str>,
    ) -> Result<MigrationPlan, FlektorError> {
        self.ensure_supported().await?;
        let response = self
            .call(
                "PlanMigration",
                json!({
                    "execution": execution,
                    "targetVersion": target_version,
                    "transformDigest": transform_digest.unwrap_or_default(),
                }),
            )
            .await?;
        serde_json::from_value(response).map_err(FlektorError::Json)
    }

    /// Applies a previously planned migration using its revision and digest as preconditions.
    ///
    /// When no non-empty command identifier is supplied, a fresh identifier is generated.
    pub async fn apply(
        &self,
        execution: &ExecutionRef,
        plan: &MigrationPlan,
        options: MigrationApplyOptions,
    ) -> Result<MigrationReceipt, FlektorError> {
        let command_id = options
            .command_id
            .filter(|value| !value.trim().is_empty())
            .unwrap_or_else(|| format!("migration-{}", Uuid::new_v4()));
        let response = self
            .call(
                "ApplyMigration",
                json!({
                    "execution": execution,
                    "planDigest": plan.plan_digest,
                    "expectedRevision": plan.revision,
                    "commandId": command_id,
                    "planExpiresAt": plan.expires_at,
                    "targetVersion": plan.target.as_ref().map_or("", |target| target.version.as_str()),
                    "transformDigest": plan.transform_digest,
                }),
            )
            .await?;
        serde_json::from_value(response).map_err(FlektorError::Json)
    }

    /// Retrieves the durable receipt for a command on the specified execution.
    pub async fn receipt(
        &self,
        execution: &ExecutionRef,
        command_id: &str,
    ) -> Result<MigrationReceipt, FlektorError> {
        let response = self
            .call(
                "GetMigrationReceipt",
                json!({ "execution": execution, "commandId": command_id }),
            )
            .await?;
        serde_json::from_value(response).map_err(FlektorError::Json)
    }

    /// Retrieves a durable receipt by its migration identifier.
    pub async fn receipt_by_migration_id(
        &self,
        migration_id: &str,
    ) -> Result<MigrationReceipt, FlektorError> {
        let response = self
            .call(
                "GetMigrationReceipt",
                json!({ "migrationId": migration_id }),
            )
            .await?;
        serde_json::from_value(response).map_err(FlektorError::Json)
    }

    async fn call(&self, method: &str, body: Value) -> Result<Value, FlektorError> {
        self.worker
            .call(&format!("{MIGRATION_SERVICE}/{method}"), body)
            .await
    }

    async fn ensure_supported(&self) -> Result<(), FlektorError> {
        let info = self.worker.info().await?;
        if Self::capability_available(&info) {
            return Ok(());
        }
        Err(error::FlektorError::scoped(
            "engine",
            "MIGRATION_UNSUPPORTED",
            ErrorPhase::Persistence,
            "Host does not support durable execution migration",
        )
        .into())
    }

    fn capability_available(info: &Value) -> bool {
        info.pointer("/descriptor/capabilities")
            .and_then(Value::as_array)
            .is_some_and(|capabilities| {
                capabilities.iter().any(|capability| {
                    capability.get("id").and_then(Value::as_str) == Some(MIGRATION_CAPABILITY)
                        && capability.get("state").is_some_and(|state| {
                            state.as_i64() == Some(1)
                                || state.as_str() == Some("HOST_CAPABILITY_STATE_AVAILABLE")
                        })
                })
            })
    }
}

#[cfg(test)]
mod tests {
    use super::{MigrationBlocker, MigrationPlan, Migrations};
    use serde_json::json;

    #[test]
    fn migration_plan_decodes_typed_steps_and_blockers() {
        // Arrange
        let response = json!({
            "revision": 7,
            "source": {"workflowId": "orders", "version": "1.0.0", "digest": "sha256:source"},
            "target": {"workflowId": "orders", "version": "2.0.0", "digest": "sha256:target"},
            "transformDigest": "",
            "classification": "compatible",
            "steps": [{"node": "finish", "sourceNode": "finish", "status": "preserved", "classification": "compatible", "code": "", "explanation": ""}],
            "waits": [],
            "timers": [],
            "activations": [],
            "requiredValues": [],
            "blockers": [{"code": "ACTIVE_LEASE", "node": "finish", "unblocksAt": "2026-10-24T00:00:00Z", "explanation": ""}],
            "expiresAt": "2026-10-24T00:00:30Z",
            "planDigest": "sha256:plan"
        });

        // Act
        let plan = serde_json::from_value::<MigrationPlan>(response).expect("typed migration plan");

        // Assert
        assert_eq!(plan.revision, 7);
        assert_eq!(plan.steps[0].node, "finish");
        assert_eq!(
            plan.blockers,
            vec![MigrationBlocker {
                code: "ACTIVE_LEASE".into(),
                node: "finish".into(),
                unblocks_at: "2026-10-24T00:00:00Z".into(),
                explanation: String::new(),
            }]
        );
    }

    #[test]
    fn migration_capability_requires_an_available_host_descriptor() {
        // Arrange
        let available = json!({
            "descriptor": {
                "capabilities": [{"id": "execution_migration.v1", "state": "HOST_CAPABILITY_STATE_AVAILABLE"}]
            }
        });
        let unavailable = json!({
            "descriptor": {
                "capabilities": [{"id": "execution_migration.v1", "state": "HOST_CAPABILITY_STATE_UNAVAILABLE"}]
            }
        });

        // Act
        let available_result = Migrations::capability_available(&available);
        let unavailable_result = Migrations::capability_available(&unavailable);

        // Assert
        assert!(available_result);
        assert!(!unavailable_result);
        assert!(Migrations::capability_available(&json!({
            "descriptor": {
                "capabilities": [{"id": "execution_migration.v1", "state": 1}]
            }
        })));
    }
}
