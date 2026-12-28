#![allow(unexpected_cfgs)]
#![cfg(flektor_embedded)]

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use flektor_contracts::domain::context::NodeContext;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::state::AssetRef;
use flektor_contracts::ports::{AssetResolverPort, ResolvedAsset};
use flektor_decision_table::DecisionTableConnector;
use flektor_plugin_sdk::{
    ConnectorPackage, ConnectorPackagePin, ConnectorProfile, canonical_request_digest,
};
use flektor_sdk::Flektor;
use serde_json::{Value, json};
use tokio::sync::{Notify, Semaphore};

use super::{host_options_with_profile, profile_host_with_asset_registry, workflow};

struct InMemoryAssetRegistry {
    assets: BTreeMap<(String, u64), Value>,
}

impl InMemoryAssetRegistry {
    fn new(assets: impl IntoIterator<Item = ((String, u64), Value)>) -> Self {
        Self {
            assets: assets.into_iter().collect(),
        }
    }
}

#[async_trait]
impl AssetResolverPort for InMemoryAssetRegistry {
    async fn resolve(
        &self,
        _context: &NodeContext,
        reference: &AssetRef,
    ) -> Result<ResolvedAsset, CoreError> {
        let key = (reference.id.clone(), reference.version);
        let payload = self
            .assets
            .get(&key)
            .cloned()
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "asset is not registered".into(),
            })?;
        let digest = ResolvedAsset::payload_digest(&payload)?;
        Ok(ResolvedAsset {
            reference: AssetRef {
                id: reference.id.clone(),
                version: reference.version,
                digest: Some(digest),
            },
            payload,
        })
    }
}

struct BlockingAssetRegistry {
    payload: Value,
    entered: Notify,
    release: Semaphore,
}

impl BlockingAssetRegistry {
    fn new(payload: Value) -> Self {
        Self {
            payload,
            entered: Notify::new(),
            release: Semaphore::new(0),
        }
    }
}

#[async_trait]
impl AssetResolverPort for BlockingAssetRegistry {
    async fn resolve(
        &self,
        _context: &NodeContext,
        reference: &AssetRef,
    ) -> Result<ResolvedAsset, CoreError> {
        self.entered.notify_one();
        self.release
            .acquire()
            .await
            .map_err(|_| CoreError::InvalidCommand {
                reason: "asset resolver closed".into(),
            })?
            .forget();
        let digest = ResolvedAsset::payload_digest(&self.payload)?;
        Ok(ResolvedAsset {
            reference: AssetRef {
                id: reference.id.clone(),
                version: reference.version,
                digest: Some(digest),
            },
            payload: self.payload.clone(),
        })
    }
}

struct DecisionTableFixture;

impl DecisionTableFixture {
    fn payload(policy: &str) -> Value {
        json!({
            "format": "flektor.decision-table/v1",
            "hitPolicy": policy,
            "inputs": [{"name": "age", "type": "integer"}],
            "outputs": [{"name": "tier", "type": "string"}],
            "rules": [
                {"id": "first-match", "when": {"age": {"gte": 18}}, "then": {"tier": "standard"}},
                {"id": "second-match", "when": {"age": {"gte": 18}}, "then": {"tier": "preferred"}}
            ]
        })
    }

    fn pin(id: &str, payload: &Value) -> Value {
        let digest = canonical_request_digest(payload).expect("canonical asset digest");
        json!({"id": id, "version": 1, "digest": digest})
    }

    fn input(id: &str, payload: &Value, age: i64) -> Value {
        json!({"asset": Self::pin(id, payload), "values": {"age": age}})
    }

    fn registered_assets(entries: &[(&str, Value)]) -> Arc<dyn AssetResolverPort> {
        Arc::new(InMemoryAssetRegistry::new(
            entries
                .iter()
                .map(|(id, payload)| (((*id).to_owned(), 1), payload.clone())),
        ))
    }

    fn host_profile() -> ConnectorProfile {
        let package = DecisionTableConnector::package();
        ConnectorProfile {
            packages: vec![ConnectorPackagePin::from_package(&package)],
            permissions: package.manifest().permissions.clone(),
            ..Default::default()
        }
    }

    async fn host(registry: Arc<dyn AssetResolverPort>) -> Flektor {
        profile_host_with_asset_registry(
            host_options_with_profile(Self::host_profile()),
            None,
            false,
            Some(registry),
        )
        .await
        .expect("decision table profile Host")
    }
}

#[tokio::test]
async fn host_profile_evaluates_hit_policies_and_replays_deterministically() {
    // Arrange
    let first_asset = DecisionTableFixture::payload("first");
    let unique_asset = DecisionTableFixture::payload("unique");
    let collect_asset = DecisionTableFixture::payload("collect");
    let host = DecisionTableFixture::host(DecisionTableFixture::registered_assets(&[
        ("first", first_asset.clone()),
        ("unique", unique_asset.clone()),
        ("collect", collect_asset.clone()),
    ]))
    .await;
    let first_workflow = host
        .register(workflow(
            "decision-first",
            "FLEKTOR.ASSET:DECISION_TABLE",
            DecisionTableFixture::input("first", &first_asset, 42),
        ))
        .await
        .expect("register first policy");
    let unique_workflow = host
        .register(workflow(
            "decision-unique",
            "FLEKTOR.ASSET:DECISION_TABLE",
            DecisionTableFixture::input("unique", &unique_asset, 42),
        ))
        .await
        .expect("register unique policy");
    let collect_workflow = host
        .register(workflow(
            "decision-collect",
            "FLEKTOR.ASSET:DECISION_TABLE",
            DecisionTableFixture::input("collect", &collect_asset, 42),
        ))
        .await
        .expect("register collect policy");

    // Act
    let first = host
        .start(first_workflow.workflow_id.clone(), json!({}))
        .await
        .expect("start first policy")
        .result()
        .await
        .expect("first policy result");
    let replay = host
        .start(first_workflow.workflow_id, json!({}))
        .await
        .expect("start replay")
        .result()
        .await
        .expect("replay result");
    let unique = host
        .start(unique_workflow.workflow_id, json!({}))
        .await
        .expect("start unique policy")
        .result()
        .await
        .expect("unique policy result");
    let collect = host
        .start(collect_workflow.workflow_id, json!({}))
        .await
        .expect("start collect policy")
        .result()
        .await
        .expect("collect policy result");
    host.close().await.expect("close profile Host");

    // Assert
    assert_eq!(first.status, "succeeded");
    assert_eq!(
        first.output,
        Some(json!({"result":{"matched":["first-match"],"output":{"tier":"standard"}}}))
    );
    assert_eq!(replay.output, first.output);
    assert_eq!(unique.status, "failed");
    assert!(
        unique
            .error
            .expect("unique error")
            .message
            .contains("FLEKTOR.DECISION.MULTIPLE_MATCHES")
    );
    assert_eq!(collect.status, "succeeded");
    assert_eq!(
        collect.output,
        Some(json!({
            "result": {
                "matched": ["first-match", "second-match"],
                "output": [{"tier": "standard"}, {"tier": "preferred"}]
            }
        }))
    );
}

#[tokio::test]
async fn host_evaluates_alternatives_and_array_conditions_deterministically() {
    let mut asset = DecisionTableFixture::payload("first");
    asset["inputs"] = json!([
        {"name": "age", "type": "integer"},
        {"name": "segments", "type": {"type": "array", "items": "string"}}
    ]);
    asset["rules"] = json!([{
        "id": "eligible",
        "when": [
            {"age": {"lt": 18}},
            {"age": {"gte": 18, "lt": 65}, "segments": {"containsAny": ["premium", "employee"]}},
            {"segments": {"containsAll": ["premium", "employee"]}}
        ],
        "then": {"tier": "preferred"}
    }]);
    let mut input = DecisionTableFixture::input("eligibility", &asset, 42);
    input["values"]["segments"] = json!(["standard", "employee", "premium"]);
    let host = DecisionTableFixture::host(DecisionTableFixture::registered_assets(&[(
        "eligibility",
        asset.clone(),
    )]))
    .await;
    let registration = host
        .register(workflow(
            "decision-alternatives-arrays",
            "FLEKTOR.ASSET:DECISION_TABLE",
            input,
        ))
        .await
        .expect("register table with alternatives and arrays");

    let result = host
        .start(registration.workflow_id.clone(), json!({}))
        .await
        .expect("start table")
        .result()
        .await
        .expect("table result");
    let replay = host
        .start(registration.workflow_id, json!({}))
        .await
        .expect("start replay")
        .result()
        .await
        .expect("replay result");
    host.close().await.expect("close profile Host");

    assert_eq!(result.status, "succeeded");
    assert_eq!(
        result.output,
        Some(json!({"result":{"matched":["eligible"],"output":{"tier":"preferred"}}}))
    );
    assert_eq!(replay.output, result.output);
}

#[tokio::test]
async fn host_resource_resolution_reports_missing_assets_and_digest_mismatches() {
    // Arrange
    let asset = DecisionTableFixture::payload("first");
    let host = DecisionTableFixture::host(DecisionTableFixture::registered_assets(&[(
        "registered",
        asset.clone(),
    )]))
    .await;
    let registered = host
        .register(workflow(
            "decision-registered",
            "FLEKTOR.ASSET:DECISION_TABLE",
            DecisionTableFixture::input("registered", &asset, 42),
        ))
        .await
        .expect("register existing asset");
    let missing = host
        .register(workflow(
            "decision-missing",
            "FLEKTOR.ASSET:DECISION_TABLE",
            DecisionTableFixture::input("missing", &asset, 42),
        ))
        .await
        .expect("register missing asset");
    let mut wrong_digest = DecisionTableFixture::input("registered", &asset, 42);
    wrong_digest["asset"]["digest"] = json!(format!("sha256:{}", "0".repeat(64)));
    let mismatched = host
        .register(workflow(
            "decision-mismatched",
            "FLEKTOR.ASSET:DECISION_TABLE",
            wrong_digest,
        ))
        .await
        .expect("register digest mismatch");

    // Act
    let registered_result = host
        .start(registered.workflow_id, json!({}))
        .await
        .expect("start registered asset")
        .result()
        .await
        .expect("registered asset result");
    let missing_result = host
        .start(missing.workflow_id, json!({}))
        .await
        .expect("start missing asset")
        .result()
        .await
        .expect("missing asset result");
    let mismatch_result = host
        .start(mismatched.workflow_id, json!({}))
        .await
        .expect("start mismatched asset")
        .result()
        .await
        .expect("mismatched asset result");
    host.close().await.expect("close profile Host");

    // Assert
    assert_eq!(registered_result.status, "succeeded");
    assert_eq!(missing_result.status, "failed");
    assert!(
        missing_result
            .error
            .expect("missing error")
            .message
            .contains("FLEKTOR.DECISION.ASSET_NOT_FOUND")
    );
    assert_eq!(mismatch_result.status, "failed");
    assert!(
        mismatch_result
            .error
            .expect("digest error")
            .message
            .contains("FLEKTOR.DECISION.ASSET_DIGEST_MISMATCH")
    );
}

#[tokio::test]
async fn host_rejects_assets_over_the_rule_limit_before_evaluation() {
    // Arrange
    let mut asset = DecisionTableFixture::payload("first");
    let rule = asset["rules"][0].clone();
    asset["rules"] = Value::Array(vec![rule; 10_001]);
    let host = DecisionTableFixture::host(DecisionTableFixture::registered_assets(&[(
        "oversized",
        asset.clone(),
    )]))
    .await;
    let registration = host
        .register(workflow(
            "decision-oversized",
            "FLEKTOR.ASSET:DECISION_TABLE",
            DecisionTableFixture::input("oversized", &asset, 42),
        ))
        .await
        .expect("register oversized asset");

    // Act
    let result = host
        .start(registration.workflow_id, json!({}))
        .await
        .expect("start oversized asset")
        .result()
        .await
        .expect("oversized asset result");
    host.close().await.expect("close profile Host");

    // Assert
    assert_eq!(result.status, "failed");
    assert!(
        result
            .error
            .expect("limit error")
            .message
            .contains("FLEKTOR.DECISION.LIMIT_EXCEEDED")
    );
}

#[tokio::test]
async fn host_cancellation_interrupts_asset_resolution_before_evaluation() {
    // Arrange
    let asset = DecisionTableFixture::payload("first");
    let registry = Arc::new(BlockingAssetRegistry::new(asset.clone()));
    let host = DecisionTableFixture::host(registry.clone()).await;
    let registration = host
        .register(workflow(
            "decision-cancelled",
            "FLEKTOR.ASSET:DECISION_TABLE",
            DecisionTableFixture::input("rules", &asset, 42),
        ))
        .await
        .expect("register cancellable workflow");

    // Act
    let execution = host
        .start(registration.workflow_id, json!({}))
        .await
        .expect("start cancellable workflow");
    registry.entered.notified().await;
    execution
        .cancel("decision table test cancellation")
        .await
        .expect("cancel");
    registry.release.add_permits(1);
    let result = execution.result().await.expect("cancelled result");
    host.close().await.expect("close profile Host");

    // Assert
    assert_eq!(result.status, "cancelled");
}
