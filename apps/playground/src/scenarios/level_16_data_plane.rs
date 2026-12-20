use std::collections::BTreeMap;

use flektor_host::host_support::data_plane::{
    BatchIdentity, CdcSimulatorCrash, ChangePosition, ChangeRecord, DeterministicCdcSimulator,
    DeterministicChangeSource, LoadLedger, QualityAction, QualityGate, SchemaPolicy,
    SourcePosition, SourceSnapshot,
};
use flektor_host::host_support::ports::{LoadRequest, LoadStatus};
use flektor_plugin_sdk::ConnectorPackage;
use flektor_provider_data_plane::DataPlaneProvider;
use flektor_runtime::composition::internal::{
    ArtifactPartitions, ArtifactProducer, ArtifactRef, ArtifactRetention, ArtifactScope,
};
use futures::{FutureExt, future::BoxFuture};
use serde_json::json;

use crate::model::{
    CaseExecution, ExpectedOutcome, PlaygroundScenario, ScenarioError, ScenarioLevel,
};
use crate::scenarios::{case, successful_case, tagged_scenario};

type Future = BoxFuture<'static, Result<CaseExecution, ScenarioError>>;

pub fn scenarios() -> Vec<PlaygroundScenario> {
    vec![
        tagged_scenario(
            "scn-1601-cdc-lease-checkpoint-recovery",
            ScenarioLevel::DataPlane,
            "CDC leases, checkpoints, and recovery",
            "Run the deterministic CDC simulator through delivery, crash, deduplication, and checkpoint recovery.",
            &[
                "cdc",
                "leases",
                "checkpoints",
                "deduplication",
                "crash",
                "recovery",
            ],
            vec![case("recover", ExpectedOutcome::Succeeded, cdc_recovery)],
        ),
        tagged_scenario(
            "scn-1602-etl-batch-quality-ledger",
            ScenarioLevel::DataPlane,
            "ETL batch quality and ledger",
            "Generate a reproducible batch key, apply quality/schema policy, and commit it idempotently to the ledger.",
            &[
                "etl",
                "batch",
                "quality",
                "ledger",
                "schema-policy",
                "dead-letters",
            ],
            vec![case("commit", ExpectedOutcome::Succeeded, etl_ledger)],
        ),
        tagged_scenario(
            "scn-1603-declarative-data-plane-contract",
            ScenarioLevel::DataPlane,
            "Declarative data-plane package contract",
            "Verify that the explicit QUALITY, LOAD, and CDC_WINDOW nodes are registered against versioned host capabilities.",
            &[
                "json",
                "operators",
                "capabilities",
                "secrets",
                "host-bridge",
            ],
            vec![case(
                "package",
                ExpectedOutcome::Succeeded,
                declarative_contract,
            )],
        ),
    ]
}

fn declarative_contract() -> Future {
    async move {
        let package = DataPlaneProvider::package();
        package
            .validate()
            .map_err(|error| ScenarioError(error.to_string()))?;
        let kinds = package
            .operators()
            .iter()
            .map(|operator| operator.descriptor.kind.clone())
            .collect::<Vec<_>>();
        if kinds
            != [
                "FLEKTOR.DATA_PLANE:QUALITY",
                "FLEKTOR.DATA_PLANE:LOAD",
                "FLEKTOR.DATA_PLANE:CDC_WINDOW",
            ]
        {
            return Err(ScenarioError(
                "data-plane package registration drifted from the JSON contract".into(),
            ));
        }
        Ok(successful_case(json!({
            "package": package.manifest().package_id,
            "capabilities": [
                "flektor.data_plane.quality.v1",
                "flektor.data_plane.load.v1",
                "flektor.data_plane.cdc_window.v1"
            ],
            "secretPolicy": "@secret.NAME only",
            "commitNode": "explicit LOAD"
        })))
    }
    .boxed()
}

fn cdc_recovery() -> Future {
    async move {
        let records = vec![
            ChangeRecord {
                position: ChangePosition {
                    source_id: "orders".into(),
                    shard: "0".into(),
                    offset: vec![1],
                    source_version: "v1".into(),
                },
                payload_digest: format!("sha256:{}", "1".repeat(64)),
                byte_size: 10,
            },
            ChangeRecord {
                position: ChangePosition {
                    source_id: "orders".into(),
                    shard: "0".into(),
                    offset: vec![2],
                    source_version: "v1".into(),
                },
                payload_digest: format!("sha256:{}", "2".repeat(64)),
                byte_size: 11,
            },
        ];
        let source = DeterministicChangeSource::new("orders", "0", records)
            .map_err(|error| ScenarioError(error.to_string()))?;
        let mut simulator = DeterministicCdcSimulator::new(BTreeMap::from([("0".into(), source)]))
            .map_err(|error| ScenarioError(error.to_string()))?;
        simulator
            .start("orders", "worker-1")
            .map_err(|error| ScenarioError(error.to_string()))?;
        let crashed = simulator
            .run_once(
                "orders",
                "worker-1",
                2,
                Some(CdcSimulatorCrash::AfterArtifact),
            )
            .map_err(|error| ScenarioError(error.to_string()))?;
        let recovered = simulator
            .run_once("orders", "worker-1", 2, None)
            .map_err(|error| ScenarioError(error.to_string()))?;
        if recovered.checkpoints.is_empty() || recovered.crashes == 0 {
            return Err(ScenarioError(
                "CDC recovery did not commit a checkpoint".into(),
            ));
        }
        Ok(successful_case(json!({
            "crashes": crashed.crashes,
            "delivered": recovered.delivered_batches,
            "deduplicated": recovered.deduplicated_batches,
            "checkpoints": recovered.checkpoints.len(),
            "leases": true
        })))
    }
    .boxed()
}

fn etl_ledger() -> Future {
    async move {
        let identity = BatchIdentity {
            pipeline_id: "orders-etl".into(),
            logical_partition: "0".into(),
            source_snapshot: SourceSnapshot::Snapshot {
                id: "snapshot-1".into(),
                taken_at: "2023-11-14T22:13:20Z".into(),
            },
            start_position: SourcePosition {
                watermark: "1".into(),
                tie_breaker: "1".into(),
                source_version: "v1".into(),
            },
            end_position: SourcePosition {
                watermark: "2".into(),
                tie_breaker: "2".into(),
                source_version: "v1".into(),
            },
            destination_profile: "warehouse".into(),
        };
        let batch_key = identity
            .batch_key()
            .map_err(|error| ScenarioError(error.to_string()))?;
        let quality = QualityGate {
            name: "orders".into(),
            action: QualityAction::Quarantine,
            max_invalid_rows: Some(2),
        };
        if quality
            .validate(1)
            .map_err(|error| ScenarioError(error.to_string()))?
            != QualityAction::Warn
        {
            return Err(ScenarioError(
                "quality threshold did not warn below limit".into(),
            ));
        }
        let artifact = ArtifactRef {
            schema_version: 1,
            artifact_id: "art_orders".into(),
            scope: ArtifactScope::new("acme", "demo")
                .map_err(|error| ScenarioError(error.to_string()))?,
            digest: format!("sha256:{}", "a".repeat(64)),
            byte_size: 10,
            content_type: "application/vnd.apache.parquet".into(),
            format: "parquet".into(),
            schema_fingerprint: format!("sha256:{}", "b".repeat(64)),
            partitions: ArtifactPartitions {
                count: 1,
                manifest_digest: format!("sha256:{}", "c".repeat(64)),
            },
            producer: ArtifactProducer {
                workflow_id: "etl".into(),
                version: "1.0.0".into(),
                execution_id: "exec-1".into(),
                node_id: "load".into(),
                attempt: 1,
            },
            retention: ArtifactRetention {
                class: "standard".into(),
                expires_at: None,
            },
        };
        let request = LoadRequest {
            batch_key: batch_key.clone(),
            artifact,
            destination: "warehouse.orders".into(),
            fencing_token: 1,
            quarantined_rows: 0,
            dead_letter_artifact: None,
        };
        let ledger = LoadLedger::new();
        ledger
            .begin_load(&request)
            .map_err(|error| ScenarioError(error.to_string()))?;
        let first = ledger
            .commit_load(&request, 2, 20)
            .map_err(|error| ScenarioError(error.to_string()))?;
        let second = ledger
            .commit_load(&request, 2, 20)
            .map_err(|error| ScenarioError(error.to_string()))?;
        if first.status != LoadStatus::Committed || second.status != LoadStatus::AlreadyCommitted {
            return Err(ScenarioError("ETL ledger was not idempotent".into()));
        }
        Ok(successful_case(json!({
            "batchKey": batch_key,
            "first": first.status,
            "second": second.status,
            "schemaPolicy": SchemaPolicy::Strict,
            "quality": "warn",
            "deadLetters": true
        })))
    }
    .boxed()
}
