#![allow(unexpected_cfgs)]
#![cfg(flektor_embedded)]

use std::collections::BTreeMap;
use std::error::Error;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use super::host_options_with_profile;
use async_trait::async_trait;
use flektor_contracts::domain::context::NodeContext;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::{
    ArtifactManifest, ArtifactOwner, ArtifactPart, ArtifactPartition, ArtifactPartitions,
    ArtifactProducer, ArtifactRef, ArtifactRetention, ArtifactScope, ArtifactStorePort,
    ArtifactStream, ArtifactWriteHandle, ArtifactWriteMetadata,
};
use flektor_plugin_sdk::{ConnectorPackagePin, ConnectorProfile};
use flektor_reconcile::ReconcileConnector;
use flektor_sdk::client::ExecutionResult;
use flektor_sdk::host::{AdapterBundle, HostComposition};
use flektor_sdk::{Flektor, Scope};
use futures::stream;
use serde_json::{Value, json};
use tokio::sync::{Mutex, Notify};

type ProfileResult<T> = Result<T, Box<dyn Error>>;

#[derive(Clone, Copy, PartialEq, Eq)]
enum ArtifactFailure {
    None,
    WritePart,
    Finish,
}

struct ArtifactUpload {
    metadata: ArtifactWriteMetadata,
    parts: Vec<ArtifactPart>,
    bytes: Vec<u8>,
}

#[derive(Default)]
struct ArtifactState {
    uploads: BTreeMap<String, ArtifactUpload>,
    artifacts: BTreeMap<String, (ArtifactRef, Vec<u8>)>,
}

struct ProfileArtifactStore {
    state: Mutex<ArtifactState>,
    failure: ArtifactFailure,
    next_upload: AtomicUsize,
    cancelled_uploads: AtomicUsize,
    cancellation_signal: Notify,
    write_gate: Option<(Arc<Notify>, Arc<Notify>)>,
}

impl ProfileArtifactStore {
    fn new(failure: ArtifactFailure) -> Self {
        Self::with_write_gate(failure, None)
    }

    fn with_write_gate(
        failure: ArtifactFailure,
        write_gate: Option<(Arc<Notify>, Arc<Notify>)>,
    ) -> Self {
        Self {
            state: Mutex::new(ArtifactState::default()),
            failure,
            next_upload: AtomicUsize::new(1),
            cancelled_uploads: AtomicUsize::new(0),
            cancellation_signal: Notify::new(),
            write_gate,
        }
    }

    async fn seed_jsonl(&self, bytes: Vec<u8>) -> ProfileResult<Value> {
        let scope = ArtifactScope::new("reconcile-test", "connector-profile")?;
        let schema_fingerprint = ArtifactScope::content_hash(b"reconcile-profile-schema-v1");
        let content_digest = ArtifactScope::content_hash(&bytes);
        let manifest = ArtifactManifest {
            schema_version: 1,
            content_type: "application/json".into(),
            format: "arrow_ipc".into(),
            schema_fingerprint: schema_fingerprint.clone(),
            partitions: vec![ArtifactPartition {
                digest: content_digest.clone(),
                byte_size: bytes.len() as u64,
                format: "arrow_ipc".into(),
                statistics: BTreeMap::new(),
            }],
        };
        let manifest_digest = manifest.digest()?;
        let reference = ArtifactRef {
            schema_version: 1,
            artifact_id: ArtifactScope::stable_artifact_id(
                &scope,
                &manifest_digest,
                "reconcile-jsonl-fixture",
            )?,
            scope,
            digest: manifest_digest.clone(),
            byte_size: bytes.len() as u64,
            content_type: manifest.content_type,
            format: manifest.format,
            schema_fingerprint,
            partitions: ArtifactPartitions {
                count: 1,
                manifest_digest,
            },
            producer: ArtifactProducer {
                workflow_id: "reconcile-profile".into(),
                version: "1.0.0".into(),
                execution_id: "seed".into(),
                node_id: "artifact".into(),
                attempt: 1,
            },
            retention: ArtifactRetention {
                class: "test".into(),
                expires_at: None,
            },
        };
        reference.validate()?;
        self.state.lock().await.artifacts.insert(
            reference.artifact_id.clone(),
            (reference.clone(), bytes.clone()),
        );
        Ok(json!({
            "kind": "artifact",
            "reference": format!(
                "artifact-json:{}",
                serde_json::to_string(&reference)?
            ),
            "digest": content_digest,
            "size_bytes": bytes.len(),
            "media_type": "application/json"
        }))
    }

    async fn artifact_count(&self) -> usize {
        self.state.lock().await.artifacts.len()
    }
}

#[async_trait]
impl ArtifactStorePort for ProfileArtifactStore {
    async fn begin_write(
        &self,
        _context: &NodeContext,
        metadata: ArtifactWriteMetadata,
    ) -> Result<ArtifactWriteHandle, CoreError> {
        metadata.validate()?;
        let handle_id = format!(
            "reconcile-profile-upload-{}",
            self.next_upload.fetch_add(1, Ordering::SeqCst)
        );
        self.state.lock().await.uploads.insert(
            handle_id.clone(),
            ArtifactUpload {
                metadata: metadata.clone(),
                parts: Vec::new(),
                bytes: Vec::new(),
            },
        );
        Ok(ArtifactWriteHandle {
            handle_id,
            scope: metadata.scope,
        })
    }

    async fn write_part(
        &self,
        _context: &NodeContext,
        handle: &ArtifactWriteHandle,
        bytes: Vec<u8>,
    ) -> Result<ArtifactPart, CoreError> {
        if self.failure == ArtifactFailure::WritePart {
            return Err(CoreError::Message {
                message: "test artifact write failure".into(),
            });
        }
        let part = {
            let mut state = self.state.lock().await;
            let upload =
                state
                    .uploads
                    .get_mut(&handle.handle_id)
                    .ok_or_else(|| CoreError::Message {
                        message: "artifact upload is missing".into(),
                    })?;
            let part = ArtifactPart {
                digest: ArtifactScope::content_hash(&bytes),
                byte_size: bytes.len() as u64,
                ordinal: upload.parts.len() as u32,
            };
            upload.bytes.extend_from_slice(&bytes);
            upload.parts.push(part.clone());
            part
        };
        if let Some((entered, release)) = &self.write_gate {
            entered.notify_one();
            release.notified().await;
        }
        Ok(part)
    }

    async fn finish_write(
        &self,
        _context: &NodeContext,
        handle: &ArtifactWriteHandle,
        manifest: ArtifactManifest,
    ) -> Result<ArtifactRef, CoreError> {
        if self.failure == ArtifactFailure::Finish {
            return Err(CoreError::Message {
                message: "test artifact finish failure".into(),
            });
        }
        manifest.validate()?;
        let upload = self
            .state
            .lock()
            .await
            .uploads
            .remove(&handle.handle_id)
            .ok_or_else(|| CoreError::Message {
                message: "artifact upload is missing".into(),
            })?;
        let manifest_digest = manifest.digest()?;
        let reference = ArtifactRef {
            schema_version: 1,
            artifact_id: ArtifactScope::stable_artifact_id(
                &upload.metadata.scope,
                &manifest_digest,
                &upload.metadata.idempotency_key,
            )?,
            scope: upload.metadata.scope,
            digest: manifest_digest.clone(),
            byte_size: upload.bytes.len() as u64,
            content_type: manifest.content_type,
            format: manifest.format,
            schema_fingerprint: manifest.schema_fingerprint,
            partitions: ArtifactPartitions {
                count: manifest.partitions.len() as u32,
                manifest_digest,
            },
            producer: upload.metadata.producer,
            retention: upload.metadata.retention,
        };
        reference.validate()?;
        self.state.lock().await.artifacts.insert(
            reference.artifact_id.clone(),
            (reference.clone(), upload.bytes),
        );
        Ok(reference)
    }

    async fn cancel_write(
        &self,
        _context: &NodeContext,
        handle: &ArtifactWriteHandle,
    ) -> Result<(), CoreError> {
        self.cancelled_uploads.fetch_add(1, Ordering::SeqCst);
        self.cancellation_signal.notify_one();
        self.state.lock().await.uploads.remove(&handle.handle_id);
        Ok(())
    }

    async fn open_read(
        &self,
        _context: &NodeContext,
        reference: &ArtifactRef,
    ) -> Result<ArtifactStream, CoreError> {
        let bytes = self
            .state
            .lock()
            .await
            .artifacts
            .get(&reference.artifact_id)
            .map(|(_, bytes)| bytes.clone())
            .ok_or_else(|| CoreError::Message {
                message: "artifact is missing".into(),
            })?;
        let chunks = bytes
            .chunks(7)
            .map(|chunk| Ok(chunk.to_vec()))
            .collect::<Vec<Result<Vec<u8>, CoreError>>>();
        Ok(Box::pin(stream::iter(chunks)))
    }

    async fn describe(
        &self,
        _context: &NodeContext,
        reference: &ArtifactRef,
    ) -> Result<ArtifactRef, CoreError> {
        reference.validate()?;
        Ok(reference.clone())
    }

    async fn pin(
        &self,
        _context: &NodeContext,
        _reference: &ArtifactRef,
        _owner: ArtifactOwner,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn release(
        &self,
        _context: &NodeContext,
        _reference: &ArtifactRef,
        _owner: ArtifactOwner,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn collect_garbage(
        &self,
        _context: &NodeContext,
        _now: &str,
    ) -> Result<usize, CoreError> {
        Ok(0)
    }
}

async fn profile_host(store: Arc<ProfileArtifactStore>) -> ProfileResult<Flektor> {
    let package = ReconcileConnector::package();
    let profile = ConnectorProfile {
        packages: vec![ConnectorPackagePin::from_package(&package)],
        ..Default::default()
    };
    let store = store as Arc<dyn ArtifactStorePort>;
    let composition = HostComposition::stateless()
        .with_extensions(AdapterBundle::new().port("artifact_store", store))?;
    let host = Flektor::builder(Scope::new("test-org", "test-project", "test"))
        .options(host_options_with_profile(profile))
        .composition(composition)
        .build()
        .await?;
    Ok(host)
}

struct ProfileWorkflow;

impl ProfileWorkflow {
    fn build(id: &str, input: Value) -> Value {
        json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": id, "entry": ["operation"]},
            "nodes": [
                {"id": "operation", "operation": "FLEKTOR.RECONCILE:COMPARE", "input": input},
                {
                    "id": "finish",
                    "operation": "core.end",
                    "input": {"result": "@node.operation.output.metrics"}
                }
            ],
            "edges": [{"from": {"node": "operation", "on": "succeeded"}, "to": "finish"}]
        })
    }
}

async fn run_profile(
    host: &Flektor,
    workflow_id: &str,
    input: Value,
) -> ProfileResult<ExecutionResult> {
    let registration = host
        .register(ProfileWorkflow::build(workflow_id, input))
        .await?;
    let result = host
        .start(registration.workflow_id, json!({}))
        .await?
        .result()
        .await?;
    Ok(result)
}

fn large_diff_input() -> Value {
    json!({
        "left": [{"id": 1, "value": 1, "padding": "l".repeat(600_000)}],
        "right": [{"id": 1, "value": 2, "padding": "r".repeat(600_000)}],
        "keys": ["id"],
        "rules": [{"column": "value", "equals": true}]
    })
}

#[tokio::test]
async fn profile_executes_reconcile_tolerance_duplicates_inline_diff_and_jsonl_artifacts()
-> ProfileResult<()> {
    // Arrange
    let store = Arc::new(ProfileArtifactStore::new(ArtifactFailure::None));
    let jsonl = store
        .seed_jsonl(b"{\"id\":2,\"amount\":9.0}\n".to_vec())
        .await?;
    let large_jsonl = store
        .seed_jsonl(
            format!(
                "{{\"id\":3,\"value\":\"same\",\"padding\":\"{}\"}}\n",
                "x".repeat(300_000)
            )
            .into_bytes(),
        )
        .await?;
    let host = profile_host(store.clone()).await?;
    let tolerance_input = json!({
        "left": [{"id": 1, "amount": 10.0}],
        "right": [{"id": 1, "amount": 10.1}],
        "keys": ["id"],
        "rules": [{"column": "amount", "tolerance": {"abs": 0.2}}]
    });
    let duplicate_input = json!({
        "left": [{"id": 1}, {"id": 1}],
        "right": [],
        "keys": ["id"]
    });
    let jsonl_input = json!({
        "left": jsonl,
        "right": [{"id": 2, "amount": 9.0}],
        "keys": ["id"],
        "rules": [{"column": "amount", "equals": true}],
        "options": {"max_input_bytes": 1024, "max_rows": 4}
    });
    let large_jsonl_input = json!({
        "left": large_jsonl,
        "right": [{"id": 3, "value": "same", "padding": "x".repeat(300_000)}],
        "keys": ["id"],
        "rules": [{"column": "value", "equals": true}],
        "options": {"max_input_bytes": 400_000, "max_rows": 4}
    });
    let inline_diff_input = json!({
        "left": [{"id": 4, "value": "left"}],
        "right": [{"id": 4, "value": "right"}],
        "keys": ["id"],
        "rules": [{"column": "value", "equals": true}]
    });

    // Act
    let tolerance = run_profile(&host, "reconcile-tolerance-profile", tolerance_input).await?;
    let duplicate = run_profile(&host, "reconcile-duplicate-profile", duplicate_input).await?;
    let jsonl_result = run_profile(&host, "reconcile-jsonl-profile", jsonl_input).await?;
    let large_jsonl_result =
        run_profile(&host, "reconcile-large-jsonl-profile", large_jsonl_input).await?;
    let inline_diff =
        run_profile(&host, "reconcile-inline-diff-profile", inline_diff_input).await?;

    // Assert
    assert_eq!(
        tolerance
            .output
            .as_ref()
            .and_then(|output| output.pointer("/result/matched"))
            .and_then(Value::as_u64),
        Some(1)
    );
    assert_eq!(duplicate.status, "failed");
    assert_eq!(
        jsonl_result
            .output
            .as_ref()
            .and_then(|output| output.pointer("/result/matched"))
            .and_then(Value::as_u64),
        Some(1)
    );
    assert_eq!(
        large_jsonl_result
            .output
            .as_ref()
            .and_then(|output| output.pointer("/result/matched"))
            .and_then(Value::as_u64),
        Some(1)
    );
    assert_eq!(
        inline_diff
            .output
            .as_ref()
            .and_then(|output| output.pointer("/result/value_mismatches"))
            .and_then(Value::as_u64),
        Some(1)
    );
    assert_eq!(store.artifact_count().await, 2);
    host.close().await?;
    Ok(())
}

#[tokio::test]
async fn profile_spills_large_reconcile_diff_to_host_artifact_store() -> ProfileResult<()> {
    // Arrange
    let store = Arc::new(ProfileArtifactStore::new(ArtifactFailure::None));
    let host = profile_host(store.clone()).await?;
    let input = large_diff_input();

    // Act
    let result = run_profile(&host, "reconcile-large-diff-profile", input).await?;

    // Assert
    assert_eq!(result.status, "succeeded");
    assert_eq!(store.artifact_count().await, 1);
    host.close().await?;
    Ok(())
}

#[tokio::test]
async fn profile_cancellation_aborts_open_reconcile_upload() -> ProfileResult<()> {
    // Arrange
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let store = Arc::new(ProfileArtifactStore::with_write_gate(
        ArtifactFailure::None,
        Some((entered.clone(), release.clone())),
    ));
    let host = profile_host(store.clone()).await?;
    let registration = host
        .register(ProfileWorkflow::build(
            "reconcile-cancel-upload-profile",
            large_diff_input(),
        ))
        .await?;
    let run = host.start(registration.workflow_id, json!({})).await?;
    let result_run = run.clone();
    let result_task = tokio::spawn(async move { result_run.result().await });

    // Act
    entered.notified().await;
    run.cancel("cancel Reconcile upload").await?;
    release.notify_one();
    let result = result_task.await??;
    store.cancellation_signal.notified().await;

    // Assert
    assert_eq!(result.status, "cancelled");
    assert_eq!(store.cancelled_uploads.load(Ordering::SeqCst), 1);
    assert_eq!(store.artifact_count().await, 0);
    host.close().await?;
    Ok(())
}

#[tokio::test]
async fn profile_write_and_finish_failures_cancel_underlying_reconcile_uploads() -> ProfileResult<()>
{
    // Arrange
    let failures = [ArtifactFailure::WritePart, ArtifactFailure::Finish];
    let input = large_diff_input();

    // Act
    let mut outcomes = Vec::new();
    for (index, failure) in failures.into_iter().enumerate() {
        let store = Arc::new(ProfileArtifactStore::new(failure));
        let host = profile_host(store.clone()).await?;
        let result = run_profile(
            &host,
            &format!("reconcile-upload-failure-{index}"),
            input.clone(),
        )
        .await?;
        outcomes.push((store, result));
        host.close().await?;
    }

    // Assert
    for (store, result) in outcomes {
        assert_eq!(result.status, "failed");
        assert_eq!(store.cancelled_uploads.load(Ordering::SeqCst), 1);
        assert_eq!(store.artifact_count().await, 0);
    }
    Ok(())
}
