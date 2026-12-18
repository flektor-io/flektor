use super::QualityAction;
use crate::host_support::data_plane::capability::{
    CdcWindowCapabilityRequest, DataPlaneCapabilityBackend, DataPlaneInvocationContext,
    LoadCapabilityRequest, QualityCapabilityRequest,
};
use crate::host_support::data_plane::etl::{DurableLoadLedger, SourcePosition};
use crate::host_support::ports::{
    DATA_PLANE_ERRORS, LoadReceipt, LoadRequest, LoadStatus, SqlDataPlanePort, SqlLoadRequest,
    is_sha256_digest,
};
use async_trait::async_trait;
use flektor_contracts::domain::context::NodeContext;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::state::{StateKey, StateScope};
use flektor_contracts::domain::utils::redact_text;
use flektor_contracts::ports::{ArtifactRef, ArtifactStorePort, StateStorePort};
use serde::Serialize;
use serde_json::Value;
use std::mem::take as MemTake;
use std::sync::Arc;

mod model;
pub use model::*;

pub struct DataPlaneHostBackend {
    artifacts: Arc<dyn ArtifactStorePort>,
    quality: Arc<dyn DataPlaneQualityPort>,
    sql: Arc<dyn SqlDataPlanePort>,
    cdc: Arc<dyn DataPlaneCdcPort>,
    fencing: Arc<dyn DataPlaneFencingPort>,
    secrets: Option<Arc<dyn DataPlaneSecretPort>>,
    ledger: DurableLoadLedger,
}

impl DataPlaneHostBackend {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        artifacts: Arc<dyn ArtifactStorePort>,
        quality: Arc<dyn DataPlaneQualityPort>,
        sql: Arc<dyn SqlDataPlanePort>,
        cdc: Arc<dyn DataPlaneCdcPort>,
        fencing: Arc<dyn DataPlaneFencingPort>,
        secrets: Option<Arc<dyn DataPlaneSecretPort>>,
        state: Arc<dyn StateStorePort>,
        ledger_scope: StateScope,
        ledger_key: StateKey,
    ) -> Result<Self, CoreError> {
        Ok(Self {
            artifacts,
            quality,
            sql,
            cdc,
            fencing,
            secrets,
            ledger: DurableLoadLedger::new(state, ledger_scope, ledger_key)?,
        })
    }

    async fn quality_value(
        &self,
        context: &DataPlaneInvocationContext,
        request: QualityCapabilityRequest,
    ) -> Result<Value, CoreError> {
        let node_context = context.node_context()?;
        let mut result = self
            .quality
            .evaluate(&node_context, request.clone())
            .await?;
        result.validate(&request)?;
        result.artifact = self
            .artifacts
            .describe(&node_context, &result.artifact)
            .await?;
        if let Some(artifact) = result.quarantine_artifact.as_mut() {
            *artifact = self.artifacts.describe(&node_context, artifact).await?;
        }
        serde_json::to_value(result).map_err(|_error| CoreError::Store {
            reason: format!("encode QUALITY output: {error}", error = "<redacted>"),
        })
    }

    async fn load_value(
        &self,
        context: &DataPlaneInvocationContext,
        request: LoadCapabilityRequest,
    ) -> Result<Value, CoreError> {
        let node_context = context.node_context()?;
        let artifact: ArtifactRef =
            serde_json::from_value(request.artifact.clone()).map_err(|_error| {
                CoreError::Message {
                    message: format!("LOAD artifact is invalid: {error}", error = "<redacted>"),
                }
            })?;
        artifact.validate()?;
        let artifact = self.artifacts.describe(&node_context, &artifact).await?;
        let batch_key = request.batch.batch_key()?;
        validate_load_identity(&request)?;
        let (quarantined_rows, dead_letter_artifact) = quality_policy(&request)?;
        let dead_letter_artifact = match dead_letter_artifact {
            Some(artifact) => Some(self.artifacts.describe(&node_context, &artifact).await?),
            None => None,
        };
        let fencing_token = self.fencing.assign(&node_context, &request.batch).await?;
        if fencing_token < 0 {
            return Err(CoreError::Message {
                message: "host fencing token must not be negative".into(),
            });
        }
        let connection_string = resolve_connection_string(
            request.destination.connection_string.as_deref(),
            self.secrets.as_deref(),
        )?;
        let secret_value = connection_string.1.clone();
        let load = LoadRequest {
            batch_key: batch_key.clone(),
            artifact: artifact.clone(),
            destination: request.destination.profile.clone(),
            fencing_token,
            quarantined_rows,
            dead_letter_artifact: dead_letter_artifact.clone(),
        };
        self.ledger.begin_load(&node_context, &load).await?;
        if let Some(receipt) = self.ledger.lookup_load(&node_context, &load).await? {
            return self
                .finish_load_output(&node_context, &request, receipt)
                .await;
        }
        let sql_request = SqlLoadRequest {
            batch_key,
            destination: request.destination.profile.clone(),
            table: request.destination.table.clone(),
            fencing_token,
            schema_fingerprint: artifact.schema_fingerprint.clone(),
            quarantined_rows,
            dead_letter_artifact,
            connection_string: connection_string.0,
        };
        if let Err(error) = self
            .sql
            .begin_load_with_context(&node_context, sql_request.clone())
            .await
        {
            let _ = self.ledger.abort_load(&node_context, &load.batch_key).await;
            return Err(redact_provider_error(error, secret_value.as_deref()));
        }
        if let Err(error) = self
            .sql
            .write_load_with_context(&node_context, sql_request.clone(), artifact)
            .await
        {
            let _ = self
                .sql
                .abort_load_with_context(&node_context, sql_request)
                .await;
            let _ = self.ledger.abort_load(&node_context, &load.batch_key).await;
            return Err(redact_provider_error(error, secret_value.as_deref()));
        }
        let provider_receipt = self
            .sql
            .commit_load_with_context(&node_context, sql_request)
            .await
            .map_err(|error| redact_provider_error(error, secret_value.as_deref()))?;
        validate_provider_receipt(&provider_receipt, &load)?;
        let mut receipt = self
            .ledger
            .commit_load(
                &node_context,
                &load,
                provider_receipt.rows_written,
                provider_receipt.bytes_written,
            )
            .await?;
        if provider_receipt.status == LoadStatus::AlreadyCommitted {
            receipt.status = LoadStatus::AlreadyCommitted;
        }
        self.finish_load_output(&node_context, &request, receipt)
            .await
    }

    async fn finish_load_output(
        &self,
        context: &NodeContext,
        request: &LoadCapabilityRequest,
        receipt: LoadReceipt,
    ) -> Result<Value, CoreError> {
        let state_revision = if let Some(cdc) = &request.cdc {
            self.cdc.checkpoint(context, cdc, &receipt).await?
        } else {
            self.ledger.revision(context).await?
        };
        serde_json::to_value(LoadOutput {
            batch_key: receipt.batch_key,
            status: receipt.status,
            rows_written: receipt.rows_written,
            quarantined_rows: receipt.quarantined_rows,
            destination: receipt.destination,
            dead_letter_artifact: receipt.dead_letter_artifact,
            state_revision,
        })
        .map_err(|_error| CoreError::Store {
            reason: format!("encode LOAD output: {error}", error = "<redacted>"),
        })
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct LoadOutput {
    batch_key: String,
    status: LoadStatus,
    rows_written: u64,
    quarantined_rows: u64,
    destination: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    dead_letter_artifact: Option<ArtifactRef>,
    state_revision: i64,
}

#[async_trait]
impl DataPlaneCapabilityBackend for DataPlaneHostBackend {
    async fn quality(
        &self,
        context: &DataPlaneInvocationContext,
        request: QualityCapabilityRequest,
    ) -> Result<Value, CoreError> {
        self.quality_value(context, request).await
    }

    async fn load(
        &self,
        context: &DataPlaneInvocationContext,
        request: LoadCapabilityRequest,
    ) -> Result<Value, CoreError> {
        self.load_value(context, request).await
    }

    async fn cdc_window(
        &self,
        context: &DataPlaneInvocationContext,
        request: CdcWindowCapabilityRequest,
    ) -> Result<Value, CoreError> {
        let node_context = context.node_context()?;
        let mut result = self.cdc.read_window(&node_context, request.clone()).await?;
        result.validate(&request)?;
        result.artifact = self
            .artifacts
            .describe(&node_context, &result.artifact)
            .await?;
        serde_json::to_value(result).map_err(|_error| CoreError::Store {
            reason: format!("encode CDC_WINDOW output: {error}", error = "<redacted>"),
        })
    }
}

fn quality_policy(
    request: &LoadCapabilityRequest,
) -> Result<(u64, Option<ArtifactRef>), CoreError> {
    let Some(quality) = &request.quality else {
        return Ok((0, None));
    };
    let action = quality.gate.validate(quality.invalid_rows)?;
    if action == QualityAction::Fail {
        return Err(DATA_PLANE_ERRORS.classified(
            "QUALITY_GATE_FAILED",
            "quality gate rejected the batch",
            false,
            true,
        ));
    }
    if action != QualityAction::Quarantine {
        return Ok((0, None));
    }
    let value = quality
        .dead_letter_artifact
        .as_ref()
        .ok_or_else(|| CoreError::Message {
            message: "quarantine requires a dead-letter artifact".into(),
        })?;
    let artifact: ArtifactRef =
        serde_json::from_value(value.clone()).map_err(|_error| CoreError::Message {
            message: format!(
                "dead-letter artifact is invalid: {error}",
                error = "<redacted>"
            ),
        })?;
    artifact.validate()?;
    Ok((quality.invalid_rows, Some(artifact)))
}

fn validate_load_identity(request: &LoadCapabilityRequest) -> Result<(), CoreError> {
    if request.batch.destination_profile != request.destination.profile {
        return Err(DATA_PLANE_ERRORS.classified(
            "BATCH_DESTINATION_MISMATCH",
            "batch destination profile does not match LOAD destination",
            false,
            true,
        ));
    }
    let Some(cdc) = &request.cdc else {
        return Ok(());
    };
    let end_position: SourcePosition =
        serde_json::from_value(cdc.end_position.clone()).map_err(|_| CoreError::Message {
            message: "LOAD CDC endPosition is invalid".into(),
        })?;
    if cdc.pipeline_id != request.batch.pipeline_id
        || cdc.shard != request.batch.logical_partition
        || end_position != request.batch.end_position
    {
        return Err(DATA_PLANE_ERRORS.classified(
            "CDC_BATCH_MISMATCH",
            "LOAD CDC metadata does not match the batch identity",
            false,
            true,
        ));
    }
    Ok(())
}

fn resolve_connection_string(
    reference: Option<&str>,
    secrets: Option<&dyn DataPlaneSecretPort>,
) -> Result<(Option<String>, Option<String>), CoreError> {
    let Some(reference) = reference else {
        return Ok((None, None));
    };
    let handle = reference
        .strip_prefix("@secret.")
        .filter(|handle| !handle.trim().is_empty())
        .ok_or_else(|| CoreError::Message {
            message: "connectionString must be a @secret.NAME reference".into(),
        })?;
    let resolver = secrets.ok_or_else(|| CoreError::Message {
        message: "secret resolver is unavailable".into(),
    })?;
    let value = resolver.resolve(handle).map_err(|_| CoreError::Message {
        message: "secret resolution failed".into(),
    })?;
    String::from_utf8(value)
        .map(|value| (Some(value.clone()), Some(value)))
        .map_err(|_| CoreError::Message {
            message: "resolved connection secret is not UTF-8".into(),
        })
}

fn redact_provider_error(error: CoreError, secret: Option<&str>) -> CoreError {
    let redact = |message: String| redact_provider_text(&message, secret);
    match error {
        CoreError::InvalidCommand { reason: message } => CoreError::InvalidCommand {
            reason: redact(message),
        },
        CoreError::PolicyRejected { reason: message } => CoreError::PolicyRejected {
            reason: redact(message),
        },
        CoreError::AdapterNotConfigured { adapter: message } => CoreError::AdapterNotConfigured {
            adapter: redact(message),
        },
        CoreError::Blob { reason: message } => CoreError::Blob {
            reason: redact(message),
        },
        CoreError::Queue { reason: message } => CoreError::Queue {
            reason: redact(message),
        },
        CoreError::ScopeInvalid { reason: message } => CoreError::ScopeInvalid {
            reason: redact(message),
        },
        CoreError::AuthorizationUnavailable { reason: message } => {
            CoreError::AuthorizationUnavailable {
                reason: redact(message),
            }
        }
        CoreError::Store { reason: message } => CoreError::Store {
            reason: redact(message),
        },
        CoreError::Message { message } => CoreError::Message {
            message: redact(message),
        },
        CoreError::Structured(mut error) => {
            error.message = redact(error.message);
            error.details = error
                .details
                .into_iter()
                .map(|value| redact_provider_value(value, secret))
                .collect();
            CoreError::Structured(error)
        }
        error => error,
    }
}

fn redact_provider_text(message: &str, secret: Option<&str>) -> String {
    let replaced = secret.filter(|secret| !secret.is_empty()).map_or_else(
        || message.to_owned(),
        |secret| message.replace(secret, "••••"),
    );
    redact_text(&replaced)
}

fn redact_provider_value(value: Value, secret: Option<&str>) -> Value {
    match value {
        Value::String(value) => Value::String(redact_provider_text(&value, secret)),
        Value::Array(values) => Value::Array(
            values
                .into_iter()
                .map(|value| redact_provider_value(value, secret))
                .collect(),
        ),
        Value::Object(mut values) => {
            for value in values.values_mut() {
                *value = redact_provider_value(MemTake(value), secret);
            }
            Value::Object(values)
        }
        value => value,
    }
}

fn validate_provider_receipt(
    receipt: &LoadReceipt,
    request: &LoadRequest,
) -> Result<(), CoreError> {
    receipt.validate()?;
    let fencing_matches = match receipt.status {
        LoadStatus::Committed => receipt.fencing_token == request.fencing_token,
        LoadStatus::AlreadyCommitted => receipt.fencing_token <= request.fencing_token,
        LoadStatus::Aborted => false,
    };
    if receipt.batch_key != request.batch_key
        || receipt.destination != request.destination
        || receipt.schema_fingerprint != request.artifact.schema_fingerprint
        || !fencing_matches
    {
        return Err(DATA_PLANE_ERRORS.classified(
            "LOAD_RECEIPT_MISMATCH",
            "destination returned a receipt for a different load",
            false,
            true,
        ));
    }
    Ok(())
}

fn validate_digest(value: &str, field: &str) -> Result<(), CoreError> {
    if !is_sha256_digest(value) {
        return Err(CoreError::Message {
            message: format!("{field} must be a sha256 digest"),
        });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::host_support::data_plane::capability::{
        CdcLoadMetadata, CdcWindowCapabilityRequest, LoadCapabilityRequest,
        QualityCapabilityRequest,
    };
    use crate::host_support::data_plane::etl::BatchIdentity;
    use crate::host_support::data_plane::host_backend::model::{
        CdcWindowResult, DataPlaneCdcPort, DataPlaneFencingPort, DataPlaneQualityPort,
        DataPlaneSecretPort, QualityResult,
    };
    use crate::host_support::data_plane::host_backend::{
        DataPlaneHostBackend, quality_policy, redact_provider_error, redact_provider_text,
        redact_provider_value, resolve_connection_string, validate_load_identity,
        validate_provider_receipt,
    };

    use super::super::QualityAction;
    use super::super::capability::{DataPlaneQuarantine, LoadDestination, LoadQualityPolicy};
    use super::super::etl::{SourcePosition, SourceSnapshot};
    use crate::host_support::data_plane::capability::{
        DataPlaneCapabilityBackend, DataPlaneInvocationContext,
    };
    use crate::host_support::data_plane::etl::QualityGate;
    use crate::host_support::ports::{
        LoadReceipt, LoadRequest, LoadStatus, SqlDataPlanePort, SqlLoadRequest, SqlQueryRequest,
    };
    use async_trait::async_trait;
    use flektor_contracts::domain::context::{ExecutionRef, NodeContext};
    use flektor_contracts::domain::error::{CoreError, StructuredError};
    use flektor_contracts::domain::state::{
        HydratedState, StateCommit, StateEntry, StateHydration, StateKey, StateKeyPage,
        StateLookup, StateMutation, StateOperation, StateScope,
    };
    use flektor_contracts::ports::{
        ArtifactManifest, ArtifactOwner, ArtifactPart, ArtifactPartitions, ArtifactRef,
        ArtifactScope, ArtifactStorePort, ArtifactStream, ArtifactWriteHandle,
        ArtifactWriteMetadata, StateStorePort,
    };
    use futures::stream;
    use serde_json::Value;
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::sync::Mutex;

    #[derive(Default)]
    struct MemoryState {
        value: Mutex<Option<(StateKey, StateEntry)>>,
    }

    #[async_trait]
    impl StateStorePort for MemoryState {
        async fn load_state(
            &self,
            _context: &NodeContext,
            _scope: &StateScope,
            _hydration: StateHydration,
        ) -> Result<HydratedState, CoreError> {
            Err(CoreError::Message {
                message: "unused".into(),
            })
        }

        async fn fetch(
            &self,
            _context: &NodeContext,
            _scope: &StateScope,
            _key: &StateKey,
            _revision: i64,
        ) -> Result<StateLookup, CoreError> {
            Err(CoreError::Message {
                message: "unused".into(),
            })
        }

        async fn get(
            &self,
            _context: &NodeContext,
            _scope: &StateScope,
            key: &StateKey,
        ) -> Result<StateLookup, CoreError> {
            Ok(self
                .value
                .lock()
                .expect("state lock")
                .as_ref()
                .filter(|(stored, _)| stored == key)
                .map(|(_, entry)| entry.clone()))
        }

        async fn get_many(
            &self,
            _context: &NodeContext,
            _scope: &StateScope,
            _keys: &[StateKey],
        ) -> Result<BTreeMap<StateKey, StateEntry>, CoreError> {
            Err(CoreError::Message {
                message: "unused".into(),
            })
        }

        async fn list_keys(
            &self,
            _context: &NodeContext,
            _scope: &StateScope,
            _after: Option<&StateKey>,
            _limit: usize,
        ) -> Result<StateKeyPage, CoreError> {
            Err(CoreError::Message {
                message: "unused".into(),
            })
        }

        async fn apply(
            &self,
            _context: &NodeContext,
            mutation: StateMutation,
        ) -> Result<StateCommit, CoreError> {
            let StateOperation::Set {
                key,
                value,
                expected_revision,
            } = mutation.operations.into_iter().next().expect("set")
            else {
                return Err(CoreError::Message {
                    message: "set required".into(),
                });
            };
            let mut stored = self.value.lock().expect("state lock");
            let revision = stored.as_ref().map_or(0, |(_, entry)| entry.revision);
            if expected_revision != Some(revision) {
                return Err(CoreError::ExecutionConflict);
            }
            let entry = StateEntry {
                value,
                revision: revision + 1,
                updated_at: chrono::Utc::now(),
            };
            *stored = Some((key.clone(), entry.clone()));
            Ok(StateCommit {
                scope: mutation.scope,
                revision: entry.revision,
                entries: [(key, entry)].into_iter().collect(),
            })
        }
    }

    struct ArtifactStore;

    #[async_trait]
    impl ArtifactStorePort for ArtifactStore {
        async fn begin_write(
            &self,
            _context: &NodeContext,
            _metadata: ArtifactWriteMetadata,
        ) -> Result<ArtifactWriteHandle, CoreError> {
            Err(CoreError::Message {
                message: "unused".into(),
            })
        }

        async fn write_part(
            &self,
            _context: &NodeContext,
            _handle: &ArtifactWriteHandle,
            _bytes: Vec<u8>,
        ) -> Result<ArtifactPart, CoreError> {
            Err(CoreError::Message {
                message: "unused".into(),
            })
        }

        async fn finish_write(
            &self,
            _context: &NodeContext,
            _handle: &ArtifactWriteHandle,
            _manifest: ArtifactManifest,
        ) -> Result<ArtifactRef, CoreError> {
            Err(CoreError::Message {
                message: "unused".into(),
            })
        }

        async fn cancel_write(
            &self,
            _context: &NodeContext,
            _handle: &ArtifactWriteHandle,
        ) -> Result<(), CoreError> {
            Ok(())
        }

        async fn open_read(
            &self,
            _context: &NodeContext,
            _reference: &ArtifactRef,
        ) -> Result<ArtifactStream, CoreError> {
            Ok(Box::pin(stream::empty()))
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

    struct Quality;

    #[async_trait]
    impl DataPlaneQualityPort for Quality {
        async fn evaluate(
            &self,
            _context: &NodeContext,
            _request: QualityCapabilityRequest,
        ) -> Result<QualityResult, CoreError> {
            Ok(QualityResult {
                artifact: artifact(),
                schema_fingerprint: digest(),
                row_count: 2,
                valid_rows: 1,
                invalid_rows: 1,
                quarantine_artifact: None,
                report_digest: digest(),
            })
        }
    }

    struct Fence;

    #[async_trait]
    impl DataPlaneFencingPort for Fence {
        async fn assign(
            &self,
            _context: &NodeContext,
            _batch: &BatchIdentity,
        ) -> Result<i64, CoreError> {
            Ok(7)
        }
    }

    struct Secrets;

    impl DataPlaneSecretPort for Secrets {
        fn resolve(&self, handle: &str) -> Result<Vec<u8>, CoreError> {
            Ok(format!("secret-for-{handle}").into_bytes())
        }
    }

    struct Sql;

    #[async_trait]
    impl SqlDataPlanePort for Sql {
        async fn query_with_context(
            &self,
            _context: &NodeContext,
            _request: SqlQueryRequest,
        ) -> Result<Value, CoreError> {
            Err(CoreError::Message {
                message: "unused".into(),
            })
        }

        async fn extract_with_context(
            &self,
            _context: &NodeContext,
            _request: SqlQueryRequest,
        ) -> Result<ArtifactRef, CoreError> {
            Err(CoreError::Message {
                message: "unused".into(),
            })
        }

        async fn begin_load_with_context(
            &self,
            _context: &NodeContext,
            request: SqlLoadRequest,
        ) -> Result<(), CoreError> {
            request.validate()
        }

        async fn write_load_with_context(
            &self,
            _context: &NodeContext,
            _request: SqlLoadRequest,
            _artifact: ArtifactRef,
        ) -> Result<(), CoreError> {
            Ok(())
        }

        async fn commit_load_with_context(
            &self,
            _context: &NodeContext,
            request: SqlLoadRequest,
        ) -> Result<LoadReceipt, CoreError> {
            Ok(LoadReceipt {
                batch_key: request.batch_key,
                status: LoadStatus::Committed,
                rows_written: 1,
                bytes_written: 10,
                destination: request.destination,
                schema_fingerprint: request.schema_fingerprint,
                fencing_token: request.fencing_token,
                quarantined_rows: request.quarantined_rows,
                dead_letter_artifact: request.dead_letter_artifact,
            })
        }

        async fn abort_load(&self, _request: SqlLoadRequest) -> Result<(), CoreError> {
            Ok(())
        }
    }

    struct Cdc;

    #[async_trait]
    impl DataPlaneCdcPort for Cdc {
        async fn read_window(
            &self,
            _context: &NodeContext,
            _request: CdcWindowCapabilityRequest,
        ) -> Result<CdcWindowResult, CoreError> {
            let batch = batch();
            Ok(CdcWindowResult {
                artifact: artifact(),
                batch_key: batch.batch_key()?,
                cdc: CdcLoadMetadata {
                    subscription_id: "subscription".into(),
                    pipeline_id: "orders".into(),
                    shard: "0".into(),
                    epoch: 1,
                    end_position: serde_json::to_value(&batch.end_position).map_err(|error| {
                        CoreError::Message {
                            message: error.to_string(),
                        }
                    })?,
                    expected_state_revision: 0,
                    lag_ms: 0,
                    lag_bytes: 0,
                    change_count: 0,
                    empty_window_outcome: None,
                },
                batch,
            })
        }

        async fn checkpoint(
            &self,
            _context: &NodeContext,
            _cdc: &CdcLoadMetadata,
            _receipt: &LoadReceipt,
        ) -> Result<i64, CoreError> {
            Ok(11)
        }
    }

    fn digest() -> String {
        format!("sha256:{}", "a".repeat(64))
    }

    fn artifact() -> ArtifactRef {
        ArtifactRef {
            schema_version: 1,
            artifact_id: "art_orders".into(),
            scope: ArtifactScope::new("tenant", "default").expect("scope"),
            digest: digest(),
            byte_size: 1,
            content_type: "application/vnd.apache.parquet".into(),
            format: "parquet".into(),
            schema_fingerprint: digest(),
            partitions: ArtifactPartitions {
                count: 1,
                manifest_digest: digest(),
            },
            producer: Default::default(),
            retention: Default::default(),
        }
    }

    fn context() -> DataPlaneInvocationContext {
        DataPlaneInvocationContext {
            execution_id: "execution".into(),
            invocation_id: "invocation".into(),
            node_id: "load".into(),
            attempt: 1,
            idempotency_key: "idempotency".into(),
            metadata: [("runId".into(), Value::String("run-0".into()))]
                .into_iter()
                .collect(),
            secret_handles: Vec::new(),
            resource_refs: Vec::new(),
        }
    }

    fn batch() -> BatchIdentity {
        let position = |value: &str| SourcePosition {
            watermark: value.into(),
            tie_breaker: value.into(),
            source_version: "v1".into(),
        };
        BatchIdentity {
            pipeline_id: "orders".into(),
            logical_partition: "0".into(),
            source_snapshot: SourceSnapshot::Snapshot {
                id: "snapshot".into(),
                taken_at: "2026-01-01T00:00:00Z".into(),
            },
            start_position: position("1"),
            end_position: position("2"),
            destination_profile: "postgres.orders".into(),
        }
    }

    fn backend() -> DataPlaneHostBackend {
        DataPlaneHostBackend::new(
            Arc::new(ArtifactStore),
            Arc::new(Quality),
            Arc::new(Sql),
            Arc::new(Cdc),
            Arc::new(Fence),
            Some(Arc::new(Secrets)),
            Arc::new(MemoryState::default()),
            StateScope::Execution(ExecutionRef::new("execution", "run").expect("execution")),
            StateKey::user("data-plane-ledger").expect("key"),
        )
        .expect("backend")
    }

    #[tokio::test]
    async fn load_commits_through_artifact_ledger_and_sql_without_exposing_secret() {
        // Arrange
        let arrange_backend = backend();
        let arrange_request = LoadCapabilityRequest {
            batch: batch(),
            artifact: serde_json::to_value(artifact()).expect("artifact"),
            destination: LoadDestination {
                profile: "postgres.orders".into(),
                table: "public.orders".into(),
                connection_string: Some("@secret.PG_URL".into()),
            },
            quality: Some(LoadQualityPolicy {
                invalid_rows: 1,
                gate: QualityGate {
                    name: "orders".into(),
                    action: QualityAction::Quarantine,
                    max_invalid_rows: Some(0),
                },
                dead_letter_artifact: Some(serde_json::to_value(artifact()).expect("artifact")),
            }),
            cdc: None,
        };

        // Act
        let committed_output = arrange_backend
            .load(&context(), arrange_request.clone())
            .await
            .expect("load output");
        let mut retry_request = arrange_request;
        retry_request.cdc = Some(CdcLoadMetadata {
            subscription_id: "orders-cdc".into(),
            pipeline_id: "orders".into(),
            shard: "0".into(),
            epoch: 7,
            end_position: serde_json::to_value(batch().end_position).expect("end position"),
            expected_state_revision: 3,
            lag_ms: 0,
            lag_bytes: 0,
            change_count: 0,
            empty_window_outcome: None,
        });
        let already_committed_output = arrange_backend
            .load(&context(), retry_request)
            .await
            .expect("retry output");

        // Assert
        assert_eq!(committed_output["status"], "committed");
        assert_eq!(committed_output["quarantinedRows"], 1);
        assert_eq!(already_committed_output["status"], "already_committed");
        assert_eq!(already_committed_output["stateRevision"], 11);
        assert!(!committed_output.to_string().contains("secret-for-PG_URL"));
        assert!(
            !already_committed_output
                .to_string()
                .contains("secret-for-PG_URL")
        );
    }

    #[tokio::test]
    async fn quality_and_cdc_outputs_are_validated_and_described() {
        // Arrange
        let backend = backend();
        let quality_request = QualityCapabilityRequest {
            source: serde_json::json!({"rows": 2}),
            schema_ref: Some(serde_json::json!({
                "id": "orders.v1",
                "version": 1,
                "digest": digest()
            })),
            schema: None,
            quarantine: None,
        };
        let cdc_request = CdcWindowCapabilityRequest {
            subscription_id: "subscription".into(),
            pipeline_id: "orders".into(),
            source_profile: "postgres".into(),
            shard: "0".into(),
            max_changes: 10,
            retention_policy: Default::default(),
            empty_window: Default::default(),
        };

        // Act
        let quality = backend
            .quality(&context(), quality_request)
            .await
            .expect("quality output");
        let cdc = backend
            .cdc_window(&context(), cdc_request)
            .await
            .expect("cdc output");

        // Assert
        assert_eq!(quality["rowCount"], 2);
        assert_eq!(cdc["cdc"]["shard"], "0");
        assert_eq!(cdc["batchKey"].as_str().map(str::len), Some(70));
    }

    #[test]
    fn output_validators_reject_mismatches_and_invalid_digests() {
        // Arrange
        let quality_request = QualityCapabilityRequest {
            source: serde_json::json!({"rows": 1}),
            schema_ref: Some(serde_json::json!({
                "id": "orders.v1",
                "version": 1,
                "digest": digest()
            })),
            schema: None,
            quarantine: None,
        };
        let valid_quality = QualityResult {
            artifact: artifact(),
            schema_fingerprint: digest(),
            row_count: 2,
            valid_rows: 1,
            invalid_rows: 1,
            quarantine_artifact: None,
            report_digest: digest(),
        };
        let mut wrong_schema = valid_quality.clone();
        wrong_schema.schema_fingerprint = format!("sha256:{}", "b".repeat(64));
        let mut wrong_count = valid_quality.clone();
        wrong_count.row_count = 3;
        let mut wrong_report = valid_quality.clone();
        wrong_report.report_digest = "not-a-digest".into();
        let mut quarantine = valid_quality;
        quarantine.quarantine_artifact = None;
        let mut quarantine_request = quality_request.clone();
        quarantine_request.quarantine = Some(DataPlaneQuarantine {
            profile: "s3".into(),
            key: "dead-letter".into(),
        });

        // Act
        let schema_result = wrong_schema.validate(&quality_request);
        let count_result = wrong_count.validate(&quality_request);
        let report_result = wrong_report.validate(&quality_request);
        let quarantine_result = quarantine.validate(&quarantine_request);

        // Assert
        assert!(schema_result.is_err());
        assert!(count_result.is_err());
        assert!(report_result.is_err());
        assert!(quarantine_result.is_err());
    }

    #[test]
    fn policy_and_secret_helpers_cover_optional_and_failure_paths() {
        // Arrange
        let request = LoadCapabilityRequest {
            batch: batch(),
            artifact: serde_json::to_value(artifact()).expect("artifact"),
            destination: LoadDestination {
                profile: "postgres.orders".into(),
                table: "public.orders".into(),
                connection_string: None,
            },
            quality: None,
            cdc: None,
        };
        let no_quality = quality_policy(&request);
        let no_reference = resolve_connection_string(None, None);
        let invalid_reference = resolve_connection_string(Some("postgres://plain"), None);
        let unavailable = resolve_connection_string(Some("@secret.DB"), None);

        // Act
        let policy = no_quality.expect("default quality policy");
        let no_reference = no_reference.expect("optional connection");
        let invalid_reference = invalid_reference.expect_err("reference format");
        let unavailable = unavailable.expect_err("resolver");

        // Assert
        assert_eq!(policy.0, 0);
        assert!(policy.1.is_none());
        assert!(no_reference.0.is_none());
        assert!(no_reference.1.is_none());
        assert!(invalid_reference.to_string().contains("<redacted>"));
        assert!(!invalid_reference.to_string().contains("@secret"));
        assert!(unavailable.to_string().contains("<redacted>"));
    }

    fn load_capability_request(
        quality: Option<LoadQualityPolicy>,
        cdc: Option<CdcLoadMetadata>,
    ) -> LoadCapabilityRequest {
        LoadCapabilityRequest {
            batch: batch(),
            artifact: serde_json::to_value(artifact()).expect("artifact"),
            destination: LoadDestination {
                profile: "postgres.orders".into(),
                table: "public.orders".into(),
                connection_string: None,
            },
            quality,
            cdc,
        }
    }

    fn cdc_metadata() -> CdcLoadMetadata {
        CdcLoadMetadata {
            subscription_id: "subscription".into(),
            pipeline_id: "orders".into(),
            shard: "0".into(),
            epoch: 1,
            end_position: serde_json::to_value(&batch().end_position).expect("position"),
            expected_state_revision: 0,
            lag_ms: 0,
            lag_bytes: 0,
            change_count: 0,
            empty_window_outcome: None,
        }
    }

    struct NegativeFence;

    #[async_trait]
    impl DataPlaneFencingPort for NegativeFence {
        async fn assign(
            &self,
            _context: &NodeContext,
            _batch: &BatchIdentity,
        ) -> Result<i64, CoreError> {
            Ok(-1)
        }
    }

    struct FailingSql {
        stage: &'static str,
    }

    #[async_trait]
    impl SqlDataPlanePort for FailingSql {
        async fn query_with_context(
            &self,
            _context: &NodeContext,
            _request: SqlQueryRequest,
        ) -> Result<Value, CoreError> {
            Ok(Value::Null)
        }

        async fn extract_with_context(
            &self,
            _context: &NodeContext,
            _request: SqlQueryRequest,
        ) -> Result<ArtifactRef, CoreError> {
            Ok(artifact())
        }

        async fn begin_load_with_context(
            &self,
            _context: &NodeContext,
            _request: SqlLoadRequest,
        ) -> Result<(), CoreError> {
            if self.stage == "begin" {
                Err(CoreError::Message {
                    message: "begin failed".into(),
                })
            } else {
                Ok(())
            }
        }

        async fn write_load_with_context(
            &self,
            _context: &NodeContext,
            _request: SqlLoadRequest,
            _artifact: ArtifactRef,
        ) -> Result<(), CoreError> {
            if self.stage == "write" {
                Err(CoreError::Message {
                    message: "write failed".into(),
                })
            } else {
                Ok(())
            }
        }

        async fn commit_load_with_context(
            &self,
            _context: &NodeContext,
            request: SqlLoadRequest,
        ) -> Result<LoadReceipt, CoreError> {
            if self.stage == "commit" {
                return Err(CoreError::Message {
                    message: "commit failed".into(),
                });
            }
            Ok(LoadReceipt {
                batch_key: request.batch_key,
                status: LoadStatus::Committed,
                rows_written: 1,
                bytes_written: 1,
                destination: request.destination,
                schema_fingerprint: request.schema_fingerprint,
                fencing_token: request.fencing_token,
                quarantined_rows: request.quarantined_rows,
                dead_letter_artifact: request.dead_letter_artifact,
            })
        }

        async fn abort_load(&self, _request: SqlLoadRequest) -> Result<(), CoreError> {
            Ok(())
        }
    }

    struct InvalidSecrets;

    impl DataPlaneSecretPort for InvalidSecrets {
        fn resolve(&self, handle: &str) -> Result<Vec<u8>, CoreError> {
            if handle == "error" {
                Err(CoreError::Message {
                    message: "secret error".into(),
                })
            } else {
                Ok(vec![0xff])
            }
        }
    }

    #[tokio::test]
    async fn load_reuses_committed_ledger_entries_and_advances_cdc_checkpoint() {
        // Arrange
        let backend = backend();
        let request = load_capability_request(None, Some(cdc_metadata()));

        // Act
        let first = backend
            .load(&context(), request.clone())
            .await
            .expect("first load");
        let retry = backend.load(&context(), request).await.expect("retry load");

        // Assert
        assert_eq!(first["stateRevision"], 11);
        assert_eq!(retry["status"], "already_committed");
        assert_eq!(retry["stateRevision"], 11);
    }

    #[tokio::test]
    async fn load_cleans_up_and_redacts_provider_failures_and_rejects_fencing() {
        // Arrange
        let request = load_capability_request(None, None);
        let mut begin_backend = backend();
        begin_backend.sql = Arc::new(FailingSql { stage: "begin" });
        let mut write_backend = backend();
        write_backend.sql = Arc::new(FailingSql { stage: "write" });
        let mut commit_backend = backend();
        commit_backend.sql = Arc::new(FailingSql { stage: "commit" });
        let mut fenced_backend = backend();
        fenced_backend.fencing = Arc::new(NegativeFence);

        // Act
        let begin = begin_backend.load(&context(), request.clone()).await;
        let write = write_backend.load(&context(), request.clone()).await;
        let commit = commit_backend.load(&context(), request.clone()).await;
        let fenced = fenced_backend.load(&context(), request).await;

        // Assert
        assert_eq!(begin.expect_err("begin").to_string(), "<redacted>");
        assert_eq!(write.expect_err("write").to_string(), "<redacted>");
        assert_eq!(commit.expect_err("commit").to_string(), "<redacted>");
        assert!(
            fenced
                .expect_err("negative fencing")
                .to_string()
                .contains("<redacted>")
        );
    }

    #[test]
    fn helper_contracts_cover_identity_redaction_receipts_and_secret_resolution() {
        // Arrange
        let mut destination_mismatch = load_capability_request(None, None);
        destination_mismatch.batch.destination_profile = "other".into();
        let mut cdc_mismatch = load_capability_request(None, Some(cdc_metadata()));
        cdc_mismatch.cdc.as_mut().expect("cdc").pipeline_id = "other".into();
        let mut invalid_cdc = load_capability_request(None, Some(cdc_metadata()));
        invalid_cdc.cdc.as_mut().expect("cdc").end_position = Value::String("bad".into());
        let load = LoadRequest {
            batch_key: "batch".into(),
            artifact: artifact(),
            destination: "postgres.orders".into(),
            fencing_token: 7,
            quarantined_rows: 0,
            dead_letter_artifact: None,
        };
        let valid_receipt = LoadReceipt {
            batch_key: "batch".into(),
            status: LoadStatus::Committed,
            rows_written: 1,
            bytes_written: 1,
            destination: "postgres.orders".into(),
            schema_fingerprint: digest(),
            fencing_token: 7,
            quarantined_rows: 0,
            dead_letter_artifact: None,
        };
        let structured = StructuredError {
            details: vec![
                serde_json::json!({"token": "s3-secret"}),
                serde_json::json!(["s3-secret"]),
            ],
            ..StructuredError::new("PROVIDER", "s3-secret failed")
        }
        .into_error();

        // Act
        let destination_result = validate_load_identity(&destination_mismatch);
        let cdc_result = validate_load_identity(&cdc_mismatch);
        let invalid_cdc_result = validate_load_identity(&invalid_cdc);
        let receipt_result = validate_provider_receipt(&valid_receipt, &load);
        let mut bad_receipt = valid_receipt.clone();
        bad_receipt.batch_key = "other".into();
        let receipt_mismatch = validate_provider_receipt(&bad_receipt, &load);
        let mut idempotent_receipt = valid_receipt.clone();
        idempotent_receipt.status = LoadStatus::AlreadyCommitted;
        idempotent_receipt.fencing_token = 6;
        let idempotent_retry = validate_provider_receipt(&idempotent_receipt, &load);
        idempotent_receipt.fencing_token = 8;
        let future_fence_mismatch = validate_provider_receipt(&idempotent_receipt, &load);
        let redacted = redact_provider_error(structured, Some("s3-secret"));
        let resolved = resolve_connection_string(Some("@secret.PG"), Some(&Secrets));
        let invalid_utf8 = resolve_connection_string(Some("@secret.PG"), Some(&InvalidSecrets));
        let secret_error = resolve_connection_string(Some("@secret.error"), Some(&InvalidSecrets));

        // Assert
        assert!(destination_result.is_err());
        assert!(cdc_result.is_err());
        assert!(invalid_cdc_result.is_err());
        assert!(receipt_result.is_ok());
        assert!(receipt_mismatch.is_err());
        assert!(idempotent_retry.is_ok());
        assert!(future_fence_mismatch.is_err());
        assert!(!redacted.to_string().contains("s3-secret"));
        assert_eq!(
            resolved.expect("secret").0.as_deref(),
            Some("secret-for-PG")
        );
        assert!(invalid_utf8.is_err());
        assert!(secret_error.is_err());
    }

    #[test]
    fn redaction_handles_each_provider_error_shape_and_nested_values() {
        // Arrange
        let secret = "secret-value";
        let errors = vec![
            CoreError::InvalidCommand {
                reason: secret.into(),
            },
            CoreError::PolicyRejected {
                reason: secret.into(),
            },
            CoreError::AdapterNotConfigured {
                adapter: secret.into(),
            },
            CoreError::Blob {
                reason: secret.into(),
            },
            CoreError::Queue {
                reason: secret.into(),
            },
            CoreError::ScopeInvalid {
                reason: secret.into(),
            },
            CoreError::AuthorizationUnavailable {
                reason: secret.into(),
            },
            CoreError::Store {
                reason: secret.into(),
            },
            CoreError::Message {
                message: secret.into(),
            },
            CoreError::ExecutionConflict,
        ];
        let nested = serde_json::json!({"array": [secret, 1], "object": {"value": secret}});

        // Act
        let redacted = errors
            .into_iter()
            .map(|error| redact_provider_error(error, Some(secret)).to_string())
            .collect::<Vec<_>>();
        let nested = redact_provider_value(nested, Some(secret));
        let plain = redact_provider_text("safe", None);

        // Assert
        assert!(redacted.iter().all(|message| !message.contains(secret)));
        assert!(!nested.to_string().contains(secret));
        assert_eq!(plain, "safe");
    }
}
