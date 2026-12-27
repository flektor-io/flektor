//! Host-owned JSON Schema quality evaluation with bounded snapshot artifacts.

use std::collections::BTreeMap;
use std::sync::Arc;
use tokio::task::yield_now as TaskYieldNow;

use async_trait::async_trait;
use flektor_contracts::domain::utils::CanonicalJson;
use flektor_contracts::ports::{
    ARTIFACT_SCHEMA_VERSION, ArtifactManifest, ArtifactPartition, ArtifactProducer, ArtifactRef,
    ArtifactRetention, ArtifactScope, ArtifactStorePort, ArtifactWriteHandle,
    ArtifactWriteMetadata, CoreError, NodeContext, ResolvedSchema, SNAPSHOT_JSON_CONTENT_TYPE,
    SNAPSHOT_JSON_FORMAT, SchemaRef, SchemaResolverPort,
};
use flektor_host::host_support::data_plane::{
    DataPlaneQualityPort, DataPlaneQuarantine, QualityCapabilityRequest, QualityResult,
};
use flektor_host::host_support::ports::DATA_PLANE_ERRORS;
use flektor_plugin_sdk::{
    DataProviderLimits,
    json_schema::{SchemaLimits, SchemaValidationError, SchemaValidator, SchemaViolation},
};
use futures::StreamExt;
use serde_json::Value;
use sha2::{Digest, Sha256};

const MAX_READ_CHUNK_BYTES: usize = 64 * 1024;
const MAX_WRITE_PARTS: u32 = 1;
const QUALITY_REPORT_VERSION: &[u8] = b"flektor.data_plane.quality.v1\0";

pub struct JsonSchemaDataPlaneQualityPort {
    artifacts: Arc<dyn ArtifactStorePort>,
    schemas: Option<Arc<dyn SchemaResolverPort>>,
    limits: DataProviderLimits,
}

impl JsonSchemaDataPlaneQualityPort {
    pub fn new(
        artifacts: Arc<dyn ArtifactStorePort>,
        schemas: Option<Arc<dyn SchemaResolverPort>>,
    ) -> Self {
        Self {
            artifacts,
            schemas,
            limits: DataProviderLimits::DEFAULT,
        }
    }

    async fn evaluate_request(
        &self,
        context: &NodeContext,
        request: QualityCapabilityRequest,
    ) -> Result<QualityResult, CoreError> {
        request
            .validate()
            .map_err(|_| Self::unsupported("QUALITY request is invalid"))?;
        self.check_control(context)?;
        let schema = self.resolve_schema(context, &request).await?;
        let (validator, schema_fingerprint) = Self::compile_schema(&schema)?;
        let rows = self.read_rows(context, request.source).await?;
        let (artifact_rows, quarantine_rows, row_count, valid_rows, invalid_rows, report_digest) =
            self.validate_rows(
                context,
                &validator,
                &schema_fingerprint,
                rows,
                request.quarantine.is_some(),
            )
            .await?;
        self.check_control(context)?;
        let artifact = self
            .write_rows(
                context,
                &schema_fingerprint,
                "quality-output",
                artifact_rows,
            )
            .await?;
        let quarantine_artifact = if invalid_rows > 0 {
            match (&request.quarantine, quarantine_rows) {
                (Some(quarantine), Some(rows)) => Some(
                    self.write_rows(
                        context,
                        &schema_fingerprint,
                        &format!("quarantine:{}", Self::quarantine_key(quarantine)),
                        rows,
                    )
                    .await?,
                ),
                _ => None,
            }
        } else {
            None
        };
        Ok(QualityResult {
            artifact,
            schema_fingerprint,
            row_count,
            valid_rows,
            invalid_rows,
            quarantine_artifact,
            report_digest,
        })
    }

    async fn resolve_schema(
        &self,
        context: &NodeContext,
        request: &QualityCapabilityRequest,
    ) -> Result<Value, CoreError> {
        if let Some(schema) = &request.schema {
            return Ok(schema.clone());
        }
        let reference = request
            .schema_ref
            .as_ref()
            .map(SchemaRef::parse_wire)
            .transpose()?
            .ok_or_else(|| Self::unsupported("QUALITY schema is missing"))?;
        let resolver = self
            .schemas
            .as_ref()
            .ok_or_else(|| Self::unsupported("QUALITY schema resolver is not configured"))?;
        let resolved: ResolvedSchema = resolver
            .resolve(context, &reference)
            .await
            .map_err(|_| Self::transient("QUALITY schema resolution failed"))?;
        let schema = resolved.verify(&reference)?;
        Ok(Value::Object(schema))
    }

    fn compile_schema(schema: &Value) -> Result<(SchemaValidator, String), CoreError> {
        let canonical = CanonicalJson::canonicalize(schema);
        let bytes = serde_json::to_vec(&canonical)
            .map_err(|_| Self::unsupported("QUALITY schema encoding failed"))?;
        let fingerprint = ArtifactScope::content_hash(&bytes);
        let validator = SchemaValidator::compile_value(schema, SchemaLimits::default())
            .map_err(|_| Self::unsupported("QUALITY schema is outside the supported profile"))?;
        Ok((validator, fingerprint))
    }

    async fn read_rows(
        &self,
        context: &NodeContext,
        source: Value,
    ) -> Result<Vec<Value>, CoreError> {
        DataProviderLimits::validate_payload(&source, self.limits.max_bytes)
            .map_err(|_| Self::limit("QUALITY source exceeded its byte limit"))?;
        let kind = source
            .get("kind")
            .or_else(|| source.get("type"))
            .and_then(Value::as_str)
            .map(str::to_owned);
        if kind.as_deref() == Some("inline") {
            DataProviderLimits::validate_payload(&source, 4 * 1024 * 1024)
                .map_err(|_| Self::limit("QUALITY inline source exceeded its byte limit"))?;
        }
        let rows = match (kind.as_deref(), source) {
            (None, Value::Array(rows)) => rows,
            (Some("inline"), Value::Object(mut source)) => match source.remove("rows") {
                Some(Value::Array(rows)) => rows,
                _ => return Err(Self::unsupported("QUALITY inline source must contain rows")),
            },
            (Some("artifact"), Value::Object(mut source)) => {
                let reference_value = source
                    .remove("ref")
                    .ok_or_else(|| Self::unsupported("QUALITY artifact reference is missing"))?;
                let reference: ArtifactRef = serde_json::from_value(reference_value)
                    .map_err(|_| Self::unsupported("QUALITY artifact reference is invalid"))?;
                self.read_artifact_rows(context, &reference).await?
            }
            (Some("inline"), _) => {
                return Err(Self::unsupported("QUALITY inline source must be an object"));
            }
            (Some("artifact"), _) => {
                return Err(Self::unsupported(
                    "QUALITY artifact source must be an object",
                ));
            }
            (Some(_), _) => return Err(Self::unsupported("QUALITY source kind is unsupported")),
            (None, _) => return Err(Self::unsupported("QUALITY source kind is required")),
        };
        if rows.len() > self.limits.max_rows {
            return Err(Self::limit("QUALITY source exceeded its row limit"));
        }
        Ok(rows)
    }

    async fn read_artifact_rows(
        &self,
        context: &NodeContext,
        reference: &ArtifactRef,
    ) -> Result<Vec<Value>, CoreError> {
        reference
            .validate()
            .map_err(|_| Self::unsupported("QUALITY artifact reference is invalid"))?;
        if reference.format != SNAPSHOT_JSON_FORMAT
            || reference.content_type != SNAPSHOT_JSON_CONTENT_TYPE
            || reference.byte_size > self.limits.max_bytes as u64
        {
            return Err(Self::limit(
                "QUALITY artifact must be a bounded snapshot JSON artifact",
            ));
        }
        if !self.artifacts.supports_bounded_stream_reads() {
            return Err(Self::unsupported(
                "QUALITY artifact store does not provide bounded reads",
            ));
        }
        let mut stream = self
            .artifacts
            .open_read_bounded(context, reference, MAX_READ_CHUNK_BYTES)
            .await
            .map_err(|_| Self::transient("QUALITY artifact read failed"))?;
        let mut bytes = Vec::with_capacity(reference.byte_size as usize);
        let mut byte_count = 0u64;
        while let Some(chunk) = stream.next().await {
            self.check_control(context)?;
            let chunk = chunk.map_err(|_| Self::transient("QUALITY artifact read failed"))?;
            if chunk.len() > MAX_READ_CHUNK_BYTES {
                return Err(Self::limit(
                    "QUALITY artifact chunk exceeded its read bound",
                ));
            }
            byte_count = byte_count
                .checked_add(chunk.len() as u64)
                .ok_or_else(|| Self::limit("QUALITY artifact size overflowed"))?;
            if byte_count > self.limits.max_bytes as u64 || byte_count > reference.byte_size {
                return Err(Self::limit("QUALITY artifact exceeded its byte limit"));
            }
            bytes.extend_from_slice(&chunk);
        }
        if byte_count != reference.byte_size {
            return Err(Self::unsupported(
                "QUALITY artifact size does not match its reference",
            ));
        }
        let digest = ArtifactScope::content_hash(&bytes);
        if digest != reference.digest {
            return Err(Self::unsupported(
                "QUALITY artifact digest does not match its reference",
            ));
        }
        serde_json::from_slice(&bytes)
            .map_err(|_| Self::unsupported("QUALITY artifact is not a JSON row array"))
    }

    async fn validate_rows(
        &self,
        context: &NodeContext,
        validator: &SchemaValidator,
        schema_fingerprint: &str,
        rows: Vec<Value>,
        quarantine: bool,
    ) -> Result<(Vec<Value>, Option<Vec<Value>>, u64, u64, u64, String), CoreError> {
        let row_count =
            u64::try_from(rows.len()).map_err(|_| Self::limit("QUALITY row count overflowed"))?;
        let mut output_rows = Vec::with_capacity(rows.len());
        let mut quarantine_rows = quarantine.then(Vec::new);
        let mut valid_rows = 0u64;
        let mut invalid_rows = 0u64;
        let mut report = Sha256::new();
        report.update(QUALITY_REPORT_VERSION);
        report.update(schema_fingerprint.as_bytes());
        for (index, row) in rows.into_iter().enumerate() {
            if index % 32 == 0 {
                TaskYieldNow().await;
            }
            self.check_control(context)?;
            let mut control = || self.validation_control(context);
            let validation = validator
                .validate_report_with_control(&row, &mut control)
                .map_err(Self::validation_error)?;
            if validation.is_valid() {
                valid_rows += 1;
                output_rows.push(row);
            } else {
                invalid_rows += 1;
                report.update((index as u64).to_be_bytes());
                for violation in &validation.violations {
                    Self::update_report(&mut report, violation);
                }
                if let Some(quarantine_rows) = quarantine_rows.as_mut() {
                    quarantine_rows.push(row);
                } else {
                    output_rows.push(row);
                }
            }
        }
        report.update(row_count.to_be_bytes());
        report.update(valid_rows.to_be_bytes());
        report.update(invalid_rows.to_be_bytes());
        let report_digest = format!("sha256:{}", hex::encode(report.finalize()));
        Ok((
            output_rows,
            quarantine_rows,
            row_count,
            valid_rows,
            invalid_rows,
            report_digest,
        ))
    }

    fn update_report(report: &mut Sha256, violation: &SchemaViolation) {
        report.update((violation.pointer.len() as u64).to_be_bytes());
        report.update(violation.pointer.as_bytes());
        report.update(violation.rule.as_bytes());
    }

    async fn write_rows(
        &self,
        context: &NodeContext,
        schema_fingerprint: &str,
        key: &str,
        rows: Vec<Value>,
    ) -> Result<ArtifactRef, CoreError> {
        self.check_control(context)?;
        let bytes = serde_json::to_vec(&rows)
            .map_err(|_| Self::unsupported("QUALITY output encoding failed"))?;
        if bytes.len() > self.limits.max_bytes {
            return Err(Self::limit("QUALITY output exceeded its byte limit"));
        }
        let scope = ArtifactScope::new(
            context.execution.scope.organization_id.clone(),
            context.execution.scope.project_id.clone(),
        )?;
        let invocation_id = if context.execution.invocation_id.trim().is_empty() {
            context.execution.execution.execution_id.as_str()
        } else {
            context.execution.invocation_id.as_str()
        };
        let identity = ArtifactScope::content_hash(
            format!("{invocation_id}\0{key}\0{schema_fingerprint}").as_bytes(),
        );
        let metadata = ArtifactWriteMetadata {
            scope,
            content_type: SNAPSHOT_JSON_CONTENT_TYPE.into(),
            format: SNAPSHOT_JSON_FORMAT.into(),
            schema_fingerprint: schema_fingerprint.into(),
            producer: ArtifactProducer {
                workflow_id: Self::producer_value(&context.execution.workflow_id, "data-plane"),
                version: Self::producer_value(&context.execution.version, "1.0.0"),
                execution_id: Self::producer_value(
                    &context.execution.execution.execution_id,
                    "unknown-execution",
                ),
                node_id: context
                    .execution
                    .metadata
                    .get("nodeId")
                    .and_then(Value::as_str)
                    .map_or_else(|| "data-plane-quality".into(), str::to_owned),
                attempt: context.execution.attempt.clamp(0, i64::from(u32::MAX)) as u32,
            },
            retention: ArtifactRetention {
                class: "data-plane-quality".into(),
                expires_at: None,
            },
            idempotency_key: format!("quality:{identity}"),
            max_bytes: self.limits.max_bytes as u64,
            max_parts: MAX_WRITE_PARTS,
        };
        let handle = self
            .artifacts
            .begin_write(context, metadata.clone())
            .await
            .map_err(|_| Self::transient("QUALITY artifact write failed"))?;
        let write_result = self
            .finish_write(context, &handle, metadata, rows.len(), bytes)
            .await;
        if write_result.is_err() {
            let _ = self.artifacts.cancel_write(context, &handle).await;
        }
        write_result
    }

    async fn finish_write(
        &self,
        context: &NodeContext,
        handle: &ArtifactWriteHandle,
        metadata: ArtifactWriteMetadata,
        row_count: usize,
        bytes: Vec<u8>,
    ) -> Result<ArtifactRef, CoreError> {
        self.check_control(context)?;
        let byte_size = bytes.len() as u64;
        let content_digest = ArtifactScope::content_hash(&bytes);
        self.artifacts
            .write_part(context, handle, bytes)
            .await
            .map_err(|_| Self::transient("QUALITY artifact write failed"))?;
        self.check_control(context)?;
        let manifest = ArtifactManifest {
            schema_version: ARTIFACT_SCHEMA_VERSION,
            content_type: metadata.content_type,
            format: metadata.format.clone(),
            schema_fingerprint: metadata.schema_fingerprint,
            partitions: vec![ArtifactPartition {
                digest: content_digest,
                byte_size,
                format: metadata.format,
                statistics: BTreeMap::from([
                    ("rowCount".into(), row_count.to_string()),
                    ("encoding".into(), "json-array".into()),
                ]),
            }],
        };
        self.artifacts
            .finish_write(context, handle, manifest)
            .await
            .map_err(|_| Self::transient("QUALITY artifact write failed"))
    }

    fn producer_value(value: &str, fallback: &str) -> String {
        if value.trim().is_empty() {
            fallback.into()
        } else {
            value.into()
        }
    }

    fn quarantine_key(quarantine: &DataPlaneQuarantine) -> String {
        ArtifactScope::content_hash(
            format!("{}\0{}", quarantine.profile, quarantine.key).as_bytes(),
        )
    }

    fn validation_control(&self, context: &NodeContext) -> Result<(), SchemaValidationError> {
        if context.cancellation.is_cancelled() {
            return Err(SchemaValidationError::Cancelled);
        }
        if context
            .execution
            .deadline_at
            .is_some_and(|deadline| context.authority_now() >= deadline)
        {
            return Err(SchemaValidationError::DeadlineExceeded);
        }
        Ok(())
    }

    fn check_control(&self, context: &NodeContext) -> Result<(), CoreError> {
        self.validation_control(context)
            .map_err(Self::validation_error)
    }

    fn validation_error(error: SchemaValidationError) -> CoreError {
        match error {
            SchemaValidationError::Cancelled => {
                DATA_PLANE_ERRORS.classified("DATA_CANCELLED", "QUALITY was cancelled", false, true)
            }
            SchemaValidationError::DeadlineExceeded => DATA_PLANE_ERRORS.classified(
                "DATA_TIMEOUT",
                "QUALITY exceeded its deadline",
                true,
                false,
            ),
            SchemaValidationError::InstanceTooLarge | SchemaValidationError::StepBudgetExceeded => {
                Self::limit("QUALITY schema validation exceeded its resource limit")
            }
            _ => Self::unsupported("QUALITY schema validation failed for an unknown reason"),
        }
    }

    fn unsupported(message: &'static str) -> CoreError {
        DATA_PLANE_ERRORS.classified("DATA_UNSUPPORTED", message, false, true)
    }

    fn limit(message: &'static str) -> CoreError {
        DATA_PLANE_ERRORS.classified("DATA_LIMIT_EXCEEDED", message, false, true)
    }

    fn transient(message: &'static str) -> CoreError {
        DATA_PLANE_ERRORS.classified("DATA_TRANSIENT", message, true, false)
    }
}

#[async_trait]
impl DataPlaneQualityPort for JsonSchemaDataPlaneQualityPort {
    async fn evaluate(
        &self,
        context: &NodeContext,
        request: QualityCapabilityRequest,
    ) -> Result<QualityResult, CoreError> {
        self.evaluate_request(context, request).await
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    use async_trait::async_trait;
    use flektor_contracts::domain::utils::CanonicalJson;
    use flektor_contracts::ports::{
        ARTIFACT_SCHEMA_VERSION, ArtifactManifest, ArtifactOwner, ArtifactPart, ArtifactPartition,
        ArtifactPartitions, ArtifactProducer, ArtifactRef, ArtifactRetention, ArtifactScope,
        ArtifactStorePort, ArtifactStream, ArtifactWriteHandle, ArtifactWriteMetadata, CoreError,
        NodeContext, ResolvedSchema, SNAPSHOT_JSON_CONTENT_TYPE, SNAPSHOT_JSON_FORMAT, SchemaRef,
        SchemaResolverPort,
    };
    use flektor_host::host_support::data_plane::{
        DataPlaneQualityPort, DataPlaneQuarantine, QualityCapabilityRequest,
    };
    use futures::{StreamExt, stream};
    use serde_json::{Value, json};

    use super::JsonSchemaDataPlaneQualityPort;

    #[derive(Default)]
    struct MemoryArtifactStore {
        next_id: AtomicUsize,
        uploads: Mutex<BTreeMap<String, (ArtifactWriteMetadata, Vec<u8>)>>,
        artifacts: Mutex<BTreeMap<String, (ArtifactRef, Vec<u8>)>>,
    }

    struct FixedSchemaResolver {
        reference: SchemaRef,
        schema: serde_json::Map<String, Value>,
    }

    #[async_trait]
    impl SchemaResolverPort for FixedSchemaResolver {
        async fn resolve(
            &self,
            _context: &NodeContext,
            _reference: &SchemaRef,
        ) -> Result<ResolvedSchema, CoreError> {
            Ok(ResolvedSchema {
                reference: self.reference.clone(),
                schema: self.schema.clone(),
            })
        }
    }

    #[async_trait]
    impl ArtifactStorePort for MemoryArtifactStore {
        fn supports_bounded_stream_reads(&self) -> bool {
            true
        }

        async fn begin_write(
            &self,
            _context: &NodeContext,
            metadata: ArtifactWriteMetadata,
        ) -> Result<ArtifactWriteHandle, CoreError> {
            metadata.validate()?;
            let handle_id = format!(
                "quality-upload-{}",
                self.next_id.fetch_add(1, Ordering::Relaxed)
            );
            self.uploads
                .lock()
                .map_err(|_| CoreError::Store {
                    reason: "artifact lock failed".into(),
                })?
                .insert(handle_id.clone(), (metadata.clone(), Vec::new()));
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
            let mut uploads = self.uploads.lock().map_err(|_| CoreError::Store {
                reason: "artifact lock failed".into(),
            })?;
            let (_, data) = uploads
                .get_mut(&handle.handle_id)
                .ok_or_else(|| CoreError::Store {
                    reason: "upload is missing".into(),
                })?;
            let part = ArtifactPart {
                digest: ArtifactScope::content_hash(&bytes),
                byte_size: bytes.len() as u64,
                ordinal: 0,
            };
            data.extend_from_slice(&bytes);
            Ok(part)
        }

        async fn finish_write(
            &self,
            _context: &NodeContext,
            handle: &ArtifactWriteHandle,
            manifest: ArtifactManifest,
        ) -> Result<ArtifactRef, CoreError> {
            manifest.validate()?;
            let (metadata, bytes) = self
                .uploads
                .lock()
                .map_err(|_| CoreError::Store {
                    reason: "artifact lock failed".into(),
                })?
                .remove(&handle.handle_id)
                .ok_or_else(|| CoreError::Store {
                    reason: "upload is missing".into(),
                })?;
            let manifest_digest = manifest.digest()?;
            let artifact = ArtifactRef {
                schema_version: ARTIFACT_SCHEMA_VERSION,
                artifact_id: ArtifactScope::stable_artifact_id(
                    &metadata.scope,
                    &manifest_digest,
                    &metadata.idempotency_key,
                )?,
                scope: metadata.scope,
                digest: ArtifactScope::content_hash(&bytes),
                byte_size: bytes.len() as u64,
                content_type: manifest.content_type,
                format: manifest.format,
                schema_fingerprint: manifest.schema_fingerprint,
                partitions: ArtifactPartitions {
                    count: manifest.partitions.len() as u32,
                    manifest_digest,
                },
                producer: metadata.producer,
                retention: metadata.retention,
            };
            artifact.validate()?;
            self.artifacts
                .lock()
                .map_err(|_| CoreError::Store {
                    reason: "artifact lock failed".into(),
                })?
                .insert(artifact.artifact_id.clone(), (artifact.clone(), bytes));
            Ok(artifact)
        }

        async fn cancel_write(
            &self,
            _context: &NodeContext,
            handle: &ArtifactWriteHandle,
        ) -> Result<(), CoreError> {
            self.uploads
                .lock()
                .map_err(|_| CoreError::Store {
                    reason: "artifact lock failed".into(),
                })?
                .remove(&handle.handle_id);
            Ok(())
        }

        async fn open_read(
            &self,
            _context: &NodeContext,
            reference: &ArtifactRef,
        ) -> Result<ArtifactStream, CoreError> {
            let bytes = self
                .artifacts
                .lock()
                .map_err(|_| CoreError::Store {
                    reason: "artifact lock failed".into(),
                })?
                .get(&reference.artifact_id)
                .map(|(_, bytes)| bytes.clone())
                .ok_or_else(|| CoreError::Store {
                    reason: "artifact is missing".into(),
                })?;
            Ok(Box::pin(stream::once(async move { Ok(bytes) })))
        }

        async fn open_read_bounded(
            &self,
            context: &NodeContext,
            reference: &ArtifactRef,
            max_chunk_bytes: usize,
        ) -> Result<ArtifactStream, CoreError> {
            let mut input = self.open_read(context, reference).await?;
            let bytes = input.next().await.ok_or_else(|| CoreError::Store {
                reason: "artifact is empty".into(),
            })??;
            let chunks = bytes
                .chunks(max_chunk_bytes)
                .map(|chunk| Ok(chunk.to_vec()))
                .collect::<Vec<_>>();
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

    impl MemoryArtifactStore {
        async fn rows(&self, context: &NodeContext, reference: &ArtifactRef) -> Vec<Value> {
            let stream = self
                .open_read(context, reference)
                .await
                .expect("stored artifact opens");
            let bytes = stream
                .fold(Vec::new(), |mut bytes, chunk| async move {
                    bytes.extend(chunk.expect("stored artifact chunk"));
                    bytes
                })
                .await;
            serde_json::from_slice(&bytes).expect("artifact contains JSON rows")
        }

        fn artifact(&self, rows: &[Value], fingerprint: &str) -> ArtifactRef {
            let bytes = serde_json::to_vec(rows).expect("serializes rows");
            let digest = ArtifactScope::content_hash(&bytes);
            let manifest = ArtifactManifest {
                schema_version: ARTIFACT_SCHEMA_VERSION,
                content_type: SNAPSHOT_JSON_CONTENT_TYPE.into(),
                format: SNAPSHOT_JSON_FORMAT.into(),
                schema_fingerprint: fingerprint.into(),
                partitions: vec![ArtifactPartition {
                    digest: digest.clone(),
                    byte_size: bytes.len() as u64,
                    format: SNAPSHOT_JSON_FORMAT.into(),
                    statistics: BTreeMap::new(),
                }],
            };
            let manifest_digest = manifest.digest().expect("manifest digest");
            let scope = ArtifactScope::new("org", "project").expect("scope");
            let reference = ArtifactRef {
                schema_version: ARTIFACT_SCHEMA_VERSION,
                artifact_id: ArtifactScope::stable_artifact_id(&scope, &manifest_digest, "source")
                    .expect("artifact id"),
                scope,
                digest,
                byte_size: bytes.len() as u64,
                content_type: SNAPSHOT_JSON_CONTENT_TYPE.into(),
                format: SNAPSHOT_JSON_FORMAT.into(),
                schema_fingerprint: fingerprint.into(),
                partitions: ArtifactPartitions {
                    count: 1,
                    manifest_digest,
                },
                producer: ArtifactProducer {
                    workflow_id: "orders".into(),
                    version: "1.0.0".into(),
                    execution_id: "quality-test".into(),
                    node_id: "extract".into(),
                    attempt: 1,
                },
                retention: ArtifactRetention {
                    class: "test".into(),
                    expires_at: None,
                },
            };
            self.artifacts
                .lock()
                .expect("artifact lock")
                .insert(reference.artifact_id.clone(), (reference.clone(), bytes));
            reference
        }
    }

    #[tokio::test]
    async fn inline_rows_are_validated_and_quarantined_into_scoped_artifacts() {
        // Arrange
        let store = Arc::new(MemoryArtifactStore::default());
        let quality = JsonSchemaDataPlaneQualityPort::new(store.clone(), None);
        let context = NodeContext::new();
        let request = QualityCapabilityRequest {
            source: json!({
                "kind": "inline",
                "rows": [{"id": 1}, {"id": "invalid"}]
            }),
            schema_ref: None,
            schema: Some(json!({
                "type": "object",
                "properties": {"id": {"type": "integer"}},
                "required": ["id"]
            })),
            quarantine: Some(DataPlaneQuarantine {
                profile: "dead-letter".into(),
                key: "orders".into(),
            }),
        };

        // Act
        let result = quality
            .evaluate(&context, request)
            .await
            .expect("quality evaluates inline rows");
        let valid_rows = store.rows(&context, &result.artifact).await;
        let quarantined_rows = store
            .rows(
                &context,
                result
                    .quarantine_artifact
                    .as_ref()
                    .expect("quarantine artifact"),
            )
            .await;

        // Assert
        assert_eq!(result.row_count, 2);
        assert_eq!(result.valid_rows, 1);
        assert_eq!(result.invalid_rows, 1);
        assert_eq!(valid_rows, vec![json!({"id": 1})]);
        assert_eq!(quarantined_rows, vec![json!({"id": "invalid"})]);
        assert!(result.report_digest.starts_with("sha256:"));
        assert_eq!(
            result.schema_fingerprint,
            result.artifact.schema_fingerprint
        );
    }

    #[tokio::test]
    async fn artifact_sources_are_read_bounded_and_keep_invalid_rows_without_quarantine() {
        // Arrange
        let store = Arc::new(MemoryArtifactStore::default());
        let quality = JsonSchemaDataPlaneQualityPort::new(store.clone(), None);
        let context = NodeContext::new();
        let source = store.artifact(
            &[json!({"id": 1}), json!({"id": "invalid"})],
            &format!("sha256:{}", "a".repeat(64)),
        );
        let request = QualityCapabilityRequest {
            source: json!({"kind": "artifact", "ref": source}),
            schema_ref: None,
            schema: Some(json!({
                "type": "object",
                "properties": {"id": {"type": "integer"}},
                "required": ["id"]
            })),
            quarantine: None,
        };

        // Act
        let result = quality
            .evaluate(&context, request)
            .await
            .expect("quality reads an artifact source");
        let rows = store.rows(&context, &result.artifact).await;

        // Assert
        assert_eq!(result.invalid_rows, 1);
        assert!(result.quarantine_artifact.is_none());
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[1], json!({"id": "invalid"}));
    }

    #[tokio::test]
    async fn quality_rejects_an_unpinned_schema_reference_before_resolving_it() {
        // Arrange
        let quality =
            JsonSchemaDataPlaneQualityPort::new(Arc::new(MemoryArtifactStore::default()), None);
        let context = NodeContext::new();
        let request = QualityCapabilityRequest {
            source: json!({"kind": "inline", "rows": []}),
            schema_ref: Some(json!({"id": "orders", "version": 1})),
            schema: None,
            quarantine: None,
        };

        // Act
        let error = quality
            .evaluate(&context, request)
            .await
            .expect_err("schema ref must be pinned");

        // Assert
        assert!(matches!(
            error,
            CoreError::Structured(error) if error.code == "DATA_UNSUPPORTED"
        ));
    }

    #[tokio::test]
    async fn pinned_schema_references_resolve_and_verify_the_schema_digest() {
        // Arrange
        let schema = json!({"type": "integer"});
        let canonical = CanonicalJson::canonicalize(&schema);
        let bytes = serde_json::to_vec(&canonical).expect("canonical schema serializes");
        let digest = ArtifactScope::content_hash(&bytes);
        let reference = SchemaRef {
            id: "orders".into(),
            version: 1,
            digest: Some(digest.clone()),
        };
        let resolver = Arc::new(FixedSchemaResolver {
            reference: reference.clone(),
            schema: schema.as_object().cloned().expect("object schema"),
        });
        let store = Arc::new(MemoryArtifactStore::default());
        let quality = JsonSchemaDataPlaneQualityPort::new(store.clone(), Some(resolver));
        let context = NodeContext::new();
        let request = QualityCapabilityRequest {
            source: json!({"kind": "inline", "rows": [1, "invalid"]}),
            schema_ref: Some(serde_json::to_value(reference).expect("schema ref serializes")),
            schema: None,
            quarantine: None,
        };

        // Act
        let result = quality
            .evaluate(&context, request)
            .await
            .expect("quality resolves the pinned schema");
        let rows = store.rows(&context, &result.artifact).await;

        // Assert
        assert_eq!(result.schema_fingerprint, digest);
        assert_eq!(result.row_count, 2);
        assert_eq!(result.valid_rows, 1);
        assert_eq!(result.invalid_rows, 1);
        assert_eq!(rows, vec![json!(1), json!("invalid")]);
    }
}
