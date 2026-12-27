#![allow(unexpected_cfgs)]

use crate::reconcile as flektor_reconcile;

pub use flektor_reconcile::{contract, definition};

mod provider_impl {
    use std::io::{Error as IoError, ErrorKind, Write};
    use std::mem::take;
    use std::sync::Arc;

    use async_trait::async_trait;
    use flektor_plugin_sdk::{
        ConnectorErrorKind, ConnectorServices, INLINE_MAX_BYTES, Invocation, OperatorError,
        OperatorHandler, OperatorOutput, OperatorRegistration, PayloadRef, StaticConnectorPackage,
        UploadSession,
    };
    use futures::StreamExt;
    use serde_json::{Map, Value};

    use crate::reconcile::provider::contract::{
        ReconcileBudgets, ReconcileComparator, ReconcileConfig, ReconcileMetrics, ReconcileRequest,
        parse_bounded_array,
    };
    use crate::reconcile::provider::definition::{descriptor, manifest, validator};

    const DIFF_UPLOAD_CHUNK_BYTES: usize = 1024 * 1024;
    const READ_CANCELLATION_INTERVAL: usize = 1024;

    pub fn registration() -> OperatorRegistration {
        OperatorRegistration::new(descriptor(), Arc::new(ReconcileHandler))
            .with_validator(Arc::new(validator))
    }

    pub fn package() -> StaticConnectorPackage {
        StaticConnectorPackage::from_registrations_with_manifest(
            manifest(),
            vec![registration()],
            Arc::new(validator),
        )
    }

    #[derive(Default)]
    struct ReconcileHandler;

    #[async_trait]
    impl OperatorHandler for ReconcileHandler {
        async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
            invocation.services.check_cancelled()?;
            let request = ReconcileRequest::parse(
                invocation.input,
                invocation.services.limits.max_payload_bytes,
            )?;
            let ReconcileRequest { config, budgets } = request;
            let ReconcileConfig {
                left,
                right,
                keys,
                rules,
                options,
            } = config;
            let reader = RowReader::new(&invocation.services, budgets);
            let left = reader.read(left).await?;
            let right = reader.read(right).await?;
            let config = ReconcileConfig {
                left: Value::Null,
                right: Value::Null,
                keys,
                rules,
                options,
            };
            let comparison = ReconcileComparator::new(
                &config,
                budgets.max_diff_bytes,
                Some(&invocation.services),
                config.options.emit_diff_artifact,
            )
            .run(&left, &right)?;
            let diff = if config.options.emit_diff_artifact {
                Some(
                    DiffWriter::new(&invocation.services)
                        .write(comparison.diff_bytes)
                        .await?,
                )
            } else {
                None
            };
            invocation.services.check_cancelled()?;
            Ok(OperatorOutput {
                output: ReconcileOutput::new(comparison.metrics, diff).into_value(),
                ..Default::default()
            })
        }
    }

    struct ReconcileOutput {
        metrics: ReconcileMetrics,
        diff: Option<PayloadRef>,
    }

    impl ReconcileOutput {
        fn new(metrics: ReconcileMetrics, diff: Option<PayloadRef>) -> Self {
            Self { metrics, diff }
        }

        fn into_value(self) -> Value {
            let mut output = Map::from_iter([(
                "metrics".into(),
                serde_json::to_value(self.metrics).unwrap_or(Value::Null),
            )]);
            output.insert(
                "diff".into(),
                self.diff
                    .map(|value| serde_json::to_value(value).unwrap_or(Value::Null))
                    .unwrap_or(Value::Null),
            );
            Value::Object(output)
        }
    }

    struct RowReader<'a> {
        services: &'a ConnectorServices,
        budgets: ReconcileBudgets,
    }

    impl<'a> RowReader<'a> {
        fn new(services: &'a ConnectorServices, budgets: ReconcileBudgets) -> Self {
            Self { services, budgets }
        }

        async fn read(&self, source: Value) -> Result<Vec<Value>, OperatorError> {
            self.services.check_cancelled()?;
            match source {
                Value::Array(rows) => self.read_inline_rows(rows),
                source => {
                    let payload =
                        serde_json::from_value::<PayloadRef>(source).map_err(|_error| {
                            OperatorError::invalid(format!(
                                "RECONCILE payload: {error}",
                                error = "<redacted>"
                            ))
                        })?;
                    match payload {
                        PayloadRef::Inline { value } => match value {
                            Value::Array(rows) => self.read_inline_rows(rows),
                            _ => Err(OperatorError::invalid(
                                "RECONCILE inline payload must be an array",
                            )),
                        },
                        PayloadRef::Artifact {
                            reference,
                            digest,
                            size_bytes,
                            media_type,
                        } => {
                            let payload = PayloadRef::Artifact {
                                reference: reference.clone(),
                                digest,
                                size_bytes,
                                media_type,
                            };
                            payload.validate()?;
                            self.read_artifact(&reference, size_bytes).await
                        }
                        _ => Err(OperatorError::invalid(
                            "RECONCILE payload reference is not supported",
                        )),
                    }
                }
            }
        }

        fn read_inline_rows(&self, rows: Vec<Value>) -> Result<Vec<Value>, OperatorError> {
            if rows.len() > self.budgets.max_rows {
                return Err(ReconcileBudgets::too_many_rows());
            }
            let mut counter = JsonByteCounter::default();
            serde_json::to_writer(&mut counter, &rows).map_err(|_error| {
                OperatorError::invalid(format!("RECONCILE input: {error}", error = "<redacted>"))
            })?;
            if counter.0 > self.budgets.max_input_bytes {
                return Err(ReconcileBudgets::too_large());
            }
            self.services.check_cancelled()?;
            Ok(rows)
        }

        async fn read_artifact(
            &self,
            reference: &str,
            expected_size_bytes: u64,
        ) -> Result<Vec<Value>, OperatorError> {
            let mut stream = self.services.artifacts.open_read(reference).await?;
            let mut reader = ArtifactRows::new(self.budgets, self.services);
            while let Some(chunk) = stream.next().await {
                self.services.check_cancelled()?;
                reader.push_chunk(&chunk?)?;
                self.services.check_cancelled()?;
            }
            reader.finish(expected_size_bytes)
        }
    }

    #[derive(Clone, Copy)]
    enum ArtifactFormat {
        JsonArray,
        JsonLines,
    }

    struct ArtifactRows<'a> {
        services: &'a ConnectorServices,
        budgets: ReconcileBudgets,
        format: Option<ArtifactFormat>,
        total_bytes: usize,
        pending: Vec<u8>,
        array_bytes: Vec<u8>,
        line_bytes: Vec<u8>,
        rows: Vec<Value>,
    }

    impl<'a> ArtifactRows<'a> {
        fn new(budgets: ReconcileBudgets, services: &'a ConnectorServices) -> Self {
            Self {
                services,
                budgets,
                format: None,
                total_bytes: 0,
                pending: Vec::new(),
                array_bytes: Vec::new(),
                line_bytes: Vec::new(),
                rows: Vec::new(),
            }
        }

        fn push_chunk(&mut self, chunk: &[u8]) -> Result<(), OperatorError> {
            self.services.check_cancelled()?;
            self.total_bytes = self
                .total_bytes
                .checked_add(chunk.len())
                .filter(|size| *size <= self.budgets.max_input_bytes)
                .ok_or_else(ReconcileBudgets::too_large)?;
            match self.format {
                Some(ArtifactFormat::JsonArray) => self.array_bytes.extend_from_slice(chunk),
                Some(ArtifactFormat::JsonLines) => self.push_jsonl_bytes(chunk)?,
                None => {
                    self.pending.extend_from_slice(chunk);
                    if let Some(first) =
                        self.pending.iter().find(|byte| !byte.is_ascii_whitespace())
                    {
                        self.format = Some(if *first == b'[' {
                            ArtifactFormat::JsonArray
                        } else {
                            ArtifactFormat::JsonLines
                        });
                        match self.format {
                            Some(ArtifactFormat::JsonArray) => {
                                self.array_bytes.append(&mut self.pending);
                            }
                            Some(ArtifactFormat::JsonLines) => {
                                let pending = take(&mut self.pending);
                                self.push_jsonl_bytes(&pending)?;
                            }
                            None => {}
                        }
                    }
                }
            }
            Ok(())
        }

        fn push_jsonl_bytes(&mut self, bytes: &[u8]) -> Result<(), OperatorError> {
            let mut start = 0;
            while let Some(relative_end) = bytes[start..].iter().position(|byte| *byte == b'\n') {
                let end = start + relative_end;
                self.line_bytes.extend_from_slice(&bytes[start..end]);
                self.push_jsonl_line()?;
                self.line_bytes.clear();
                start = end + 1;
            }
            self.line_bytes.extend_from_slice(&bytes[start..]);
            Ok(())
        }

        fn push_jsonl_line(&mut self) -> Result<(), OperatorError> {
            if self.line_bytes.iter().all(u8::is_ascii_whitespace) {
                return Ok(());
            }
            if self.rows.len().is_multiple_of(READ_CANCELLATION_INTERVAL) {
                self.services.check_cancelled()?;
            }
            if self.rows.len() >= self.budgets.max_rows {
                return Err(ReconcileBudgets::too_many_rows());
            }
            let row = serde_json::from_slice(&self.line_bytes).map_err(|_error| {
                OperatorError::invalid(format!("RECONCILE JSONL: {error}", error = "<redacted>"))
            })?;
            self.rows.push(row);
            Ok(())
        }

        fn finish(mut self, expected_size_bytes: u64) -> Result<Vec<Value>, OperatorError> {
            if u64::try_from(self.total_bytes).ok() != Some(expected_size_bytes) {
                return Err(OperatorError::new(
                    "FLEKTOR.RECONCILE.ARTIFACT_SIZE_MISMATCH",
                    "artifact size does not match its declaration",
                )
                .with_kind(ConnectorErrorKind::Integrity));
            }
            match self.format {
                Some(ArtifactFormat::JsonArray) => {
                    parse_bounded_array(&self.array_bytes, self.budgets.max_rows, self.services)
                }
                Some(ArtifactFormat::JsonLines) => {
                    self.push_jsonl_line()?;
                    Ok(self.rows)
                }
                None if self.pending.iter().all(u8::is_ascii_whitespace) => Ok(Vec::new()),
                None => Err(OperatorError::invalid(
                    "RECONCILE artifact must contain an array or JSONL",
                )),
            }
        }
    }

    struct DiffWriter<'a> {
        services: &'a ConnectorServices,
    }

    impl<'a> DiffWriter<'a> {
        fn new(services: &'a ConnectorServices) -> Self {
            Self { services }
        }

        async fn write(&self, bytes: Vec<u8>) -> Result<PayloadRef, OperatorError> {
            if bytes.len() <= INLINE_MAX_BYTES {
                let value = serde_json::from_slice(&bytes).map_err(|_error| {
                    OperatorError::invalid(format!("RECONCILE diff: {error}", error = "<redacted>"))
                })?;
                return Ok(PayloadRef::Inline { value });
            }
            let session = self
                .services
                .artifacts
                .begin_upload(Some("application/json".into()), Some(bytes.len() as u64))
                .await?;
            if let Err(error) = self.upload(&session, &bytes).await {
                let _ = self.services.artifacts.abort_upload(&session).await;
                return Err(error);
            }
            match self.services.artifacts.finish_upload(&session, None).await {
                Ok(payload) => Ok(payload),
                Err(error) => {
                    let _ = self.services.artifacts.abort_upload(&session).await;
                    Err(error)
                }
            }
        }

        async fn upload(&self, session: &UploadSession, bytes: &[u8]) -> Result<(), OperatorError> {
            for chunk in bytes.chunks(DIFF_UPLOAD_CHUNK_BYTES) {
                self.services.check_cancelled()?;
                self.services.artifacts.write_part(session, chunk).await?;
                self.services.check_cancelled()?;
            }
            self.services.check_cancelled()
        }
    }

    #[derive(Default)]
    struct JsonByteCounter(usize);

    impl Write for JsonByteCounter {
        fn write(&mut self, bytes: &[u8]) -> Result<usize, IoError> {
            self.0 = self
                .0
                .checked_add(bytes.len())
                .ok_or_else(|| IoError::new(ErrorKind::WriteZero, "serialized length overflow"))?;
            Ok(bytes.len())
        }

        fn flush(&mut self) -> Result<(), IoError> {
            Ok(())
        }
    }

    #[cfg(test)]
    mod tests {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::{Arc, Mutex};

        use async_trait::async_trait;
        use futures::stream;
        use serde_json::{Value, json};

        use crate::reconcile::provider::definition::{CAPABILITY, KIND, OWNER};
        use crate::reconcile::provider::provider_impl::{
            DIFF_UPLOAD_CHUNK_BYTES, package, registration,
        };

        use flektor_plugin_sdk::{
            ArtifactReadStream, CancellationContext, ConnectorPackage, ConnectorServices,
            Invocation, OperatorError, PayloadRef, StreamingArtifactStore, UploadSession,
        };

        #[derive(Clone, Copy, PartialEq, Eq)]
        enum UploadFailure {
            None,
            WritePart,
            Finish,
        }

        struct TestArtifactStore {
            read_data: Option<Vec<u8>>,
            upload_failure: UploadFailure,
            cancellation_on_begin: Option<Arc<CancellationContext>>,
            cancellation_on_first_read: Option<Arc<CancellationContext>>,
            upload_started: AtomicUsize,
            aborts: AtomicUsize,
            written_chunks: Mutex<Vec<usize>>,
        }

        impl TestArtifactStore {
            fn for_reading(read_data: Vec<u8>) -> Self {
                Self::new(Some(read_data), UploadFailure::None, None, None)
            }

            fn for_upload(failure: UploadFailure) -> Self {
                Self::new(None, failure, None, None)
            }

            fn cancelling_on_begin(cancellation: Arc<CancellationContext>) -> Self {
                Self::new(None, UploadFailure::None, Some(cancellation), None)
            }

            fn cancelling_on_first_read(
                read_data: Vec<u8>,
                cancellation: Arc<CancellationContext>,
            ) -> Self {
                Self::new(
                    Some(read_data),
                    UploadFailure::None,
                    None,
                    Some(cancellation),
                )
            }

            fn new(
                read_data: Option<Vec<u8>>,
                upload_failure: UploadFailure,
                cancellation_on_begin: Option<Arc<CancellationContext>>,
                cancellation_on_first_read: Option<Arc<CancellationContext>>,
            ) -> Self {
                Self {
                    read_data,
                    upload_failure,
                    cancellation_on_begin,
                    cancellation_on_first_read,
                    upload_started: AtomicUsize::new(0),
                    aborts: AtomicUsize::new(0),
                    written_chunks: Mutex::new(Vec::new()),
                }
            }
        }

        #[async_trait]
        impl StreamingArtifactStore for TestArtifactStore {
            async fn begin_upload(
                &self,
                media_type: Option<String>,
                size_hint: Option<u64>,
            ) -> Result<UploadSession, OperatorError> {
                self.upload_started.fetch_add(1, Ordering::SeqCst);
                if let Some(cancellation) = &self.cancellation_on_begin {
                    cancellation.cancel();
                }
                Ok(UploadSession {
                    id: "reconcile-upload".into(),
                    media_type,
                    size_hint,
                    offset_bytes: 0,
                    resume_token: None,
                })
            }

            async fn write_part(
                &self,
                _session: &UploadSession,
                chunk: &[u8],
            ) -> Result<(), OperatorError> {
                if self.upload_failure == UploadFailure::WritePart {
                    return Err(OperatorError::new(
                        "FLEKTOR.TEST.WRITE_FAILED",
                        "test upload write failure",
                    ));
                }
                self.written_chunks
                    .lock()
                    .expect("chunk lock")
                    .push(chunk.len());
                Ok(())
            }

            async fn finish_upload(
                &self,
                session: &UploadSession,
                _expected_digest: Option<&str>,
            ) -> Result<PayloadRef, OperatorError> {
                if self.upload_failure == UploadFailure::Finish {
                    return Err(OperatorError::new(
                        "FLEKTOR.TEST.FINISH_FAILED",
                        "test upload finish failure",
                    ));
                }
                Ok(PayloadRef::Artifact {
                    reference: session.id.clone(),
                    digest: format!("sha256:{}", "0".repeat(64)),
                    size_bytes: session.size_hint.unwrap_or_default(),
                    media_type: session.media_type.clone(),
                })
            }

            async fn abort_upload(&self, _session: &UploadSession) -> Result<(), OperatorError> {
                self.aborts.fetch_add(1, Ordering::SeqCst);
                Ok(())
            }

            async fn open_read(
                &self,
                _reference: &str,
            ) -> Result<ArtifactReadStream, OperatorError> {
                let data = self.read_data.as_deref().ok_or_else(|| {
                    OperatorError::new("FLEKTOR.TEST.MISSING_FIXTURE", "missing read fixture")
                })?;
                let chunks = data
                    .chunks(7)
                    .enumerate()
                    .map({
                        let cancellation = self.cancellation_on_first_read.clone();
                        move |(index, chunk)| {
                            if index == 0
                                && let Some(cancellation) = &cancellation
                            {
                                cancellation.cancel();
                            }
                            Ok(chunk.to_vec())
                        }
                    })
                    .collect::<Vec<Result<Vec<u8>, OperatorError>>>();
                Ok(Box::pin(stream::iter(chunks)))
            }
        }

        fn invocation(input: Value, services: ConnectorServices) -> Invocation {
            Invocation {
                operation_kind: KIND.into(),
                input,
                services,
                ..Default::default()
            }
        }

        fn large_diff_input() -> Value {
            let left = vec![json!({"id": 1, "value": 1, "pad": "l".repeat(600_000)})];
            let right = vec![json!({"id": 1, "value": 2, "pad": "r".repeat(600_000)})];
            json!({
                "left": left,
                "right": right,
                "keys": ["id"],
                "rules": [{"column": "value", "equals": true}]
            })
        }

        #[tokio::test]
        async fn provider_returns_bounded_comparison_output() {
            // Arrange
            let input = json!({
                "left": [{"id": 1, "amount": 10}],
                "right": [{"id": 1, "amount": 11}],
                "keys": ["id"],
                "rules": [{"column":"amount", "equals":true}]
            });

            // Act
            let result = registration()
                .handler
                .invoke(invocation(input, ConnectorServices::default()))
                .await
                .expect("comparison");

            // Assert
            assert_eq!(result.output["metrics"]["value_mismatches"], 1);
            assert_eq!(result.output["diff"]["kind"], "inline");
        }

        #[tokio::test]
        async fn inline_input_over_max_rows_is_rejected_before_comparison() {
            // Arrange
            let input = json!({
                "left": [{"id": 1}, {"id": 2}],
                "right": [],
                "keys": ["id"],
                "options": {"max_rows": 1}
            });

            // Act
            let result = registration()
                .handler
                .invoke(invocation(input, ConnectorServices::default()))
                .await;

            // Assert
            assert_eq!(
                result.expect_err("row limit").code,
                "FLEKTOR.RECONCILE.TOO_MANY_ROWS"
            );
        }

        #[tokio::test]
        async fn jsonl_artifact_is_read_incrementally_within_the_budget() {
            // Arrange
            let payload = json!({
                "kind": "artifact",
                "reference": "rows-jsonl",
                "digest": format!("sha256:{}", "0".repeat(64)),
                "size_bytes": 18
            });
            let store = Arc::new(TestArtifactStore::for_reading(
                b"{\"id\":1}\n{\"id\":2}\n".to_vec(),
            ));
            let services = ConnectorServices {
                artifacts: store,
                ..Default::default()
            };
            let input = json!({
                "left": payload,
                "right": [{"id": 1}, {"id": 2}],
                "keys": ["id"],
                "options": {"max_input_bytes": 128, "max_rows": 4}
            });

            // Act
            let result = registration()
                .handler
                .invoke(invocation(input, services))
                .await
                .expect("JSONL comparison");

            // Assert
            assert_eq!(result.output["metrics"]["matched"], 2);
        }

        #[tokio::test]
        async fn bounded_json_array_artifact_is_parsed_within_the_row_budget() {
            // Arrange
            let bytes = br#"[{"id":1},{"id":2}]"#.to_vec();
            let payload = json!({
                "kind": "artifact",
                "reference": "rows-json-array",
                "digest": format!("sha256:{}", "0".repeat(64)),
                "size_bytes": bytes.len()
            });
            let services = ConnectorServices {
                artifacts: Arc::new(TestArtifactStore::for_reading(bytes)),
                ..Default::default()
            };
            let input = json!({
                "left": payload,
                "right": [{"id": 1}, {"id": 2}],
                "keys": ["id"],
                "options": {"max_input_bytes": 128, "max_rows": 2}
            });

            // Act
            let result = registration()
                .handler
                .invoke(invocation(input, services))
                .await
                .expect("JSON array comparison");

            // Assert
            assert_eq!(result.output["metrics"]["matched"], 2);
        }

        #[tokio::test]
        async fn artifact_input_over_max_input_bytes_is_rejected_while_streaming() {
            // Arrange
            let data = format!("{{\"id\":1,\"pad\":\"{}\"}}\n", "x".repeat(1200)).into_bytes();
            let payload = json!({
                "kind": "artifact",
                "reference": "oversized-jsonl",
                "digest": format!("sha256:{}", "0".repeat(64)),
                "size_bytes": data.len()
            });
            let services = ConnectorServices {
                artifacts: Arc::new(TestArtifactStore::for_reading(data)),
                ..Default::default()
            };
            let input = json!({
                "left": payload,
                "right": [],
                "keys": ["id"],
                "options": {"max_input_bytes": 1024}
            });

            // Act
            let result = registration()
                .handler
                .invoke(invocation(input, services))
                .await;

            // Assert
            assert_eq!(
                result.expect_err("byte limit").code,
                "FLEKTOR.RECONCILE.TOO_LARGE"
            );
        }

        #[tokio::test]
        async fn diff_over_inline_limit_is_promoted_to_an_artifact_in_chunks() {
            // Arrange
            let store = Arc::new(TestArtifactStore::for_upload(UploadFailure::None));
            let services = ConnectorServices {
                artifacts: store.clone(),
                ..Default::default()
            };

            // Act
            let result = registration()
                .handler
                .invoke(invocation(large_diff_input(), services))
                .await
                .expect("artifact diff");

            // Assert
            assert_eq!(result.output["diff"]["kind"], "artifact");
            let chunks = store.written_chunks.lock().expect("chunk lock");
            assert!(chunks.len() > 1);
            assert!(chunks.iter().all(|size| *size <= DIFF_UPLOAD_CHUNK_BYTES));
        }

        #[tokio::test]
        async fn failed_part_write_and_finish_each_abort_the_upload() {
            // Arrange
            let failure_modes = [UploadFailure::WritePart, UploadFailure::Finish];

            // Act
            let mut results = Vec::new();
            for failure in failure_modes {
                let store = Arc::new(TestArtifactStore::for_upload(failure));
                let services = ConnectorServices {
                    artifacts: store.clone(),
                    ..Default::default()
                };
                let result = registration()
                    .handler
                    .invoke(invocation(large_diff_input(), services))
                    .await;
                results.push((store, result));
            }

            // Assert
            for (store, result) in results {
                assert!(result.is_err());
                assert_eq!(store.upload_started.load(Ordering::SeqCst), 1);
                assert_eq!(store.aborts.load(Ordering::SeqCst), 1);
            }
        }

        #[tokio::test]
        async fn cancellation_after_begin_upload_aborts_the_upload() {
            // Arrange
            let cancellation = Arc::new(CancellationContext::default());
            let store = Arc::new(TestArtifactStore::cancelling_on_begin(cancellation.clone()));
            let services = ConnectorServices {
                cancellation,
                artifacts: store.clone(),
                ..Default::default()
            };

            // Act
            let result = registration()
                .handler
                .invoke(invocation(large_diff_input(), services))
                .await;

            // Assert
            assert_eq!(
                result.expect_err("cancelled upload").code,
                "FLEKTOR.OPERATOR.CANCELLED"
            );
            assert_eq!(store.aborts.load(Ordering::SeqCst), 1);
        }

        #[tokio::test]
        async fn cancellation_during_artifact_read_stops_before_materializing_rows() {
            // Arrange
            let cancellation = Arc::new(CancellationContext::default());
            let store = Arc::new(TestArtifactStore::cancelling_on_first_read(
                b"{\"id\":1}\n".to_vec(),
                cancellation.clone(),
            ));
            let services = ConnectorServices {
                cancellation,
                artifacts: store,
                ..Default::default()
            };
            let input = json!({
                "left": {
                    "kind": "artifact",
                    "reference": "cancelled-jsonl",
                    "digest": format!("sha256:{}", "0".repeat(64)),
                    "size_bytes": 9
                },
                "right": [],
                "keys": ["id"]
            });

            // Act
            let result = registration()
                .handler
                .invoke(invocation(input, services))
                .await;

            // Assert
            assert_eq!(
                result.expect_err("cancelled artifact read").code,
                "FLEKTOR.OPERATOR.CANCELLED"
            );
        }

        #[tokio::test]
        async fn provider_rejects_duplicate_keys_and_honors_cancellation() {
            // Arrange
            let duplicate = json!({
                "left": [{"id": 1}, {"id": 1}],
                "right": [],
                "keys": ["id"],
                "options": {"duplicate_keys":"error"}
            });

            // Act
            let duplicate_error = registration()
                .handler
                .invoke(invocation(duplicate, ConnectorServices::default()))
                .await
                .expect_err("duplicate key");
            let cancellation = Arc::new(CancellationContext::default());
            cancellation.cancel();
            let cancelled = registration()
                .handler
                .invoke(invocation(
                    json!({"left":[],"right":[],"keys":["id"]}),
                    ConnectorServices {
                        cancellation,
                        ..Default::default()
                    },
                ))
                .await
                .expect_err("cancelled comparison");

            // Assert
            assert_eq!(duplicate_error.code, "FLEKTOR.RECONCILE.DUPLICATE_KEY");
            assert_eq!(cancelled.code, "FLEKTOR.OPERATOR.CANCELLED");
        }

        #[test]
        fn provider_package_preserves_identity_and_declares_no_external_capability() {
            // Arrange
            let package = package();

            // Act
            let manifest = package.manifest();
            let descriptor = &package.operators()[0].descriptor;

            // Assert
            assert_eq!(manifest.package_id, OWNER);
            assert_eq!(descriptor.kind, KIND);
            assert!(!descriptor.capabilities.contains(&CAPABILITY.into()));
            assert!(manifest.capability_requirements.is_empty());
            assert!(descriptor.capability_requirements.is_empty());
        }
    }
}

pub use provider_impl::{package, registration};
