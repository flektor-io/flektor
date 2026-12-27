use polars::prelude::NULL as PreludeNULL;
use polars_io::csv::write::BatchedWriter as CsvWriteBatchedWriter;
use polars_io::parquet::write::BatchedWriter as ParquetWriteBatchedWriter;
use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::env::var as EnvVar;
use std::future::{Future, pending};
use std::io::Error as IoError;
use std::io::Result as IoResult;
use std::io::{Cursor, Write};
use std::mem::take;
use std::num::NonZeroUsize;
use std::str::from_utf8 as StrFromUtf8;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::available_parallelism as ThreadAvailableParallelism;
use std::time::Instant;
use tokio::task::spawn_blocking as TaskSpawnBlocking;
use tokio::time::Instant as TimeInstant;
use tokio::time::sleep_until as TimeSleepUntil;

use futures::StreamExt;
use polars::prelude::{
    DataFrame, DataType, Engine, Expr, IntoLazy, LazyFrame, PlanCallback, Schema,
    SortMultipleOptions, UniqueKeepStrategy, col, lit,
};
use polars_io::prelude::{
    CsvEncoding, CsvParseOptions, CsvReadOptions, CsvWriter, NullValues, ParallelStrategy,
    ParquetCompression, ParquetReader, ParquetWriter, QuoteStyle, SerReader, SerWriter,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use flektor_plugin_sdk::{
    BoundedResult, CancellationContext, DataErrorClass, DataProviderLimits, Invocation,
    OperatorError, PayloadRef, ResourceLimits, StreamingArtifactStore, UploadSession,
    canonical_request_digest,
};

use crate::provider_dataframe::config::DataFrameConfig;

const ENGINE_VERSION: &str = "polars-0.55.2";
const MAX_COLUMNS: usize = 1_024;
const COLUMN_INDEX_MIN_WIDTH: usize = 64;
const COLUMN_INDEX_MIN_REFERENCES: usize = 8;
const COLUMN_HASH_INDEX_MIN_REFERENCES: usize = 256;
const MAX_SOURCE_ASSET_BYTES: usize = 4 * 1024 * 1024;
const MAX_TRANSFORMATIONS: usize = 128;
const MAX_PREDICATE_DEPTH: usize = 8;
const ARTIFACT_PART_BYTES: usize = 64 * 1024;
const PARQUET_ROW_GROUP_SIZE: usize = 8_192;
const MAX_POLARS_THREADS: usize = 256;
const STREAM_BATCH_ROWS: usize = 8_192;

pub(crate) struct PolarsEngine;

impl PolarsEngine {
    pub(crate) async fn execute(
        invocation: &Invocation,
        config: &DataFrameConfig,
    ) -> Result<Value, OperatorError> {
        let plan = EnginePlan::parse(config, invocation)?;
        let limits = FrameLimits::new(&config.limits, invocation.services.limits)?;
        let lifecycle = InvocationLifecycle::new(
            &invocation.services.cancellation,
            invocation.services.deadline,
        );
        let (input, source_digest) = Self::read_input(
            &plan.source.payload,
            invocation.services.artifacts.as_ref(),
            &limits,
            &lifecycle,
        )
        .await?;
        lifecycle.check()?;
        let preflight = Self::preflight(&input, &plan, &limits)?;
        preflight.validate(&limits)?;
        plan.validate_columns(&preflight.columns)?;
        let plan_fingerprint = Self::plan_fingerprint(&plan, &source_digest)?;
        let cancellation = invocation.services.cancellation.clone();
        let deadline = invocation.services.deadline;
        let max_rows = limits.max_rows;
        let max_memory_bytes = limits.max_memory_bytes;
        let max_threads = limits.max_threads;
        let estimated_memory_bytes = preflight.estimated_memory_bytes;
        let output_estimate_bytes = preflight.estimated_output_bytes;
        let source = plan.source.clone();
        let output_format = plan.output_format;
        let transformations = plan.transformations;
        let max_artifact_bytes = limits.max_artifact_bytes;
        let mut result = BoundedResult::new(DataProviderLimits {
            max_rows: usize::MAX,
            max_bytes: max_artifact_bytes,
            ..DataProviderLimits::DEFAULT
        })?;
        let (sender, receiver) = mpsc::channel(4);
        let execution = TaskSpawnBlocking(move || {
            Self::materialize_and_encode(
                &input,
                &source,
                output_format,
                transformations,
                cancellation,
                deadline,
                max_rows,
                max_memory_bytes,
                max_artifact_bytes,
                max_threads,
                estimated_memory_bytes,
                output_estimate_bytes,
                sender,
            )
        });
        let (output, output_reference) = Self::write_output(
            invocation.services.artifacts.as_ref(),
            receiver,
            execution,
            &mut result,
            output_format.media_type(),
            limits.max_artifact_bytes,
            &lifecycle,
        )
        .await?;
        Ok(json!({
            "artifact": output_reference,
            "rowCount": output.row_count,
            "columnCount": output.columns.len(),
            "columns": output.columns,
                "byteCount": output.byte_count,
            "digest": match &output_reference {
                PayloadRef::Artifact { digest, .. } => digest,
                _ => "",
            },
            "engineVersion": ENGINE_VERSION,
            "planFingerprint": plan_fingerprint,
            "schemaFingerprint": output.schema_fingerprint,
        }))
    }

    async fn read_input(
        payload: &PayloadRef,
        store: &dyn StreamingArtifactStore,
        limits: &FrameLimits,
        lifecycle: &InvocationLifecycle<'_>,
    ) -> Result<(Vec<u8>, String), OperatorError> {
        payload.validate()?;
        lifecycle.check()?;
        let (bytes, digest) = match payload {
            PayloadRef::Inline { value } => {
                let input_size = match value {
                    Value::String(value) => value.len(),
                    Value::Array(values) => values.len(),
                    _ => return Err(DataErrorClass::Unsupported.into_operator_error()),
                };
                if input_size > limits.max_input_bytes || input_size > limits.max_memory_bytes / 2 {
                    return Err(DataErrorClass::LimitExceeded.into_operator_error());
                }
                let bytes = match value {
                    Value::String(value) => value.as_bytes().to_vec(),
                    Value::Array(values) => values
                        .iter()
                        .map(|value| {
                            value
                                .as_u64()
                                .and_then(|byte| u8::try_from(byte).ok())
                                .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())
                        })
                        .collect::<Result<Vec<_>, _>>()?,
                    _ => return Err(DataErrorClass::Unsupported.into_operator_error()),
                };
                (bytes, None)
            }
            PayloadRef::Artifact {
                reference,
                size_bytes,
                digest: expected_digest,
                ..
            } => {
                let expected_size = usize::try_from(*size_bytes)
                    .map_err(|_| DataErrorClass::LimitExceeded.into_operator_error())?;
                if expected_size > limits.max_input_bytes
                    || expected_size > limits.max_memory_bytes / 2
                {
                    return Err(DataErrorClass::LimitExceeded.into_operator_error());
                }
                let mut stream = lifecycle.run(store.open_read(reference)).await?;
                let mut bytes = Vec::with_capacity(expected_size.min(1024 * 1024));
                let mut hasher = Sha256::new();
                loop {
                    let next = lifecycle.run(async { Ok(stream.next().await) }).await?;
                    let Some(chunk) = next else { break };
                    let chunk = chunk.map_err(DataErrorClass::redact)?;
                    let next_size = bytes
                        .len()
                        .checked_add(chunk.len())
                        .ok_or_else(|| DataErrorClass::LimitExceeded.into_operator_error())?;
                    if next_size > expected_size || next_size > limits.max_input_bytes {
                        return Err(DataErrorClass::LimitExceeded.into_operator_error());
                    }
                    hasher.update(&chunk);
                    bytes.extend_from_slice(&chunk);
                }
                let digest = hex::encode(hasher.finalize());
                if bytes.len() != expected_size
                    || expected_digest.strip_prefix("sha256:") != Some(digest.as_str())
                {
                    return Err(DataErrorClass::Conflict.into_operator_error());
                }
                (bytes, Some(digest))
            }
            _ => return Err(DataErrorClass::Unsupported.into_operator_error()),
        };
        if bytes.len() > limits.max_input_bytes {
            return Err(DataErrorClass::LimitExceeded.into_operator_error());
        }
        lifecycle.check()?;
        let digest = digest.unwrap_or_else(|| hex::encode(Sha256::digest(&bytes)));
        Ok((bytes, digest))
    }

    fn preflight(
        bytes: &[u8],
        plan: &EnginePlan,
        limits: &FrameLimits,
    ) -> Result<Preflight, OperatorError> {
        let (rows, columns, dataset_bytes, max_field_bytes) = match plan.source.format {
            FrameFormat::Csv => {
                let options = plan
                    .source
                    .csv_options
                    .as_ref()
                    .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
                let stats = CsvPreflight::scan(bytes, options, limits.max_columns)?;
                (
                    stats.rows,
                    stats.columns,
                    bytes.len(),
                    stats.max_field_bytes,
                )
            }
            FrameFormat::Parquet => {
                let mut reader = ParquetReader::new(Cursor::new(bytes))
                    .read_parallel(ParallelStrategy::None)
                    .set_low_memory(true);
                let rows = reader
                    .num_rows()
                    .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?;
                let metadata = reader
                    .get_metadata()
                    .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?;
                let dataset_bytes = metadata
                    .row_groups
                    .iter()
                    .try_fold(0usize, |total, group| {
                        total.checked_add(group.total_byte_size())
                    })
                    .ok_or_else(|| DataErrorClass::LimitExceeded.into_operator_error())?;
                let schema = reader
                    .schema()
                    .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?;
                let columns = schema
                    .iter()
                    .map(|(name, _)| name.as_str().to_owned())
                    .collect::<Vec<_>>();
                (rows, columns, dataset_bytes.max(bytes.len()), bytes.len())
            }
        };
        let estimated_memory_bytes =
            Self::estimate_memory(bytes.len(), rows, columns.len(), dataset_bytes)?;
        let estimated_output_bytes = Self::estimate_output(
            plan.output_format,
            rows,
            columns.len(),
            max_field_bytes,
            dataset_bytes,
        )?;
        Ok(Preflight {
            rows,
            columns,
            input_bytes: bytes.len(),
            estimated_memory_bytes,
            estimated_output_bytes,
        })
    }

    fn estimate_memory(
        input_bytes: usize,
        rows: usize,
        columns: usize,
        dataset_bytes: usize,
    ) -> Result<usize, OperatorError> {
        let cell_overhead = rows
            .checked_mul(columns)
            .and_then(|cells| cells.checked_mul(24))
            .ok_or_else(|| DataErrorClass::LimitExceeded.into_operator_error())?;
        input_bytes
            .checked_add(
                dataset_bytes
                    .checked_mul(2)
                    .ok_or_else(|| DataErrorClass::LimitExceeded.into_operator_error())?,
            )
            .and_then(|memory| memory.checked_add(cell_overhead))
            .ok_or_else(|| DataErrorClass::LimitExceeded.into_operator_error())
    }

    fn estimate_output(
        format: FrameFormat,
        rows: usize,
        columns: usize,
        max_field_bytes: usize,
        dataset_bytes: usize,
    ) -> Result<usize, OperatorError> {
        let estimated = match format {
            FrameFormat::Csv => rows
                .saturating_add(1)
                .checked_mul(
                    max_field_bytes
                        .checked_mul(columns)
                        .and_then(|fields| fields.checked_add(columns.saturating_mul(3)))
                        .ok_or_else(|| DataErrorClass::LimitExceeded.into_operator_error())?,
                )
                .ok_or_else(|| DataErrorClass::LimitExceeded.into_operator_error())?,
            FrameFormat::Parquet => dataset_bytes
                .checked_add(
                    rows.checked_mul(columns)
                        .and_then(|cells| cells.checked_mul(8))
                        .ok_or_else(|| DataErrorClass::LimitExceeded.into_operator_error())?,
                )
                .ok_or_else(|| DataErrorClass::LimitExceeded.into_operator_error())?,
        };
        Ok(estimated.max(1))
    }

    #[allow(clippy::too_many_arguments)]
    fn materialize_and_encode(
        bytes: &[u8],
        source: &PlannedSource,
        output_format: FrameFormat,
        transformations: Vec<Transform>,
        cancellation: Arc<CancellationContext>,
        deadline: Option<Instant>,
        max_rows: usize,
        max_memory_bytes: usize,
        max_artifact_bytes: usize,
        max_threads: usize,
        estimated_memory_bytes: usize,
        estimated_output_bytes: usize,
        sender: mpsc::Sender<Vec<u8>>,
    ) -> Result<EncodedFrame, OperatorError> {
        if cancellation.is_cancelled() {
            return Err(DataErrorClass::Cancelled.into_operator_error());
        }
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            return Err(DataErrorClass::Timeout.into_operator_error());
        }
        if estimated_memory_bytes
            .checked_add(estimated_output_bytes)
            .is_none_or(|memory| memory > max_memory_bytes)
        {
            return Err(DataErrorClass::LimitExceeded.into_operator_error());
        }
        let frame = match source.format {
            FrameFormat::Csv => Self::read_csv(bytes, source.csv_options.as_ref(), max_threads)?,
            FrameFormat::Parquet => ParquetReader::new(Cursor::new(bytes))
                .read_parallel(ParallelStrategy::None)
                .set_low_memory(true)
                .finish()
                .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?,
        };
        if frame.height() > max_rows {
            return Err(DataErrorClass::LimitExceeded.into_operator_error());
        }
        if bytes
            .len()
            .checked_add(frame.estimated_size())
            .and_then(|memory| memory.checked_add(estimated_output_bytes))
            .is_none_or(|memory| memory > max_memory_bytes)
        {
            return Err(DataErrorClass::LimitExceeded.into_operator_error());
        }
        let mut lazy = frame.lazy();
        for transformation in transformations {
            if cancellation.is_cancelled() {
                return Err(DataErrorClass::Cancelled.into_operator_error());
            }
            if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                return Err(DataErrorClass::Timeout.into_operator_error());
            }
            lazy = transformation.apply(lazy)?;
        }
        let schema = lazy
            .collect_schema()
            .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?;
        let columns = schema
            .iter_names()
            .map(|name| name.as_str().to_owned())
            .collect();
        let schema_fingerprint = Self::schema_fingerprint(&schema);
        let output_budget =
            max_artifact_bytes.min(max_memory_bytes.saturating_sub(estimated_memory_bytes));
        if output_budget == 0 {
            return Err(DataErrorClass::LimitExceeded.into_operator_error());
        }
        let buffer = ArtifactChunkWriter::new(sender, output_budget);
        let output = StreamingOutput::new(
            output_format,
            &schema,
            buffer,
            cancellation,
            deadline,
            max_rows,
            max_memory_bytes,
            estimated_memory_bytes,
            bytes.len(),
            max_threads,
        )?;
        let output = Arc::new(Mutex::new(output));
        let callback_output = Arc::clone(&output);
        let callback = PlanCallback::new(move |batch| {
            let mut output = match callback_output.lock() {
                Ok(output) => output,
                Err(poisoned) => {
                    let mut output = poisoned.into_inner();
                    output.fail(DataErrorClass::Internal);
                    return Ok(true);
                }
            };
            Ok(output.write_batch(&batch))
        });
        let stream = lazy
            .sink_batches(callback, true, NonZeroUsize::new(STREAM_BATCH_ROWS))
            .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?;
        stream
            .collect_with_engine(Engine::Streaming)
            .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?;
        let mut output = output
            .lock()
            .map_err(|_| DataErrorClass::Internal.into_operator_error())?;
        if let Some(failure) = output.failure {
            return Err(failure.into_operator_error());
        }
        output
            .check_lifecycle()
            .map_err(DataErrorClass::into_operator_error)?;
        output.finish()?;
        let byte_count = output.buffer.len()?;
        Ok(EncodedFrame {
            byte_count,
            row_count: output.row_count,
            columns,
            schema_fingerprint,
        })
    }

    fn read_csv(
        bytes: &[u8],
        options: Option<&CsvInputOptions>,
        max_threads: usize,
    ) -> Result<DataFrame, OperatorError> {
        let options = options.ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
        let schema = options
            .schema
            .iter()
            .map(ColumnSchema::data_type)
            .collect::<Result<Vec<_>, _>>()?;
        let null_values = NullValues::AllColumns(
            options
                .null_values
                .iter()
                .map(|value| value.as_str().into())
                .collect(),
        );
        let separator = options.delimiter.as_bytes()[0];
        let quote = options.quote.as_ref().map(|quote| quote.as_bytes()[0]);
        let parse_options = CsvParseOptions::default()
            .with_separator(separator)
            .with_quote_char(quote)
            .with_encoding(CsvEncoding::Utf8)
            .with_null_values(Some(null_values))
            .with_truncate_ragged_lines(false);
        CsvReadOptions::default()
            .with_has_header(options.has_header)
            .with_n_threads(Some(max_threads))
            .with_infer_schema_length(Some(0))
            .with_dtype_overwrite(Some(Arc::new(schema)))
            .with_parse_options(parse_options)
            .into_reader_with_file_handle(Cursor::new(bytes))
            .finish()
            .map_err(|_| DataErrorClass::Unsupported.into_operator_error())
    }

    async fn write_output(
        store: &dyn StreamingArtifactStore,
        mut receiver: mpsc::Receiver<Vec<u8>>,
        execution: JoinHandle<Result<EncodedFrame, OperatorError>>,
        result: &mut BoundedResult,
        media_type: &str,
        max_artifact_bytes: usize,
        lifecycle: &InvocationLifecycle<'_>,
    ) -> Result<(EncodedFrame, PayloadRef), OperatorError> {
        let session = match lifecycle
            .run(store.begin_upload(Some(media_type.into()), None))
            .await
        {
            Ok(session) => session,
            Err(error) => {
                drop(receiver);
                lifecycle.cancellation.cancel();
                let _ = execution.await;
                return Err(error);
            }
        };
        let streamed = async {
            let mut byte_count = 0usize;
            let mut hasher = Sha256::new();
            loop {
                let part = lifecycle.run(async { Ok(receiver.recv().await) }).await?;
                let Some(part) = part else {
                    break;
                };
                lifecycle.run(result.push_row(store, &part)).await?;
                lifecycle.run(store.write_part(&session, &part)).await?;
                byte_count = byte_count
                    .checked_add(part.len())
                    .ok_or_else(|| DataErrorClass::LimitExceeded.into_operator_error())?;
                hasher.update(&part);
            }
            Ok::<_, OperatorError>((byte_count, hasher))
        }
        .await;
        let (byte_count, hasher) = match streamed {
            Ok(streamed) => streamed,
            Err(error) => {
                let error = lifecycle.abort_upload(store, &session, error).await;
                drop(receiver);
                lifecycle.cancellation.cancel();
                let _ = execution.await;
                return Err(error);
            }
        };
        let encoded = match execution.await {
            Ok(Ok(encoded)) => encoded,
            Ok(Err(error)) => {
                return Err(lifecycle.abort_upload(store, &session, error).await);
            }
            Err(_) => {
                let error = OperatorError::new(
                    DataErrorClass::Internal.code(),
                    "DataFrame execution worker failed",
                );
                return Err(lifecycle.abort_upload(store, &session, error).await);
            }
        };
        if byte_count != encoded.byte_count {
            let error = DataErrorClass::Conflict.into_operator_error();
            return Err(lifecycle.abort_upload(store, &session, error).await);
        }
        if byte_count > max_artifact_bytes {
            let error = DataErrorClass::LimitExceeded.into_operator_error();
            return Err(lifecycle.abort_upload(store, &session, error).await);
        }
        let expected_digest = format!("sha256:{}", hex::encode(hasher.finalize()));
        let output = match lifecycle
            .run(store.finish_upload(&session, Some(&expected_digest)))
            .await
        {
            Ok(output) => output,
            Err(error) => return Err(lifecycle.abort_upload(store, &session, error).await),
        };
        output.validate()?;
        if !matches!(
            &output,
            PayloadRef::Artifact { digest, .. } if digest == &expected_digest
        ) {
            return Err(DataErrorClass::Conflict.into_operator_error());
        }
        Ok((encoded, output))
    }

    fn plan_fingerprint(plan: &EnginePlan, source_digest: &str) -> Result<String, OperatorError> {
        let mut fingerprint = json!({
            "engineVersion": ENGINE_VERSION,
            "sourceDigest": source_digest,
            "sourceFormat": plan.source.format.as_str(),
            "outputFormat": plan.output_format.as_str(),
            "transformations": &plan.transformations,
        });
        if let Some(asset_digest) = &plan.source.asset_digest {
            fingerprint["sourceAssetDigest"] = Value::String(asset_digest.clone());
        }
        let canonical = serde_json::to_vec(&fingerprint)
            .map_err(|_| DataErrorClass::Internal.into_operator_error())?;
        Ok(hex::encode(Sha256::digest(canonical)))
    }

    fn schema_fingerprint(schema: &Schema) -> String {
        let schema = schema
            .iter()
            .map(|(name, dtype)| format!("{name}:{dtype}"))
            .collect::<Vec<_>>()
            .join("\n");
        hex::encode(Sha256::digest(schema.as_bytes()))
    }
}

struct InvocationLifecycle<'a> {
    cancellation: &'a CancellationContext,
    deadline: Option<Instant>,
}

impl<'a> InvocationLifecycle<'a> {
    fn new(cancellation: &'a CancellationContext, deadline: Option<Instant>) -> Self {
        Self {
            cancellation,
            deadline,
        }
    }

    fn check(&self) -> Result<(), OperatorError> {
        if self.cancellation.is_cancelled() {
            return Err(DataErrorClass::Cancelled.into_operator_error());
        }
        if self
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            return Err(DataErrorClass::Timeout.into_operator_error());
        }
        Ok(())
    }

    async fn wait_for_deadline(&self) {
        if let Some(deadline) = self.deadline {
            TimeSleepUntil(TimeInstant::from_std(deadline)).await;
        } else {
            pending::<()>().await;
        }
    }

    async fn run<T, F>(&self, operation: F) -> Result<T, OperatorError>
    where
        F: Future<Output = Result<T, OperatorError>>,
    {
        self.check()?;
        tokio::select! {
            biased;
            result = operation => result.map_err(DataErrorClass::redact),
            _ = self.cancellation.cancelled() => Err(DataErrorClass::Cancelled.into_operator_error()),
            _ = self.wait_for_deadline() => Err(DataErrorClass::Timeout.into_operator_error()),
        }
    }

    async fn abort_upload(
        &self,
        store: &dyn StreamingArtifactStore,
        session: &UploadSession,
        mut error: OperatorError,
    ) -> OperatorError {
        if store.abort_upload(session).await.is_err() {
            error
                .details
                .insert("partialArtifactCleanupFailed".into(), Value::Bool(true));
        }
        error
    }
}

#[derive(Debug)]
struct EncodedFrame {
    byte_count: usize,
    row_count: usize,
    columns: Vec<String>,
    schema_fingerprint: String,
}

#[allow(clippy::large_enum_variant)]
enum BatchWriter {
    Csv(CsvWriteBatchedWriter<ArtifactChunkWriter>),
    Parquet(ParquetWriteBatchedWriter<ArtifactChunkWriter>),
}

impl BatchWriter {
    fn write_batch(&mut self, frame: &DataFrame) -> Result<(), DataErrorClass> {
        match self {
            Self::Csv(writer) => writer
                .write_batch(frame)
                .map_err(|_| DataErrorClass::Unsupported),
            Self::Parquet(writer) => writer
                .write_batch(frame)
                .map_err(|_| DataErrorClass::Unsupported),
        }
    }

    fn finish(&mut self) -> Result<(), DataErrorClass> {
        match self {
            Self::Csv(writer) => writer.finish().map_err(|_| DataErrorClass::Unsupported),
            Self::Parquet(writer) => writer
                .finish()
                .map(|_| ())
                .map_err(|_| DataErrorClass::Unsupported),
        }
    }
}

struct StreamingOutput {
    writer: BatchWriter,
    buffer: ArtifactChunkWriter,
    cancellation: Arc<CancellationContext>,
    deadline: Option<Instant>,
    max_rows: usize,
    max_memory_bytes: usize,
    estimated_memory_bytes: usize,
    input_bytes: usize,
    row_count: usize,
    failure: Option<DataErrorClass>,
}

impl StreamingOutput {
    #[allow(clippy::too_many_arguments)]
    fn new(
        format: FrameFormat,
        schema: &Schema,
        buffer: ArtifactChunkWriter,
        cancellation: Arc<CancellationContext>,
        deadline: Option<Instant>,
        max_rows: usize,
        max_memory_bytes: usize,
        estimated_memory_bytes: usize,
        input_bytes: usize,
        max_threads: usize,
    ) -> Result<Self, OperatorError> {
        let writer = match format {
            FrameFormat::Csv => BatchWriter::Csv(
                CsvWriter::new(buffer.clone())
                    .include_header(true)
                    .with_separator(b',')
                    .with_quote_char(b'"')
                    .with_line_terminator("\n".into())
                    .with_quote_style(QuoteStyle::Necessary)
                    .n_threads(max_threads)
                    .batched(schema)
                    .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?,
            ),
            FrameFormat::Parquet => BatchWriter::Parquet(
                ParquetWriter::new(buffer.clone())
                    .with_compression(ParquetCompression::Snappy)
                    .with_row_group_size(Some(PARQUET_ROW_GROUP_SIZE))
                    .with_data_page_size(Some(64 * 1024))
                    .set_parallel(false)
                    .batched(schema)
                    .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?,
            ),
        };
        Ok(Self {
            writer,
            buffer,
            cancellation,
            deadline,
            max_rows,
            max_memory_bytes,
            estimated_memory_bytes,
            input_bytes,
            row_count: 0,
            failure: None,
        })
    }

    fn write_batch(&mut self, frame: &DataFrame) -> bool {
        if self.check_lifecycle().is_err() {
            return true;
        }
        let next_rows = match self.row_count.checked_add(frame.height()) {
            Some(rows) if rows <= self.max_rows => rows,
            _ => {
                self.fail(DataErrorClass::LimitExceeded);
                return true;
            }
        };
        let output_bytes = match self.buffer.len() {
            Ok(bytes) => bytes,
            Err(_) => {
                self.fail(DataErrorClass::Internal);
                return true;
            }
        };
        let batch_memory = self
            .input_bytes
            .saturating_add(frame.estimated_size())
            .max(self.estimated_memory_bytes);
        if batch_memory
            .checked_add(output_bytes)
            .is_none_or(|memory| memory > self.max_memory_bytes)
        {
            self.fail(DataErrorClass::LimitExceeded);
            return true;
        }
        if let Err(error) = self.writer.write_batch(frame) {
            self.fail(if self.buffer.limit_exceeded() {
                DataErrorClass::LimitExceeded
            } else {
                error
            });
            return true;
        }
        let output_bytes = match self.buffer.len() {
            Ok(bytes) => bytes,
            Err(_) => {
                self.fail(DataErrorClass::Internal);
                return true;
            }
        };
        if batch_memory
            .checked_add(output_bytes)
            .is_none_or(|memory| memory > self.max_memory_bytes)
        {
            self.fail(DataErrorClass::LimitExceeded);
            return true;
        }
        self.row_count = next_rows;
        self.check_lifecycle().is_err()
    }

    fn check_lifecycle(&mut self) -> Result<(), DataErrorClass> {
        if self.cancellation.is_cancelled() {
            self.fail(DataErrorClass::Cancelled);
            return Err(DataErrorClass::Cancelled);
        }
        if self
            .deadline
            .is_some_and(|deadline| Instant::now() >= deadline)
        {
            self.fail(DataErrorClass::Timeout);
            return Err(DataErrorClass::Timeout);
        }
        Ok(())
    }

    fn fail(&mut self, failure: DataErrorClass) {
        self.failure.get_or_insert(failure);
    }

    fn finish(&mut self) -> Result<(), OperatorError> {
        self.writer
            .finish()
            .map_err(DataErrorClass::into_operator_error)
    }
}

#[derive(Clone)]
struct ArtifactChunkWriter {
    sender: mpsc::Sender<Vec<u8>>,
    bytes: Arc<Mutex<usize>>,
    max_bytes: usize,
    limit_exceeded: Arc<AtomicBool>,
}

impl ArtifactChunkWriter {
    fn new(sender: mpsc::Sender<Vec<u8>>, max_bytes: usize) -> Self {
        Self {
            sender,
            bytes: Arc::new(Mutex::new(0)),
            max_bytes,
            limit_exceeded: Arc::new(AtomicBool::new(false)),
        }
    }

    fn len(&self) -> Result<usize, OperatorError> {
        self.bytes
            .lock()
            .map(|bytes| *bytes)
            .map_err(|_| DataErrorClass::Internal.into_operator_error())
    }

    fn limit_exceeded(&self) -> bool {
        self.limit_exceeded.load(Ordering::Acquire)
    }
}

impl Write for ArtifactChunkWriter {
    fn write(&mut self, bytes: &[u8]) -> IoResult<usize> {
        let mut written = self
            .bytes
            .lock()
            .map_err(|_| IoError::other("DataFrame output stream is unavailable"))?;
        let next_size = written.checked_add(bytes.len()).ok_or_else(|| {
            self.limit_exceeded.store(true, Ordering::Release);
            IoError::other("DataFrame output exceeds the artifact limit")
        })?;
        if next_size > self.max_bytes {
            self.limit_exceeded.store(true, Ordering::Release);
            return Err(IoError::other(
                "DataFrame output exceeds the artifact limit",
            ));
        }
        for part in bytes.chunks(ARTIFACT_PART_BYTES) {
            self.sender
                .blocking_send(part.to_vec())
                .map_err(|_| IoError::other("DataFrame artifact stream closed"))?;
        }
        *written = next_size;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> IoResult<()> {
        Ok(())
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct SourceSpec {
    #[serde(rename = "type")]
    source_type: String,
    #[serde(default)]
    format: Option<String>,
    #[serde(default)]
    payload: Option<PayloadRef>,
    #[serde(default)]
    asset: Option<AssetPin>,
    #[serde(default)]
    csv_options: Option<CsvInputOptions>,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct AssetPin {
    id: String,
    version: u64,
    digest: String,
}

impl AssetPin {
    fn validate(&self) -> Result<(), OperatorError> {
        if self.id.trim().is_empty()
            || self.id.len() > 128
            || self.version == 0
            || self.digest.len() != 71
            || !self.digest.starts_with("sha256:")
            || !self.digest[7..]
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        {
            return Err(asset_invalid());
        }
        Ok(())
    }

    fn resource_key(&self) -> String {
        format!("asset:{}:{}", self.id, self.version)
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct AssetSourceSpec {
    format: String,
    payload: PayloadRef,
    #[serde(default)]
    csv_options: Option<CsvInputOptions>,
}

fn asset_not_found() -> OperatorError {
    OperatorError::new(
        "FLEKTOR.DATAFRAME.ASSET_NOT_FOUND",
        "dataframe source asset was not found",
    )
}

fn asset_invalid() -> OperatorError {
    OperatorError::new(
        "FLEKTOR.DATAFRAME.ASSET_INVALID",
        "dataframe source asset is invalid",
    )
}

fn asset_digest_mismatch() -> OperatorError {
    OperatorError::new(
        "FLEKTOR.DATAFRAME.ASSET_DIGEST_MISMATCH",
        "dataframe source asset digest does not match its pin",
    )
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct OutputSpec {
    format: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FrameFormat {
    Csv,
    Parquet,
}

impl FrameFormat {
    fn parse(value: &str) -> Result<Self, OperatorError> {
        match value {
            "csv" => Ok(Self::Csv),
            "parquet" => Ok(Self::Parquet),
            _ => Err(DataErrorClass::Unsupported.into_operator_error()),
        }
    }

    fn as_str(self) -> &'static str {
        match self {
            Self::Csv => "csv",
            Self::Parquet => "parquet",
        }
    }

    fn media_type(self) -> &'static str {
        match self {
            Self::Csv => "text/csv",
            Self::Parquet => "application/vnd.apache.parquet",
        }
    }
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct CsvInputOptions {
    delimiter: String,
    quote: Option<String>,
    has_header: bool,
    schema: Vec<ColumnSchema>,
    null_values: Vec<String>,
    max_field_bytes: usize,
    max_row_bytes: usize,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct ColumnSchema {
    name: String,
    data_type: String,
    #[serde(default)]
    precision: Option<u8>,
    #[serde(default)]
    scale: Option<u8>,
}

impl ColumnSchema {
    fn data_type(&self) -> Result<DataType, OperatorError> {
        match self.data_type.as_str() {
            "string" if self.precision.is_none() && self.scale.is_none() => Ok(DataType::String),
            "bool" if self.precision.is_none() && self.scale.is_none() => Ok(DataType::Boolean),
            "i64" if self.precision.is_none() && self.scale.is_none() => Ok(DataType::Int64),
            "u64" if self.precision.is_none() && self.scale.is_none() => Ok(DataType::UInt64),
            "f64" if self.precision.is_none() && self.scale.is_none() => Ok(DataType::Float64),
            "decimal" => match (self.precision, self.scale) {
                (Some(precision @ 1..=38), Some(scale)) if scale <= precision => Ok(
                    DataType::Decimal(usize::from(precision), usize::from(scale)),
                ),
                _ => Err(DataErrorClass::Unsupported.into_operator_error()),
            },
            _ => Err(DataErrorClass::Unsupported.into_operator_error()),
        }
    }
}

#[derive(Clone)]
struct EnginePlan {
    source: PlannedSource,
    output_format: FrameFormat,
    transformations: Vec<Transform>,
}

struct ColumnLookup<'a> {
    available: &'a [String],
    index: Option<ColumnIndex<'a>>,
}

enum ColumnIndex<'a> {
    Sorted(Vec<&'a str>),
    Hashed(HashSet<&'a str>),
}

impl<'a> ColumnLookup<'a> {
    fn new(available: &'a [String], reference_count: usize) -> Self {
        let index = if available.len() >= COLUMN_INDEX_MIN_WIDTH
            && reference_count >= COLUMN_INDEX_MIN_REFERENCES
        {
            if reference_count >= COLUMN_HASH_INDEX_MIN_REFERENCES {
                let mut names = HashSet::with_capacity(available.len());
                names.extend(available.iter().map(String::as_str));
                Some(ColumnIndex::Hashed(names))
            } else {
                let mut names = Vec::with_capacity(available.len());
                names.extend(available.iter().map(String::as_str));
                names.sort_unstable();
                Some(ColumnIndex::Sorted(names))
            }
        } else {
            None
        };
        Self { available, index }
    }

    fn contains(&self, name: &str) -> bool {
        match &self.index {
            Some(ColumnIndex::Sorted(columns)) => columns.binary_search(&name).is_ok(),
            Some(ColumnIndex::Hashed(columns)) => columns.contains(name),
            None => self.available.iter().any(|column| column == name),
        }
    }

    fn validate(&self, name: &str) -> Result<(), OperatorError> {
        if self.contains(name) {
            Ok(())
        } else {
            Err(DataErrorClass::Unsupported.into_operator_error())
        }
    }
}

impl EnginePlan {
    fn parse(config: &DataFrameConfig, invocation: &Invocation) -> Result<Self, OperatorError> {
        let source: SourceSpec = serde_json::from_value(config.source.clone())
            .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?;
        let output: OutputSpec = serde_json::from_value(config.output.clone())
            .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?;
        let source = source.into_planned_source(invocation)?;
        let output_format = FrameFormat::parse(&output.format)?;
        let transformations: Vec<Transform> =
            serde_json::from_value(Value::Array(config.transformations.clone()))
                .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?;
        if transformations.len() > MAX_TRANSFORMATIONS {
            return Err(DataErrorClass::LimitExceeded.into_operator_error());
        }
        for transformation in &transformations {
            transformation.validate(0)?;
        }
        Ok(Self {
            source,
            output_format,
            transformations,
        })
    }

    fn validate_columns(&self, available: &[String]) -> Result<(), OperatorError> {
        if let Some(csv) = &self.source.csv_options
            && (csv.schema.len() != available.len()
                || !csv
                    .schema
                    .iter()
                    .zip(available)
                    .all(|(declared, actual)| declared.name == *actual))
        {
            return Err(DataErrorClass::Unsupported.into_operator_error());
        }
        let mut available = available.to_vec();
        for transformation in &self.transformations {
            transformation.validate_columns(&mut available)?;
        }
        Ok(())
    }
}

#[derive(Clone)]
struct PlannedSource {
    format: FrameFormat,
    payload: PayloadRef,
    csv_options: Option<CsvInputOptions>,
    asset_digest: Option<String>,
}

impl SourceSpec {
    fn into_planned_source(self, invocation: &Invocation) -> Result<PlannedSource, OperatorError> {
        match self.source_type.as_str() {
            "inline" | "artifact" if self.asset.is_none() => {
                let format = self
                    .format
                    .as_deref()
                    .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
                let payload = self
                    .payload
                    .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())?;
                match (self.source_type.as_str(), &payload) {
                    ("inline", PayloadRef::Inline { .. })
                    | ("artifact", PayloadRef::Artifact { .. }) => {}
                    _ => return Err(DataErrorClass::Unsupported.into_operator_error()),
                }
                PlannedSource::new(format, payload, self.csv_options, None)
            }
            "asset"
                if self.asset.is_some()
                    && self.format.is_none()
                    && self.payload.is_none()
                    && self.csv_options.is_none() =>
            {
                let pin = self.asset.ok_or_else(asset_invalid)?;
                pin.validate()?;
                let resource = invocation
                    .services
                    .resources
                    .resolve(&pin.resource_key())
                    .map_err(|_| asset_not_found())?;
                let Value::Object(mut envelope) = resource else {
                    return Err(asset_invalid());
                };
                if envelope.len() != 2 {
                    return Err(asset_invalid());
                }
                let resolver_digest = envelope
                    .remove("digest")
                    .and_then(|value| value.as_str().map(str::to_owned))
                    .ok_or_else(asset_invalid)?;
                let payload = envelope.remove("payload").ok_or_else(asset_invalid)?;
                let descriptor = serde_json::to_vec(&payload).map_err(|_| asset_invalid())?;
                if descriptor.len() > MAX_SOURCE_ASSET_BYTES {
                    return Err(DataErrorClass::LimitExceeded.into_operator_error());
                }
                let actual_digest =
                    canonical_request_digest(&payload).map_err(|_| asset_invalid())?;
                if resolver_digest != actual_digest || pin.digest != actual_digest {
                    return Err(asset_digest_mismatch());
                }
                let source: AssetSourceSpec =
                    serde_json::from_value(payload).map_err(|_| asset_invalid())?;
                PlannedSource::new(
                    &source.format,
                    source.payload,
                    source.csv_options,
                    Some(actual_digest),
                )
            }
            _ => Err(DataErrorClass::Unsupported.into_operator_error()),
        }
    }
}

impl PlannedSource {
    fn new(
        format: &str,
        payload: PayloadRef,
        csv_options: Option<CsvInputOptions>,
        asset_digest: Option<String>,
    ) -> Result<Self, OperatorError> {
        let format = FrameFormat::parse(format)?;
        match format {
            FrameFormat::Csv if csv_options.is_none() => {
                return Err(DataErrorClass::Unsupported.into_operator_error());
            }
            FrameFormat::Parquet if csv_options.is_some() => {
                return Err(DataErrorClass::Unsupported.into_operator_error());
            }
            _ => {}
        }
        if let Some(options) = &csv_options {
            options.validate()?;
        }
        payload.validate()?;
        Ok(Self {
            format,
            payload,
            csv_options,
            asset_digest,
        })
    }
}

impl CsvInputOptions {
    fn validate(&self) -> Result<(), OperatorError> {
        if !self.has_header
            || self.delimiter.len() != 1
            || !self.delimiter.is_ascii()
            || self
                .quote
                .as_ref()
                .is_some_and(|value| value.len() != 1 || !value.is_ascii())
            || self
                .quote
                .as_ref()
                .is_some_and(|value| value == &self.delimiter)
            || self.schema.is_empty()
            || self.schema.len() > MAX_COLUMNS
            || self.max_field_bytes == 0
            || self.max_row_bytes == 0
        {
            return Err(DataErrorClass::Unsupported.into_operator_error());
        }
        let mut names = BTreeSet::new();
        for column in &self.schema {
            if column.name.trim().is_empty()
                || column.name.len() > 256
                || !names.insert(column.name.as_str())
            {
                return Err(DataErrorClass::Unsupported.into_operator_error());
            }
            column.data_type()?;
        }
        if self.null_values.len() > 32 || self.null_values.iter().any(|value| value.len() > 256) {
            return Err(DataErrorClass::LimitExceeded.into_operator_error());
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct LimitConfig {
    #[serde(default)]
    max_rows: Option<usize>,
    #[serde(default)]
    max_columns: Option<usize>,
    #[serde(default)]
    max_bytes: Option<usize>,
    #[serde(default)]
    max_input_bytes: Option<usize>,
    #[serde(default)]
    max_memory_bytes: Option<usize>,
    #[serde(default)]
    max_artifact_bytes: Option<usize>,
    #[serde(default)]
    max_threads: Option<usize>,
}

#[derive(Clone, Copy)]
struct FrameLimits {
    max_rows: usize,
    max_columns: usize,
    max_input_bytes: usize,
    max_memory_bytes: usize,
    max_artifact_bytes: usize,
    max_threads: usize,
    process_threads: usize,
}

impl FrameLimits {
    fn new(
        limits: &serde_json::Map<String, Value>,
        host: ResourceLimits,
    ) -> Result<Self, OperatorError> {
        let configured: LimitConfig = serde_json::from_value(Value::Object(limits.clone()))
            .map_err(|_| DataErrorClass::Unsupported.into_operator_error())?;
        let process_threads = EnvVar("POLARS_MAX_THREADS")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .or_else(|| ThreadAvailableParallelism().ok().map(usize::from))
            .unwrap_or(1);
        let max_threads = configured.max_threads.unwrap_or(process_threads);
        let max_memory_bytes = configured
            .max_memory_bytes
            .unwrap_or(host.max_memory_bytes)
            .min(host.max_memory_bytes);
        let max_bytes = configured
            .max_bytes
            .unwrap_or(DataProviderLimits::DEFAULT.max_bytes);
        let limits = Self {
            max_rows: configured
                .max_rows
                .unwrap_or(DataProviderLimits::DEFAULT.max_rows)
                .min(DataProviderLimits::DEFAULT.max_rows),
            max_columns: configured
                .max_columns
                .unwrap_or(MAX_COLUMNS)
                .min(MAX_COLUMNS),
            max_input_bytes: configured
                .max_input_bytes
                .unwrap_or(max_bytes)
                .min(max_bytes)
                .min(DataProviderLimits::DEFAULT.max_bytes),
            max_memory_bytes,
            max_artifact_bytes: configured
                .max_artifact_bytes
                .unwrap_or(max_bytes)
                .min(max_bytes)
                .min(DataProviderLimits::DEFAULT.max_bytes),
            max_threads,
            process_threads,
        };
        if limits.max_rows == 0
            || limits.max_columns == 0
            || limits.max_input_bytes == 0
            || limits.max_memory_bytes == 0
            || limits.max_artifact_bytes == 0
            || limits.max_threads == 0
            || limits.process_threads > MAX_POLARS_THREADS
            || limits.max_threads > MAX_POLARS_THREADS
            || limits.max_threads != limits.process_threads
        {
            return Err(DataErrorClass::LimitExceeded.into_operator_error());
        }
        Ok(limits)
    }
}

struct Preflight {
    rows: usize,
    columns: Vec<String>,
    input_bytes: usize,
    estimated_memory_bytes: usize,
    estimated_output_bytes: usize,
}

impl Preflight {
    fn validate(&self, limits: &FrameLimits) -> Result<(), OperatorError> {
        if self.rows > limits.max_rows
            || self.columns.is_empty()
            || self.columns.len() > limits.max_columns
            || self.input_bytes > limits.max_input_bytes
            || self
                .estimated_memory_bytes
                .checked_add(self.estimated_output_bytes)
                .is_none_or(|memory| memory > limits.max_memory_bytes)
            || self.estimated_output_bytes > limits.max_artifact_bytes
        {
            return Err(DataErrorClass::LimitExceeded.into_operator_error());
        }
        Ok(())
    }
}

struct CsvStats {
    rows: usize,
    columns: Vec<String>,
    max_field_bytes: usize,
}

struct CsvPreflight;

impl CsvPreflight {
    fn scan(
        bytes: &[u8],
        options: &CsvInputOptions,
        max_columns: usize,
    ) -> Result<CsvStats, OperatorError> {
        let text = StrFromUtf8(bytes).map_err(|error| {
            Self::invalid(format!(
                "CSV input is invalid at byte offset {}",
                error.valid_up_to()
            ))
        })?;
        if text.is_empty() {
            return Err(Self::invalid("CSV input is empty at byte offset 0"));
        }
        let delimiter = options.delimiter.as_bytes()[0];
        let quote = options.quote.as_ref().map(|value| value.as_bytes()[0]);
        let mut position = 0usize;
        let mut record = 1usize;
        let mut row_bytes = 0usize;
        let mut field_bytes = 0usize;
        let mut max_field_bytes = 0usize;
        let mut field_start = true;
        let mut in_quotes = false;
        let mut after_quote = false;
        let mut field = Vec::new();
        let mut columns = Vec::new();
        let mut row_columns = 1usize;
        let mut rows = 0usize;
        let mut ended_record = false;
        while position < bytes.len() {
            let byte = bytes[position];
            row_bytes = row_bytes
                .checked_add(1)
                .ok_or_else(|| DataErrorClass::LimitExceeded.into_operator_error())?;
            if row_bytes > options.max_row_bytes {
                return Err(Self::malformed(record, position));
            }
            if in_quotes {
                if Some(byte) == quote {
                    if bytes.get(position + 1) == quote.as_ref() {
                        field_bytes = field_bytes.saturating_add(1);
                        row_bytes = row_bytes
                            .checked_add(1)
                            .ok_or_else(|| DataErrorClass::LimitExceeded.into_operator_error())?;
                        if row_bytes > options.max_row_bytes {
                            return Err(Self::malformed(record, position + 1));
                        }
                        if record == 1 {
                            field.push(byte);
                        }
                        position += 2;
                        continue;
                    }
                    in_quotes = false;
                    after_quote = true;
                } else if record == 1 {
                    field.push(byte);
                    field_bytes = field_bytes.saturating_add(1);
                } else {
                    field_bytes = field_bytes.saturating_add(1);
                }
            } else if byte == delimiter {
                Self::finish_field(
                    record,
                    position,
                    &mut field,
                    &mut columns,
                    &mut field_bytes,
                    &mut max_field_bytes,
                    options,
                )?;
                row_columns = row_columns.saturating_add(1);
                if row_columns > max_columns {
                    return Err(DataErrorClass::LimitExceeded.into_operator_error());
                }
                field_start = true;
                after_quote = false;
            } else if byte == b'\n' || byte == b'\r' {
                if byte == b'\r' && bytes.get(position + 1) != Some(&b'\n') {
                    return Err(Self::malformed(record, position));
                }
                if byte == b'\r' {
                    row_bytes = row_bytes
                        .checked_add(1)
                        .ok_or_else(|| DataErrorClass::LimitExceeded.into_operator_error())?;
                    if row_bytes > options.max_row_bytes {
                        return Err(Self::malformed(record, position + 1));
                    }
                }
                Self::finish_field(
                    record,
                    position,
                    &mut field,
                    &mut columns,
                    &mut field_bytes,
                    &mut max_field_bytes,
                    options,
                )?;
                if rows == 0 && record == 1 {
                    if row_columns != options.schema.len() || columns.len() != row_columns {
                        return Err(Self::malformed(record, position));
                    }
                    let mut unique = BTreeSet::new();
                    if columns
                        .iter()
                        .any(|name| name.trim().is_empty() || !unique.insert(name.clone()))
                    {
                        return Err(Self::malformed(record, position));
                    }
                } else {
                    if row_columns != columns.len() {
                        return Err(Self::malformed(record, position));
                    }
                    rows = rows.saturating_add(1);
                }
                row_bytes = 0;
                row_columns = 1;
                record = record.saturating_add(1);
                field_start = true;
                after_quote = false;
                ended_record = true;
                position += if byte == b'\r' { 2 } else { 1 };
                continue;
            } else if Some(byte) == quote && field_start {
                in_quotes = true;
                field_start = false;
            } else if after_quote {
                return Err(Self::malformed(record, position));
            } else {
                if Some(byte) == quote {
                    return Err(Self::malformed(record, position));
                }
                if record == 1 {
                    field.push(byte);
                }
                field_bytes = field_bytes.saturating_add(1);
                field_start = false;
            }
            if field_bytes > options.max_field_bytes {
                return Err(Self::malformed(record, position));
            }
            ended_record = false;
            position += 1;
        }
        if in_quotes {
            return Err(Self::malformed(record, bytes.len()));
        }
        if !ended_record {
            Self::finish_field(
                record,
                bytes.len(),
                &mut field,
                &mut columns,
                &mut field_bytes,
                &mut max_field_bytes,
                options,
            )?;
            if record == 1 {
                if row_columns != options.schema.len() || columns.len() != row_columns {
                    return Err(Self::malformed(record, bytes.len()));
                }
                let mut unique = BTreeSet::new();
                if columns
                    .iter()
                    .any(|name| name.trim().is_empty() || !unique.insert(name.clone()))
                {
                    return Err(Self::malformed(record, bytes.len()));
                }
            } else {
                if row_columns != columns.len() {
                    return Err(Self::malformed(record, bytes.len()));
                }
                rows = rows.saturating_add(1);
            }
        }
        let declared = options
            .schema
            .iter()
            .map(|column| column.name.clone())
            .collect::<Vec<_>>();
        if columns != declared {
            return Err(Self::malformed(1, 0));
        }
        Ok(CsvStats {
            rows,
            columns,
            max_field_bytes,
        })
    }

    fn finish_field(
        record: usize,
        position: usize,
        field: &mut Vec<u8>,
        columns: &mut Vec<String>,
        field_bytes: &mut usize,
        max_field_bytes: &mut usize,
        options: &CsvInputOptions,
    ) -> Result<(), OperatorError> {
        if *field_bytes > options.max_field_bytes {
            return Err(Self::malformed(record, position));
        }
        *max_field_bytes = (*max_field_bytes).max(*field_bytes);
        if record == 1 {
            let name = String::from_utf8(take(field))
                .map_err(|_| Self::invalid("CSV header is invalid at byte offset 0"))?;
            columns.push(name);
        }
        *field_bytes = 0;
        if columns.len() > options.schema.len() {
            return Err(DataErrorClass::LimitExceeded.into_operator_error());
        }
        Ok(())
    }

    fn malformed(record: usize, position: usize) -> OperatorError {
        Self::invalid(format!(
            "CSV input is malformed at record {record}, byte offset {position}"
        ))
    }

    fn invalid(message: impl Into<String>) -> OperatorError {
        OperatorError::new(DataErrorClass::Unsupported.code(), message)
            .with_kind(DataErrorClass::Unsupported.error_kind())
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum Transform {
    Select {
        columns: Vec<String>,
    },
    Rename {
        columns: BTreeMap<String, String>,
    },
    Cast {
        columns: BTreeMap<String, String>,
    },
    Filter {
        predicate: Predicate,
    },
    Sort {
        columns: Vec<SortColumn>,
    },
    GroupBy {
        keys: Vec<String>,
        aggregations: Vec<Aggregation>,
    },
    Limit {
        rows: u64,
    },
    DropNulls,
    Distinct,
}

impl Transform {
    fn validate(&self, depth: usize) -> Result<(), OperatorError> {
        match self {
            Self::Select { columns } => {
                if columns.is_empty()
                    || columns.len() > MAX_COLUMNS
                    || !Self::has_unique_names(columns)
                {
                    return Err(DataErrorClass::Unsupported.into_operator_error());
                }
                Ok(())
            }
            Self::Rename { columns } => {
                let renamed = columns.values().cloned().collect::<Vec<_>>();
                if columns.is_empty()
                    || columns.len() > MAX_COLUMNS
                    || columns
                        .keys()
                        .any(|name| name.trim().is_empty() || name.len() > 256)
                    || !Self::has_unique_names(&renamed)
                {
                    return Err(DataErrorClass::Unsupported.into_operator_error());
                }
                Ok(())
            }
            Self::Cast { columns } => {
                if columns.is_empty()
                    || columns.len() > MAX_COLUMNS
                    || columns
                        .keys()
                        .any(|name| name.trim().is_empty() || name.len() > 256)
                {
                    return Err(DataErrorClass::Unsupported.into_operator_error());
                }
                columns
                    .values()
                    .try_for_each(|data_type| CastType::parse(data_type).map(|_| ()))
            }
            Self::Filter { predicate } => predicate.validate(depth),
            Self::Sort { columns } => {
                let names = columns
                    .iter()
                    .map(|column| column.column.clone())
                    .collect::<Vec<_>>();
                if columns.is_empty()
                    || columns.len() > MAX_COLUMNS
                    || !Self::has_unique_names(&names)
                {
                    return Err(DataErrorClass::Unsupported.into_operator_error());
                }
                Ok(())
            }
            Self::GroupBy { keys, aggregations } => {
                let mut output_names = keys.clone();
                output_names.extend(
                    aggregations
                        .iter()
                        .map(|aggregation| aggregation.output.clone()),
                );
                let input_names_are_valid = keys
                    .iter()
                    .all(|name| !name.trim().is_empty() && name.len() <= 256)
                    && aggregations.iter().all(|aggregation| {
                        !aggregation.column.trim().is_empty() && aggregation.column.len() <= 256
                    });
                if keys.is_empty()
                    || aggregations.is_empty()
                    || keys.len() > MAX_COLUMNS
                    || aggregations.len() > MAX_COLUMNS
                    || !input_names_are_valid
                    || !Self::has_unique_names(&output_names)
                {
                    return Err(DataErrorClass::Unsupported.into_operator_error());
                }
                Ok(())
            }
            Self::Limit { rows } => {
                if *rows > u32::MAX.into() {
                    Err(DataErrorClass::LimitExceeded.into_operator_error())
                } else {
                    Ok(())
                }
            }
            Self::DropNulls | Self::Distinct => Ok(()),
        }
    }

    fn has_unique_names(names: &[String]) -> bool {
        let mut unique = BTreeSet::new();
        names.iter().all(|name| {
            !name.trim().is_empty() && name.len() <= 256 && unique.insert(name.as_str())
        })
    }

    fn validate_columns(&self, available: &mut Vec<String>) -> Result<(), OperatorError> {
        match self {
            Self::Select { columns } => {
                {
                    let lookup = ColumnLookup::new(available, columns.len());
                    columns.iter().try_for_each(|name| lookup.validate(name))?;
                }
                if !Self::has_unique_names(columns) {
                    return Err(DataErrorClass::Unsupported.into_operator_error());
                }
                available.clone_from(columns);
            }
            Self::Rename { columns } => {
                {
                    let lookup = ColumnLookup::new(available, columns.len());
                    columns.keys().try_for_each(|name| lookup.validate(name))?;
                }
                let renamed = available
                    .iter()
                    .map(|name| columns.get(name).cloned().unwrap_or_else(|| name.clone()))
                    .collect::<Vec<_>>();
                if !Self::has_unique_names(&renamed) {
                    return Err(DataErrorClass::Unsupported.into_operator_error());
                }
                *available = renamed;
            }
            Self::Cast { columns } => {
                let lookup = ColumnLookup::new(available, columns.len());
                columns.keys().try_for_each(|name| lookup.validate(name))?;
            }
            Self::Filter { predicate } => {
                let lookup = ColumnLookup::new(available, predicate.column_reference_count());
                predicate.validate_columns(&lookup)?;
            }
            Self::Sort { columns } => {
                let lookup = ColumnLookup::new(available, columns.len());
                columns
                    .iter()
                    .try_for_each(|column| lookup.validate(&column.column))?;
            }
            Self::GroupBy { keys, aggregations } => {
                let reference_count = keys.len().saturating_add(aggregations.len());
                {
                    let lookup = ColumnLookup::new(available, reference_count);
                    keys.iter().try_for_each(|name| lookup.validate(name))?;
                    aggregations
                        .iter()
                        .try_for_each(|aggregation| lookup.validate(&aggregation.column))?;
                }
                let mut grouped = keys.clone();
                grouped.extend(
                    aggregations
                        .iter()
                        .map(|aggregation| aggregation.output.clone()),
                );
                if !Self::has_unique_names(&grouped) {
                    return Err(DataErrorClass::Unsupported.into_operator_error());
                }
                *available = grouped;
            }
            Self::Limit { .. } | Self::DropNulls | Self::Distinct => {}
        }
        Ok(())
    }

    fn apply(&self, lazy: LazyFrame) -> Result<LazyFrame, OperatorError> {
        let result = match self {
            Self::Select { columns } => lazy.select(columns.iter().map(col).collect::<Vec<_>>()),
            Self::Rename { columns } => lazy.rename(
                columns.keys().map(String::as_str),
                columns.values().map(String::as_str),
                true,
            ),
            Self::Cast { columns } => lazy.with_columns(
                columns
                    .iter()
                    .map(|(name, dtype)| Ok(col(name).cast(CastType::parse(dtype)?).alias(name)))
                    .collect::<Result<Vec<_>, OperatorError>>()?,
            ),
            Self::Filter { predicate } => lazy.filter(predicate.expression()?),
            Self::Sort { columns } => lazy.sort_by_exprs(
                columns
                    .iter()
                    .map(|column| col(&column.column))
                    .collect::<Vec<_>>(),
                SortMultipleOptions::default()
                    .with_order_descending_multi(columns.iter().map(|column| column.descending)),
            ),
            Self::GroupBy { keys, aggregations } => lazy
                .group_by(keys.iter().map(col).collect::<Vec<_>>())
                .agg(
                    aggregations
                        .iter()
                        .map(Aggregation::expression)
                        .collect::<Result<Vec<_>, _>>()?,
                )
                .sort_by_exprs(
                    keys.iter().map(col).collect::<Vec<_>>(),
                    SortMultipleOptions::default(),
                ),
            Self::Limit { rows } => {
                let rows = usize::try_from(*rows)
                    .map_err(|_| DataErrorClass::LimitExceeded.into_operator_error())?;
                let rows = u32::try_from(rows)
                    .map_err(|_| DataErrorClass::LimitExceeded.into_operator_error())?;
                lazy.slice(0, rows)
            }
            Self::DropNulls => lazy.drop_nulls(None),
            Self::Distinct => lazy.unique_stable(None, UniqueKeepStrategy::First),
        };
        Ok(result)
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct SortColumn {
    column: String,
    #[serde(default)]
    descending: bool,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct Aggregation {
    operation: AggregateOperation,
    column: String,
    #[serde(rename = "as")]
    output: String,
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum AggregateOperation {
    Count,
    Sum,
    Min,
    Max,
    Mean,
}

impl Aggregation {
    fn expression(&self) -> Result<Expr, OperatorError> {
        let expression = match self.operation {
            AggregateOperation::Count => col(&self.column).count(),
            AggregateOperation::Sum => col(&self.column).sum(),
            AggregateOperation::Min => col(&self.column).min(),
            AggregateOperation::Max => col(&self.column).max(),
            AggregateOperation::Mean => col(&self.column).mean(),
        };
        Ok(expression.alias(&self.output))
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case", deny_unknown_fields)]
enum Predicate {
    Compare {
        column: String,
        operator: Comparison,
        value: Value,
    },
    And {
        conditions: Vec<Predicate>,
    },
}

impl Predicate {
    fn column_reference_count(&self) -> usize {
        match self {
            Self::Compare { .. } => 1,
            Self::And { conditions } => conditions.iter().fold(0_usize, |count, condition| {
                count.saturating_add(condition.column_reference_count())
            }),
        }
    }

    fn validate(&self, depth: usize) -> Result<(), OperatorError> {
        if depth > MAX_PREDICATE_DEPTH {
            return Err(DataErrorClass::LimitExceeded.into_operator_error());
        }
        match self {
            Self::Compare { column, value, .. } => {
                if column.trim().is_empty()
                    || column.len() > 256
                    || !matches!(
                        value,
                        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_)
                    )
                {
                    return Err(DataErrorClass::Unsupported.into_operator_error());
                }
            }
            Self::And { conditions } => {
                if conditions.is_empty() || conditions.len() > 16 {
                    return Err(DataErrorClass::Unsupported.into_operator_error());
                }
                for condition in conditions {
                    condition.validate(depth + 1)?;
                }
            }
        }
        Ok(())
    }

    fn validate_columns(&self, lookup: &ColumnLookup<'_>) -> Result<(), OperatorError> {
        match self {
            Self::Compare { column, .. } => lookup.validate(column)?,
            Self::And { conditions } => {
                for condition in conditions {
                    condition.validate_columns(lookup)?;
                }
            }
        }
        Ok(())
    }

    fn expression(&self) -> Result<Expr, OperatorError> {
        match self {
            Self::Compare {
                column,
                operator,
                value,
            } => {
                let value = match value {
                    Value::Null => lit(PreludeNULL),
                    Value::Bool(value) => lit(*value),
                    Value::Number(value) if value.is_i64() => {
                        lit(value.as_i64().unwrap_or_default())
                    }
                    Value::Number(value) if value.is_u64() => {
                        lit(value.as_u64().unwrap_or_default())
                    }
                    Value::Number(value) => lit(value.as_f64().unwrap_or_default()),
                    Value::String(value) => lit(value.as_str()),
                    _ => return Err(DataErrorClass::Unsupported.into_operator_error()),
                };
                let column = col(column);
                Ok(match operator {
                    Comparison::Eq => column.eq(value),
                    Comparison::Ne => column.neq(value),
                    Comparison::Lt => column.lt(value),
                    Comparison::Lte => column.lt_eq(value),
                    Comparison::Gt => column.gt(value),
                    Comparison::Gte => column.gt_eq(value),
                })
            }
            Self::And { conditions } => {
                let mut expressions = conditions.iter().map(Self::expression);
                let first = expressions
                    .next()
                    .ok_or_else(|| DataErrorClass::Unsupported.into_operator_error())??;
                expressions.try_fold(first, |left, right| Ok(left.and(right?)))
            }
        }
    }
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
enum Comparison {
    Eq,
    Ne,
    Lt,
    Lte,
    Gt,
    Gte,
}

struct CastType;

impl CastType {
    fn parse(value: &str) -> Result<DataType, OperatorError> {
        match value {
            "bool" => Ok(DataType::Boolean),
            "i64" => Ok(DataType::Int64),
            "u64" => Ok(DataType::UInt64),
            "f64" => Ok(DataType::Float64),
            "string" => Ok(DataType::String),
            _ => Err(DataErrorClass::Unsupported.into_operator_error()),
        }
    }
}

#[cfg(test)]
#[path = "polars_engine_tests.rs"]
mod tests;
