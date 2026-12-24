use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::future::pending as FuturePending;
use std::hint::black_box as BlackBox;
use std::iter::{once as IterOnce, repeat_n as IterRepeatN};
use std::str::from_utf8 as StrFromUtf8;
use std::sync::PoisonError as SyncPoisonError;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::task::JoinHandle as TaskJoinHandle;
use tokio::task::spawn_blocking as TaskSpawnBlocking;

use async_trait::async_trait;
use flektor_hosting_testkit::DataProviderHarness;
use futures::stream;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::{Notify, mpsc};

use flektor_plugin_sdk::{
    ArtifactReadStream, BoundedResult, CancellationContext, ConnectorPackage, ConnectorServices,
    DataErrorClass, DataProviderLimits, Invocation, OperatorError, OperatorHandler, PayloadRef,
    ResourceResolver, StreamingArtifactStore, UploadSession, canonical_request_digest,
};

use crate::provider::DataFrameProvider;

use super::super::config::DataFrameConfig;
use super::{
    ArtifactChunkWriter, ColumnIndex, ColumnLookup, EncodedFrame, EnginePlan, FrameFormat,
    FrameLimits, InvocationLifecycle, PolarsEngine, StreamingOutput,
};

#[derive(Default)]
struct MemoryResources {
    values: BTreeMap<String, Value>,
}

impl ResourceResolver for MemoryResources {
    fn resolve(&self, resource: &str) -> Result<Value, OperatorError> {
        self.values
            .get(resource)
            .cloned()
            .ok_or_else(|| OperatorError::new("TEST_RESOURCE_NOT_FOUND", "resource unavailable"))
    }
}

struct MemoryArtifacts {
    uploads: Mutex<BTreeMap<String, Vec<u8>>>,
    artifacts: Mutex<BTreeMap<String, Vec<u8>>>,
    next_id: AtomicUsize,
    reads: AtomicUsize,
    writes: AtomicUsize,
    aborts: AtomicUsize,
    fail_after_writes: AtomicUsize,
    pending_reads: AtomicBool,
    pending_writes: AtomicBool,
    pending_finishes: AtomicBool,
    read_started: Notify,
    write_started: Notify,
    finish_started: Notify,
}

impl Default for MemoryArtifacts {
    fn default() -> Self {
        Self {
            uploads: Mutex::default(),
            artifacts: Mutex::default(),
            next_id: AtomicUsize::default(),
            reads: AtomicUsize::default(),
            writes: AtomicUsize::default(),
            aborts: AtomicUsize::default(),
            fail_after_writes: AtomicUsize::new(usize::MAX),
            pending_reads: AtomicBool::default(),
            pending_writes: AtomicBool::default(),
            pending_finishes: AtomicBool::default(),
            read_started: Notify::new(),
            write_started: Notify::new(),
            finish_started: Notify::new(),
        }
    }
}

impl MemoryArtifacts {
    fn seed(&self, bytes: &[u8], media_type: &str) -> PayloadRef {
        let id = format!("input-{}", self.next_id.fetch_add(1, Ordering::Relaxed));
        self.artifacts
            .lock()
            .unwrap_or_else(SyncPoisonError::into_inner)
            .insert(id.clone(), bytes.to_vec());
        PayloadRef::Artifact {
            reference: id,
            digest: format!("sha256:{}", hex::encode(Sha256::digest(bytes))),
            size_bytes: bytes.len() as u64,
            media_type: Some(media_type.into()),
        }
    }

    fn stored_bytes(&self, reference: &str) -> Vec<u8> {
        self.artifacts
            .lock()
            .unwrap_or_else(SyncPoisonError::into_inner)
            .get(reference)
            .cloned()
            .expect("stored artifact")
    }
}

#[async_trait]
impl StreamingArtifactStore for MemoryArtifacts {
    async fn begin_upload(
        &self,
        media_type: Option<String>,
        size_hint: Option<u64>,
    ) -> Result<UploadSession, OperatorError> {
        let id = format!("output-{}", self.next_id.fetch_add(1, Ordering::Relaxed));
        self.uploads
            .lock()
            .unwrap_or_else(SyncPoisonError::into_inner)
            .insert(id.clone(), Vec::new());
        Ok(UploadSession {
            id,
            media_type,
            size_hint,
            offset_bytes: 0,
            resume_token: None,
        })
    }

    async fn write_part(&self, session: &UploadSession, chunk: &[u8]) -> Result<(), OperatorError> {
        let write = self.writes.fetch_add(1, Ordering::AcqRel);
        if self.pending_writes.load(Ordering::Acquire) {
            self.write_started.notify_one();
            FuturePending::<()>().await;
        }
        if write >= self.fail_after_writes.load(Ordering::Acquire) {
            return Err(OperatorError::new("TEST_UPLOAD_FAILED", "upload failed"));
        }
        let mut uploads = self
            .uploads
            .lock()
            .unwrap_or_else(SyncPoisonError::into_inner);
        uploads
            .get_mut(&session.id)
            .ok_or_else(|| OperatorError::invalid("upload session was not found"))?
            .extend_from_slice(chunk);
        Ok(())
    }

    async fn finish_upload(
        &self,
        session: &UploadSession,
        expected_digest: Option<&str>,
    ) -> Result<PayloadRef, OperatorError> {
        if self.pending_finishes.load(Ordering::Acquire) {
            self.finish_started.notify_one();
            FuturePending::<()>().await;
        }
        let bytes = self
            .uploads
            .lock()
            .unwrap_or_else(SyncPoisonError::into_inner)
            .remove(&session.id)
            .ok_or_else(|| OperatorError::invalid("upload session was not found"))?;
        let digest = format!("sha256:{}", hex::encode(Sha256::digest(&bytes)));
        if expected_digest.is_some_and(|expected| expected != digest) {
            return Err(OperatorError::new(
                "TEST_DIGEST_MISMATCH",
                "digest mismatch",
            ));
        }
        self.artifacts
            .lock()
            .unwrap_or_else(SyncPoisonError::into_inner)
            .insert(session.id.clone(), bytes.clone());
        Ok(PayloadRef::Artifact {
            reference: session.id.clone(),
            digest,
            size_bytes: bytes.len() as u64,
            media_type: session.media_type.clone(),
        })
    }

    async fn abort_upload(&self, session: &UploadSession) -> Result<(), OperatorError> {
        self.aborts.fetch_add(1, Ordering::AcqRel);
        self.uploads
            .lock()
            .unwrap_or_else(SyncPoisonError::into_inner)
            .remove(&session.id);
        Ok(())
    }

    async fn open_read(&self, reference: &str) -> Result<ArtifactReadStream, OperatorError> {
        self.reads.fetch_add(1, Ordering::AcqRel);
        self.read_started.notify_one();
        if self.pending_reads.load(Ordering::Acquire) {
            return Ok(Box::pin(stream::pending()));
        }
        let bytes = self
            .artifacts
            .lock()
            .unwrap_or_else(SyncPoisonError::into_inner)
            .get(reference)
            .cloned()
            .ok_or_else(|| OperatorError::new("PAYLOAD_NOT_FOUND", "artifact not found"))?;
        Ok(Box::pin(stream::once(async move { Ok(bytes) })))
    }
}

fn request(csv: &str, transformations: &[Value], output_format: &str) -> Value {
    json!({
        "source": {
            "type": "inline",
            "format": "csv",
            "payload": {"kind":"inline", "value":csv},
            "csvOptions": {
                "delimiter": ",",
                "quote": "\"",
                "hasHeader": true,
                "schema": [
                    {"name":"id", "dataType":"i64"},
                    {"name":"value", "dataType":"string"}
                ],
                "nullValues": [""],
                "maxFieldBytes": 64,
                "maxRowBytes": 128
            }
        },
        "output":{"format":output_format},
        "transformations":transformations,
        "limits":{"maxRows":100_000}
    })
}

fn fixture_csv_request(output_format: &str) -> Value {
    json!({
        "source": {
            "type": "inline",
            "format": "csv",
            "payload": {"kind":"inline", "value":include_str!("../tests/fixtures/orders.csv")},
            "csvOptions": {
                "delimiter": ",",
                "quote": "\"",
                "hasHeader": true,
                "schema": [
                    {"name":"id", "dataType":"i64"},
                    {"name":"category", "dataType":"string"},
                    {"name":"amount", "dataType":"f64"},
                    {"name":"note", "dataType":"string"}
                ],
                "nullValues": [""],
                "maxFieldBytes": 64,
                "maxRowBytes": 128
            }
        },
        "output":{"format":output_format},
        "transformations":[],
        "limits":{"maxRows":100_000}
    })
}

fn invocation(input: Value, artifacts: Arc<MemoryArtifacts>) -> Invocation {
    invocation_with_resources(input, artifacts, Arc::new(MemoryResources::default()))
}

fn invocation_with_resources(
    input: Value,
    artifacts: Arc<MemoryArtifacts>,
    resources: Arc<MemoryResources>,
) -> Invocation {
    Invocation {
        input,
        services: ConnectorServices {
            artifacts,
            resources,
            ..Default::default()
        },
        ..Default::default()
    }
}

fn output_payload(output: &Value) -> PayloadRef {
    serde_json::from_value(output["artifact"].clone()).expect("output payload")
}

#[tokio::test]
async fn read_input_reuses_verified_artifact_digest_and_hashes_inline_input() {
    // Arrange
    let bytes = b"id,value\n1,book\n";
    let expected_digest = hex::encode(Sha256::digest(bytes));
    let artifacts = MemoryArtifacts::default();
    let artifact = artifacts.seed(bytes, "text/csv");
    let inline = PayloadRef::Inline {
        value: Value::String(String::from_utf8(bytes.to_vec()).expect("UTF-8 fixture")),
    };
    let mut mismatched_artifact = artifact.clone();
    if let PayloadRef::Artifact { digest, .. } = &mut mismatched_artifact {
        *digest = format!("sha256:{}", "0".repeat(64));
    }
    let limits = FrameLimits::new(&serde_json::Map::new(), Default::default())
        .expect("default frame limits");
    let cancellation = CancellationContext::default();
    let lifecycle = InvocationLifecycle::new(&cancellation, None);

    // Act
    let (artifact_bytes, artifact_digest) =
        PolarsEngine::read_input(&artifact, &artifacts, &limits, &lifecycle)
            .await
            .expect("verified artifact input");
    let (inline_bytes, inline_digest) =
        PolarsEngine::read_input(&inline, &artifacts, &limits, &lifecycle)
            .await
            .expect("inline input");
    let mismatch = PolarsEngine::read_input(&mismatched_artifact, &artifacts, &limits, &lifecycle)
        .await
        .expect_err("digest mismatch");

    // Assert
    assert_eq!(artifact_bytes, bytes);
    assert_eq!(inline_bytes, bytes);
    assert_eq!(artifact_digest, expected_digest);
    assert_eq!(inline_digest, expected_digest);
    assert_eq!(mismatch.code, DataErrorClass::Conflict.code());
}

#[tokio::test]
async fn pinned_asset_source_resolves_and_verifies_the_versioned_descriptor() {
    // Arrange
    let artifacts = Arc::new(MemoryArtifacts::default());
    let source_payload = json!({
        "format":"csv",
        "payload":serde_json::to_value(artifacts.seed(b"id,value\n1,book\n", "text/csv"))
            .expect("artifact payload serializes"),
        "csvOptions":{
            "delimiter":",",
            "quote":"\"",
            "hasHeader":true,
            "schema":[
                {"name":"id", "dataType":"i64"},
                {"name":"value", "dataType":"string"}
            ],
            "nullValues":[""],
            "maxFieldBytes":64,
            "maxRowBytes":128
        }
    });
    let digest = canonical_request_digest(&source_payload).expect("canonical source digest");
    let resources = Arc::new(MemoryResources {
        values: BTreeMap::from([(
            "asset:orders:3".into(),
            json!({"digest":digest, "payload":source_payload}),
        )]),
    });
    let input = json!({
        "source":{"type":"asset", "asset":{"id":"orders", "version":3, "digest":digest}},
        "output":{"format":"csv"},
        "transformations":[]
    });
    let invocation = invocation_with_resources(input.clone(), Arc::clone(&artifacts), resources);
    let config: DataFrameConfig = serde_json::from_value(input).expect("typed config");

    // Act
    let output = PolarsEngine::execute(&invocation, &config)
        .await
        .expect("pinned source executes");
    let PayloadRef::Artifact { reference, .. } = output_payload(&output) else {
        panic!("DataFrame output is an artifact")
    };

    // Assert
    assert_eq!(output["rowCount"], 1);
    assert_eq!(
        StrFromUtf8(&artifacts.stored_bytes(&reference)).expect("output is UTF-8"),
        "id,value\n1,book\n"
    );
}

#[tokio::test]
async fn pinned_asset_source_rejects_missing_and_mismatched_assets() {
    // Arrange
    let artifacts = Arc::new(MemoryArtifacts::default());
    let input = json!({
        "source":{"type":"asset", "asset":{"id":"orders", "version":3, "digest":format!("sha256:{}", "0".repeat(64))}},
        "output":{"format":"csv"},
        "transformations":[]
    });
    let config: DataFrameConfig = serde_json::from_value(input.clone()).expect("typed config");
    let missing = invocation(input.clone(), Arc::clone(&artifacts));
    let resource_payload = json!({
        "format":"csv",
        "payload":{"kind":"inline", "value":"id,value\n1,book\n"},
        "csvOptions":{
            "delimiter":",",
            "quote":"\"",
            "hasHeader":true,
            "schema":[
                {"name":"id", "dataType":"i64"},
                {"name":"value", "dataType":"string"}
            ],
            "nullValues":[""],
            "maxFieldBytes":64,
            "maxRowBytes":128
        }
    });
    let resolved_digest =
        canonical_request_digest(&resource_payload).expect("canonical source digest");
    let resources = Arc::new(MemoryResources {
        values: BTreeMap::from([(
            "asset:orders:3".into(),
            json!({"digest":resolved_digest, "payload":resource_payload}),
        )]),
    });
    let mismatched = invocation_with_resources(input, Arc::clone(&artifacts), resources);

    // Act
    let missing_error = PolarsEngine::execute(&missing, &config)
        .await
        .expect_err("missing asset is rejected");
    let mismatch_error = PolarsEngine::execute(&mismatched, &config)
        .await
        .expect_err("digest mismatch is rejected");

    // Assert
    assert_eq!(missing_error.code, "FLEKTOR.DATAFRAME.ASSET_NOT_FOUND");
    assert_eq!(
        mismatch_error.code,
        "FLEKTOR.DATAFRAME.ASSET_DIGEST_MISMATCH"
    );
}

#[tokio::test]
async fn csv_decimal_columns_preserve_values_beyond_binary_float_precision() {
    // Arrange
    let input = json!({
        "source":{
            "type":"inline",
            "format":"csv",
            "payload":{"kind":"inline", "value":"amount\n12345678901234567890.1234\n"},
            "csvOptions":{
                "delimiter":",",
                "quote":"\"",
                "hasHeader":true,
                "schema":[{"name":"amount", "dataType":"decimal", "precision":24, "scale":4}],
                "nullValues":[""],
                "maxFieldBytes":64,
                "maxRowBytes":128
            }
        },
        "output":{"format":"csv"},
        "transformations":[]
    });
    let artifacts = Arc::new(MemoryArtifacts::default());
    let invocation = invocation(input.clone(), Arc::clone(&artifacts));
    let config: DataFrameConfig = serde_json::from_value(input).expect("typed config");

    // Act
    let output = PolarsEngine::execute(&invocation, &config)
        .await
        .expect("decimal CSV executes");
    let PayloadRef::Artifact { reference, .. } = output_payload(&output) else {
        panic!("DataFrame output is an artifact")
    };

    // Assert
    let bytes = artifacts.stored_bytes(&reference);
    let csv = StrFromUtf8(&bytes).expect("output is UTF-8");
    assert!(csv.contains("12345678901234567890.1234"));
}

#[test]
fn csv_decimal_columns_require_valid_explicit_precision_and_scale() {
    for column in [
        json!({"name":"amount", "dataType":"decimal", "precision":39, "scale":0}),
        json!({"name":"amount", "dataType":"decimal", "precision":2, "scale":3}),
        json!({"name":"amount", "dataType":"decimal", "precision":2}),
    ] {
        let mut input = request("amount\n1.25\n", &Vec::new(), "csv");
        input["source"]["csvOptions"]["schema"] = json!([column]);
        let config: DataFrameConfig = serde_json::from_value(input.clone()).expect("typed config");
        let invocation = invocation(input, Arc::new(MemoryArtifacts::default()));

        let error = EnginePlan::parse(&config, &invocation)
            .err()
            .expect("invalid decimal shape fails closed");

        assert_eq!(error.code, DataErrorClass::Unsupported.code());
    }
}

#[test]
fn csv_plan_schema_validation_preserves_declared_column_order() {
    let input = request("id,value\n1,a\n", &[], "csv");
    let invocation = invocation(input.clone(), Arc::new(MemoryArtifacts::default()));
    let config: DataFrameConfig = serde_json::from_value(input).expect("typed config");
    let plan = EnginePlan::parse(&config, &invocation).expect("valid CSV plan");

    assert!(
        plan.validate_columns(&["id".into(), "value".into()])
            .is_ok()
    );
    assert_eq!(
        plan.validate_columns(&["value".into(), "id".into()])
            .expect_err("reordered CSV schema is invalid")
            .code,
        DataErrorClass::Unsupported.code()
    );
    assert_eq!(
        plan.validate_columns(&["id".into()])
            .expect_err("different CSV width is invalid")
            .code,
        DataErrorClass::Unsupported.code()
    );
}

#[test]
fn wide_schema_lookup_preserves_order_and_reports_missing_late_predicate_columns() {
    let columns = (0..64)
        .map(|index| format!("column_{index:02}"))
        .collect::<Vec<_>>();
    let conditions = (0..8)
        .map(|_| {
            json!({
                "type":"compare",
                "column":"renamed_63",
                "operator":"eq",
                "value":"x"
            })
        })
        .collect::<Vec<_>>();
    let mut input = request("", &[], "csv");
    input["source"]["csvOptions"]["schema"] = json!(
        columns
            .iter()
            .map(|name| json!({"name":name, "dataType":"string"}))
            .collect::<Vec<_>>()
    );
    input["transformations"] = json!([
        {"type":"select", "columns":columns},
        {"type":"rename", "columns":{"column_63":"renamed_63"}},
        {"type":"filter", "predicate":{"type":"and", "conditions":conditions}}
    ]);
    let config: DataFrameConfig = serde_json::from_value(input.clone()).expect("typed config");
    let plan_invocation = invocation(input, Arc::new(MemoryArtifacts::default()));
    let plan = EnginePlan::parse(&config, &plan_invocation).expect("wide CSV plan");

    assert!(matches!(
        ColumnLookup::new(&columns, 8).index,
        Some(ColumnIndex::Sorted(_))
    ));
    assert!(ColumnLookup::new(&columns, 7).index.is_none());
    let narrow_columns = columns[..8].to_vec();
    let wide_columns = (0..1_024)
        .map(|index| format!("wide_column_{index:04}"))
        .collect::<Vec<_>>();
    assert!(ColumnLookup::new(&narrow_columns, 8).index.is_none());
    assert!(ColumnLookup::new(&wide_columns, 1).index.is_none());
    assert!(matches!(
        ColumnLookup::new(&wide_columns, 256).index,
        Some(ColumnIndex::Hashed(_))
    ));
    plan.validate_columns(&columns)
        .expect("wide selection and renamed filter column validate");

    let mut missing_input = serde_json::to_value(&config).expect("serialize typed config");
    missing_input["transformations"][2]["predicate"]["conditions"][7]["column"] =
        json!("column_missing");
    let missing_config: DataFrameConfig =
        serde_json::from_value(missing_input.clone()).expect("typed missing-column plan");
    let missing_invocation = invocation(missing_input, Arc::new(MemoryArtifacts::default()));
    let missing_plan = EnginePlan::parse(&missing_config, &missing_invocation)
        .expect("missing column is a plan validation error");
    assert_eq!(
        missing_plan
            .validate_columns(&columns)
            .expect_err("missing late predicate column is rejected")
            .code,
        DataErrorClass::Unsupported.code()
    );
}

#[test]
#[ignore = "manual PERF-10 schema lookup benchmark"]
fn schema_lookup_benchmark() {
    for width in [8, 64, 256, 1_024] {
        for query_count in [1, 8, 32, 128, 256, 512, 1_024] {
            if query_count > width {
                continue;
            }
            let available = (0..width)
                .map(|index| format!("column_{index:04}_common_prefix_abcdefgh"))
                .collect::<Vec<_>>();
            let requested = available[width - query_count..].to_vec();
            let iterations = (5_000_000 / (width * query_count)).clamp(20, 10_000);
            let mut measurements = [Vec::new(), Vec::new(), Vec::new(), Vec::new()];
            for sample in 0..7 {
                for step in 0..4 {
                    let method = (sample + step) % 4;
                    let started = Instant::now();
                    for _ in 0..iterations {
                        let found = match method {
                            0 => requested.iter().all(|column| {
                                available.iter().any(|candidate| candidate == column)
                            }),
                            1 => {
                                let names = available
                                    .iter()
                                    .map(String::as_str)
                                    .collect::<BTreeSet<_>>();
                                requested
                                    .iter()
                                    .all(|column| names.contains(column.as_str()))
                            }
                            2 => {
                                let names =
                                    available.iter().map(String::as_str).collect::<HashSet<_>>();
                                requested
                                    .iter()
                                    .all(|column| names.contains(column.as_str()))
                            }
                            _ => {
                                let mut names =
                                    available.iter().map(String::as_str).collect::<Vec<_>>();
                                names.sort_unstable();
                                requested
                                    .iter()
                                    .all(|column| names.binary_search(&column.as_str()).is_ok())
                            }
                        };
                        BlackBox(found);
                    }
                    measurements[method].push(started.elapsed().as_nanos() / iterations as u128);
                }
            }
            for values in &mut measurements {
                values.sort_unstable();
            }
            println!(
                "width={width} query_count={query_count} iterations={iterations} scan_ns={} tree_ns={} hash_ns={} sorted_vec_ns={}",
                measurements[0][3], measurements[1][3], measurements[2][3], measurements[3][3]
            );
        }
    }
}

#[tokio::test]
#[ignore = "manual PERF-10 end-to-end schema validation benchmark"]
async fn schema_validation_end_to_end_benchmark() {
    let width = 256;
    let row_count = 2_048;
    let columns = (0..width)
        .map(|index| format!("column_{index:03}"))
        .collect::<Vec<_>>();
    let header = columns.join(",");
    let row = IterRepeatN("x", width).collect::<Vec<_>>().join(",");
    let csv = IterOnce(header.as_str())
        .chain(IterRepeatN(row.as_str(), row_count))
        .collect::<Vec<_>>()
        .join("\n")
        + "\n";
    let conditions = (0..16)
        .map(|_| {
            json!({
                "type":"compare",
                "column":"column_255",
                "operator":"eq",
                "value":"x"
            })
        })
        .collect::<Vec<_>>();
    let artifacts = Arc::new(MemoryArtifacts::default());
    let payload = artifacts.seed(csv.as_bytes(), "text/csv");
    let mut input = request("", &[], "csv");
    input["source"]["type"] = json!("artifact");
    input["source"]["payload"] = serde_json::to_value(payload).expect("artifact payload");
    input["source"]["csvOptions"]["schema"] = json!(
        columns
            .iter()
            .map(|name| json!({"name":name, "dataType":"string"}))
            .collect::<Vec<_>>()
    );
    input["source"]["csvOptions"]["maxFieldBytes"] = json!(16);
    input["source"]["csvOptions"]["maxRowBytes"] = json!(width * 12 + 8);
    input["transformations"] = json!([
        {"type":"select", "columns":columns},
        {"type":"filter", "predicate":{"type":"and", "conditions":conditions}}
    ]);
    let config: DataFrameConfig = serde_json::from_value(input.clone()).expect("typed config");
    let call = invocation(input.clone(), Arc::clone(&artifacts));
    let plan = EnginePlan::parse(&config, &call).expect("wide CSV plan");
    let limits =
        FrameLimits::new(&config.limits, call.services.limits).expect("valid DataFrame limits");
    let lifecycle = InvocationLifecycle::new(&call.services.cancellation, call.services.deadline);
    let (bytes, _) = PolarsEngine::read_input(
        &plan.source.payload,
        call.services.artifacts.as_ref(),
        &limits,
        &lifecycle,
    )
    .await
    .expect("read artifact benchmark input");
    let mut preflight_samples = Vec::new();
    let mut validation_samples = Vec::new();
    for _ in 0..7 {
        let started = Instant::now();
        let preflight = PolarsEngine::preflight(&bytes, &plan, &limits)
            .expect("preflight wide benchmark input");
        preflight
            .validate(&limits)
            .expect("validate benchmark limits");
        preflight_samples.push(started.elapsed().as_secs_f64() * 1_000.0);

        let started = Instant::now();
        plan.validate_columns(&preflight.columns)
            .expect("validate benchmark schema");
        validation_samples.push(started.elapsed().as_secs_f64() * 1_000.0);
    }
    let mut end_to_end_samples = Vec::new();
    let mut output_bytes = 0;
    for _ in 0..5 {
        let started = Instant::now();
        let result =
            PolarsEngine::execute(&invocation(input.clone(), Arc::clone(&artifacts)), &config)
                .await
                .expect("execute wide benchmark plan");
        assert_eq!(result["rowCount"], row_count);
        assert_eq!(result["columnCount"], width);
        output_bytes = result["byteCount"].as_u64().expect("output byte count");
        end_to_end_samples.push(started.elapsed().as_secs_f64() * 1_000.0);
    }
    preflight_samples.sort_by(f64::total_cmp);
    validation_samples.sort_by(f64::total_cmp);
    end_to_end_samples.sort_by(f64::total_cmp);
    println!(
        "width={width} rows={row_count} input_bytes={} output_bytes={output_bytes} preflight_median_ms={:.3} schema_validation_median_ms={:.3} end_to_end_median_ms={:.3}",
        bytes.len(),
        preflight_samples[preflight_samples.len() / 2],
        validation_samples[validation_samples.len() / 2],
        end_to_end_samples[end_to_end_samples.len() / 2]
    );
}

async fn output_stream(
    bytes: &[u8],
    max_artifact_bytes: usize,
) -> (
    mpsc::Receiver<Vec<u8>>,
    TaskJoinHandle<Result<EncodedFrame, OperatorError>>,
    BoundedResult,
) {
    let (sender, receiver) = mpsc::channel(4);
    sender
        .send(bytes.to_vec())
        .await
        .expect("output receiver is ready");
    drop(sender);
    let byte_count = bytes.len();
    let execution = TaskSpawnBlocking(move || {
        Ok(EncodedFrame {
            byte_count,
            row_count: 1,
            columns: Vec::new(),
            schema_fingerprint: String::new(),
        })
    });
    let result = BoundedResult::new(DataProviderLimits {
        max_rows: usize::MAX,
        max_bytes: max_artifact_bytes,
        ..DataProviderLimits::DEFAULT
    })
    .expect("valid artifact limits");
    (receiver, execution, result)
}

fn registered_provider_handler() -> Arc<dyn OperatorHandler> {
    let package = DataFrameProvider::package();
    package.operators()[0]
        .in_process
        .as_ref()
        .expect("registered in-process DataFrame handler")
        .clone()
}

#[tokio::test]
async fn registered_provider_executes_the_polars_engine_and_returns_a_receipt() {
    // Arrange
    let artifacts = Arc::new(MemoryArtifacts::default());
    let handler = registered_provider_handler();
    let input = fixture_csv_request("csv");

    // Act
    let output = handler
        .invoke(invocation(input, Arc::clone(&artifacts)))
        .await
        .expect("registered provider executes Polars");
    let PayloadRef::Artifact { reference, .. } = output_payload(&output.output) else {
        panic!("registered provider returns an artifact")
    };

    // Assert
    assert_eq!(output.output["rowCount"], 4);
    assert_eq!(output.output["columnCount"], 4);
    assert_eq!(output.output["engineVersion"], "polars-0.55.2");
    assert!(
        output.output["digest"]
            .as_str()
            .and_then(|digest| digest.strip_prefix("sha256:"))
            .is_some_and(|digest| digest.len() == 64)
    );
    assert_eq!(
        artifacts.stored_bytes(&reference),
        b"id,category,amount,note\n1,book,12.5,first\n2,pen,3.25,\n3,book,8.0,third\n4,pen,,\n"
    );
}

#[tokio::test]
async fn registered_provider_returns_typed_redacted_errors_for_invalid_csv() {
    // Arrange
    let artifacts = Arc::new(MemoryArtifacts::default());
    let handler = registered_provider_handler();
    let sentinel = "registered-dataframe-private-value";
    let input = request(&format!("id,value\n1,{sentinel}\"x\n"), &Vec::new(), "csv");
    let probe = DataProviderHarness::new(1, 0x38_170)
        .expect("data-provider harness")
        .redaction_probe([sentinel]);

    // Act
    let error = handler
        .invoke(invocation(input, artifacts))
        .await
        .expect_err("malformed CSV is rejected");
    let redacted = probe.assert_absent(&error);

    // Assert
    assert_eq!(error.code, DataErrorClass::Unsupported.code());
    assert!(error.message.contains("record 2"));
    assert!(redacted.is_ok());
}

#[tokio::test]
async fn provider_cancellation_fault_kit_cancels_registered_provider_reads_without_leaks() {
    // Arrange
    let artifacts = Arc::new(MemoryArtifacts::default());
    artifacts.pending_reads.store(true, Ordering::Release);
    let payload = artifacts.seed(b"id,value\n1,book\n", "text/csv");
    let mut input = request("", &Vec::new(), "csv");
    input["source"]["type"] = json!("artifact");
    input["source"]["payload"] = serde_json::to_value(payload).expect("artifact payload");
    let artifact_store: Arc<dyn StreamingArtifactStore> = artifacts.clone();
    let handler = registered_provider_handler();
    let harness =
        DataProviderHarness::new(256, 0x38_170).expect("data-provider cancellation harness");

    // Act
    let report = harness
        .cancellation()
        .run(move |index, cancellation| {
            let handler = Arc::clone(&handler);
            let artifacts = Arc::clone(&artifact_store);
            let input = input.clone();
            async move {
                handler
                    .invoke(Invocation {
                        operation_kind: "FLEKTOR.DATA:FRAME".into(),
                        invocation_id: format!("dataframe-{index}"),
                        input,
                        services: ConnectorServices {
                            cancellation: Arc::new(cancellation),
                            artifacts,
                            ..Default::default()
                        },
                        ..Default::default()
                    })
                    .await
                    .map(|_| ())
            }
        })
        .await;

    // Assert
    assert_eq!(report.started, 256);
    assert_eq!(report.cancelled, 256);
    assert_eq!(report.failed, 0);
    assert!(report.is_clean());
    assert!(artifacts.uploads.lock().expect("upload map").is_empty());
}

#[tokio::test]
async fn transformations_outside_the_closed_set_are_rejected_before_execution() {
    // Arrange
    let artifacts = Arc::new(MemoryArtifacts::default());
    let input = json!({
        "source":{"type":"artifact", "format":"csv", "payload":{
            "kind":"artifact", "reference":"missing", "digest":format!("sha256:{}", "0".repeat(64)), "sizeBytes":1
        }},
        "output":{"format":"csv"},
        "transformations":[{"type":"free_expression", "expression":"id + 1"}]
    });
    let invocation = invocation(input, Arc::clone(&artifacts));
    let config: DataFrameConfig =
        serde_json::from_value(invocation.input.clone()).expect("typed config");

    // Act
    let result = PolarsEngine::execute(&invocation, &config).await;

    // Assert
    assert_eq!(
        result.expect_err("unsupported transform").code,
        DataErrorClass::Unsupported.code()
    );
    assert_eq!(artifacts.reads.load(Ordering::Acquire), 0);
}

#[tokio::test]
async fn unknown_or_inferred_formats_fail_closed_without_reading_content() {
    // Arrange
    let artifacts = Arc::new(MemoryArtifacts::default());
    let input = json!({
        "source":{"type":"artifact", "format":"xlsx", "payload":{
            "kind":"artifact", "reference":"not-opened", "digest":format!("sha256:{}", "0".repeat(64)), "sizeBytes":1
        }},
        "output":{"format":"csv"},
        "transformations":[]
    });
    let invocation = invocation(input, Arc::clone(&artifacts));
    let config: DataFrameConfig =
        serde_json::from_value(invocation.input.clone()).expect("typed config");

    // Act
    let result = PolarsEngine::execute(&invocation, &config).await;

    // Assert
    assert_eq!(
        result.expect_err("unknown format").code,
        DataErrorClass::Unsupported.code()
    );
    assert_eq!(artifacts.reads.load(Ordering::Acquire), 0);
}

#[tokio::test]
async fn limits_are_checked_from_metadata_before_materializing_the_dataset() {
    // Arrange
    let artifacts = Arc::new(MemoryArtifacts::default());
    let mut input = request("id,value\ninvalid,a\n2,b\n", &Vec::new(), "csv");
    input["limits"]["maxRows"] = json!(1);
    let invocation = invocation(input, Arc::clone(&artifacts));
    let config: DataFrameConfig =
        serde_json::from_value(invocation.input.clone()).expect("typed config");

    // Act
    let result = PolarsEngine::execute(&invocation, &config).await;

    // Assert
    assert_eq!(
        result.expect_err("row ceiling").code,
        DataErrorClass::LimitExceeded.code()
    );
    assert_eq!(artifacts.artifacts.lock().expect("artifact map").len(), 0);
}

#[tokio::test]
async fn same_input_and_engine_version_yield_the_same_digest() {
    // Arrange
    let input = request(
        "id,value\n1,book\n2,pen\n",
        &[json!({"type":"sort", "columns":[{"column":"id"}]})],
        "csv",
    );
    let first_store = Arc::new(MemoryArtifacts::default());
    let second_store = Arc::new(MemoryArtifacts::default());
    let first_invocation = invocation(input.clone(), Arc::clone(&first_store));
    let second_invocation = invocation(input.clone(), Arc::clone(&second_store));
    let first_config: DataFrameConfig =
        serde_json::from_value(input.clone()).expect("first typed config");
    let second_config: DataFrameConfig =
        serde_json::from_value(input).expect("second typed config");

    // Act
    let first = PolarsEngine::execute(&first_invocation, &first_config)
        .await
        .expect("first execution");
    let second = PolarsEngine::execute(&second_invocation, &second_config)
        .await
        .expect("second execution");
    let first_payload = output_payload(&first);
    let second_payload = output_payload(&second);

    // Assert
    assert_eq!(first["digest"], second["digest"]);
    assert_eq!(first["engineVersion"], "polars-0.55.2");
    let PayloadRef::Artifact {
        reference: first_ref,
        ..
    } = first_payload
    else {
        panic!("output is an artifact")
    };
    let PayloadRef::Artifact {
        reference: second_ref,
        ..
    } = second_payload
    else {
        panic!("output is an artifact")
    };
    assert_eq!(
        first_store.stored_bytes(&first_ref),
        second_store.stored_bytes(&second_ref)
    );
}

#[tokio::test]
async fn csv_output_streams_multiple_batches_without_losing_rows() {
    // Arrange
    let artifacts = Arc::new(MemoryArtifacts::default());
    let rows = "1,a\n".repeat(20_000);
    let csv = format!("id,value\n{rows}");
    let input = request(&csv, &Vec::new(), "csv");
    let invocation = invocation(input.clone(), Arc::clone(&artifacts));
    let config: DataFrameConfig = serde_json::from_value(input).expect("typed config");

    // Act
    let output = PolarsEngine::execute(&invocation, &config)
        .await
        .expect("multi-batch CSV executes");
    let PayloadRef::Artifact { reference, .. } = output_payload(&output) else {
        panic!("output is an artifact")
    };
    let output_csv = artifacts.stored_bytes(&reference);

    // Assert
    assert_eq!(output["rowCount"], 20_000);
    assert_eq!(
        StrFromUtf8(&output_csv)
            .expect("canonical CSV is UTF-8")
            .lines()
            .count(),
        20_001
    );
}

#[tokio::test]
async fn parquet_fixture_preserves_types_and_nulls_when_written_as_canonical_csv() {
    // Arrange
    let artifacts = Arc::new(MemoryArtifacts::default());
    let payload = artifacts.seed(
        include_bytes!("../tests/fixtures/orders.parquet"),
        "application/vnd.apache.parquet",
    );
    let input = json!({
        "source":{"type":"artifact", "format":"parquet", "payload":payload},
        "output":{"format":"csv"},
        "transformations":[],
        "limits":{"maxRows":16}
    });
    let invocation = invocation(input.clone(), Arc::clone(&artifacts));
    let config: DataFrameConfig = serde_json::from_value(input).expect("typed config");

    // Act
    let output = PolarsEngine::execute(&invocation, &config)
        .await
        .expect("Parquet fixture executes");
    let PayloadRef::Artifact { reference, .. } = output_payload(&output) else {
        panic!("output is an artifact")
    };
    let csv = artifacts.stored_bytes(&reference);

    // Assert
    assert_eq!(output["rowCount"], 4);
    assert_eq!(output["columnCount"], 4);
    assert_eq!(
        csv,
        b"id,category,amount,note\n1,book,12.5,first\n2,pen,3.25,\n3,book,8.0,third\n4,pen,,\n"
    );
}

#[tokio::test]
async fn parquet_outputs_are_byte_deterministic_for_the_same_csv_fixture() {
    // Arrange
    let input = fixture_csv_request("parquet");
    let first_store = Arc::new(MemoryArtifacts::default());
    let second_store = Arc::new(MemoryArtifacts::default());
    let first_invocation = invocation(input.clone(), Arc::clone(&first_store));
    let second_invocation = invocation(input.clone(), Arc::clone(&second_store));
    let first_config: DataFrameConfig =
        serde_json::from_value(input.clone()).expect("first typed config");
    let second_config: DataFrameConfig =
        serde_json::from_value(input).expect("second typed config");

    // Act
    let first = PolarsEngine::execute(&first_invocation, &first_config)
        .await
        .expect("first Parquet execution");
    let second = PolarsEngine::execute(&second_invocation, &second_config)
        .await
        .expect("second Parquet execution");
    let PayloadRef::Artifact {
        reference: first_ref,
        ..
    } = output_payload(&first)
    else {
        panic!("first output is an artifact")
    };
    let PayloadRef::Artifact {
        reference: second_ref,
        ..
    } = output_payload(&second)
    else {
        panic!("second output is an artifact")
    };

    // Assert
    assert_eq!(first["digest"], second["digest"]);
    assert_eq!(
        first_store.stored_bytes(&first_ref),
        second_store.stored_bytes(&second_ref)
    );
}

#[tokio::test]
async fn closed_transform_set_applies_sequentially_to_the_typed_schema() {
    // Arrange
    let artifacts = Arc::new(MemoryArtifacts::default());
    let input = request(
        "id,value\n1,book\n2,pen\n2,pen\n3,\n",
        &[
            json!({"type":"rename", "columns":{"id":"order_id"}}),
            json!({"type":"cast", "columns":{"order_id":"string"}}),
            json!({"type":"filter", "predicate":{"type":"and", "conditions":[
                {"type":"compare", "column":"order_id", "operator":"gte", "value":"2"},
                {"type":"compare", "column":"order_id", "operator":"lte", "value":"3"}
            ]}}),
            json!({"type":"distinct"}),
            json!({"type":"drop_nulls"}),
            json!({"type":"select", "columns":["order_id","value"]}),
            json!({"type":"sort", "columns":[{"column":"order_id"}]}),
            json!({"type":"limit", "rows":2}),
        ],
        "csv",
    );
    let invocation = invocation(input.clone(), Arc::clone(&artifacts));
    let config: DataFrameConfig = serde_json::from_value(input).expect("typed config");

    // Act
    let output = PolarsEngine::execute(&invocation, &config)
        .await
        .expect("closed transformations execute");
    let PayloadRef::Artifact { reference, .. } = output_payload(&output) else {
        panic!("output is an artifact")
    };
    let actual_csv = artifacts.stored_bytes(&reference);

    // Assert
    assert_eq!(actual_csv, b"order_id,value\n2,pen\n");
    assert_eq!(output["rowCount"], 1);
    assert_eq!(output["columns"], json!(["order_id", "value"]));
}

#[tokio::test]
async fn group_by_supports_each_declared_aggregation_and_sorts_keys() {
    // Arrange
    let artifacts = Arc::new(MemoryArtifacts::default());
    let input = request(
        "id,value\n3,book\n1,pen\n2,book\n",
        &[json!({
            "type":"group_by",
            "keys":["value"],
            "aggregations":[
                {"operation":"count", "column":"id", "as":"count"},
                {"operation":"sum", "column":"id", "as":"sum"},
                {"operation":"min", "column":"id", "as":"min"},
                {"operation":"max", "column":"id", "as":"max"},
                {"operation":"mean", "column":"id", "as":"mean"}
            ]
        })],
        "csv",
    );
    let invocation = invocation(input.clone(), Arc::clone(&artifacts));
    let config: DataFrameConfig = serde_json::from_value(input).expect("typed config");

    // Act
    let output = PolarsEngine::execute(&invocation, &config)
        .await
        .expect("group_by executes");
    let PayloadRef::Artifact { reference, .. } = output_payload(&output) else {
        panic!("output is an artifact")
    };

    // Assert
    assert_eq!(output["rowCount"], 2);
    assert_eq!(
        artifacts.stored_bytes(&reference),
        b"value,count,sum,min,max,mean\nbook,2,5,2,3,2.5\npen,1,1,1,1,1.0\n"
    );
}

#[tokio::test]
async fn filter_supports_every_declared_comparison_operator() {
    // Arrange
    let artifacts = Arc::new(MemoryArtifacts::default());
    let input = request(
        "id,value\n1,a\n2,b\n3,c\n",
        &[json!({
            "type":"filter",
            "predicate":{"type":"and", "conditions":[
                {"type":"compare", "column":"id", "operator":"eq", "value":2},
                {"type":"compare", "column":"id", "operator":"ne", "value":1},
                {"type":"compare", "column":"id", "operator":"lt", "value":3},
                {"type":"compare", "column":"id", "operator":"lte", "value":2},
                {"type":"compare", "column":"id", "operator":"gt", "value":1},
                {"type":"compare", "column":"id", "operator":"gte", "value":2}
            ]}
        })],
        "csv",
    );
    let invocation = invocation(input.clone(), Arc::clone(&artifacts));
    let config: DataFrameConfig = serde_json::from_value(input).expect("typed config");

    // Act
    let output = PolarsEngine::execute(&invocation, &config)
        .await
        .expect("filter executes");
    let PayloadRef::Artifact { reference, .. } = output_payload(&output) else {
        panic!("output is an artifact")
    };

    // Assert
    assert_eq!(output["rowCount"], 1);
    assert_eq!(artifacts.stored_bytes(&reference), b"id,value\n2,b\n");
}

#[tokio::test]
async fn transformation_schema_is_validated_after_each_step_before_reading() {
    // Arrange
    let artifacts = Arc::new(MemoryArtifacts::default());
    let mut input = request(
        "id,value\n1,first\n",
        &[
            json!({"type":"rename", "columns":{"id":"order_id"}}),
            json!({"type":"select", "columns":["missing"]}),
        ],
        "csv",
    );
    input["source"]["type"] = json!("artifact");
    input["source"]["payload"] = json!({
        "kind":"artifact",
        "reference":"not-opened",
        "digest":format!("sha256:{}", "0".repeat(64)),
        "sizeBytes":1
    });
    let invocation = invocation(input.clone(), Arc::clone(&artifacts));
    let config: DataFrameConfig = serde_json::from_value(input).expect("typed config");

    // Act
    let result = PolarsEngine::execute(&invocation, &config).await;

    // Assert
    assert_eq!(
        result.expect_err("unknown post-rename column").code,
        DataErrorClass::Unsupported.code()
    );
    assert_eq!(artifacts.reads.load(Ordering::Acquire), 0);
}

#[tokio::test]
async fn unsupported_cast_types_fail_before_opening_an_artifact() {
    // Arrange
    let artifacts = Arc::new(MemoryArtifacts::default());
    let input = json!({
        "source":{"type":"artifact", "format":"parquet", "payload":{
            "kind":"artifact",
            "reference":"not-opened",
            "digest":format!("sha256:{}", "0".repeat(64)),
            "sizeBytes":1
        }},
        "output":{"format":"csv"},
        "transformations":[{"type":"cast", "columns":{"id":"decimal128"}}]
    });
    let invocation = invocation(input.clone(), Arc::clone(&artifacts));
    let config: DataFrameConfig = serde_json::from_value(input).expect("typed config");

    // Act
    let result = PolarsEngine::execute(&invocation, &config).await;

    // Assert
    assert_eq!(
        result.expect_err("unsupported cast type").code,
        DataErrorClass::Unsupported.code()
    );
    assert_eq!(artifacts.reads.load(Ordering::Acquire), 0);
}

#[tokio::test]
async fn malformed_csv_reports_the_position_without_the_content() {
    // Arrange
    let artifacts = Arc::new(MemoryArtifacts::default());
    let input = request("id,value\n1,secret-sentinel\"x\n", &Vec::new(), "csv");
    let invocation = invocation(input.clone(), artifacts);
    let config: DataFrameConfig = serde_json::from_value(input).expect("typed config");

    // Act
    let error = PolarsEngine::execute(&invocation, &config)
        .await
        .expect_err("malformed CSV");
    let probe = DataProviderHarness::new(1, 42)
        .expect("data provider fault kit")
        .redaction_probe(["secret-sentinel"]);

    // Assert
    assert!(error.message.contains("record 2"));
    assert!(error.message.contains("byte offset"));
    assert!(!error.message.contains("secret-sentinel"));
    probe
        .assert_absent(&error)
        .expect("fault kit found no payload in the diagnostic");
}

#[tokio::test]
async fn artifact_store_write_failure_aborts_partial_artifacts() {
    // Arrange
    let artifacts = Arc::new(MemoryArtifacts::default());
    artifacts.fail_after_writes.store(1, Ordering::Release);
    let csv = (0..8_000)
        .map(|id| format!("{id},abcdefghijklmnop\n"))
        .collect::<String>();
    let input = request(&format!("id,value\n{csv}"), &Vec::new(), "csv");
    let invocation = invocation(input.clone(), Arc::clone(&artifacts));
    let config: DataFrameConfig = serde_json::from_value(input).expect("typed config");

    // Act
    let result = PolarsEngine::execute(&invocation, &config).await;

    // Assert
    assert!(result.is_err());
    assert_eq!(artifacts.aborts.load(Ordering::Acquire), 1);
    assert!(artifacts.uploads.lock().expect("upload map").is_empty());
}

#[tokio::test]
async fn output_stream_aborts_before_exceeding_the_bounded_result_limit() {
    // Arrange
    let artifacts = Arc::new(MemoryArtifacts::default());
    let cancellation = Arc::new(CancellationContext::default());
    let lifecycle = InvocationLifecycle::new(&cancellation, None);
    let (receiver, execution, mut result) = output_stream(b"123456", 5).await;

    // Act
    let error = PolarsEngine::write_output(
        artifacts.as_ref(),
        receiver,
        execution,
        &mut result,
        "application/octet-stream",
        5,
        &lifecycle,
    )
    .await
    .expect_err("output exceeds its byte bound");

    // Assert
    assert_eq!(error.code, DataErrorClass::LimitExceeded.code());
    assert_eq!(artifacts.writes.load(Ordering::Acquire), 0);
    assert_eq!(artifacts.aborts.load(Ordering::Acquire), 1);
    assert!(artifacts.uploads.lock().expect("upload map").is_empty());
}

#[tokio::test]
async fn cancellation_during_output_write_aborts_the_upload() {
    // Arrange
    let artifacts = Arc::new(MemoryArtifacts::default());
    artifacts.pending_writes.store(true, Ordering::Release);
    let cancellation = Arc::new(CancellationContext::default());
    let started = artifacts.write_started.notified();
    let task = {
        let artifacts = Arc::clone(&artifacts);
        let cancellation = Arc::clone(&cancellation);
        tokio::spawn(async move {
            let lifecycle = InvocationLifecycle::new(&cancellation, None);
            let (receiver, execution, mut result) = output_stream(b"id,value\n1,a\n", 128).await;
            PolarsEngine::write_output(
                artifacts.as_ref(),
                receiver,
                execution,
                &mut result,
                "text/csv",
                128,
                &lifecycle,
            )
            .await
        })
    };
    started.await;

    // Act
    cancellation.cancel();
    let result = task.await.expect("output task joins");

    // Assert
    assert_eq!(
        result.expect_err("cancelled upload").code,
        DataErrorClass::Cancelled.code()
    );
    assert_eq!(artifacts.aborts.load(Ordering::Acquire), 1);
    assert!(artifacts.uploads.lock().expect("upload map").is_empty());
    assert!(artifacts.artifacts.lock().expect("artifact map").is_empty());
}

#[tokio::test]
async fn host_deadline_during_output_finish_aborts_the_upload() {
    // Arrange
    let artifacts = Arc::new(MemoryArtifacts::default());
    artifacts.pending_finishes.store(true, Ordering::Release);
    let cancellation = Arc::new(CancellationContext::default());
    let started = artifacts.finish_started.notified();
    let deadline = Instant::now() + Duration::from_millis(100);
    let task = {
        let artifacts = Arc::clone(&artifacts);
        let cancellation = Arc::clone(&cancellation);
        tokio::spawn(async move {
            let lifecycle = InvocationLifecycle::new(&cancellation, Some(deadline));
            let (receiver, execution, mut result) = output_stream(b"id,value\n1,a\n", 128).await;
            PolarsEngine::write_output(
                artifacts.as_ref(),
                receiver,
                execution,
                &mut result,
                "text/csv",
                128,
                &lifecycle,
            )
            .await
        })
    };
    started.await;

    // Act
    let result = task.await.expect("output task joins");

    // Assert
    assert_eq!(
        result.expect_err("expired output deadline").code,
        DataErrorClass::Timeout.code()
    );
    assert_eq!(artifacts.aborts.load(Ordering::Acquire), 1);
    assert!(artifacts.uploads.lock().expect("upload map").is_empty());
    assert!(artifacts.artifacts.lock().expect("artifact map").is_empty());
}

#[tokio::test]
async fn cancellation_during_artifact_read_stops_the_invocation() {
    // Arrange
    let artifacts = Arc::new(MemoryArtifacts::default());
    artifacts.pending_reads.store(true, Ordering::Release);
    let payload = artifacts.seed(b"id,value\n1,a\n", "text/csv");
    let mut input = request("", &Vec::new(), "csv");
    input["source"]["type"] = json!("artifact");
    input["source"]["payload"] = serde_json::to_value(payload).expect("artifact payload");
    let cancellation = Arc::new(CancellationContext::default());
    let deadline = Instant::now() + Duration::from_millis(100);
    let invocation = Invocation {
        input: input.clone(),
        services: ConnectorServices {
            artifacts: Arc::clone(&artifacts) as Arc<dyn StreamingArtifactStore>,
            cancellation: Arc::clone(&cancellation),
            deadline: Some(deadline),
            ..Default::default()
        },
        ..Default::default()
    };
    let config: DataFrameConfig = serde_json::from_value(input).expect("typed config");
    let started = artifacts.read_started.notified();
    let task = tokio::spawn(async move { PolarsEngine::execute(&invocation, &config).await });
    started.await;

    // Act
    cancellation.cancel();
    let result = task.await.expect("engine task joins");

    // Assert
    assert_eq!(
        result.expect_err("cancelled read").code,
        DataErrorClass::Cancelled.code()
    );
    assert!(artifacts.uploads.lock().expect("upload map").is_empty());
}

#[tokio::test]
async fn host_deadline_stops_a_blocked_artifact_read() {
    // Arrange
    let artifacts = Arc::new(MemoryArtifacts::default());
    artifacts.pending_reads.store(true, Ordering::Release);
    let payload = artifacts.seed(b"id,value\n1,a\n", "text/csv");
    let mut input = request("", &Vec::new(), "csv");
    input["source"]["type"] = json!("artifact");
    input["source"]["payload"] = serde_json::to_value(payload).expect("artifact payload");
    let cancellation = Arc::new(CancellationContext::default());
    let deadline = Instant::now() + Duration::from_millis(100);
    let invocation = Invocation {
        input: input.clone(),
        services: ConnectorServices {
            artifacts: Arc::clone(&artifacts) as Arc<dyn StreamingArtifactStore>,
            cancellation: Arc::clone(&cancellation),
            deadline: Some(deadline),
            ..Default::default()
        },
        ..Default::default()
    };
    let config: DataFrameConfig = serde_json::from_value(input).expect("typed config");

    let started = artifacts.read_started.notified();
    let task = tokio::spawn(async move { PolarsEngine::execute(&invocation, &config).await });
    started.await;

    // Act
    let result = task.await.expect("engine task joins");

    // Assert
    assert_eq!(
        result.expect_err("expired deadline").code,
        DataErrorClass::Timeout.code()
    );
    assert_eq!(artifacts.reads.load(Ordering::Acquire), 1);
    assert!(artifacts.uploads.lock().expect("upload map").is_empty());
}

#[test]
fn configured_thread_limit_cannot_exceed_the_process_pool() {
    // Arrange
    let process_limits = FrameLimits::new(&serde_json::Map::new(), Default::default())
        .expect("process thread count is valid");
    let requested = json!({"maxThreads":process_limits.process_threads});
    let limits = requested.as_object().expect("limits object").clone();

    // Act
    let configured = FrameLimits::new(&limits, Default::default()).expect("matching thread cap");

    // Assert
    assert_eq!(configured.max_threads, process_limits.process_threads);

    let above_process_pool = json!({
        "maxThreads":process_limits.process_threads.saturating_add(1)
    });
    let above_limits = above_process_pool
        .as_object()
        .expect("limits object")
        .clone();
    assert!(FrameLimits::new(&above_limits, Default::default()).is_err());
}

#[test]
fn streaming_execution_stops_between_batches_after_cancellation() {
    // Arrange
    let input = request("id,value\n1,a\n2,b\n", &Vec::new(), "csv");
    let config: DataFrameConfig = serde_json::from_value(input.clone()).expect("typed config");
    let invocation = invocation(input, Arc::new(MemoryArtifacts::default()));
    let plan = EnginePlan::parse(&config, &invocation).expect("valid plan");
    let bytes = b"id,value\n1,a\n2,b\n";
    let frame = PolarsEngine::read_csv(bytes, plan.source.csv_options.as_ref(), 1)
        .expect("valid CSV fixture");
    let cancellation = Arc::new(CancellationContext::default());
    let (sender, _receiver) = mpsc::channel(16);
    let buffer = ArtifactChunkWriter::new(sender, 64 * 1024);
    let mut output = StreamingOutput::new(
        FrameFormat::Csv,
        frame.schema(),
        buffer.clone(),
        Arc::clone(&cancellation),
        None,
        10,
        1024 * 1024,
        bytes.len() + frame.estimated_size(),
        bytes.len(),
        1,
    )
    .expect("bounded writer");
    let first = frame.slice(0, 1);
    let second = frame.slice(1, 1);
    assert!(!output.write_batch(&first));
    let output_bytes_after_first_batch = buffer.len().expect("buffer length");

    // Act
    cancellation.cancel();
    let stopped = output.write_batch(&second);

    // Assert
    assert!(stopped);
    assert_eq!(output.failure, Some(DataErrorClass::Cancelled));
    assert_eq!(output.row_count, 1);
    assert_eq!(
        buffer.len().expect("buffer length"),
        output_bytes_after_first_batch
    );
}

#[test]
fn streaming_execution_stops_when_a_batch_exceeds_the_row_limit() {
    // Arrange
    let input = request("id,value\n1,a\n2,b\n", &Vec::new(), "csv");
    let config: DataFrameConfig = serde_json::from_value(input.clone()).expect("typed config");
    let invocation = invocation(input, Arc::new(MemoryArtifacts::default()));
    let plan = EnginePlan::parse(&config, &invocation).expect("valid plan");
    let bytes = b"id,value\n1,a\n2,b\n";
    let frame = PolarsEngine::read_csv(bytes, plan.source.csv_options.as_ref(), 1)
        .expect("valid CSV fixture");
    let (sender, _receiver) = mpsc::channel(16);
    let buffer = ArtifactChunkWriter::new(sender, 64 * 1024);
    let mut output = StreamingOutput::new(
        FrameFormat::Csv,
        frame.schema(),
        buffer.clone(),
        Arc::new(CancellationContext::default()),
        None,
        1,
        1024 * 1024,
        bytes.len() + frame.estimated_size(),
        bytes.len(),
        1,
    )
    .expect("bounded writer");

    // Act
    let stopped = output.write_batch(&frame);

    // Assert
    assert!(stopped);
    assert_eq!(output.failure, Some(DataErrorClass::LimitExceeded));
    assert_eq!(output.row_count, 0);
    assert_eq!(buffer.len().expect("buffer length"), 0);
}

#[test]
fn streaming_execution_stops_after_the_host_deadline() {
    // Arrange
    let input = request("id,value\n1,a\n", &Vec::new(), "csv");
    let config: DataFrameConfig = serde_json::from_value(input.clone()).expect("typed config");
    let invocation = invocation(input, Arc::new(MemoryArtifacts::default()));
    let plan = EnginePlan::parse(&config, &invocation).expect("valid plan");
    let bytes = b"id,value\n1,a\n";
    let frame = PolarsEngine::read_csv(bytes, plan.source.csv_options.as_ref(), 1)
        .expect("valid CSV fixture");
    let (sender, _receiver) = mpsc::channel(16);
    let buffer = ArtifactChunkWriter::new(sender, 64 * 1024);
    let mut output = StreamingOutput::new(
        FrameFormat::Csv,
        frame.schema(),
        buffer.clone(),
        Arc::new(CancellationContext::default()),
        Some(Instant::now() - Duration::from_secs(1)),
        10,
        1024 * 1024,
        bytes.len() + frame.estimated_size(),
        bytes.len(),
        1,
    )
    .expect("bounded writer");

    // Act
    let stopped = output.write_batch(&frame);

    // Assert
    assert!(stopped);
    assert_eq!(output.failure, Some(DataErrorClass::Timeout));
    assert_eq!(output.row_count, 0);
    assert_eq!(buffer.len().expect("buffer length"), 0);
}
