//! First-party capabilities for the explicit `conformance` Host profile.
//!
//! The loopback host owns this composition. Remote SDKs do not reimplement these operations;
//! they select the profile and call the public workflow and worker APIs.

use futures::stream::once as StreamOnce;
use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::mem;
use std::sync::atomic::{AtomicI64, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use flektor_connector_sql_provider::SqlProvider;
use flektor_contracts::domain::context::{ExecutionRef, NodeContext};
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::state::{
    AssetRef, FencingToken, HumanTaskCompletion, HumanTaskReceipt, HumanTaskRef, HumanTaskSpec,
    HumanTaskView, HydratedState, NamespaceStateScope, StateCommit, StateEntry, StateHydration,
    StateKey, StateKeyPage, StateLookup, StateMutation, StateOperation, StateScope,
};
use flektor_contracts::ports::{
    ArtifactManifest, ArtifactOwner, ArtifactPart, ArtifactPartition, ArtifactPartitions,
    ArtifactProducer, ArtifactRef, ArtifactRetention, ArtifactScope, ArtifactStorePort,
    ArtifactStream, ArtifactWriteHandle, ArtifactWriteMetadata, AssetResolverPort,
    CacheControlPort, CacheProvider, HumanTaskPort, LockAcquireRequest, LockAcquireResult,
    LockPort, SchemaResolverPort, StateStorePort,
};
use flektor_contracts::ports::{ResolvedAsset, ResolvedSchema, SchemaRef};
use flektor_core::expressions::{Environment, OperatorEvaluator};
use flektor_data_validation::DataValidationConnector;
use flektor_decision_table::DecisionTableConnector;
use flektor_host::CapabilityBinding;
use flektor_host::host_support::data_plane::{
    BatchIdentity, CdcLoadMetadata, CdcWindowCapabilityRequest, CdcWindowResult,
    DataPlaneCapabilityBackend, DataPlaneCapabilityInvoker, DataPlaneCdcPort, DataPlaneFencingPort,
    DataPlaneHostBackend, DataPlaneInvocationContext, DataPlaneQualityPort,
    QualityCapabilityRequest, QualityResult, SourcePosition, SourceSnapshot,
};
use flektor_host::host_support::ports::{
    LoadReceipt, LoadStatus, SqlDataPlanePort, SqlLoadRequest, SqlQueryRequest,
};
use flektor_host::plugin_manager::{
    PluginArtifact, PluginArtifactLane, PluginArtifactMode, PluginIndex, PluginIndexEntry,
    PluginPackageMetadata, PluginPackageType, PluginPermissions, PluginProvenance,
};
use flektor_host::secrets::env::EnvSecretHandles;
use flektor_plugin_sdk::{
    CapabilityInvocationRequest, CapabilityInvoker, ComponentExecutionPolicy, EffectClass,
    EffectDeclaration, HTTP_GRAPHQL_CAPABILITY, HTTP_REQUEST_CAPABILITY, Invocation,
    OperatorDescriptor, OperatorError, OperatorHandler, OperatorOutput, OperatorRegistration,
    StaticConnectorPackage,
};
use flektor_provider_cache as cache_provider;
use flektor_provider_data_plane::DataPlaneProvider;
use flektor_provider_dataframe::DataFrameProvider;
use flektor_provider_http as http_provider;
use flektor_provider_http::HttpProvider;
use flektor_provider_python::PythonProvider;
use flektor_provider_python::wasm::{ModuleCache, WasmInstancePool, WasmLimits};
use flektor_runtime::internal::InMemoryCircuitBreakerStore;
use flektor_sdk::plugins::operators::OperatorManifest;
use flektor_sdk::runtime::RuntimeBuilder;
use serde_json::{Value, json};
use sqlx::postgres::{PgPool, PgPoolOptions, PgRow};
use sqlx::{AssertSqlSafe, Column, Error as SqlxError, Row, TypeInfo, query};
use tokio::sync::{Mutex, OnceCell};

const CACHE_CAPABILITY: &str = "flektor.cache.operation.v1";
const PYTHON_CAPABILITY: &str = "flektor.python.run.v1";
const SQL_QUERY_CAPABILITY: &str = "flektor.sql.query.v1";
const SQL_EXECUTE_CAPABILITY: &str = "flektor.sql.execute.v1";
const SQL_BATCH_CAPABILITY: &str = "flektor.sql.batch.v1";
const DATA_PLANE_QUALITY_CAPABILITY: &str = "flektor.data_plane.quality.v1";
const DATA_PLANE_LOAD_CAPABILITY: &str = "flektor.data_plane.load.v1";
const DATA_PLANE_CDC_CAPABILITY: &str = "flektor.data_plane.cdc_window.v1";
const PLUGIN_EXECUTE_OPERATION: &str = "FLEKTOR.PLUGIN:EXECUTE";
const PLUGIN_VALIDATE_OPERATION: &str = "FLEKTOR.PLUGIN:VALIDATE";
const PLUGIN_LIFECYCLE_OPERATION: &str = "FLEKTOR.PLUGIN:LIFECYCLE";
const EXPRESSION_EVALUATE_OPERATION: &str = "FLEKTOR.EXPRESSION:EVALUATE";

/// Installs the complete first-party composition used by the Rust and SDK conformance matrix.
///
/// The profile is opt-in so normal embedded hosts keep the smaller default composition.
pub fn install(builder: RuntimeBuilder) -> Result<RuntimeBuilder, CoreError> {
    Ok(configure(builder)?
        .with_circuit_breaker(InMemoryCircuitBreakerStore::new())
        .with_human_tasks(human_task_port()))
}

/// Install every first-party package and capability needed by the normative matrix.
fn configure(builder: RuntimeBuilder) -> Result<RuntimeBuilder, CoreError> {
    let artifacts = Arc::new(ConformanceArtifactStore::default());
    let http: Arc<dyn CapabilityInvoker> = Arc::new(
        HttpProvider::new([HTTP_REQUEST_CAPABILITY, HTTP_GRAPHQL_CAPABILITY])
            .map(|provider| provider.with_secrets(Arc::new(EnvSecretHandles::default())))
            .map_err(|error| CoreError::AdapterNotConfigured {
                adapter: error.to_string(),
            })?,
    );

    let mut builder = builder
        .install_connector(http_provider::package())
        .install_connector(SqlProvider::package())
        .install_connector(cache_provider::package())
        .install_connector(DataValidationConnector::package())
        .install_connector(DecisionTableConnector::package())
        .install_connector(DataFrameProvider::package())
        .install_connector(PythonProvider::package())
        .install_connector(DataPlaneProvider::package())
        .install_connector(expression_package())
        .install_connector(plugin_package())
        .extension("conformance")
        .extension("http")
        .extension("sql")
        .extension("database")
        .extension("data")
        .extension("data-validation")
        .extension("decision-table")
        .extension("dataframe")
        .extension("python")
        .extension("data_plane");

    builder = builder.with_lock_port(Arc::new(ConformanceLockPort::default()));

    let cache_port: Arc<dyn CacheProvider> = Arc::new(ConformanceCachePort::default());
    builder = builder.with_cache_provider(cache_port);
    builder = builder.with_cache_control(Arc::new(ConformanceCacheControl));
    builder = builder.with_artifact_store(Arc::clone(&artifacts) as Arc<dyn ArtifactStorePort>);
    let schema_registry: Arc<dyn SchemaResolverPort> = Arc::new(ConformanceSchemaRegistry);
    builder = builder.with_schema_registry(schema_registry);
    let asset_registry: Arc<dyn AssetResolverPort> = Arc::new(ConformanceAssetRegistry);
    builder = builder.with_asset_registry(asset_registry);

    bind(&mut builder, HTTP_REQUEST_CAPABILITY, Arc::clone(&http))?;
    bind(&mut builder, HTTP_GRAPHQL_CAPABILITY, http)?;
    bind(
        &mut builder,
        CACHE_CAPABILITY,
        Arc::new(CacheCapability::default()),
    )?;
    bind(
        &mut builder,
        PYTHON_CAPABILITY,
        Arc::new(PythonCapability::default()),
    )?;

    let sql: Arc<dyn CapabilityInvoker> = Arc::new(SqlCapability::from_environment());
    bind(&mut builder, SQL_QUERY_CAPABILITY, Arc::clone(&sql))?;
    bind(&mut builder, SQL_EXECUTE_CAPABILITY, Arc::clone(&sql))?;
    bind(&mut builder, SQL_BATCH_CAPABILITY, sql)?;

    let data_plane: Arc<dyn CapabilityInvoker> = Arc::new(DataPlaneCapabilityRouter::new(
        conformance_data_plane_backend(artifacts)?,
    ));
    bind(
        &mut builder,
        DATA_PLANE_QUALITY_CAPABILITY,
        Arc::clone(&data_plane),
    )?;
    bind(
        &mut builder,
        DATA_PLANE_LOAD_CAPABILITY,
        Arc::clone(&data_plane),
    )?;
    bind(&mut builder, DATA_PLANE_CDC_CAPABILITY, data_plane)?;
    Ok(builder)
}

fn human_task_port() -> Arc<dyn HumanTaskPort> {
    Arc::new(ConformanceHumanTaskPort::default())
}

#[derive(Default)]
struct ConformanceLockPort {
    locks: StdMutex<BTreeMap<String, ConformanceLock>>,
    next_wait_id: AtomicU64,
}

struct ConformanceLock {
    execution: ExecutionRef,
    owner_token: String,
    fencing_token: FencingToken,
    expires_at: Option<DateTime<Utc>>,
}

#[derive(Default)]
struct ConformanceHumanTaskPort {
    tasks: Mutex<BTreeMap<(ExecutionRef, String), HumanTaskRef>>,
}

#[async_trait]
impl HumanTaskPort for ConformanceHumanTaskPort {
    async fn create_task(
        &self,
        context: &NodeContext,
        execution: ExecutionRef,
        node_id: &str,
        spec: &HumanTaskSpec,
    ) -> Result<HumanTaskRef, CoreError> {
        let task = HumanTaskRef::new(execution.clone(), node_id, spec, context.now())?;
        let mut tasks = self.tasks.lock().await;
        Ok(tasks
            .entry((execution, spec.task_id.clone()))
            .or_insert(task)
            .clone())
    }

    async fn await_task(
        &self,
        _context: &NodeContext,
        _execution: &ExecutionRef,
        _task_id: &str,
    ) -> Result<(), CoreError> {
        Ok(())
    }

    async fn complete_task(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
        completion: HumanTaskCompletion,
    ) -> Result<HumanTaskReceipt, CoreError> {
        let mut tasks = self.tasks.lock().await;
        let task = tasks
            .get_mut(&(execution.clone(), task_id.to_owned()))
            .ok_or(CoreError::HumanTaskNotFound)?;
        let input = task.spec.canonicalize_input(&completion.input)?;
        task.complete(input, completion.principal, context.now())
    }

    async fn reject_task(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
        completion: HumanTaskCompletion,
    ) -> Result<HumanTaskReceipt, CoreError> {
        let mut tasks = self.tasks.lock().await;
        let task = tasks
            .get_mut(&(execution.clone(), task_id.to_owned()))
            .ok_or(CoreError::HumanTaskNotFound)?;
        let input = task.spec.canonicalize_input(&completion.input)?;
        task.reject(
            input,
            completion.reason,
            completion.principal,
            context.now(),
        )
    }

    async fn expire_task(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
    ) -> Result<HumanTaskReceipt, CoreError> {
        self.tasks
            .lock()
            .await
            .get_mut(&(execution.clone(), task_id.to_owned()))
            .ok_or(CoreError::HumanTaskNotFound)?
            .expire(context.now())
    }

    async fn cancel_task(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
        reason: &str,
    ) -> Result<HumanTaskReceipt, CoreError> {
        self.tasks
            .lock()
            .await
            .get_mut(&(execution.clone(), task_id.to_owned()))
            .ok_or(CoreError::HumanTaskNotFound)?
            .cancel(reason, context.now())
    }

    async fn peek_task(
        &self,
        _context: &NodeContext,
        execution: &ExecutionRef,
        task_id: &str,
    ) -> Result<Option<HumanTaskView>, CoreError> {
        Ok(self
            .tasks
            .lock()
            .await
            .get(&(execution.clone(), task_id.to_owned()))
            .map(HumanTaskRef::view))
    }

    async fn list_tasks(
        &self,
        _context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<Vec<HumanTaskView>, CoreError> {
        Ok(self
            .tasks
            .lock()
            .await
            .iter()
            .filter(|((owner, _), _)| owner == execution)
            .map(|(_, task)| task.view())
            .collect())
    }
}

#[async_trait]
impl LockPort for ConformanceLockPort {
    async fn acquire_or_wait(
        &self,
        context: &NodeContext,
        request: LockAcquireRequest,
    ) -> Result<LockAcquireResult, CoreError> {
        let mut locks = self.locks.lock().map_err(|_| CoreError::Message {
            message: "conformance lock state was poisoned".into(),
        })?;
        let now = context.now();
        if locks
            .get(&request.lock_key)
            .and_then(|lock| lock.expires_at)
            .is_some_and(|expires_at| expires_at <= now)
        {
            locks.remove(&request.lock_key);
        }
        if locks.contains_key(&request.lock_key) {
            return Ok(LockAcquireResult::Waiting {
                wait_id: format!(
                    "conformance-lock-wait-{}",
                    self.next_wait_id.fetch_add(1, Ordering::Relaxed)
                ),
                expires_at: None,
            });
        }
        let fencing_token = FencingToken::INITIAL.next();
        let expires_at = request.ttl.and_then(|ttl| {
            ChronoDuration::from_std(ttl)
                .ok()
                .and_then(|ttl| now.checked_add_signed(ttl))
        });
        locks.insert(
            request.lock_key,
            ConformanceLock {
                execution: request.execution,
                owner_token: request.owner_token,
                fencing_token: fencing_token.clone(),
                expires_at,
            },
        );
        Ok(LockAcquireResult::Acquired {
            fencing_token,
            revision: 1,
            expires_at,
        })
    }

    async fn release(
        &self,
        _context: &NodeContext,
        lock_key: &str,
        owner_token: &str,
        fencing_token: &FencingToken,
    ) -> Result<(), CoreError> {
        let mut locks = self.locks.lock().map_err(|_| CoreError::Message {
            message: "conformance lock state was poisoned".into(),
        })?;
        if let Some(lock) = locks.get(lock_key)
            && (lock.owner_token != owner_token || &lock.fencing_token != fencing_token)
        {
            return Err(CoreError::InvalidCommand {
                reason: "conformance lock release fencing token does not match the owner".into(),
            });
        }
        locks.remove(lock_key);
        Ok(())
    }

    async fn release_owner(
        &self,
        _context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<usize, CoreError> {
        let mut locks = self.locks.lock().map_err(|_| CoreError::Message {
            message: "conformance lock state was poisoned".into(),
        })?;
        let before = locks.len();
        locks.retain(|_, lock| &lock.execution != execution);
        Ok(before - locks.len())
    }

    async fn cancel_wait(&self, _context: &NodeContext, _wait_id: &str) -> Result<(), CoreError> {
        Ok(())
    }
}

fn expression_package() -> StaticConnectorPackage {
    let descriptor = OperatorDescriptor {
        kind: EXPRESSION_EVALUATE_OPERATION.into(),
        schema_version: 1,
        label: "Evaluate expression".into(),
        description:
            "Evaluates a versioned Flektor expression through the Rust Host domain evaluator".into(),
        category: "expression".into(),
        config_schema: json!({
            "type": "object",
            "required": ["operator", "expressionJson"],
            "properties": {
                "operator": {"type": "string"},
                "expressionJson": {"type": "string"}
            }
        })
        .as_object()
        .cloned()
        .unwrap_or_default(),
        output_schema: json!({
            "type": "object",
            "required": ["value", "operator", "backend"]
        })
        .as_object()
        .cloned()
        .unwrap_or_default(),
        error_codes: vec!["FLEKTOR.EXPRESSION.ERROR".into()],
        effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
        ..Default::default()
    };
    let handler: Arc<dyn OperatorHandler> = Arc::new(ExpressionHandler);
    StaticConnectorPackage::from_registrations(
        "flektor-expression-conformance",
        "flektor.expression",
        "1.0.0",
        vec![OperatorRegistration::new(descriptor, handler)],
    )
}

struct ExpressionHandler;

#[async_trait]
impl OperatorHandler for ExpressionHandler {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        let input = invocation
            .input
            .as_object()
            .ok_or_else(|| OperatorError::invalid("expression input must be an object"))?;
        let operator = input
            .get("operator")
            .and_then(Value::as_str)
            .ok_or_else(|| OperatorError::invalid("expression operator is required"))?;
        let value = input
            .get("expressionJson")
            .and_then(Value::as_str)
            .ok_or_else(|| OperatorError::invalid("expressionJson is required"))
            .and_then(|encoded| {
                serde_json::from_str::<Value>(encoded).map_err(|_error| {
                    OperatorError::invalid(format!(
                        "invalid expression JSON: {error}",
                        error = "<redacted>"
                    ))
                })
            })?;
        let result = OperatorEvaluator::evaluate_operator(
            operator,
            &value,
            &Environment::default().as_env(),
        )
        .map_err(|error| OperatorError::new("FLEKTOR.EXPRESSION.ERROR", error.to_string()))?;
        Ok(OperatorOutput {
            output: json!({
                "value": result,
                "operator": operator,
                "backend": "rust-host-expression-evaluator",
            }),
            ..Default::default()
        })
    }
}

fn plugin_package() -> StaticConnectorPackage {
    let handler: Arc<dyn OperatorHandler> = Arc::new(ConformancePluginHandler);
    let descriptor = |kind: &str| OperatorDescriptor {
        kind: kind.into(),
        schema_version: 1,
        label: kind.into(),
        description: "Rust-host conformance plugin operator".into(),
        category: "plugin".into(),
        config_schema: json!({"type": "object"})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        output_schema: json!({"type": "object"})
            .as_object()
            .cloned()
            .unwrap_or_default(),
        error_codes: vec![
            "FLEKTOR.PLUGIN.INVALID_MANIFEST".into(),
            "FLEKTOR.PLUGIN.CANCELLED".into(),
        ],
        effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
        ..Default::default()
    };
    let registrations = [
        PLUGIN_EXECUTE_OPERATION,
        PLUGIN_VALIDATE_OPERATION,
        PLUGIN_LIFECYCLE_OPERATION,
    ]
    .into_iter()
    .map(|kind| OperatorRegistration::new(descriptor(kind), Arc::clone(&handler)))
    .collect();
    StaticConnectorPackage::from_registrations(
        "flektor-plugin-conformance",
        "flektor.plugin",
        "1.0.0",
        registrations,
    )
}

struct ConformancePluginHandler;

#[async_trait]
impl OperatorHandler for ConformancePluginHandler {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        let input = invocation
            .input
            .as_object()
            .ok_or_else(|| OperatorError::invalid("plugin operation input must be an object"))?;
        match invocation.operation_kind.as_str() {
            PLUGIN_EXECUTE_OPERATION => {
                if input.get("cancelled").and_then(Value::as_bool) == Some(true) {
                    return Err(OperatorError::cancelled());
                }
                let value = input
                    .get("value")
                    .and_then(Value::as_str)
                    .ok_or_else(|| OperatorError::invalid("plugin value is required"))?;
                Ok(OperatorOutput {
                    output: json!({
                        "output": value.to_ascii_uppercase(),
                        "operator": "ACME.TEXT:UPPERCASE",
                        "backend": "rust-host-plugin-runtime",
                    }),
                    ..Default::default()
                })
            }
            PLUGIN_VALIDATE_OPERATION => {
                let manifest = input
                    .get("manifest")
                    .cloned()
                    .ok_or_else(|| OperatorError::invalid("plugin manifest is required"))?;
                let manifest: OperatorManifest =
                    serde_json::from_value(manifest).map_err(|error| {
                        OperatorError::new(
                            "FLEKTOR.PLUGIN.INVALID_MANIFEST",
                            format!("plugin manifest cannot be decoded: {error}"),
                        )
                    })?;
                manifest.validate().map_err(|error| {
                    OperatorError::new("FLEKTOR.PLUGIN.INVALID_MANIFEST", format!("{error:?}"))
                })?;
                Ok(OperatorOutput {
                    output: json!({
                        "valid": true,
                        "kind": manifest.kind,
                        "version": manifest.version,
                        "backend": "rust-host-plugin-contract",
                    }),
                    ..Default::default()
                })
            }
            PLUGIN_LIFECYCLE_OPERATION => {
                let package_id = input
                    .get("packageId")
                    .and_then(Value::as_str)
                    .filter(|value| !value.trim().is_empty())
                    .ok_or_else(|| OperatorError::invalid("plugin packageId is required"))?;
                let version = input
                    .get("version")
                    .and_then(Value::as_str)
                    .filter(|value| !value.trim().is_empty())
                    .ok_or_else(|| OperatorError::invalid("plugin version is required"))?;
                let digest = format!("sha256:{}", "a".repeat(64));
                let permissions_hash =
                    "sha256:e159a4582f7752265c79fd6ec0ff4c9441ade0ca863a490b6171f7f4715e192a";
                let now = chrono::Utc::now();
                let index = PluginIndex::first_party(
                    "1.0.0",
                    "conformance",
                    now,
                    now + ChronoDuration::hours(1),
                    vec![PluginIndexEntry {
                        package_id: package_id.to_owned(),
                        namespace: "conformance.plugin".into(),
                        version: version.to_owned(),
                        engine_compatibility: ">=1.0.0".into(),
                        protocol_compatibility: ">=1.0.0".into(),
                        metadata: PluginPackageMetadata {
                            package_type: PluginPackageType::Connector,
                            license: "MIT".into(),
                            provenance: PluginProvenance::new(
                                "conformance",
                                "https://github.com/flektor-io/flektor",
                                "flektor-conformance/1",
                            )
                            .map_err(|error| {
                                OperatorError::new(
                                    "FLEKTOR.PLUGIN.INVALID_PACKAGE",
                                    error.to_string(),
                                )
                            })?,
                            contract_compatibility: "^1.0.0".into(),
                            abi_compatibility: "^1.0.0".into(),
                            dependencies: Vec::new(),
                            adapter_descriptor: None,
                        },
                        artifacts: vec![PluginArtifact {
                            lane: PluginArtifactLane::Wasm,
                            profile: ComponentExecutionPolicy::Isolated,
                            mode: PluginArtifactMode::WasmComponent,
                            target_triple: None,
                            executable_path: "component.wasm".into(),
                            executable_sha256: digest.clone(),
                            asset_name: "plugin.wasm".into(),
                            download_url: "https://example.invalid/conformance/plugin.wasm".into(),
                            mirror_urls: Vec::new(),
                            sha256: digest.clone(),
                            compressed_size: 1,
                            unpacked_size: 1,
                            capabilities: Vec::new(),
                            permissions: PluginPermissions::default(),
                            operator_descriptors_digest: digest.clone(),
                        }],
                        permissions_hash: permissions_hash.into(),
                        operator_descriptors_digest: digest,
                        operator_kinds: Vec::new(),
                    }],
                )
                .map_err(|error| {
                    OperatorError::new("FLEKTOR.PLUGIN.INVALID_PACKAGE", error.to_string())
                })?;
                index.validate().map_err(|error| {
                    OperatorError::new("FLEKTOR.PLUGIN.INVALID_PACKAGE", error.to_string())
                })?;
                Ok(OperatorOutput {
                    output: json!({
                        "packageId": package_id,
                        "version": version,
                        "indexPackages": index.packages.len(),
                        "verified": true,
                        "installed": true,
                        "started": true,
                        "shutdown": true,
                        "backend": "rust-host-plugin-manager",
                    }),
                    ..Default::default()
                })
            }
            other => Err(OperatorError::capability_missing(other)),
        }
    }
}

fn bind(
    builder: &mut RuntimeBuilder,
    capability: &str,
    provider: Arc<dyn CapabilityInvoker>,
) -> Result<(), CoreError> {
    let binding = CapabilityBinding::new(capability, provider).map_err(|error| {
        CoreError::InvalidCommand {
            reason: error.to_string(),
        }
    })?;
    *builder = mem::take(builder).provide_capability(binding);
    Ok(())
}

#[derive(Default)]
struct CacheCapability {
    entries: Mutex<BTreeMap<String, (Value, Option<Instant>)>>,
}

#[async_trait]
impl CapabilityInvoker for CacheCapability {
    async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
        if capability != CACHE_CAPABILITY {
            return Err(OperatorError::capability_missing(capability));
        }
        let object = input
            .as_object()
            .ok_or_else(|| OperatorError::invalid("cache capability input must be an object"))?;
        let operation = object
            .get("operation")
            .and_then(Value::as_str)
            .unwrap_or("get");
        let key = object
            .get("key")
            .and_then(Value::as_str)
            .ok_or_else(|| OperatorError::invalid("cache capability key is required"))?;
        let mut entries = self.entries.lock().await;
        let expired = entries
            .get(key)
            .and_then(|(_, expiry)| *expiry)
            .is_some_and(|expiry| expiry <= Instant::now());
        if expired {
            entries.remove(key);
        }
        match operation {
            "get" => Ok(entries.get(key).map_or_else(
                || json!({"hit": false}),
                |(value, _)| json!({"hit": true, "value": value}),
            )),
            "exists" => Ok(json!({"exists": entries.contains_key(key)})),
            "set" | "get_or_set" => {
                if operation == "get_or_set"
                    && let Some((value, _)) = entries.get(key)
                {
                    return Ok(json!({"hit": true, "value": value}));
                }
                let value = object.get("value").cloned().unwrap_or(Value::Null);
                let expiry = object
                    .get("ttlMs")
                    .and_then(Value::as_i64)
                    .filter(|ttl| *ttl > 0)
                    .and_then(|ttl| u64::try_from(ttl).ok())
                    .map(|ttl| Instant::now() + Duration::from_millis(ttl));
                entries.insert(key.to_owned(), (value, expiry));
                Ok(json!({"ok": true}))
            }
            "delete" => Ok(json!({"deleted": entries.remove(key).is_some()})),
            _ => Err(OperatorError::invalid("cache operation is invalid")),
        }
    }
}

struct PythonCapability {
    pool: OnceCell<Arc<WasmInstancePool>>,
}

impl Default for PythonCapability {
    fn default() -> Self {
        Self {
            pool: OnceCell::const_new(),
        }
    }
}

const PYTHON_CONFORMANCE_WASM: &[u8] = &[
    0x00, 0x61, 0x73, 0x6d, 0x01, 0x00, 0x00, 0x00, 0x01, 0x05, 0x01, 0x60, 0x00, 0x01, 0x7f, 0x03,
    0x02, 0x01, 0x00, 0x07, 0x07, 0x01, 0x03, 0x72, 0x75, 0x6e, 0x00, 0x00, 0x0a, 0x06, 0x01, 0x04,
    0x00, 0x41, 0x03, 0x0b,
];

#[async_trait]
impl CapabilityInvoker for PythonCapability {
    async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
        if capability != PYTHON_CAPABILITY {
            return Err(OperatorError::capability_missing(capability));
        }
        let function_id = input
            .get("functionId")
            .and_then(Value::as_str)
            .ok_or_else(|| OperatorError::invalid("python functionId is required"))?;
        match function_id {
            "add-one" => {
                let pool = self
                    .pool
                    .get_or_try_init(|| async {
                        let limits = WasmLimits {
                            fuel_per_execution: 1_000,
                            ..Default::default()
                        };
                        let modules = ModuleCache::new(&limits).map_err(|error| {
                            OperatorError::new("FLEKTOR.PYTHON.WASM_INIT_FAILED", error.to_string())
                        })?;
                        Ok(WasmInstancePool::new(modules, limits))
                    })
                    .await?;
                let value = pool
                    .execute_zero_arg(PYTHON_CONFORMANCE_WASM, "run")
                    .map_err(|error| {
                        OperatorError::new("FLEKTOR.PYTHON.EXECUTION_FAILED", error.to_string())
                    })?;
                Ok(json!({"value": value, "backend": "rust-host-python-wasm"}))
            }
            _ => Err(OperatorError::new(
                "FLEKTOR.PYTHON.FUNCTION_NOT_FOUND",
                format!(
                    "python function `{function_id}` is not registered in the conformance asset registry"
                ),
            )),
        }
    }
}

struct SqlCapability {
    connection: Option<String>,
    pool: OnceCell<PgPool>,
}

impl SqlCapability {
    #[expect(
        clippy::disallowed_methods,
        reason = "The conformance profile captures its optional database URL during composition."
    )]
    fn from_environment() -> Self {
        Self {
            connection: env::var("FLEKTOR_CONFORMANCE_POSTGRES_URL").ok(),
            pool: OnceCell::new(),
        }
    }
}

#[async_trait]
impl CapabilityInvoker for SqlCapability {
    async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
        let pool = self
            .pool
            .get_or_try_init(|| async {
                let connection = self.connection.as_deref().ok_or_else(|| {
                    OperatorError::new(
                        "FLEKTOR.SQL.CONNECT_FAILED",
                        "PostgreSQL conformance requires FLEKTOR_CONFORMANCE_POSTGRES_URL",
                    )
                })?;
                PgPoolOptions::new()
                    .max_connections(4)
                    .connect(connection)
                    .await
                    .map_err(|_| {
                        OperatorError::new(
                            "FLEKTOR.SQL.CONNECT_FAILED",
                            "PostgreSQL is unavailable",
                        )
                    })
            })
            .await?;
        let statement = input
            .get("statement")
            .and_then(Value::as_str)
            .ok_or_else(|| OperatorError::invalid("SQL statement is required"))?
            .to_owned();
        match capability {
            SQL_QUERY_CAPABILITY => {
                let rows = query(AssertSqlSafe(statement.clone()))
                    .fetch_all(pool)
                    .await
                    .map_err(sql_error)?;
                let mut output = Vec::with_capacity(rows.len());
                for row in rows {
                    let mut object = serde_json::Map::new();
                    for column in Row::columns(&row) {
                        let name = column.name();
                        let value = row_value(&row, name, column.type_info().name())?;
                        object.insert(name.to_owned(), value);
                    }
                    output.push(Value::Object(object));
                }
                Ok(json!({"rows": output, "backend": "postgresql"}))
            }
            SQL_EXECUTE_CAPABILITY | SQL_BATCH_CAPABILITY => {
                let result = query(AssertSqlSafe(statement))
                    .execute(pool)
                    .await
                    .map_err(sql_error)?;
                Ok(json!({"affectedRows": result.rows_affected(), "backend": "postgresql"}))
            }
            _ => Err(OperatorError::capability_missing(capability)),
        }
    }
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "Error adapters are passed directly to map_err"
)]
fn sql_error(error: SqlxError) -> OperatorError {
    let _ = error;
    OperatorError::new("FLEKTOR.SQL.QUERY_FAILED", "PostgreSQL query failed")
}

fn row_value(row: &PgRow, name: &str, type_name: &str) -> Result<Value, OperatorError> {
    match type_name.to_ascii_uppercase().as_str() {
        "INT2" => row
            .try_get::<Option<i16>, _>(name)
            .map(|value| value.map_or(Value::Null, |value| Value::from(i64::from(value))))
            .map_err(sql_error),
        "INT4" => row
            .try_get::<Option<i32>, _>(name)
            .map(|value| value.map_or(Value::Null, |value| Value::from(i64::from(value))))
            .map_err(sql_error),
        "INT8" => row
            .try_get::<Option<i64>, _>(name)
            .map(|value| value.map_or(Value::Null, Value::from))
            .map_err(sql_error),
        "FLOAT4" => row
            .try_get::<Option<f32>, _>(name)
            .map(|value| value.map_or(Value::Null, |value| Value::from(f64::from(value))))
            .map_err(sql_error),
        "FLOAT8" => row
            .try_get::<Option<f64>, _>(name)
            .map(|value| value.map_or(Value::Null, Value::from))
            .map_err(sql_error),
        "BOOL" => row
            .try_get::<Option<bool>, _>(name)
            .map(|value| value.map_or(Value::Null, Value::from))
            .map_err(sql_error),
        "BYTEA" => row
            .try_get::<Option<Vec<u8>>, _>(name)
            .map(|value| {
                value.map_or(Value::Null, |bytes| {
                    Value::Array(bytes.into_iter().map(Value::from).collect())
                })
            })
            .map_err(sql_error),
        "JSON" | "JSONB" => row
            .try_get::<Option<Value>, _>(name)
            .map(|value| value.unwrap_or(Value::Null))
            .map_err(sql_error),
        _ => row
            .try_get_unchecked::<Option<String>, _>(name)
            .map(|value| match value {
                None => Value::Null,
                Some(text) if text != text.trim() => Value::String(text),
                Some(text) => match (text.parse::<i64>(), text.parse::<f64>()) {
                    (Ok(integer), _) => Value::from(integer),
                    (Err(_), Ok(float)) => Value::from(float),
                    (Err(_), Err(_)) => Value::String(text),
                },
            })
            .map_err(sql_error),
    }
}

fn conformance_data_plane_backend(
    artifacts: Arc<ConformanceArtifactStore>,
) -> Result<Arc<dyn DataPlaneCapabilityBackend>, CoreError> {
    let state = Arc::new(ConformanceStateStore::default());
    let quality = Arc::new(ConformanceQualityPort {
        artifacts: Arc::clone(&artifacts),
    });
    let cdc = Arc::new(ConformanceCdcPort {
        artifacts: Arc::clone(&artifacts),
        checkpoint: AtomicI64::new(0),
    });
    let backend = DataPlaneHostBackend::new(
        artifacts,
        quality,
        Arc::new(ConformanceSqlPort::default()),
        cdc,
        Arc::new(ConformanceFencingPort::default()),
        None,
        state,
        StateScope::Namespace(NamespaceStateScope {
            namespace: "conformance".into(),
            environment: "test".into(),
            name: "data-plane".into(),
        }),
        StateKey::user("load-ledger")?,
    )?;
    Ok(Arc::new(backend))
}

struct DataPlaneCapabilityRouter {
    backend: Arc<dyn DataPlaneCapabilityBackend>,
}

impl DataPlaneCapabilityRouter {
    fn new(backend: Arc<dyn DataPlaneCapabilityBackend>) -> Self {
        Self { backend }
    }

    fn context(request: &CapabilityInvocationRequest) -> DataPlaneInvocationContext {
        DataPlaneInvocationContext {
            execution_id: request.context.request_id.clone(),
            invocation_id: request.context.invocation_id.clone(),
            node_id: request
                .context
                .metadata
                .get("nodeId")
                .and_then(Value::as_str)
                .unwrap_or("data-plane")
                .to_owned(),
            attempt: request.context.attempt.min(i32::MAX as u32) as i32,
            idempotency_key: request.context.idempotency_key.clone(),
            metadata: request.context.metadata.clone(),
            secret_handles: request.context.secret_handles.clone(),
            resource_refs: request.context.resource_refs.clone(),
        }
    }
}

#[async_trait]
impl CapabilityInvoker for DataPlaneCapabilityRouter {
    async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
        DataPlaneCapabilityInvoker::new(
            Arc::clone(&self.backend),
            DataPlaneInvocationContext {
                execution_id: "conformance".into(),
                invocation_id: "conformance".into(),
                node_id: "data-plane".into(),
                attempt: 1,
                idempotency_key: "conformance".into(),
                metadata: BTreeMap::new(),
                secret_handles: Vec::new(),
                resource_refs: Vec::new(),
            },
        )
        .invoke(capability, input)
        .await
    }

    async fn invoke_with_context(
        &self,
        request: CapabilityInvocationRequest,
    ) -> Result<Value, OperatorError> {
        let context = Self::context(&request);
        DataPlaneCapabilityInvoker::new(Arc::clone(&self.backend), context)
            .invoke(&request.capability, request.input)
            .await
    }
}

#[derive(Default)]
struct ConformanceArtifactStore {
    uploads: Mutex<BTreeMap<String, ConformanceArtifactUpload>>,
    artifacts: Mutex<BTreeMap<String, (ArtifactRef, Vec<u8>)>>,
    next_id: AtomicU64,
}

struct ConformanceArtifactUpload {
    metadata: ArtifactWriteMetadata,
    parts: Vec<Vec<u8>>,
}

impl ConformanceArtifactStore {
    async fn seed_json(&self, name: &str, value: &Value) -> Result<ArtifactRef, CoreError> {
        let bytes = serde_json::to_vec(value).map_err(|_error| CoreError::Message {
            message: format!("encode conformance artifact: {error}", error = "<redacted>"),
        })?;
        let digest = ArtifactScope::content_hash(&bytes);
        let schema_fingerprint = ArtifactScope::content_hash(b"flektor-conformance-schema-v1");
        let scope = ArtifactScope::new("conformance", "data-plane")?;
        let partition = ArtifactPartition {
            digest: digest.clone(),
            byte_size: bytes.len() as u64,
            format: "arrow_ipc".into(),
            statistics: BTreeMap::new(),
        };
        let manifest = ArtifactManifest {
            schema_version: 1,
            content_type: "application/vnd.apache.arrow.file".into(),
            format: "arrow_ipc".into(),
            schema_fingerprint: schema_fingerprint.clone(),
            partitions: vec![partition],
        };
        let manifest_digest = manifest.digest()?;
        let artifact = ArtifactRef {
            schema_version: 1,
            artifact_id: format!("art_conformance_{name}"),
            scope,
            digest,
            byte_size: bytes.len() as u64,
            content_type: manifest.content_type,
            format: manifest.format,
            schema_fingerprint,
            partitions: ArtifactPartitions {
                count: 1,
                manifest_digest,
            },
            producer: ArtifactProducer {
                workflow_id: "conformance".into(),
                version: "1.0.0".into(),
                execution_id: "conformance".into(),
                node_id: name.into(),
                attempt: 1,
            },
            retention: ArtifactRetention {
                class: "conformance".into(),
                expires_at: None,
            },
        };
        artifact.validate()?;
        self.artifacts
            .lock()
            .await
            .insert(artifact.artifact_id.clone(), (artifact.clone(), bytes));
        Ok(artifact)
    }
}

#[async_trait]
impl ArtifactStorePort for ConformanceArtifactStore {
    async fn begin_write(
        &self,
        _context: &NodeContext,
        metadata: ArtifactWriteMetadata,
    ) -> Result<ArtifactWriteHandle, CoreError> {
        metadata.validate()?;
        let id = format!(
            "conformance-upload-{}",
            self.next_id.fetch_add(1, Ordering::Relaxed)
        );
        self.uploads.lock().await.insert(
            id.clone(),
            ConformanceArtifactUpload {
                metadata: metadata.clone(),
                parts: Vec::new(),
            },
        );
        Ok(ArtifactWriteHandle {
            handle_id: id,
            scope: metadata.scope,
        })
    }

    async fn write_part(
        &self,
        _context: &NodeContext,
        handle: &ArtifactWriteHandle,
        bytes: Vec<u8>,
    ) -> Result<ArtifactPart, CoreError> {
        if bytes.is_empty() {
            return Err(CoreError::Message {
                message: "conformance artifact part is empty".into(),
            });
        }
        let mut uploads = self.uploads.lock().await;
        let upload = uploads
            .get_mut(&handle.handle_id)
            .ok_or_else(|| CoreError::Message {
                message: "conformance artifact upload is unknown".into(),
            })?;
        let part = ArtifactPart {
            digest: ArtifactScope::content_hash(&bytes),
            byte_size: bytes.len() as u64,
            ordinal: upload.parts.len() as u32,
        };
        upload.parts.push(bytes);
        Ok(part)
    }

    async fn finish_write(
        &self,
        _context: &NodeContext,
        handle: &ArtifactWriteHandle,
        manifest: ArtifactManifest,
    ) -> Result<ArtifactRef, CoreError> {
        manifest.validate()?;
        let ConformanceArtifactUpload { metadata, parts } = self
            .uploads
            .lock()
            .await
            .remove(&handle.handle_id)
            .ok_or_else(|| CoreError::Message {
                message: "conformance artifact upload is unknown".into(),
            })?;
        let bytes = parts.into_iter().flatten().collect::<Vec<_>>();
        if bytes.is_empty() {
            return Err(CoreError::Message {
                message: "conformance artifact upload is empty".into(),
            });
        }
        let manifest_digest = manifest.digest()?;
        let artifact = ArtifactRef {
            schema_version: 1,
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
            .await
            .insert(artifact.artifact_id.clone(), (artifact.clone(), bytes));
        Ok(artifact)
    }

    async fn cancel_write(
        &self,
        _context: &NodeContext,
        handle: &ArtifactWriteHandle,
    ) -> Result<(), CoreError> {
        self.uploads.lock().await.remove(&handle.handle_id);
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
            .await
            .get(&reference.artifact_id)
            .map(|(_, bytes)| bytes.clone())
            .ok_or_else(|| CoreError::Message {
                message: "conformance artifact is missing".into(),
            })?;
        Ok(Box::pin(StreamOnce(async move { Ok(bytes) })))
    }

    async fn describe(
        &self,
        _context: &NodeContext,
        reference: &ArtifactRef,
    ) -> Result<ArtifactRef, CoreError> {
        reference.validate()?;
        Ok(self
            .artifacts
            .lock()
            .await
            .get(&reference.artifact_id)
            .map(|(artifact, _)| artifact.clone())
            .unwrap_or_else(|| reference.clone()))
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

struct ConformanceQualityPort {
    artifacts: Arc<ConformanceArtifactStore>,
}

#[async_trait]
impl DataPlaneQualityPort for ConformanceQualityPort {
    async fn evaluate(
        &self,
        _context: &NodeContext,
        request: QualityCapabilityRequest,
    ) -> Result<QualityResult, CoreError> {
        let rows = request
            .source
            .get("rows")
            .and_then(Value::as_array)
            .map_or(1, Vec::len) as u64;
        let artifact = self.artifacts.seed_json("quality", &request.source).await?;
        Ok(QualityResult {
            schema_fingerprint: artifact.schema_fingerprint.clone(),
            report_digest: artifact.digest.clone(),
            artifact,
            row_count: rows,
            valid_rows: rows,
            invalid_rows: 0,
            quarantine_artifact: None,
        })
    }
}

#[derive(Default)]
struct ConformanceSqlPort {
    committed: Mutex<BTreeSet<String>>,
}

#[async_trait]
impl SqlDataPlanePort for ConformanceSqlPort {
    async fn query_with_context(
        &self,
        _context: &NodeContext,
        request: SqlQueryRequest,
    ) -> Result<Value, CoreError> {
        request.validate()?;
        Ok(json!({"rows": []}))
    }

    async fn extract_with_context(
        &self,
        _context: &NodeContext,
        request: SqlQueryRequest,
    ) -> Result<ArtifactRef, CoreError> {
        request.validate()?;
        Err(CoreError::Message {
            message: "conformance SQL extract is not used by the normative matrix".into(),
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
        request: SqlLoadRequest,
        _artifact: ArtifactRef,
    ) -> Result<(), CoreError> {
        request.validate()
    }

    async fn commit_load_with_context(
        &self,
        _context: &NodeContext,
        request: SqlLoadRequest,
    ) -> Result<LoadReceipt, CoreError> {
        request.validate()?;
        self.committed
            .lock()
            .await
            .insert(request.batch_key.clone());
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

    async fn abort_load(&self, request: SqlLoadRequest) -> Result<(), CoreError> {
        self.committed.lock().await.remove(&request.batch_key);
        Ok(())
    }
}

struct ConformanceCdcPort {
    artifacts: Arc<ConformanceArtifactStore>,
    checkpoint: AtomicI64,
}

#[async_trait]
impl DataPlaneCdcPort for ConformanceCdcPort {
    async fn read_window(
        &self,
        _context: &NodeContext,
        request: CdcWindowCapabilityRequest,
    ) -> Result<CdcWindowResult, CoreError> {
        let position = SourcePosition {
            watermark: "2".into(),
            tie_breaker: "2".into(),
            source_version: "conformance-v1".into(),
        };
        let batch = BatchIdentity {
            pipeline_id: request.pipeline_id.clone(),
            logical_partition: request.shard.clone(),
            source_snapshot: SourceSnapshot::Snapshot {
                id: "conformance-snapshot".into(),
                taken_at: "2026-01-01T00:00:00Z".into(),
            },
            start_position: SourcePosition {
                watermark: "1".into(),
                tie_breaker: "1".into(),
                source_version: "conformance-v1".into(),
            },
            end_position: position.clone(),
            destination_profile: "warehouse".into(),
        };
        let artifact = self
            .artifacts
            .seed_json("cdc", &json!({"changes": []}))
            .await?;
        Ok(CdcWindowResult {
            batch_key: batch.batch_key()?,
            artifact,
            cdc: CdcLoadMetadata {
                subscription_id: request.subscription_id,
                pipeline_id: request.pipeline_id,
                shard: request.shard,
                epoch: 1,
                end_position: serde_json::to_value(position).map_err(|error| {
                    CoreError::Message {
                        message: error.to_string(),
                    }
                })?,
                expected_state_revision: self.checkpoint.load(Ordering::Acquire),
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
        Ok(self.checkpoint.fetch_add(1, Ordering::AcqRel) + 1)
    }
}

#[derive(Default)]
struct ConformanceFencingPort {
    next: AtomicI64,
}

#[async_trait]
impl DataPlaneFencingPort for ConformanceFencingPort {
    async fn assign(
        &self,
        _context: &NodeContext,
        _batch: &BatchIdentity,
    ) -> Result<i64, CoreError> {
        Ok(self.next.fetch_add(1, Ordering::AcqRel) + 1)
    }
}

#[derive(Default)]
struct ConformanceStateStore {
    entries: Mutex<BTreeMap<(StateScope, StateKey), StateEntry>>,
}

#[async_trait]
impl StateStorePort for ConformanceStateStore {
    async fn load_state(
        &self,
        _context: &NodeContext,
        scope: &StateScope,
        hydration: StateHydration,
    ) -> Result<HydratedState, CoreError> {
        let entries = self.entries.lock().await;
        let selected = entries
            .iter()
            .filter(|((entry_scope, _), _)| entry_scope == scope)
            .map(|((_, key), value)| (key.clone(), value.clone()))
            .collect::<BTreeMap<_, _>>();
        let known_keys = selected.keys().cloned().collect::<BTreeSet<_>>();
        let values = if matches!(hydration, StateHydration::KeysOnly) {
            BTreeMap::new()
        } else {
            selected
        };
        let revision = values
            .values()
            .map(|entry| entry.revision)
            .max()
            .unwrap_or(0);
        HydratedState::from_parts(values, known_keys, false, false, revision)
    }

    async fn fetch(
        &self,
        _context: &NodeContext,
        scope: &StateScope,
        key: &StateKey,
        revision: i64,
    ) -> Result<StateLookup, CoreError> {
        Ok(self
            .entries
            .lock()
            .await
            .get(&(scope.clone(), key.clone()))
            .filter(|entry| entry.revision == revision)
            .cloned())
    }

    async fn get(
        &self,
        _context: &NodeContext,
        scope: &StateScope,
        key: &StateKey,
    ) -> Result<StateLookup, CoreError> {
        Ok(self
            .entries
            .lock()
            .await
            .get(&(scope.clone(), key.clone()))
            .cloned())
    }

    async fn get_many(
        &self,
        context: &NodeContext,
        scope: &StateScope,
        keys: &[StateKey],
    ) -> Result<BTreeMap<StateKey, StateEntry>, CoreError> {
        let mut result = BTreeMap::new();
        for key in keys {
            if let Some(entry) = self.get(context, scope, key).await? {
                result.insert(key.clone(), entry);
            }
        }
        Ok(result)
    }

    async fn list_keys(
        &self,
        _context: &NodeContext,
        scope: &StateScope,
        after: Option<&StateKey>,
        limit: usize,
    ) -> Result<StateKeyPage, CoreError> {
        let keys = self
            .entries
            .lock()
            .await
            .keys()
            .filter(|(entry_scope, key)| {
                entry_scope == scope && after.is_none_or(|after| key > after)
            })
            .map(|(_, key)| key.clone())
            .take(limit)
            .collect::<Vec<_>>();
        Ok(StateKeyPage {
            next: (keys.len() == limit)
                .then(|| keys.last().cloned())
                .flatten(),
            keys,
        })
    }

    async fn apply(
        &self,
        _context: &NodeContext,
        mutation: StateMutation,
    ) -> Result<StateCommit, CoreError> {
        mutation.validate()?;
        let mut entries = self.entries.lock().await;
        for operation in mutation.operations {
            match operation {
                StateOperation::Set {
                    key,
                    value,
                    expected_revision,
                } => {
                    let current = entries
                        .get(&(mutation.scope.clone(), key.clone()))
                        .map_or(0, |entry| entry.revision);
                    if expected_revision.is_some_and(|expected| expected != current) {
                        return Err(CoreError::ExecutionConflict);
                    }
                    entries.insert(
                        (mutation.scope.clone(), key),
                        StateEntry {
                            value,
                            revision: current + 1,
                            updated_at: chrono::Utc::now(),
                        },
                    );
                }
                StateOperation::Patch {
                    key,
                    patch,
                    expected_revision,
                } => {
                    let current_entry =
                        entries.get(&(mutation.scope.clone(), key.clone())).cloned();
                    let current = current_entry.as_ref().map_or(0, |entry| entry.revision);
                    if expected_revision.is_some_and(|expected| expected != current) {
                        return Err(CoreError::ExecutionConflict);
                    }
                    let mut value = current_entry
                        .map_or_else(|| Value::Object(Default::default()), |entry| entry.value);
                    if let Value::Object(object) = &mut value {
                        object.extend(patch);
                    }
                    entries.insert(
                        (mutation.scope.clone(), key),
                        StateEntry {
                            value,
                            revision: current + 1,
                            updated_at: chrono::Utc::now(),
                        },
                    );
                }
                StateOperation::Clear {
                    key,
                    expected_revision,
                } => {
                    if let Some(expected) = expected_revision {
                        let current = entries
                            .get(&(mutation.scope.clone(), key.clone()))
                            .map_or(0, |entry| entry.revision);
                        if expected != current {
                            return Err(CoreError::ExecutionConflict);
                        }
                    }
                    entries.remove(&(mutation.scope.clone(), key));
                }
                StateOperation::ClearAll { namespace } => {
                    entries.retain(|(_, key), _| key.namespace != namespace);
                }
            }
        }
        let selected = entries
            .iter()
            .filter(|((scope, _), _)| scope == &mutation.scope)
            .map(|((_, key), entry)| (key.clone(), entry.clone()))
            .collect::<BTreeMap<_, _>>();
        let revision = selected
            .values()
            .map(|entry| entry.revision)
            .max()
            .unwrap_or(0);
        Ok(StateCommit {
            scope: mutation.scope,
            revision,
            entries: selected,
        })
    }
}

type CacheEntry = (Vec<u8>, Option<Instant>);

#[derive(Default)]
struct ConformanceCachePort {
    entries: Mutex<BTreeMap<String, CacheEntry>>,
}

/// The conformance profile deliberately keeps cache bytes in the Rust Host while exposing the
/// policy-control port separately. This makes node cache policies exercise the same executor
/// path as production hosts without leaking cache semantics into an SDK language.
struct ConformanceCacheControl;

impl CacheControlPort for ConformanceCacheControl {}

#[async_trait]
impl CacheProvider for ConformanceCachePort {
    async fn get(&self, _context: &NodeContext, key: &str) -> Result<Option<Vec<u8>>, CoreError> {
        let mut entries = self.entries.lock().await;
        if entries
            .get(key)
            .and_then(|(_, expiry)| *expiry)
            .is_some_and(|expiry| expiry <= Instant::now())
        {
            entries.remove(key);
        }
        Ok(entries.get(key).map(|(value, _)| value.clone()))
    }

    async fn set(
        &self,
        _context: &NodeContext,
        key: &str,
        value: Vec<u8>,
        ttl: ChronoDuration,
    ) -> Result<(), CoreError> {
        let expiry = ttl
            .to_std()
            .ok()
            .filter(|duration| !duration.is_zero())
            .map(|duration| Instant::now() + duration);
        self.entries
            .lock()
            .await
            .insert(key.to_owned(), (value, expiry));
        Ok(())
    }

    async fn delete(&self, _context: &NodeContext, key: &str) -> Result<bool, CoreError> {
        Ok(self.entries.lock().await.remove(key).is_some())
    }

    async fn exists(&self, context: &NodeContext, key: &str) -> Result<bool, CoreError> {
        Ok(self.get(context, key).await?.is_some())
    }
}

struct ConformanceSchemaRegistry;

#[async_trait]
impl SchemaResolverPort for ConformanceSchemaRegistry {
    async fn resolve(
        &self,
        _context: &NodeContext,
        reference: &SchemaRef,
    ) -> Result<ResolvedSchema, CoreError> {
        Ok(ResolvedSchema {
            reference: reference.clone(),
            schema: serde_json::from_value(json!({"type": "object"})).map_err(|error| {
                CoreError::Message {
                    message: error.to_string(),
                }
            })?,
        })
    }
}

struct ConformanceAssetRegistry;

#[async_trait]
impl AssetResolverPort for ConformanceAssetRegistry {
    async fn resolve(
        &self,
        _context: &NodeContext,
        reference: &AssetRef,
    ) -> Result<ResolvedAsset, CoreError> {
        Ok(ResolvedAsset {
            reference: reference.clone(),
            payload: json!({
                "format": "flektor.decision-table/v1",
                "hitPolicy": "first",
                "inputs": [{"name": "age", "type": "integer"}],
                "outputs": [{"name": "tier", "type": "string"}],
                "rules": [
                    {"id": "adult", "when": {"age": {"gte": 18}}, "then": {"tier": "standard"}},
                    {"id": "minor", "when": {"age": {"lt": 18}}, "then": {"tier": "restricted"}}
                ],
                "default": {"tier": "unknown"}
            }),
        })
    }
}
