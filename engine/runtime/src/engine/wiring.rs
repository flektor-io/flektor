use crate::application::plan::{CompiledWorkflow as PlannedWorkflow, ScheduledNode, SkippedNode};
use crate::application::validate::ValidatedDocument;
use crate::contracts::ports::{
    ProfileResolution, PublishEventIntent, RuntimeCapability, RuntimeCapabilitySet,
};
use crate::domain::context::{ProfileSelector, RunId};
use crate::domain::state::{AssetRef, FeatureDecisionCatalogDigest, Timeline};

use crate::contracts::telemetry::WorkflowMetricsBudgets;
use crate::engine::boxed::boxed;
use crate::engine::core::{HookMomentExt, RuntimeJobExt, RuntimeTimelineExt, RuntimeViewExt};
use crate::engine::execution::event_wake_matches;
use crate::engine::flow_control;
use crate::telemetry::{Metrics, SamplingState, WorkflowMetricsState, record_node_skipped};

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64};
use std::sync::{Arc, Mutex as StdMutex, OnceLock, PoisonError};
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex as AsyncMutex;
use tokio_util::sync::CancellationToken;

use crate::application::domain_expressions::InvocationTriggerExpressionValidation;
use crate::application::plan as planner;
use crate::application::plan::{Planner, WorkflowCompiler};
use crate::clock::{SystemClock, TestIdGen};
use crate::contracts::configuration::DecisionBudgetConfig;
use crate::contracts::ports::NodeRuntime;
use crate::contracts::ports::{
    ACTIVE_ACTIVE_ENGINE_CAPABILITY, DEFAULT_ENGINE_LEASE_MS, EngineRegistration,
};
use crate::contracts::ports::{
    ActivityRef, ArtifactRef, ArtifactStorePort, ExecutionArtifactProvenance,
    HostAdminStoreConnectorKey,
};
use crate::contracts::ports::{
    BLOB_MARKER, BlobHydrationMode, BlobInput, BlobOffloadConfig, BlobRef, BlobStorePort,
};
use crate::contracts::ports::{
    DurablePorts, ExecutionPorts, InvocationOutcome, InvocationReceipt, RuntimePortSet,
    RuntimePorts, SuspensionPorts, TelemetryPorts,
};
use crate::contracts::ports::{
    EventWaitRequest, ExecutionStore, FlowControlAdmission, IdGenerator, JobQueue, ScheduleRequest,
    StartRequest,
};
use crate::contracts::ports::{OperatorDescriptor, Registry};
use crate::domain::context::DurableRng;
use crate::domain::context::RuntimeProfileBinding;
use crate::domain::context::{Clock, ExecutionContext, NodeContext};
use crate::domain::context::{ExecutionRef, InvocationTarget};
use crate::domain::error::{CoreError, ErrorCode};
use crate::domain::expressions::ReferenceSet;
use crate::domain::node::{
    CancelOn, EventSubscription, SingletonMode, SubscriptionKind, SubscriptionState, Subscriptions,
};
use crate::domain::node::{HookMoment, NodeDefinition, NodeType, Operation};
use crate::domain::runtime::{
    Idempotency, IdempotencyKey, ProfileIdentity, RequestFingerprint, RequestIdentity,
};
#[cfg(test)]
use crate::domain::state::NORMALIZED_SCHEMA_VERSION;
use crate::domain::state::SemanticDecisionCatalog;
use crate::domain::state::{
    CapabilityPin, ExecutionPins, ExecutionView, FeatureDecisionSnapshot, Job, JobKind, NodeClaim,
    OperatorPin, OperatorPinCompatibility, PinDigestChange, ProviderPin, TimelineEntry,
    WakePayload,
};
use crate::domain::state::{STATE_ARTIFACT_PROVENANCE, STATE_SUBSCRIPTIONS};
use crate::domain::utils::Version;
use crate::domain::utils::{ENGINE_VERSION, JsonMap};
use crate::domain::workflow::{DefinitionDigest, DefinitionProvenance};
use crate::domain::workflow::{DocumentHash, MAX_TIMER_MS, WorkflowDocument};
use crate::domain::workflow::{
    EventKind, InvocationTrigger, MigrationBlocker, NodeStatus, TriggerAdmissionOutcome,
    TriggerAdmissionReceipt, TriggerAdmissionState, Workflow, WorkflowProgram,
    WorkflowRegistration, WorkflowStatus,
};
use crate::policy::admission_gate::AdmissionGate;
use crate::profile::{ProfileContext, effective_selector, validate_binding};
use crate::trigger_expressions::InvocationTriggerEvaluation;

#[cfg(test)]
pub(crate) use crate::engine::redaction::REDACTION_PLAN_CACHE_CAPACITY;
pub(crate) use crate::engine::redaction::{CompiledRedaction, redaction_plan_for};

use crate::application::validate::ValidatedDocumentCache;
use crate::domain::runtime::PinnedProtocol;
use crate::domain::workflow::{SchemaMode, SchemaViolation};
use crate::local::input::invalid_input_error;

use crate::engine::claims::HookJobScope;

use crate::config::DEFAULT_VALIDATED_DOCUMENT_CAPACITY;
use crate::engine::lanes::{LaneRegistry, ShardedMap};
pub use crate::engine::options::{EngineIdentityOptions, Options, StartOptions};

use super::membership::EngineMembership;
use crate::contracts::platform::ExecutionPlatform;
use crate::contracts::platform::MonotonicInstant;
use crate::contracts::ports::CacheProvider;
use crate::engine::events::EventLocation;
use crate::engine::{TxnMutation, TxnOutcome, WriteMode};
use crate::engine_api::{WorkflowExtensionRegistry, WorkflowOwnerKey};
use crate::execution_platform::TokioPlatform;
use flektor_contracts::json_schema::internal::accepts_all;

/// The result of the checks that run before a delivered job.
#[expect(
    clippy::large_enum_variant,
    reason = "The value moves once, directly to the dispatch of the same job."
)]
enum Admission {
    /// The job runs, with the snapshot when it is still current.
    Dispatch(Option<ExecutionView>),
    /// The delivery changed the execution instead of running the job.
    Settled,
}

pub(crate) struct Engine {
    pub(super) store: Arc<dyn ExecutionStore>,
    pub(super) queue: Arc<dyn JobQueue>,
    pub(super) registry: Arc<dyn Registry>,
    pub(super) cache: Option<Arc<dyn CacheProvider>>,
    pub(super) clock: Arc<dyn Clock>,
    pub(super) execution_platform: Arc<dyn ExecutionPlatform>,
    pub(super) id_gen: Arc<dyn IdGenerator>,
    pub(super) lane_registry: LaneRegistry,
    pub(super) ports: RuntimePorts,
    pub(super) sampling: SamplingState,
    pub(super) workflow_metrics: WorkflowMetricsState,
    pub(super) claim_lease: Duration,
    pub(super) owner_id: String,
    pub(super) membership: EngineMembership,
    pub(super) planner: planner::Options,
    pub(super) active_cancellations: Arc<ShardedMap<String, HashMap<String, CancellationToken>>>,
    pub(super) active_claims: Arc<ShardedMap<(String, String), NodeClaim>>,
    pub(super) trigger_admissions: Arc<ShardedMap<String, TriggerAdmissionState>>,
    pub(super) workflow_extensions: WorkflowExtensionRegistry,
    pub(super) admission_gate: AdmissionGate,
}

struct TriggerDeliveryContext<'a> {
    context: &'a NodeContext,
    trigger_id: &'a str,
    event: &'a Value,
    source_delivery_id: Option<&'a str>,
}

struct ResolvedTriggerInvocation {
    trigger: InvocationTrigger,
    input: JsonMap,
    candidate: ExecutionRef,
    admission_metadata: ExecutionContext,
}

#[derive(Clone, Copy)]
pub(crate) struct StartMetadataContext<'a> {
    pub(crate) options: &'a StartOptions,
    pub(crate) id: &'a str,
    pub(crate) definition: &'a WorkflowDocument,
    pub(crate) profile_binding: Option<&'a RuntimeProfileBinding>,
    pub(crate) context: &'a NodeContext,
    pub(crate) budget: &'a DecisionBudgetConfig,
    pub(crate) max_timer_ms: u64,
    pub(crate) start_at: &'a DateTime<Utc>,
}

type ExecutionPinCacheKey = (String, String);

#[derive(Default)]
struct ExecutionPinCacheState {
    entries: BTreeMap<ExecutionPinCacheKey, Arc<ExecutionPins>>,
    insertion_order: VecDeque<ExecutionPinCacheKey>,
}

struct ExecutionPinCache {
    state: StdMutex<ExecutionPinCacheState>,
    capacity: usize,
}

impl ExecutionPinCache {
    fn new(capacity: usize) -> Self {
        Self {
            state: StdMutex::new(ExecutionPinCacheState::default()),
            capacity: capacity.max(1),
        }
    }

    fn get_or_compute(
        &self,
        registration_digest: &str,
        registry_fingerprint: &str,
        compute: impl FnOnce() -> Result<ExecutionPins, CoreError>,
    ) -> Result<Arc<ExecutionPins>, CoreError> {
        let key = (
            registration_digest.to_owned(),
            registry_fingerprint.to_owned(),
        );
        if let Some(pins) = self
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entries
            .get(&key)
            .cloned()
        {
            return Ok(pins);
        }

        let mut pins = compute()?;
        pins.protocol = None;
        let pins = Arc::new(pins);
        let mut state = self.state.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(cached) = state.entries.get(&key) {
            return Ok(Arc::clone(cached));
        }
        while state.entries.len() >= self.capacity {
            if let Some(expired) = state.insertion_order.pop_front() {
                state.entries.remove(&expired);
            } else {
                break;
            }
        }
        state.insertion_order.push_back(key.clone());
        state.entries.insert(key, Arc::clone(&pins));
        Ok(pins)
    }
}

fn memoized_execution_pins(
    registration_digest: &str,
    registry_fingerprint: &str,
    compute: impl FnOnce() -> Result<ExecutionPins, CoreError>,
) -> Result<Arc<ExecutionPins>, CoreError> {
    static CACHE: OnceLock<ExecutionPinCache> = OnceLock::new();
    CACHE
        .get_or_init(|| ExecutionPinCache::new(DEFAULT_VALIDATED_DOCUMENT_CAPACITY))
        .get_or_compute(registration_digest, registry_fingerprint, compute)
}

pub(crate) const CANCEL_ON_MARKER: &str = "__flektor_cancel_on";
pub(crate) const CANCEL_ON_MATCH_MARKER: &str = "__flektor_cancel_on_match";
pub(crate) const CANCEL_ON_NODE_MARKER: &str = "__flektor_cancel_on_node";
pub(crate) const WORKFLOW_EXTENSION_ENTRY_NODE: &str = "__flektor_workflow_extension";
pub(crate) const WORKFLOW_TIMEOUT_NODE_ID: &str = "__flektor_execution_timeout";
pub(crate) const WORKFLOW_TIMEOUT_MARKER: &str = "__flektorExecutionTimeout";

fn workflow_extension_runtime_document(registration: &WorkflowRegistration) -> WorkflowDocument {
    // ExecutionView currently carries Graph's node projection for timeline and status APIs.
    // This small runtime scaffold supplies the shared scheduler's activation slot; it contains no
    // part of the extension artifact, which remains in the registry and is selected by owner/digest.
    WorkflowDocument::new(
        Version::new(1, 0, 0),
        Workflow {
            id: registration.definition_id.clone(),
            entry: vec![WORKFLOW_EXTENSION_ENTRY_NODE.into()],
            response_node: Some(WORKFLOW_EXTENSION_ENTRY_NODE.into()),
            ..Workflow::default()
        },
        vec![NodeDefinition {
            id: WORKFLOW_EXTENSION_ENTRY_NODE.into(),
            operation: Operation::Mapping,
            ..NodeDefinition::default()
        }],
    )
}

pub(crate) fn cancel_on_node_id(node_id: &str) -> String {
    format!("__flektor_cancel_on:{node_id}")
}

pub(crate) fn cancel_on_invocation_id(
    execution: &ExecutionRef,
    generation: i64,
    node_id: &str,
) -> String {
    ExecutionView::invocation_id(execution.execution_id.as_str(), generation, node_id)
}

pub(crate) fn cancel_on_subscription(
    execution: &ExecutionRef,
    generation: i64,
    node: &NodeDefinition,
    cancel_on: &CancelOn,
    now: DateTime<Utc>,
) -> Result<EventSubscription, CoreError> {
    let timeout =
        chrono::Duration::from_std(Duration::from_millis(cancel_on.timeout_ms)).map_err(|_| {
            CoreError::InvalidCommand {
                reason: "cancelOn timeoutMs is too large".into(),
            }
        })?;
    let hidden_node = cancel_on_node_id(&node.id);
    let invocation_id = cancel_on_invocation_id(execution, generation, &node.id);
    let mut registration = JsonMap::from_iter([
        ("kind".into(), Value::String("cancel_on".into())),
        ("eventName".into(), Value::String(cancel_on.event.clone())),
        ("correlationKey".into(), Value::String(String::new())),
        (
            "expiresAt".into(),
            Value::String((now + timeout).to_rfc3339()),
        ),
        ("nodeId".into(), Value::String(node.id.clone())),
        ("waitId".into(), Value::String(invocation_id.clone())),
    ]);
    if let Some(match_expression) = &cancel_on.match_expression {
        registration.insert("match".into(), Value::Object(match_expression.clone()));
    }
    Ok(EventSubscription {
        node: hidden_node,
        invocation_id,
        kind: SubscriptionKind::event_any(cancel_on.event.clone()),
        registered_at: now,
        expires_at: Some(now + timeout),
        state: SubscriptionState::Pending,
        registration: SubscriptionKind::cancellable_registration(&Value::Object(registration)),
        requested_wake: None,
    })
}

pub(crate) fn cancel_on_wait_request(
    snapshot: &ExecutionView,
    node: &NodeDefinition,
    cancel_on: &CancelOn,
) -> EventWaitRequest {
    let hidden_node = cancel_on_node_id(&node.id);
    let invocation_id = cancel_on_invocation_id(&snapshot.execution, snapshot.generation, &node.id);
    let mut request_node = node.clone();
    request_node.id.clone_from(&hidden_node);
    request_node
        .input
        .insert(CANCEL_ON_MARKER.into(), Value::Bool(true));
    request_node
        .input
        .insert(CANCEL_ON_NODE_MARKER.into(), Value::String(node.id.clone()));
    if let Some(match_expression) = &cancel_on.match_expression {
        request_node.input.insert(
            CANCEL_ON_MATCH_MARKER.into(),
            Value::Object(match_expression.clone()),
        );
    }
    EventWaitRequest {
        execution: snapshot.execution.clone(),
        invocation_id,
        node_id: hidden_node,
        node: request_node,
        event_name: cancel_on.event.clone(),
        correlation_key: String::new(),
        timeout: Duration::from_millis(cancel_on.timeout_ms),
        match_expression: None,
        payload: JsonMap::new(),
    }
}

pub(crate) fn cancel_on_trigger_node(trigger_id: &str, cancel_on: &CancelOn) -> NodeDefinition {
    NodeDefinition {
        id: trigger_id.into(),
        operation: Operation::Mapping,
        cancel_on: Some(cancel_on.clone()),
        ..NodeDefinition::default()
    }
}

pub(crate) fn subscription_from(
    job: &Job,
    registration: &Value,
    now: DateTime<Utc>,
) -> EventSubscription {
    let kind = match registration.get("kind").and_then(Value::as_str) {
        Some("event" | "external_signal") => SubscriptionKind::event(
            registration
                .get("eventName")
                .and_then(Value::as_str)
                .unwrap_or_default(),
            registration
                .get("correlationKey")
                .and_then(Value::as_str)
                .unwrap_or_default(),
        ),
        Some("promise") => registration
            .get("promiseRef")
            .cloned()
            .and_then(|value| serde_json::from_value(value).ok())
            .map_or_else(|| SubscriptionKind::Timer, SubscriptionKind::promise),
        Some("promise_composition") => registration
            .get("compositionDigest")
            .and_then(Value::as_str)
            .map_or_else(
                || SubscriptionKind::Timer,
                |digest| SubscriptionKind::PromiseComposition {
                    digest: digest.to_owned(),
                },
            ),
        Some("lock") => SubscriptionKind::Lock {
            lock_key: registration
                .get("lockKey")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
            wait_id: registration
                .get("waitId")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
        },
        Some("control") => SubscriptionKind::Control {
            control_id: registration
                .get("controlId")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
        },
        Some("human_task") => SubscriptionKind::HumanTask {
            task_id: registration
                .get("taskId")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
        },
        _ => SubscriptionKind::Timer,
    };
    let expires_at = registration
        .get("wakeAt")
        .or_else(|| registration.get("expiresAt"))
        .and_then(Value::as_str)
        .and_then(|raw| DateTime::parse_from_rfc3339(raw).ok())
        .map(|value| value.with_timezone(&Utc));

    EventSubscription {
        node: job.node.id.to_string(),
        invocation_id: job.invocation_id.to_string(),
        kind,
        registered_at: now,
        expires_at,
        state: SubscriptionState::Pending,
        registration: SubscriptionKind::cancellable_registration(registration),
        requested_wake: None,
    }
}

pub(crate) fn put_subscriptions(state: &mut JsonMap, subs: &Subscriptions) {
    state.insert(
        STATE_SUBSCRIPTIONS.into(),
        serde_json::to_value(subs).unwrap_or(Value::Array(Vec::new())),
    );
}

pub(crate) type InitialJobs = (Vec<Job>, BTreeMap<String, String>, bool);

pub(crate) fn schema_mode(metadata: &ExecutionContext) -> SchemaMode {
    match metadata
        .metadata
        .get("schemaMode")
        .and_then(Value::as_str)
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("enforce") => SchemaMode::Enforce,
        _ => SchemaMode::Observe,
    }
}

enum PinPlanningError {
    Core(CoreError),
    PackageUnavailable(CoreError),
    AssetUnavailable(CoreError),
}

impl From<CoreError> for PinPlanningError {
    fn from(error: CoreError) -> Self {
        Self::Core(error)
    }
}

impl PinPlanningError {
    fn into_core(self) -> CoreError {
        match self {
            Self::Core(error) | Self::PackageUnavailable(error) | Self::AssetUnavailable(error) => {
                error
            }
        }
    }
}

pub(super) struct ExecutionPinPlanner<'a> {
    registry: &'a dyn Registry,
    protocol: Option<PinnedProtocol>,
}

impl<'a> ExecutionPinPlanner<'a> {
    pub(super) fn new(registry: &'a dyn Registry, protocol: Option<PinnedProtocol>) -> Self {
        Self { registry, protocol }
    }

    pub(super) fn for_definition(
        &self,
        definition: &WorkflowDocument,
    ) -> Result<ExecutionPins, CoreError> {
        let mut pins = ExecutionPins {
            protocol: self.protocol.clone(),
            definition_provenance: Some(DefinitionProvenance::local()),
            ..ExecutionPins::default()
        };
        for (_, node) in definition.located_nodes() {
            self.add_node_pins(&mut pins, &node)
                .map_err(PinPlanningError::into_core)?;
        }
        Ok(pins)
    }

    pub(super) fn for_migration_target(
        &self,
        definition: &WorkflowDocument,
    ) -> Result<(ExecutionPins, Vec<MigrationBlocker>), CoreError> {
        let mut pins = ExecutionPins {
            protocol: self.protocol.clone(),
            definition_provenance: Some(DefinitionProvenance::local()),
            ..ExecutionPins::default()
        };
        let mut blockers = Vec::new();
        for (_, node) in definition.located_nodes() {
            match self.add_node_pins(&mut pins, &node) {
                Ok(()) => {}
                Err(PinPlanningError::Core(CoreError::PinnedDependencyUnavailable {
                    dependency,
                })) => {
                    blockers.push(MigrationBlocker {
                        code: "target_operator_unavailable".into(),
                        node: Some(node.id.clone()),
                        unblocks_at: None,
                        explanation: format!(
                            "Target operator {dependency} is not available in the Host registry."
                        ),
                    });
                }
                Err(PinPlanningError::Core(CoreError::PinnedDependencyMismatch {
                    dependency,
                    ..
                })) => {
                    blockers.push(MigrationBlocker {
                        code: "target_package_unavailable".into(),
                        node: Some(node.id.clone()),
                        unblocks_at: None,
                        explanation: format!(
                            "Target package {dependency} does not have consistent verified metadata."
                        ),
                    });
                }
                Err(PinPlanningError::PackageUnavailable(_)) => {
                    blockers.push(MigrationBlocker {
                        code: "target_package_unavailable".into(),
                        node: Some(node.id.clone()),
                        unblocks_at: None,
                        explanation: "Target package verification metadata is unavailable.".into(),
                    });
                }
                Err(PinPlanningError::AssetUnavailable(_)) => {
                    blockers.push(MigrationBlocker {
                        code: "target_asset_unavailable".into(),
                        node: Some(node.id.clone()),
                        unblocks_at: None,
                        explanation: "Target asset metadata is missing or invalid.".into(),
                    });
                }
                Err(PinPlanningError::Core(error)) => return Err(error),
            }
        }
        Ok((pins, blockers))
    }

    fn add_node_pins(
        &self,
        pins: &mut ExecutionPins,
        node: &NodeDefinition,
    ) -> Result<(), PinPlanningError> {
        let effective = RuntimePortSet::effective_kind(node);
        let kind = OperatorDescriptor::normalize_kind(effective.as_ref());
        if NodeType::from_operation(&node.operation).is_control()
            || OperatorDescriptor::is_control_primitive(kind.as_ref())
        {
            return Ok(());
        }
        if !self.registry.contains_kind(kind.as_ref()) {
            return Err(CoreError::PinnedDependencyUnavailable {
                dependency: kind.to_string(),
            }
            .into());
        }
        let descriptor = self
            .registry
            .as_operator_registry()
            .descriptor_for(kind.as_ref())
            .map_or_else(
                || OperatorDescriptor {
                    kind: kind.to_string(),
                    required_ports: self.registry.required_ports(kind.as_ref()),
                    ..OperatorDescriptor::default()
                },
                |descriptor| descriptor.as_ref().clone(),
            );
        let identity_digest = descriptor.execution_identity_digest()?;
        let operator_pin = if let Some(package_pin) = self
            .registry
            .as_operator_registry()
            .package_pin_for(kind.as_ref())
        {
            package_pin
                .validate()
                .map_err(PinPlanningError::PackageUnavailable)?;
            let package_id = package_pin.package_id.clone();
            if let Some(existing) = pins.packages.get(&package_id)
                && existing != &package_pin
            {
                return Err(PinPlanningError::Core(
                    CoreError::PinnedDependencyMismatch {
                        dependency: package_id,
                        operator: None,
                        pinned_version: None,
                        live_version: None,
                    },
                ));
            }
            pins.packages
                .entry(package_id.clone())
                .or_insert_with(|| package_pin.clone());
            OperatorPin::plugin(
                kind.to_string(),
                package_id,
                descriptor.schema_version.to_string(),
                identity_digest,
                package_pin.lane,
                descriptor.config_schema.clone(),
                descriptor.output_schema.clone(),
                descriptor.required_ports.iter().cloned().collect(),
                descriptor.required_assets.iter().cloned().collect(),
                descriptor.capabilities.iter().cloned().collect(),
            )
        } else {
            OperatorPin::native(
                kind.to_string(),
                descriptor.schema_version.to_string(),
                identity_digest,
                descriptor.config_schema.clone(),
                descriptor.output_schema.clone(),
                descriptor.required_ports.iter().cloned().collect(),
                descriptor.required_assets.iter().cloned().collect(),
                descriptor.capabilities.iter().cloned().collect(),
            )
        };
        pins.operators.insert(kind.to_string(), operator_pin);
        for asset_field in &descriptor.required_assets {
            let raw_asset = node.input.get(asset_field).ok_or_else(|| {
                PinPlanningError::AssetUnavailable(CoreError::InvalidCommand {
                    reason: format!(
                        "operator {kind} requires an asset pin in input field {asset_field}"
                    ),
                })
            })?;
            let asset: AssetRef = AssetRef::deserialize(raw_asset).map_err(|_error| {
                PinPlanningError::AssetUnavailable(CoreError::InvalidCommand {
                    reason: format!(
                        "invalid asset pin for operator {kind} during admission: {error}",
                        error = "<redacted>"
                    ),
                })
            })?;
            asset
                .validate()
                .map_err(PinPlanningError::AssetUnavailable)?;
            if let Some(existing) = pins.assets.get(&asset.id)
                && existing != &asset
            {
                return Err(PinPlanningError::AssetUnavailable(
                    CoreError::InvalidCommand {
                        reason: format!("asset pin changed for {} during admission", asset.id),
                    },
                ));
            }
            pins.assets.insert(asset.id.clone(), asset);
        }
        for capability in self.registry.required_ports(kind.as_ref()) {
            let capability_id = capability;
            let policy_digest = format!(
                "sha256:{}",
                hex::encode(Sha256::digest(capability_id.as_bytes()))
            );
            pins.capabilities
                .entry(capability_id.clone())
                .or_insert_with(|| CapabilityPin {
                    capability_id: capability_id.clone(),
                    version: "1".into(),
                    provider_id: "host".into(),
                    policy_digest: policy_digest.clone(),
                });
            pins.providers
                .entry("host".into())
                .or_insert_with(|| ProviderPin {
                    provider_id: "host".into(),
                    version: "1".into(),
                    config_digest: policy_digest,
                });
        }
        Ok(())
    }
}

#[cfg(test)]
pub(crate) fn validate_hydration_policy(
    config: &BlobOffloadConfig,
    referenced_outputs: usize,
) -> Result<(), CoreError> {
    config.validate()?;
    if matches!(config.hydration_mode, BlobHydrationMode::Bounded)
        && referenced_outputs > config.max_outputs
    {
        return Err(CoreError::Blob {
            reason: format!(
                "hydration requires {} outputs, above the {} output limit",
                referenced_outputs, config.max_outputs
            ),
        });
    }
    Ok(())
}

pub(crate) struct PlannerSetupStage(MonotonicInstant);

impl Drop for PlannerSetupStage {
    fn drop(&mut self) {
        Metrics::planner_setup_observed(self.0.elapsed());
    }
}

impl Engine {
    pub(crate) fn preview_registered_keyless_start_execution_id(
        &self,
        registration: &WorkflowRegistration,
        input: JsonMap,
        workflow_context: &JsonMap,
        options: &mut StartOptions,
    ) -> Result<String, CoreError> {
        registration.validate()?;
        match &registration.program {
            WorkflowProgram::Graph { document } => {
                options.workflow_registration = None;
                options.graph_registration_binding = Some(registration.binding().map_err(
                    |error| CoreError::PolicyRejected {
                        reason: error.to_string(),
                    },
                )?);
                self.preview_keyless_start_execution_id(document, input, workflow_context, options)
            }
            WorkflowProgram::Extension { owner_key } => {
                self.workflow_extensions.validate_if_mounted(registration)?;
                let owner = WorkflowOwnerKey::new(owner_key.clone()).map_err(|error| {
                    CoreError::InvalidCommand {
                        reason: error.to_string(),
                    }
                })?;
                if self.workflow_extensions.get(&owner).is_none() {
                    return Err(CoreError::ExtensionUnavailable {
                        owner_key: owner.to_string(),
                    });
                }
                options.workflow_registration = Some(registration.clone());
                options
                    .metadata
                    .workflow_id
                    .clone_from(&registration.definition_id);
                options.metadata.version = registration.version.to_string();
                options.target = Some(InvocationTarget::WorkflowRun {
                    workflow_id: registration.definition_id.clone(),
                    version: registration.version,
                    scope: None,
                });
                let document = workflow_extension_runtime_document(registration);
                self.preview_keyless_start_execution_id(&document, input, workflow_context, options)
            }
        }
    }

    pub(crate) fn set_queue_capacity(&self, capacity: usize) {
        self.queue.set_capacity(capacity);
    }

    pub(crate) fn admission_gate(&self) -> &AdmissionGate {
        &self.admission_gate
    }

    pub(crate) fn plan_migration_pins(
        &self,
        definition: &WorkflowDocument,
        protocol: Option<PinnedProtocol>,
    ) -> Result<(ExecutionPins, Vec<MigrationBlocker>), CoreError> {
        ExecutionPinPlanner::new(self.registry.as_ref(), protocol).for_migration_target(definition)
    }

    pub(crate) fn now(&self) -> DateTime<Utc> {
        self.clock.now()
    }

    pub(crate) async fn validate_execution_pins(
        &self,
        view: &ExecutionView,
    ) -> Result<(), CoreError> {
        self.classify_execution_pins(view).await.map(|_| ())
    }

    async fn classify_execution_pins(
        &self,
        view: &ExecutionView,
    ) -> Result<Option<ExecutionPins>, CoreError> {
        let started = self.execution_platform.monotonic_now();
        SemanticDecisionCatalog::empty()
            .validate_negotiated(
                &view.feature_decision_catalog_digest,
                &view.feature_decision_snapshot,
            )
            .map_err(CoreError::from)?;
        if view.metadata.feature_decision_catalog_digest != view.feature_decision_catalog_digest {
            return Err(CoreError::FeatureDecisionConflict);
        }
        view.feature_decision_snapshot
            .validate()
            .map_err(CoreError::from)?;
        if let Some(authorization) = &self.ports.tenant_operator_authorization {
            authorization
                .authorize_execution(&view.metadata.scope, &view.pins)
                .await?;
        }
        if view.metadata.feature_decision_snapshot.fingerprint
            != view.feature_decision_snapshot.fingerprint
        {
            return Err(CoreError::FeatureDecisionConflict);
        }
        match view
            .program
            .as_ref()
            .map(|program| program.owner_key.as_str())
        {
            Some(owner_key) if owner_key != WorkflowOwnerKey::GRAPH => {
                self.validate_extension_execution_pins(view, owner_key)
                    .await?;
            }
            _ => {
                let binding =
                    view.pins
                        .definition
                        .as_ref()
                        .ok_or_else(|| CoreError::PolicyRejected {
                            reason: "execution has no complete 0.7 definition binding".into(),
                        })?;
                binding.scope.validate()?;
                let workflow_version = view.metadata.version.parse::<Version>().map_err(|_| {
                    CoreError::PolicyRejected {
                        reason: "execution workflow version is invalid".into(),
                    }
                })?;
                if binding.definition_id != view.definition.workflow.id
                    || binding.version != workflow_version
                {
                    return Err(CoreError::PolicyRejected {
                        reason: "execution definition binding identity mismatch".into(),
                    });
                }
                let registry_fingerprint =
                    self.registry.as_operator_registry().catalog_fingerprint();
                let expected = memoized_execution_pins(
                    binding.digest.as_str(),
                    &registry_fingerprint,
                    || {
                        let canonical = DocumentHash::canonical_definition_bytes(&view.definition)
                            .map_err(|error| CoreError::PolicyRejected {
                                reason: error.to_string(),
                            })?;
                        if binding.digest != DefinitionDigest::from_canonical_bytes(&canonical) {
                            return Err(CoreError::PolicyRejected {
                                reason: "execution definition digest mismatch".into(),
                            });
                        }
                        ExecutionPinPlanner::new(self.registry.as_ref(), view.pins.protocol.clone())
                            .for_definition(&view.definition)
                    },
                )?;

                let mut refresh_required = false;
                if expected.operators.len() != view.pins.operators.len() {
                    return Err(CoreError::PinnedDependencyMismatch {
                        dependency: "durable execution dependencies".into(),
                        operator: None,
                        pinned_version: None,
                        live_version: None,
                    });
                }
                for (kind, live) in &expected.operators {
                    let pinned = view.pins.operators.get(kind).ok_or_else(|| {
                        CoreError::PinnedDependencyMismatch {
                            dependency: "durable execution dependencies".into(),
                            operator: Some(kind.clone()),
                            pinned_version: Some("missing".into()),
                            live_version: Some(live.descriptor_version.clone()),
                        }
                    })?;
                    let schemas_accept_pinned =
                        accepts_all(&pinned.config_schema, &live.config_schema)
                            && accepts_all(&pinned.output_schema, &live.output_schema);
                    match pinned.compare(live, schemas_accept_pinned) {
                        OperatorPinCompatibility::Equal => {}
                        OperatorPinCompatibility::Compatible => refresh_required = true,
                        OperatorPinCompatibility::Incompatible => {
                            return Err(CoreError::PinnedDependencyMismatch {
                                dependency: format!("operator {kind}"),
                                operator: Some(kind.clone()),
                                pinned_version: Some(pinned.descriptor_version.clone()),
                                live_version: Some(live.descriptor_version.clone()),
                            });
                        }
                    }
                }

                if expected.packages.len() != view.pins.packages.len() {
                    return Err(CoreError::PinnedDependencyMismatch {
                        dependency: "durable execution package dependencies".into(),
                        operator: None,
                        pinned_version: None,
                        live_version: None,
                    });
                }
                for (package_id, live) in &expected.packages {
                    let Some(pinned) = view.pins.packages.get(package_id) else {
                        return Err(CoreError::PinnedDependencyMismatch {
                            dependency: "durable execution package dependencies".into(),
                            operator: None,
                            pinned_version: None,
                            live_version: None,
                        });
                    };
                    if pinned == live {
                        continue;
                    }
                    let metadata_matches = pinned.package_id == live.package_id
                        && pinned.lane == live.lane
                        && pinned.target_triple == live.target_triple
                        && pinned.protocol == live.protocol
                        && pinned.permissions_hash == live.permissions_hash
                        && pinned.provenance == live.provenance;
                    let has_operator = expected.operators.iter().any(|(kind, operator)| {
                        operator.package_id.as_deref() == Some(package_id.as_str())
                            && view.pins.operators.contains_key(kind)
                    });
                    if !metadata_matches || !has_operator {
                        return Err(CoreError::PinnedDependencyMismatch {
                            dependency: format!("package {package_id}"),
                            operator: None,
                            pinned_version: None,
                            live_version: None,
                        });
                    }
                    refresh_required = true;
                }

                if expected.definition_provenance != view.pins.definition_provenance
                    || expected.capabilities != view.pins.capabilities
                    || expected.providers != view.pins.providers
                    || expected.assets != view.pins.assets
                    || expected.deployment != view.pins.deployment
                {
                    return Err(CoreError::PinnedDependencyMismatch {
                        dependency: "durable execution dependencies".into(),
                        operator: None,
                        pinned_version: None,
                        live_version: None,
                    });
                }
                Metrics::pins_validation_observed(started.elapsed());
                if refresh_required {
                    let mut refreshed = expected.as_ref().clone();
                    refreshed.protocol.clone_from(&view.pins.protocol);
                    refreshed
                        .runtime_profile
                        .clone_from(&view.pins.runtime_profile);
                    refreshed.definition.clone_from(&view.pins.definition);
                    return Ok(Some(refreshed));
                }
            }
        }
        Ok(None)
    }

    async fn refresh_execution_pins(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        previous_pins: &ExecutionPins,
        refreshed_pins: ExecutionPins,
    ) -> Result<(), CoreError> {
        let transition_context = self.context_at_transition(context);
        let previous_pins = previous_pins.clone();
        let result = self
            .commit_with_lane(&transition_context, execution, move |current| {
                let previous_pins = previous_pins.clone();
                let refreshed_pins = refreshed_pins.clone();
                async move {
                    if current.pins == refreshed_pins {
                        return Ok(TxnOutcome::Noop {
                            snapshot: Box::new(current),
                            value: (),
                        });
                    }
                    if current.pins != previous_pins {
                        return Err(CoreError::ExecutionConflict);
                    }
                    let now = current.metadata.now.ok_or_else(|| {
                        CoreError::MissingTransitionTimestamp {
                            node: "execution".into(),
                            field: "now".into(),
                        }
                    })?;
                    let mut pin_digests = BTreeMap::new();
                    for (kind, live) in &refreshed_pins.operators {
                        if let Some(pinned) = previous_pins.operators.get(kind)
                            && pinned.identity_digest != live.identity_digest
                        {
                            pin_digests.insert(
                                format!("operator:{kind}"),
                                PinDigestChange {
                                    old: pinned.identity_digest.clone(),
                                    new: live.identity_digest.clone(),
                                },
                            );
                        }
                    }
                    for (package_id, live) in &refreshed_pins.packages {
                        if let Some(pinned) = previous_pins.packages.get(package_id) {
                            if pinned.artifact_digest != live.artifact_digest {
                                pin_digests.insert(
                                    format!("package-artifact:{package_id}"),
                                    PinDigestChange {
                                        old: pinned.artifact_digest.clone(),
                                        new: live.artifact_digest.clone(),
                                    },
                                );
                            }
                            if pinned.descriptor_digest != live.descriptor_digest {
                                pin_digests.insert(
                                    format!("package-descriptor:{package_id}"),
                                    PinDigestChange {
                                        old: pinned.descriptor_digest.clone(),
                                        new: live.descriptor_digest.clone(),
                                    },
                                );
                            }
                        }
                    }
                    let mut next = current.clone();
                    next.pins = refreshed_pins;
                    next.timeline_mut().push(TimelineEntry {
                        kind: EventKind::PinsRefreshed,
                        at: now,
                        pin_digests,
                        ..TimelineEntry::default()
                    });
                    next.revision = current.revision + 1;
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: next,
                        jobs: Vec::new(),
                        write: WriteMode::Lifecycle,
                        state_mutation: None,
                        value: (),
                    }))
                }
            })
            .await?;
        if result.committed {
            let snapshot = result.snapshot;
            let event_context = context.with_execution(&snapshot.execution, "", &snapshot.metadata);
            self.emit_event_with_definition(
                &event_context,
                &snapshot.execution,
                EventLocation {
                    revision: snapshot.revision,
                    node_id: None,
                },
                EventKind::PinsRefreshed,
                serde_json::to_value(snapshot.timeline.last().map(|entry| &entry.pin_digests))
                    .ok()
                    .and_then(|value| value.as_object().cloned())
                    .unwrap_or_default(),
                Some(&snapshot),
            )
            .await;
        }
        Ok(())
    }

    pub(crate) async fn repin_execution(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        expected_revision: i64,
    ) -> Result<ExecutionView, CoreError> {
        let baseline = self
            .load_for_delivery(context, execution)
            .await?
            .ok_or(CoreError::ExecutionNotFound)?;
        if baseline.revision != expected_revision {
            return Err(CoreError::ExecutionConflict);
        }
        if baseline.status != WorkflowStatus::Paused
            || !baseline.timeline.last().is_some_and(|entry| {
                entry.kind == EventKind::WorkflowPaused
                    && entry.error.as_ref().is_some_and(|error| {
                        matches!(
                            error.code,
                            ErrorCode::PinnedDependencyMismatch
                                | ErrorCode::PinnedDependencyUnavailable
                        )
                    })
            })
        {
            return Err(CoreError::PolicyRejected {
                reason: "execution re-pin requires a pause caused by a pinned dependency error"
                    .into(),
            });
        }

        let mut refreshed_pins =
            ExecutionPinPlanner::new(self.registry.as_ref(), baseline.pins.protocol.clone())
                .for_definition(&baseline.definition)?;
        refreshed_pins.definition = baseline.pins.definition.clone();
        refreshed_pins.definition_provenance = baseline.pins.definition_provenance.clone();
        refreshed_pins.runtime_profile = baseline.pins.runtime_profile.clone();
        refreshed_pins.deployment = baseline.pins.deployment.clone();
        if refreshed_pins == baseline.pins {
            return Err(CoreError::PolicyRejected {
                reason: "live registry produces no pin changes for this execution".into(),
            });
        }

        let previous_pins = baseline.pins.clone();
        let refreshed_for_commit = refreshed_pins.clone();
        let transition_context = self.context_at_transition(context);
        let result = self
            .commit_with_lane(&transition_context, execution, move |current| {
                let previous_pins = previous_pins.clone();
                let refreshed_pins = refreshed_for_commit.clone();
                async move {
                    if current.revision != expected_revision || current.pins != previous_pins {
                        return Err(CoreError::ExecutionConflict);
                    }
                    if current.status != WorkflowStatus::Paused
                        || !current.timeline.last().is_some_and(|entry| {
                            entry.kind == EventKind::WorkflowPaused
                                && entry.error.as_ref().is_some_and(|error| {
                                    matches!(
                                        error.code,
                                        ErrorCode::PinnedDependencyMismatch
                                            | ErrorCode::PinnedDependencyUnavailable
                                    )
                                })
                        })
                    {
                        return Err(CoreError::PolicyRejected { reason: "execution re-pin requires a pause caused by a pinned dependency error"
                                .into(), });
                    }
                    let now = current.metadata.now.ok_or_else(|| {
                        CoreError::MissingTransitionTimestamp {
                            node: "execution".into(),
                            field: "now".into(),
                        }
                    })?;
                    let mut pin_digests = BTreeMap::new();
                    let operator_kinds = previous_pins
                        .operators
                        .keys()
                        .chain(refreshed_pins.operators.keys())
                        .cloned()
                        .collect::<BTreeSet<_>>();
                    for kind in operator_kinds {
                        let old = previous_pins
                            .operators
                            .get(&kind)
                            .map(|pin| pin.identity_digest.as_str())
                            .unwrap_or_default();
                        let new = refreshed_pins
                            .operators
                            .get(&kind)
                            .map(|pin| pin.identity_digest.as_str())
                            .unwrap_or_default();
                        if old != new {
                            pin_digests.insert(
                                format!("operator:{kind}"),
                                PinDigestChange {
                                    old: old.to_owned(),
                                    new: new.to_owned(),
                                },
                            );
                        }
                    }
                    let package_ids = previous_pins
                        .packages
                        .keys()
                        .chain(refreshed_pins.packages.keys())
                        .cloned()
                        .collect::<BTreeSet<_>>();
                    for package_id in package_ids {
                        let old = previous_pins.packages.get(&package_id);
                        let new = refreshed_pins.packages.get(&package_id);
                        for (label, old_digest, new_digest) in [
                            (
                                "artifact",
                                old.map(|pin| pin.artifact_digest.as_str())
                                    .unwrap_or_default(),
                                new.map(|pin| pin.artifact_digest.as_str())
                                    .unwrap_or_default(),
                            ),
                            (
                                "descriptor",
                                old.map(|pin| pin.descriptor_digest.as_str())
                                    .unwrap_or_default(),
                                new.map(|pin| pin.descriptor_digest.as_str())
                                    .unwrap_or_default(),
                            ),
                        ] {
                            if old_digest != new_digest {
                                pin_digests.insert(
                                    format!("package-{label}:{package_id}"),
                                    PinDigestChange {
                                        old: old_digest.to_owned(),
                                        new: new_digest.to_owned(),
                                    },
                                );
                            }
                        }
                    }
                    let mut next = current.clone();
                    next.pins = refreshed_pins;
                    next.timeline_mut().push(TimelineEntry {
                        kind: EventKind::PinsRefreshed,
                        at: now,
                        pin_digests,
                        ..TimelineEntry::default()
                    });
                    next.revision = current.revision + 1;
                    Ok(TxnOutcome::commit(TxnMutation {
                        expected_revision: current.revision,
                        snapshot: next,
                        jobs: Vec::new(),
                        write: WriteMode::Lifecycle,
                        state_mutation: None,
                        value: (),
                    }))
                }
            })
            .await?;
        if result.committed {
            let snapshot = &result.snapshot;
            let event_context = context.with_execution(&snapshot.execution, "", &snapshot.metadata);
            self.emit_event_with_definition(
                &event_context,
                &snapshot.execution,
                EventLocation {
                    revision: snapshot.revision,
                    node_id: None,
                },
                EventKind::PinsRefreshed,
                serde_json::to_value(snapshot.timeline.last().map(|entry| &entry.pin_digests))
                    .ok()
                    .and_then(|value| value.as_object().cloned())
                    .unwrap_or_default(),
                Some(snapshot),
            )
            .await;
        }
        Ok(result.snapshot)
    }

    async fn validate_extension_execution_pins(
        &self,
        view: &ExecutionView,
        owner_key: &str,
    ) -> Result<(), CoreError> {
        use crate::domain::utils::Version;
        use crate::domain::workflow::VersionSelector;

        let program = view
            .program
            .as_ref()
            .ok_or_else(|| CoreError::PolicyRejected {
                reason: "extension execution has no program pin".into(),
            })?;
        let version = view.metadata.version.parse::<Version>().map_err(|_error| {
            CoreError::PolicyRejected {
                reason: format!(
                    "extension execution version is invalid: {error}",
                    error = "<redacted>"
                ),
            }
        })?;
        let record = self
            .store
            .lookup_workflow(
                &view.metadata.scope,
                &view.metadata.workflow_id,
                VersionSelector::Version(version),
            )
            .await?;
        let registration = record
            .ok_or_else(|| CoreError::PolicyRejected {
                reason: "pinned extension registration is missing".into(),
            })?
            .registration;
        registration.validate()?;
        if registration.program.owner_key() != owner_key
            || registration.scope != view.metadata.scope
            || registration.definition_id != view.metadata.workflow_id
            || registration.version.to_string() != view.metadata.version
            || registration.artifact.digest.to_string() != program.workflow_revision
        {
            return Err(CoreError::PolicyRejected {
                reason: "extension execution pin does not match its selected registration".into(),
            });
        }
        let binding = view
            .pins
            .definition
            .as_ref()
            .ok_or_else(|| CoreError::PolicyRejected {
                reason: "extension execution has no definition binding".into(),
            })?;
        let expected_binding =
            registration
                .binding()
                .map_err(|error| CoreError::PolicyRejected {
                    reason: error.to_string(),
                })?;
        if binding != &expected_binding {
            return Err(CoreError::PolicyRejected {
                reason: "extension execution definition binding does not match its registration"
                    .into(),
            });
        }
        let owner =
            WorkflowOwnerKey::new(owner_key).map_err(|error| CoreError::InvalidCommand {
                reason: error.to_string(),
            })?;
        if self.workflow_extensions.get(&owner).is_none() {
            return Err(CoreError::ExtensionUnavailable {
                owner_key: owner.to_string(),
            });
        }
        self.workflow_extensions
            .validate_if_mounted(&registration)?;
        Ok(())
    }

    pub(crate) fn node_runtime_for(&self, workflow_id: &str) -> NodeRuntime {
        let mut runtime = NodeRuntime::with_workflow_id(
            self.cache.clone(),
            self.ports.clone(),
            workflow_id.to_string(),
        )
        .with_execution_platform(Arc::clone(&self.execution_platform));
        runtime.registry = Some(self.registry.clone());
        runtime
    }

    pub(super) fn suspension_ports(&self) -> Result<SuspensionPorts<'_>, CoreError> {
        self.ports.suspension()
    }

    pub(super) fn durable_ports(&self) -> Result<DurablePorts<'_>, CoreError> {
        self.ports.durable()
    }

    pub(super) fn telemetry_ports(&self) -> Result<TelemetryPorts<'_>, CoreError> {
        self.ports.telemetry()
    }

    pub(crate) fn apply_workflow_metrics(&self, budgets: WorkflowMetricsBudgets) {
        self.ports.workflow_metrics.apply(budgets.clone());
        self.workflow_metrics.apply(budgets);
    }

    pub(crate) fn apply_telemetry_config(&self, enabled: bool, rate_basis_points: u16) {
        self.sampling.apply(enabled, rate_basis_points);
    }

    #[cfg(test)]
    pub(crate) fn telemetry_config_generation(&self) -> u64 {
        self.sampling.config_generation()
    }

    pub(super) fn execution_ports(&self) -> Result<ExecutionPorts<'_>, CoreError> {
        self.ports.execution()
    }

    pub(crate) fn new_planner_for_view(&self, view: &ExecutionView) -> Result<Planner, CoreError> {
        let setup_started = self.execution_platform.monotonic_now();
        let _setup_stage = PlannerSetupStage(setup_started);
        let compiled = self.compiled_workflow_for_view(view)?;
        let mut options = self.planner.clone();
        options.variables.clone_from(&(*view.variables));
        options.extensions_state = view.extensions_state.clone();
        options.config.clone_from(view.config.as_ref());
        options.execution = view.metadata.clone();
        let planner_started = self.execution_platform.monotonic_now();
        let mut planner = Planner::resume_from_timeline(
            &compiled,
            Arc::clone(&view.event),
            Arc::clone(&view.context),
            options,
            &view.timeline,
        )?;
        Metrics::planner_observed(planner_started.elapsed());
        planner.restore_skip_reasons(view.nodes.iter().filter_map(|(name, node)| {
            (node.status == NodeStatus::Skipped)
                .then(|| {
                    node.skip_reason
                        .clone()
                        .map(|reason| (name.clone(), reason))
                })
                .flatten()
        }));
        Ok(planner)
    }

    pub(crate) fn compiled_workflow_for_view(
        &self,
        view: &ExecutionView,
    ) -> Result<Arc<PlannedWorkflow>, CoreError> {
        let cache = ValidatedDocumentCache::global();
        let validated = if view.definition_hash.is_empty() {
            cache.get_or_validate(&view.definition, self.registry.as_operator_registry())
        } else {
            cache.get_or_validate_with_hash(
                &view.definition,
                &view.definition_hash,
                self.registry.as_operator_registry(),
            )
        }
        .map_err(|report| CoreError::Validation(Box::new(report)))?;
        if !view.definition_hash.is_empty()
            && view.definition_hash.as_ref() != validated.definition_hash()
        {
            return Err(CoreError::ExecutionConflict);
        }
        WorkflowCompiler::global().get_or_compile(&validated)
    }

    /// Hydrates referenced blob outputs into an owned view, returning the view itself when no
    /// output needs hydration so the caller never pays for a full copy on the common path.
    ///
    /// Collecting references serializes the whole definition, so it runs only when some output
    /// carries the blob marker.
    pub(crate) async fn materialize_owned_view_outputs(
        &self,
        context: &NodeContext,
        view: ExecutionView,
    ) -> Result<ExecutionView, CoreError> {
        let started = self.execution_platform.monotonic_now();
        if !view
            .nodes
            .values()
            .any(|node| node.output.contains_key(BLOB_MARKER))
        {
            Metrics::materialize_observed(started.elapsed());
            return Ok(view);
        }
        let referenced_nodes = referenced_blob_nodes(&view);
        let hydrated = match self
            .materialize_view_outputs_for_references(context, &view, &referenced_nodes)
            .await?
        {
            Cow::Borrowed(_) => None,
            Cow::Owned(hydrated) => Some(hydrated),
        };
        Ok(hydrated.unwrap_or(view))
    }

    pub(crate) async fn materialize_view_outputs_for_node(
        &self,
        context: &NodeContext,
        view: &ExecutionView,
        node: &NodeDefinition,
    ) -> Result<ExecutionView, CoreError> {
        let referenced_nodes = ReferenceSet::collect_node_output_refs_in_map(&node.input);
        self.materialize_view_outputs_for_references(context, view, &referenced_nodes)
            .await
            .map(Cow::into_owned)
    }

    pub(crate) async fn materialize_view_outputs_for_references<'view>(
        &self,
        context: &NodeContext,
        view: &'view ExecutionView,
        referenced_nodes: &BTreeSet<String>,
    ) -> Result<Cow<'view, ExecutionView>, CoreError> {
        let started = self.execution_platform.monotonic_now();
        if !view_has_blob_refs(view, referenced_nodes)? {
            Metrics::materialize_observed(started.elapsed());
            return Ok(Cow::Borrowed(view));
        }
        let durable = self.durable_ports()?;
        let config = durable.blob_offload();
        config.validate()?;
        if matches!(config.hydration_mode, BlobHydrationMode::KeysOnly) {
            validate_keys_only_hydration(view, referenced_nodes)?;
            return Ok(Cow::Owned(view.clone()));
        }
        let store = self.execution_ports()?.blob_store().ok_or_else(|| {
            CoreError::AdapterNotConfigured {
                adapter: "a BlobStorePort is required to read a persisted BlobRef".into(),
            }
        })?;
        let mut materialized = view.clone();
        let mut hydration = HydrationSession::default();
        for (name, node) in materialized.nodes_mut().iter_mut() {
            if !referenced_nodes.contains(name) {
                continue;
            }
            let value = Value::Object(node.output.as_ref().clone());
            node.output = BlobRef::json_object(
                &materialize_output_value_cached(store, context, &value, config, &mut hydration)
                    .await?,
            )?
            .into();
        }
        Ok(Cow::Owned(materialized))
    }

    pub(crate) async fn offload_snapshot(
        &self,
        context: &NodeContext,
        snapshot: &mut ExecutionView,
    ) -> Result<(), CoreError> {
        let durable = self.durable_ports()?;
        let config = durable.blob_offload();
        config.validate()?;
        if !config.enabled {
            return Ok(());
        }
        let store = self.execution_ports()?.blob_store().ok_or_else(|| {
            CoreError::AdapterNotConfigured {
                adapter: "BlobOffloadConfig.enabled requires a configured BlobStorePort".into(),
            }
        })?;

        for node in snapshot.nodes_mut().values_mut() {
            let value = Value::Object(node.output.as_ref().clone());
            node.output =
                BlobRef::json_object(&offload_output_value(store, context, &value, config).await?)?
                    .into();
        }
        Ok(())
    }

    #[cfg(test)]
    pub fn new(options: Options) -> Result<Self, CoreError> {
        Self::new_with_workflow_extensions(options, WorkflowExtensionRegistry::default())
    }

    #[cfg(test)]
    pub(crate) fn new_with_workflow_extensions(
        options: Options,
        workflow_extensions: WorkflowExtensionRegistry,
    ) -> Result<Self, CoreError> {
        Self::new_with_workflow_extensions_and_identity(
            options,
            workflow_extensions,
            &EngineIdentityOptions::default(),
        )
    }

    pub(crate) fn new_with_workflow_extensions_and_identity(
        options: Options,
        workflow_extensions: WorkflowExtensionRegistry,
        engine_identity: &EngineIdentityOptions,
    ) -> Result<Self, CoreError> {
        Self::new_with_workflow_extensions_and_platform(
            options,
            workflow_extensions,
            Arc::new(TokioPlatform),
            engine_identity,
        )
    }

    pub(crate) fn new_with_workflow_extensions_and_platform(
        options: Options,
        workflow_extensions: WorkflowExtensionRegistry,
        execution_platform: Arc<dyn ExecutionPlatform>,
        engine_identity: &EngineIdentityOptions,
    ) -> Result<Self, CoreError> {
        let clock = options.clock.unwrap_or_else(|| Arc::new(SystemClock));
        let id_gen = options
            .id_gen
            .unwrap_or_else(|| Arc::new(TestIdGen::default()));
        let engine_membership = options.ports.engine_membership();
        let engine_membership_safety_margin_percent =
            engine_identity.membership_safety_margin_percent();
        if engine_membership.is_some()
            && !(1..=80).contains(&engine_membership_safety_margin_percent)
        {
            return Err(CoreError::InvalidCommand {
                reason: "engine membership safety margin must be between 1 and 80 percent".into(),
            });
        }
        let process_boot_id = id_gen.new_id();
        let configured_owner_id = options.owner_id.trim().to_owned();
        let host_identity = if configured_owner_id.is_empty() {
            "engine".to_owned()
        } else {
            configured_owner_id.replace('/', "_")
        };
        let engine_instance_id = engine_membership
            .as_ref()
            .map(|_| format!("{host_identity}/{process_boot_id}"));
        let engine_registration = engine_instance_id.as_ref().map(|instance_id| {
            let mut capabilities = BTreeSet::new();
            capabilities.insert(ACTIVE_ACTIVE_ENGINE_CAPABILITY.to_owned());
            EngineRegistration {
                cluster_id: engine_identity.cluster_id().to_owned(),
                instance_id: instance_id.clone(),
                pod_uid: engine_identity.pod_uid().map(str::to_owned),
                process_boot_id: process_boot_id.clone(),
                engine_version: ENGINE_VERSION.into(),
                contract_digest: engine_identity.contract_digest().to_owned(),
                capabilities,
                claim_capacity: 1,
                registration_nonce: process_boot_id.clone(),
            }
        });
        let owner_id = engine_instance_id.clone().unwrap_or_else(|| {
            if configured_owner_id.is_empty() {
                "worker".into()
            } else {
                configured_owner_id
            }
        });
        let configured_claim_lease = if options.claim_lease.is_zero() {
            Duration::from_secs(30)
        } else {
            options.claim_lease
        };
        let claim_lease = if engine_membership.is_some() {
            configured_claim_lease.min(Duration::from_millis(DEFAULT_ENGINE_LEASE_MS))
        } else {
            configured_claim_lease
        };
        let sampling = SamplingState::new(
            options.ports.span_sampling_enabled,
            options.ports.span_sampling_rate_basis_points,
        );
        let admin_store = options.ports.connector::<HostAdminStoreConnectorKey>().ok();
        let workflow_metrics = WorkflowMetricsState::new(options.ports.workflow_metrics.snapshot());
        Ok(Self {
            store: options.store,
            queue: options.queue,
            registry: options.registry,
            cache: options.cache,
            clock: clock.clone(),
            execution_platform,
            id_gen,
            lane_registry: LaneRegistry::new(),
            ports: options.ports,
            sampling,
            workflow_metrics,
            claim_lease,
            owner_id,
            membership: EngineMembership {
                instance_id: engine_instance_id,
                registration: engine_registration,
                port: engine_membership,
                safety_margin_percent: engine_membership_safety_margin_percent,
                epoch: Arc::new(AtomicU64::new(0)),
                ready: Arc::new(AtomicBool::new(false)),
                authority_unavailable: Arc::new(AtomicBool::new(false)),
                lease: Arc::default(),
                drain_started: Arc::new(AsyncMutex::new(None)),
                start: Arc::new(AsyncMutex::new(())),
                lease_change: Arc::new(AsyncMutex::new(())),
                heartbeat_started: Arc::new(AtomicBool::new(false)),
                stop: CancellationToken::new(),
            },
            planner: options.planner,
            active_cancellations: Arc::new(ShardedMap::new()),
            active_claims: Arc::new(ShardedMap::new()),
            trigger_admissions: Arc::new(ShardedMap::new()),
            workflow_extensions,
            admission_gate: AdmissionGate::with_store(admin_store),
        })
    }

    pub async fn start(
        &self,
        context: &NodeContext,
        document: WorkflowDocument,
        input: JsonMap,
    ) -> Result<String, CoreError> {
        self.start_with_context(context, document, input, JsonMap::new())
            .await
    }

    pub async fn start_with_context(
        &self,
        context: &NodeContext,
        document: WorkflowDocument,
        input: JsonMap,
        workflow_context: JsonMap,
    ) -> Result<String, CoreError> {
        self.start_with_options(
            context,
            document,
            input,
            workflow_context,
            StartOptions::default(),
        )
        .await
    }

    pub(super) async fn ensure_profile_provider_health(
        &self,
        document: &WorkflowDocument,
    ) -> Result<(), CoreError> {
        let required_ports =
            RuntimePortSet::required_for_workflow(document, self.registry.as_operator_registry())?;
        self.ports
            .ensure_profile_provider_health(&required_ports)
            .await
    }

    pub async fn start_with_options(
        &self,
        context: &NodeContext,
        document: WorkflowDocument,
        input: JsonMap,
        workflow_context: JsonMap,
        options: StartOptions,
    ) -> Result<String, CoreError> {
        Ok(self
            .start_view_with_options(context, document, input, workflow_context, options)
            .await?
            .execution
            .execution_id
            .to_string())
    }

    pub async fn start_trigger_with_options(
        &self,
        context: &NodeContext,
        document: WorkflowDocument,
        trigger_id: &str,
        event: Value,
        workflow_context: JsonMap,
        options: StartOptions,
    ) -> Result<TriggerAdmissionReceipt, CoreError> {
        self.start_trigger_with_delivery_identity(
            TriggerDeliveryContext {
                context,
                trigger_id,
                event: &event,
                source_delivery_id: None,
            },
            document,
            workflow_context,
            options,
        )
        .await
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Trigger delivery keeps event, workflow context, source identity, and admission options explicit across authorization and durable admission."
    )]
    pub async fn start_trigger_with_source_delivery_id(
        &self,
        context: &NodeContext,
        document: WorkflowDocument,
        trigger_id: &str,
        event: Value,
        workflow_context: JsonMap,
        delivery_id: &str,
        options: StartOptions,
    ) -> Result<TriggerAdmissionReceipt, CoreError> {
        self.start_trigger_with_delivery_identity(
            TriggerDeliveryContext {
                context,
                trigger_id,
                event: &event,
                source_delivery_id: Some(delivery_id),
            },
            document,
            workflow_context,
            options,
        )
        .await
    }

    #[expect(
        clippy::expect_used,
        reason = "The derived trigger idempotency key is stored before it is read."
    )]
    fn resolve_trigger_invocation(
        document: &WorkflowDocument,
        trigger_id: &str,
        event: &Value,
        source_delivery_id: Option<&str>,
        options: &mut StartOptions,
    ) -> Result<ResolvedTriggerInvocation, CoreError> {
        let trigger = document
            .workflow
            .invocation_triggers
            .iter()
            .find(|trigger| trigger.id == trigger_id)
            .cloned()
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: format!("trigger not found: {trigger_id}"),
            })?;
        trigger.validate()?;
        let invocation = trigger
            .evaluate(event)?
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "trigger predicate did not match".into(),
            })?;
        match &invocation.target {
            InvocationTarget::WorkflowRun {
                workflow_id,
                version,
                ..
            } if *workflow_id == document.workflow.id && *version == document.api_version => {}
            target => {
                return Err(CoreError::UnsupportedTarget {
                    target: target.canonical(),
                });
            }
        }
        let input =
            invocation
                .input
                .as_object()
                .cloned()
                .ok_or_else(|| CoreError::InvalidCommand {
                    reason: "trigger input expression must produce an object".into(),
                })?;
        let idempotency_value = source_delivery_id.map_or_else(
            || invocation.idempotency,
            |delivery_id| format!("source-ingress:{delivery_id}"),
        );
        let idempotency_key =
            IdempotencyKey::new(idempotency_value).map_err(|error| CoreError::InvalidCommand {
                reason: error.to_string(),
            })?;
        options.idempotency = Idempotency::Key(idempotency_key);
        let candidate_id = IdempotencyKey::derive_execution_id_for_invocation(
            &invocation.target,
            &options.metadata.namespace,
            options
                .idempotency
                .key()
                .expect("trigger idempotency key is configured"),
        )?;
        let run_id = options
            .execution
            .as_ref()
            .map(|execution| execution.run_id.clone())
            .unwrap_or(RunId::new("run-0")?);
        let candidate = ExecutionRef::new(candidate_id, run_id)?;
        let mut admission_metadata = options.metadata.clone();
        admission_metadata.execution = candidate.clone();
        Ok(ResolvedTriggerInvocation {
            trigger,
            input,
            candidate,
            admission_metadata,
        })
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: trigger idempotency key is configured; flow-control port is configured."
    )]
    async fn start_trigger_with_delivery_identity(
        &self,
        delivery: TriggerDeliveryContext<'_>,
        document: WorkflowDocument,
        workflow_context: JsonMap,
        mut options: StartOptions,
    ) -> Result<TriggerAdmissionReceipt, CoreError> {
        let TriggerDeliveryContext {
            context,
            trigger_id,
            event,
            source_delivery_id,
        } = delivery;
        self.ensure_profile_provider_health(&document).await?;
        let _admission_permit = self
            .admission_gate
            .admit(&options.metadata.scope, &document.workflow.id, self.now())
            .await?;
        let ResolvedTriggerInvocation {
            trigger,
            input,
            candidate,
            admission_metadata,
        } = Self::resolve_trigger_invocation(
            &document,
            trigger_id,
            event,
            source_delivery_id,
            &mut options,
        )?;
        let flow_port = trigger
            .flow_control
            .as_ref()
            .map(|_| {
                self.durable_ports()?.flow_control().ok_or_else(|| {
                    CoreError::AdapterNotConfigured {
                        adapter: "FlowControlStorePort is required for flowControl".into(),
                    }
                })
            })
            .transpose()?;
        let flow_lease = if let Some(flow_control) = &trigger.flow_control {
            let request = flow_control::request(flow_control::FlowControlRequest {
                policy: flow_control,
                event,
                execution: &candidate,
                metadata: &admission_metadata,
                workflow_id: &document.workflow.id,
                directive_id: &format!("trigger:{}", trigger.id),
                payload: Some(json!({
                    "input": input.clone(),
                    "workflowContext": workflow_context.clone(),
                })),
                idempotency_key: options.idempotency.key().map(|key| key.as_str().to_owned()),
                now: self.clock.now(),
            })?;
            let admission_context = context.with_execution(&candidate, "", &admission_metadata);
            match flow_port
                .expect("flow-control port is configured")
                .admit(&admission_context, request)
                .await?
            {
                FlowControlAdmission::Granted {
                    lease, replaced, ..
                } => {
                    if let Some(previous) = replaced
                        && let Some(policy) = flow_control.singleton.as_ref()
                        && matches!(policy.mode, SingletonMode::Cancel)
                    {
                        self.cancel_active_execution(&previous.execution_id);
                        if let Err(error) = self
                            .cancel(
                                &admission_context,
                                &previous,
                                policy.reason.clone().unwrap_or_default(),
                            )
                            .await
                        {
                            flow_port
                                .expect("flow-control port is configured")
                                .release(&admission_context, lease.clone())
                                .await?;
                            return Err(error);
                        }
                    }
                    Some(lease)
                }
                FlowControlAdmission::Rejected { reason, .. } => {
                    return Err(CoreError::PolicyRejected { reason });
                }
                FlowControlAdmission::Skipped => {
                    return Ok(TriggerAdmissionReceipt {
                        execution: candidate,
                        outcome: TriggerAdmissionOutcome::Skipped,
                        replaced: None,
                        deferred_token: None,
                        wake_at: None,
                    });
                }
                FlowControlAdmission::Deferred { token, due_at, .. } => {
                    return Ok(TriggerAdmissionReceipt {
                        execution: candidate,
                        outcome: TriggerAdmissionOutcome::Deferred,
                        replaced: None,
                        deferred_token: Some(token),
                        wake_at: Some(due_at),
                    });
                }
            }
        } else {
            None
        };
        options.metadata = admission_metadata.clone();
        if let Some(lease) = &flow_lease {
            options.metadata.metadata.insert(
                "__flektor_flow_control_lease".into(),
                serde_json::to_value(lease).map_err(|error| CoreError::Store {
                    reason: error.to_string(),
                })?,
            );
        }
        let trigger_admission_key = trigger.admission_key().map(|key| {
            format!(
                "{}\0{}\0{}",
                options.metadata.namespace, options.metadata.environment, key
            )
        });
        let _admission_lane = match trigger_admission_key.as_deref() {
            Some(key) => Some(
                self.lane_registry
                    .acquire(&format!("trigger:{key}"))
                    .await?,
            ),
            None => None,
        };
        let workflow_id = document.workflow.id.clone();
        if let Some(key) = &trigger_admission_key {
            options.metadata.metadata.insert(
                "__flektor_trigger_admission_key".into(),
                Value::String(key.clone()),
            );
        }
        let previous = if let Some(admission_key) = trigger_admission_key.as_deref() {
            let previous = self
                .trigger_admissions
                .with_str(admission_key, |admissions| {
                    admissions
                        .get(admission_key)
                        .and_then(TriggerAdmissionState::active)
                        .cloned()
                })
                .map_err(|()| CoreError::Store {
                    reason: "trigger admission lock poisoned".into(),
                })?;
            match previous {
                Some(previous) if previous != candidate => Some(previous),
                Some(_) | None => self
                    .store
                    .list_executions(
                        context,
                        Some(&workflow_id),
                        &[
                            WorkflowStatus::Running.to_string(),
                            WorkflowStatus::Pausing.to_string(),
                            WorkflowStatus::Compensating.to_string(),
                        ],
                        256,
                    )
                    .await?
                    .into_iter()
                    .find(|view| {
                        view.execution != candidate
                            && view
                                .metadata
                                .metadata
                                .get("__flektor_trigger_admission_key")
                                == Some(&Value::String(admission_key.to_owned()))
                    })
                    .map(|view| view.execution),
            }
        } else {
            None
        };
        if let Some(previous) = &previous {
            self.cancel_active_execution(&previous.execution_id);
            let grace_ms = trigger
                .cancel_previous
                .as_ref()
                .map_or(0, |policy| policy.grace_ms);
            if grace_ms > 0 {
                self.execution_platform
                    .sleep(Duration::from_millis(grace_ms))
                    .await;
            }
            if let Err(error) = self
                .cancel(
                    context,
                    previous,
                    format!("cancel_previous trigger {trigger_id}"),
                )
                .await
            {
                if let Some(lease) = flow_lease {
                    let admission_context =
                        context.with_execution(&candidate, "", &admission_metadata);
                    flow_port
                        .expect("flow-control port is configured")
                        .release(&admission_context, lease)
                        .await?;
                }
                return Err(error);
            }
        }
        let execution_id = match self
            .start_with_options(context, document, input, workflow_context, options)
            .await
        {
            Ok(execution_id) => execution_id,
            Err(error) => {
                if let Some(lease) = flow_lease {
                    let admission_context =
                        context.with_execution(&candidate, "", &admission_metadata);
                    flow_port
                        .expect("flow-control port is configured")
                        .release(&admission_context, lease)
                        .await?;
                }
                return Err(error);
            }
        };
        let execution = ExecutionRef::new(execution_id.clone(), candidate.run_id.clone())?;
        if let Some(lease) = flow_lease.as_ref() {
            let admission_context = context.with_execution(&candidate, "", &admission_metadata);
            if let Err(error) = flow_port
                .expect("flow-control port is configured")
                .confirm(&admission_context, lease.clone())
                .await
            {
                let _ = self
                    .cancel(
                        &admission_context,
                        &execution,
                        "flow-control confirmation failed",
                    )
                    .await;
                flow_port
                    .expect("flow-control port is configured")
                    .release(&admission_context, lease.clone())
                    .await?;
                return Err(error);
            }
        }
        if let Some(admission_key) = trigger_admission_key {
            self.trigger_admissions
                .with_str(&admission_key, |admissions| {
                    admissions
                        .entry(admission_key.clone())
                        .or_default()
                        .admit(execution.clone())
                })
                .map_err(|()| CoreError::Store {
                    reason: "trigger admission lock poisoned".into(),
                })?;
        }
        Ok(TriggerAdmissionReceipt {
            execution,
            outcome: TriggerAdmissionOutcome::Active,
            replaced: previous,
            deferred_token: None,
            wake_at: None,
        })
    }

    pub async fn flush_debounced_trigger_with_options(
        &self,
        context: &NodeContext,
        document: WorkflowDocument,
        trigger_id: &str,
        token: &str,
        workflow_context: JsonMap,
        mut options: StartOptions,
    ) -> Result<Option<TriggerAdmissionReceipt>, CoreError> {
        let trigger = document
            .workflow
            .invocation_triggers
            .iter()
            .find(|trigger| trigger.id == trigger_id)
            .cloned()
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: format!("trigger not found: {trigger_id}"),
            })?;
        trigger.validate()?;
        if trigger
            .flow_control
            .as_ref()
            .and_then(|policy| policy.debounce.as_ref())
            .is_none()
        {
            return Err(CoreError::InvalidCommand {
                reason: "trigger does not declare debounce flow control".into(),
            });
        }
        let flow_port = self.durable_ports()?.flow_control().ok_or_else(|| {
            CoreError::AdapterNotConfigured {
                adapter: "FlowControlStorePort is required for flowControl".into(),
            }
        })?;
        let Some(admission) = flow_port
            .flush_debounce(context, token, self.clock.now())
            .await?
        else {
            return Ok(None);
        };
        let (lease, payload) = match admission {
            FlowControlAdmission::Granted { lease, payload, .. } => (lease, payload),
            FlowControlAdmission::Deferred {
                token,
                due_at,
                execution,
                ..
            } => {
                let execution = execution.ok_or_else(|| CoreError::Store {
                    reason: "debounce deferred admission has no execution".into(),
                })?;
                return Ok(Some(TriggerAdmissionReceipt {
                    execution,
                    outcome: TriggerAdmissionOutcome::Deferred,
                    replaced: None,
                    deferred_token: Some(token),
                    wake_at: Some(due_at),
                }));
            }
            FlowControlAdmission::Rejected { .. } | FlowControlAdmission::Skipped => {
                return Err(CoreError::InvalidCommand {
                    reason: "debounce flush returned an invalid admission".into(),
                });
            }
        };
        let idempotency_key = lease.idempotency_key.ok_or_else(|| CoreError::Store {
            reason: "debounce record has no idempotency key".into(),
        })?;
        let payload = payload.ok_or_else(|| CoreError::Store {
            reason: "debounce flush returned no payload".into(),
        })?;
        let (input, stored_context) = match payload {
            Value::Object(mut payload) if payload.contains_key("input") => {
                let input = payload
                    .remove("input")
                    .and_then(|value| value.as_object().cloned())
                    .ok_or_else(|| CoreError::InvalidCommand {
                        reason: "debounce input payload must be an object".into(),
                    })?;
                let stored_context = payload
                    .remove("workflowContext")
                    .and_then(|value| value.as_object().cloned())
                    .unwrap_or_default();
                (input, stored_context)
            }
            Value::Object(input) => (input, JsonMap::new()),
            _ => {
                return Err(CoreError::InvalidCommand {
                    reason: "debounce input payload must be an object".into(),
                });
            }
        };
        options.idempotency =
            Idempotency::Key(IdempotencyKey::new(idempotency_key).map_err(|error| {
                CoreError::InvalidCommand {
                    reason: error.to_string(),
                }
            })?);
        options.execution = Some(lease.execution.clone());
        let execution_id = self
            .start_with_options(
                context,
                document,
                input,
                if stored_context.is_empty() {
                    workflow_context
                } else {
                    stored_context
                },
                options,
            )
            .await?;
        Ok(Some(TriggerAdmissionReceipt {
            execution: ExecutionRef::new(execution_id, lease.execution.run_id)?,
            outcome: TriggerAdmissionOutcome::Active,
            replaced: None,
            deferred_token: None,
            wake_at: None,
        }))
    }

    pub(crate) async fn resolve_runtime_profile(
        &self,
        context: &NodeContext,
        definition: &WorkflowDocument,
        metadata: &ExecutionContext,
        caller: Option<&ProfileSelector>,
        pins: &ExecutionPins,
    ) -> Result<Option<RuntimeProfileBinding>, CoreError> {
        let Some(selector) =
            effective_selector(caller, definition.workflow.runtime_profile.as_ref())
        else {
            return Ok(None);
        };
        selector.validate()?;

        let profiles = self.durable_ports()?.runtime_profiles().ok_or_else(|| {
            CoreError::AdapterNotConfigured {
                adapter: format!(
                    "workflow requests runtime profile {} but no RuntimeProfilePort is configured",
                    selector.profile_id
                ),
            }
        })?;

        let binding = profiles
            .resolve(
                context,
                ProfileResolution {
                    selector: selector.clone(),
                    tenant: metadata.namespace.clone(),
                    namespace: metadata.environment.clone(),
                    workflow_id: definition.workflow.id.clone(),
                },
            )
            .await?;

        let deployment = pins
            .capabilities
            .keys()
            .filter_map(|capability| RuntimeCapability::parse(capability).ok())
            .collect::<RuntimeCapabilitySet>();

        validate_binding(
            &binding,
            &ProfileContext::new(metadata.namespace.clone(), metadata.environment.clone()),
            &deployment,
        )?;
        Ok(Some(binding))
    }

    pub(crate) async fn start_view_with_options(
        &self,
        context: &NodeContext,
        document: WorkflowDocument,
        input: JsonMap,
        workflow_context: JsonMap,
        options: StartOptions,
    ) -> Result<ExecutionView, CoreError> {
        Ok(self
            .start_receipt_with_options(context, document, input, workflow_context, options)
            .await?
            .view)
    }

    pub(crate) async fn start_receipt_with_options(
        &self,
        context: &NodeContext,
        document: WorkflowDocument,
        input: JsonMap,
        workflow_context: JsonMap,
        options: StartOptions,
    ) -> Result<InvocationReceipt, CoreError> {
        self.start_receipt_with_seed(context, document, input, workflow_context, options, None)
            .await
    }

    /// Starts a selected registration through the common durable runtime.
    ///
    /// Graph registrations use their owned document. Extension registrations use a neutral
    /// activation scaffold only for the shared execution view; their artifact and identity remain
    /// pinned to the registration and are dispatched to the exact mounted owner.
    pub(crate) async fn start_registered_workflow(
        &self,
        context: &NodeContext,
        registration: WorkflowRegistration,
        input: JsonMap,
        workflow_context: JsonMap,
        mut options: StartOptions,
    ) -> Result<InvocationReceipt, CoreError> {
        registration.validate()?;
        if matches!(&registration.program, WorkflowProgram::Graph { .. }) {
            options.workflow_registration = None;
            options.graph_registration_binding =
                Some(
                    registration
                        .binding()
                        .map_err(|error| CoreError::PolicyRejected {
                            reason: error.to_string(),
                        })?,
                );
            let WorkflowProgram::Graph { document } = registration.program else {
                return Err(CoreError::InvalidCommand {
                    reason: "validated graph registration program changed during start".into(),
                });
            };
            return boxed(|| {
                self.start_receipt_with_options(context, document, input, workflow_context, options)
            })
            .await;
        }
        let WorkflowProgram::Extension { owner_key } = &registration.program else {
            return Err(CoreError::InvalidCommand {
                reason: "validated workflow registration program was not selected".into(),
            });
        };
        self.workflow_extensions
            .validate_if_mounted(&registration)?;
        let owner = WorkflowOwnerKey::new(owner_key.clone()).map_err(|error| {
            CoreError::InvalidCommand {
                reason: error.to_string(),
            }
        })?;
        if self.workflow_extensions.get(&owner).is_none() {
            return Err(CoreError::ExtensionUnavailable {
                owner_key: owner.to_string(),
            });
        }
        options.workflow_registration = Some(registration.clone());
        options.metadata.workflow_id = registration.definition_id.clone();
        options.metadata.version = registration.version.to_string();
        options.target = Some(InvocationTarget::WorkflowRun {
            workflow_id: registration.definition_id.clone(),
            version: registration.version,
            scope: None,
        });
        boxed(|| {
            self.start_receipt_with_options(
                context,
                workflow_extension_runtime_document(&registration),
                input,
                workflow_context,
                options,
            )
        })
        .await
    }

    pub(crate) async fn load_existing_start_snapshot(
        &self,
        start_context: &NodeContext,
        execution: &ExecutionRef,
        idempotency: &Idempotency,
        feature_decision_catalog_digest: &FeatureDecisionCatalogDigest,
        feature_decision_snapshot: &FeatureDecisionSnapshot,
    ) -> Result<Option<ExecutionView>, CoreError> {
        if idempotency.key().is_some() {
            return Ok(None);
        }
        let Some(snapshot) = self.store.load(start_context, execution).await? else {
            return Ok(None);
        };
        if snapshot.feature_decision_catalog_digest != *feature_decision_catalog_digest
            || snapshot.feature_decision_snapshot != *feature_decision_snapshot
            || snapshot.metadata.feature_decision_catalog_digest != *feature_decision_catalog_digest
            || snapshot.metadata.feature_decision_snapshot.as_ref() != feature_decision_snapshot
        {
            Metrics::feature_decision_admission("conflict");
            Metrics::feature_decision_rejection("conflict");
            return Err(CoreError::FeatureDecisionConflict);
        }
        Ok(Some(snapshot))
    }

    pub(crate) async fn register_cancel_on_waits(
        &self,
        context: &NodeContext,
        snapshot: &ExecutionView,
    ) -> Result<(), CoreError> {
        let has_node_cancel_on = snapshot
            .definition
            .nodes
            .iter()
            .any(|node| node.cancel_on.is_some());
        let has_trigger_cancel_on = snapshot
            .definition
            .workflow
            .invocation_triggers
            .iter()
            .any(|trigger| trigger.cancel_on.is_some());
        if !has_node_cancel_on && !has_trigger_cancel_on {
            return Ok(());
        }
        let Some(events) = self.suspension_ports()?.events() else {
            return Err(CoreError::AdapterNotConfigured {
                adapter: "EventPort is required for cancelOn".into(),
            });
        };
        for node in &snapshot.definition.nodes {
            if let Some(cancel_on) = &node.cancel_on {
                events
                    .register_wait(
                        context,
                        None,
                        cancel_on_wait_request(snapshot, node, cancel_on),
                    )
                    .await?;
            }
        }
        for trigger in &snapshot.definition.workflow.invocation_triggers {
            if let Some(cancel_on) = &trigger.cancel_on {
                let node = cancel_on_trigger_node(&trigger.id, cancel_on);
                events
                    .register_wait(
                        context,
                        None,
                        cancel_on_wait_request(snapshot, &node, cancel_on),
                    )
                    .await?;
            }
        }
        Ok(())
    }

    pub(crate) fn plan_initial_jobs(
        &self,
        execution_metadata: &ExecutionContext,
        validated: &ValidatedDocument,
        planner: &Planner,
        initial: &[ScheduledNode],
        definition: &WorkflowDocument,
    ) -> Result<InitialJobs, CoreError> {
        if let Some(init) = definition.hooks.init.as_deref() {
            let (job, invocation_id) = self.hook_job_for(
                &HookJobScope {
                    execution: &execution_metadata.execution,
                    generation: 0,
                    definition_hash: validated.definition_hash(),
                    namespace: &execution_metadata.namespace,
                    environment: &execution_metadata.environment,
                },
                HookMoment::Init,
                init,
            )?;
            Ok((
                vec![job],
                BTreeMap::from([(HookMoment::Init.pending_key(), invocation_id)]),
                true,
            ))
        } else {
            let (jobs, pending) = self.jobs_for(
                &execution_metadata.execution,
                0,
                planner,
                initial,
                &execution_metadata.namespace,
                &execution_metadata.environment,
            )?;
            Ok((jobs, pending, false))
        }
    }

    pub(crate) async fn load_start_config(
        &self,
        start_context: &NodeContext,
        definition: &WorkflowDocument,
        profile_binding: &Option<RuntimeProfileBinding>,
    ) -> Result<JsonMap, CoreError> {
        let durable = self.durable_ports()?;
        match (profile_binding, durable.runtime_profiles()) {
            (Some(binding), Some(profiles)) => {
                profiles.config(start_context, &binding.effective).await
            }
            _ => match durable.config() {
                Some(provider) => provider.load(start_context, &definition.workflow.id).await,
                None => Ok(self.planner.config.clone()),
            },
        }
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: execution id generated by the engine is valid."
    )]
    pub(crate) fn finalize_start_metadata(
        start: &StartMetadataContext<'_>,
    ) -> Result<(ExecutionContext, ExecutionRef), CoreError> {
        let StartMetadataContext {
            options,
            id,
            definition,
            profile_binding,
            context,
            budget,
            max_timer_ms,
            start_at,
        } = *start;
        let mut execution_metadata = options.metadata.clone();
        execution_metadata.runtime_profile =
            profile_binding.map(|binding| binding.effective.clone());
        execution_metadata.workflow_timeout_at = None;
        if execution_metadata.workflow_id.is_empty() {
            execution_metadata
                .workflow_id
                .clone_from(&definition.workflow.id);
        }
        if execution_metadata.version.is_empty() {
            execution_metadata.version = definition.api_version.to_string();
        }
        let execution = if options.idempotency.key().is_some() {
            ExecutionRef::new(
                id,
                options.execution.as_ref().map_or_else(
                    || {
                        if execution_metadata.execution.run_id.is_empty() {
                            "run-0"
                        } else {
                            execution_metadata.execution.run_id.as_str()
                        }
                    },
                    |execution| execution.run_id.as_str(),
                ),
            )
            .expect("execution id generated by the engine is valid")
        } else {
            options.execution.clone().unwrap_or_else(|| {
                ExecutionRef::new(
                    id,
                    if execution_metadata.execution.run_id.is_empty() {
                        "run-0"
                    } else {
                        execution_metadata.execution.run_id.as_str()
                    },
                )
                .expect("execution id generated by the engine is valid")
            })
        };
        execution.validate()?;
        execution_metadata.execution = execution.clone();
        if execution_metadata.root_execution.is_none() {
            execution_metadata.root_execution = Some(execution.clone());
        }
        execution_metadata.validate()?;
        if execution_metadata.random_seed.is_none() {
            execution_metadata.random_seed = Some(DurableRng::derive_execution_seed(
                &execution_metadata.execution,
            ));
        }
        let trace = execution_metadata.trace_context();
        execution_metadata.set_trace_context(&trace);
        if execution_metadata.deadline_at.is_none() {
            execution_metadata.deadline_at = context.execution.deadline_at;
        }
        if execution_metadata.deadline_at.is_none()
            && let Some(window_ms) = definition
                .workflow
                .decision_budget_ms
                .or(budget.default_budget_ms)
            && let Some(window) = ChronoDuration::try_milliseconds(i64::from(window_ms))
        {
            execution_metadata.deadline_at = Some(context.now() + window);
        }
        if let Some(declared_timeout_ms) = definition.workflow.timeout_ms {
            if declared_timeout_ms == 0 || declared_timeout_ms > MAX_TIMER_MS {
                return Err(CoreError::InvalidCommand {
                    reason: "workflow.timeoutMs is outside the supported timer range".into(),
                });
            }
            if declared_timeout_ms > max_timer_ms {
                return Err(CoreError::InvalidCommand {
                    reason: "workflow.timeoutMs exceeds the Host maxTimerMs limit".into(),
                });
            }
            let timeout_ms = match options.timeout_ms {
                Some(requested) if requested > declared_timeout_ms => {
                    return Err(CoreError::InvalidCommand {
                        reason: "start timeoutMs cannot extend workflow.timeoutMs".into(),
                    });
                }
                Some(0) => {
                    return Err(CoreError::InvalidCommand {
                        reason: "start timeoutMs must be greater than zero".into(),
                    });
                }
                Some(requested) => requested,
                None => declared_timeout_ms,
            };
            if timeout_ms > max_timer_ms {
                return Err(CoreError::InvalidCommand {
                    reason: "start timeoutMs exceeds the Host maxTimerMs limit".into(),
                });
            }
            let timeout =
                ChronoDuration::try_milliseconds(i64::try_from(timeout_ms).map_err(|_| {
                    CoreError::InvalidCommand {
                        reason: "workflow.timeoutMs is outside the supported timer range".into(),
                    }
                })?)
                .ok_or_else(|| CoreError::InvalidCommand {
                    reason: "workflow.timeoutMs is outside the supported timer range".into(),
                })?;
            execution_metadata.workflow_timeout_at = Some(*start_at + timeout);
        } else if options.timeout_ms.is_some() {
            return Err(CoreError::InvalidCommand {
                reason: "start timeoutMs requires workflow.timeoutMs".into(),
            });
        }
        if execution_metadata.deadline_at.is_some()
            && execution_metadata.budget_reserve_ms.is_none()
        {
            execution_metadata.budget_reserve_ms = Some(budget.reserve_ms);
        }
        Ok((execution_metadata, execution))
    }

    pub(crate) async fn schedule_workflow_timeout(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        deadline: DateTime<Utc>,
    ) -> Result<(), CoreError> {
        let scheduler =
            self.ports
                .scheduler
                .as_deref()
                .ok_or_else(|| CoreError::AdapterNotConfigured {
                    adapter: "SchedulerAdapter for workflow timeout".into(),
                })?;
        let node = NodeDefinition {
            id: WORKFLOW_TIMEOUT_NODE_ID.into(),
            operation: Operation::End,
            type_declared: true,
            ..NodeDefinition::default()
        };
        scheduler
            .schedule(
                context,
                None,
                ScheduleRequest {
                    execution: execution.clone(),
                    invocation_id: format!("execution-timeout:{}", execution.run_id),
                    node_id: WORKFLOW_TIMEOUT_NODE_ID.into(),
                    node,
                    wake_at: deadline,
                    payload: JsonMap::from_iter([(
                        WORKFLOW_TIMEOUT_MARKER.into(),
                        Value::Bool(true),
                    )]),
                },
            )
            .await?;
        Ok(())
    }

    pub(crate) async fn emit_start_events(
        &self,
        start_context: &NodeContext,
        committed_snapshot: &ExecutionView,
        initial: Vec<ScheduledNode>,
        initial_skips: &[SkippedNode],
    ) {
        self.emit_event_with_definition(
            start_context,
            &committed_snapshot.metadata.execution,
            EventLocation {
                revision: committed_snapshot.revision,
                node_id: None,
            },
            EventKind::WorkflowStarted,
            JsonMap::new(),
            Some(committed_snapshot),
        )
        .await;
        for scheduled in initial {
            if let Some(invocation_id) = committed_snapshot
                .pending_invocations
                .get(&scheduled.spec.id)
            {
                let node_context = start_context.with_execution(
                    &committed_snapshot.metadata.execution,
                    invocation_id,
                    &committed_snapshot.metadata,
                );
                self.emit_event_with_definition(
                    &node_context,
                    &committed_snapshot.metadata.execution,
                    EventLocation {
                        revision: committed_snapshot.revision,
                        node_id: Some(&scheduled.spec.id),
                    },
                    EventKind::NodeStarted,
                    JsonMap::new(),
                    Some(committed_snapshot),
                )
                .await;
            }
        }
        if let Some(init) = committed_snapshot.definition.hooks.init.as_deref()
            && let Some(invocation_id) = committed_snapshot
                .pending_invocations
                .get(&HookMoment::Init.pending_key())
        {
            let node_context = start_context.with_execution(
                &committed_snapshot.metadata.execution,
                invocation_id,
                &committed_snapshot.metadata,
            );
            self.emit_event_with_definition(
                &node_context,
                &committed_snapshot.metadata.execution,
                EventLocation {
                    revision: committed_snapshot.revision,
                    node_id: Some(&HookMoment::Init.node_id(&init.id)),
                },
                EventKind::NodeStarted,
                JsonMap::from_iter([("hook".into(), Value::String("init".into()))]),
                Some(committed_snapshot),
            )
            .await;
        }
        for skipped in initial_skips {
            if let Some(node) = committed_snapshot.definition.node(&skipped.name) {
                record_node_skipped(&node.operation, self.registry.as_ref());
            }
            let node_context = start_context.with_execution(
                &committed_snapshot.metadata.execution,
                "",
                &committed_snapshot.metadata,
            );
            self.emit_event_with_definition(
                &node_context,
                &committed_snapshot.metadata.execution,
                EventLocation {
                    revision: committed_snapshot.revision,
                    node_id: Some(&skipped.name),
                },
                EventKind::NodeSkipped,
                serde_json::to_value(&skipped.reason)
                    .ok()
                    .and_then(|value| value.as_object().cloned())
                    .unwrap_or_default(),
                Some(committed_snapshot),
            )
            .await;
        }
    }

    /// Settles a job whose parent or pinned dependencies do not let it run.
    async fn admit_delivery(
        &self,
        context: &NodeContext,
        job: &Job,
    ) -> Result<Admission, CoreError> {
        let mut preloaded = None;
        if !matches!(job.kind, JobKind::WorkflowCallCancellation)
            && let Some(snapshot) = self.load_for_delivery(context, &job.execution).await?
        {
            if let Some(parent_execution) = &snapshot.metadata.parent_execution {
                let parent = self
                    .load_for_delivery(context, parent_execution)
                    .await?
                    .ok_or(CoreError::ExecutionNotFound)?;
                if parent.control.cancellation_requested
                    || parent.status == WorkflowStatus::Cancelled
                {
                    let reason = if parent.control.cancellation_reason.is_empty() {
                        "workflow-call parent was cancelled"
                    } else {
                        parent.control.cancellation_reason.as_str()
                    };
                    self.cancel(context, &job.execution, reason).await?;
                    return Ok(Admission::Settled);
                }
            }
            match self.classify_execution_pins(&snapshot).await {
                Ok(Some(refreshed_pins)) => {
                    self.refresh_execution_pins(
                        context,
                        &job.execution,
                        &snapshot.pins,
                        refreshed_pins,
                    )
                    .await?;
                }
                Ok(None) => preloaded = Some(snapshot),
                Err(error) => {
                    if matches!(
                        error,
                        CoreError::PinnedDependencyUnavailable { .. }
                            | CoreError::PinnedDependencyMismatch { .. }
                    ) {
                        self.pause_for_dependency_error(context, &job.execution, &error)
                            .await?;
                        return Ok(Admission::Settled);
                    }
                    return Err(error);
                }
            }
        }
        Ok(Admission::Dispatch(preloaded))
    }

    pub async fn handle_job(&self, context: &NodeContext, job: Job) -> Result<(), CoreError> {
        if matches!(
            &job.kind,
            JobKind::Wake { payload, .. }
                if payload.event.get(WORKFLOW_TIMEOUT_MARKER) == Some(&Value::Bool(true))
        ) {
            return boxed(|| self.handle_workflow_timeout(context, &job.execution)).await;
        }
        let preloaded = match self.admit_delivery(context, &job).await? {
            Admission::Dispatch(preloaded) => preloaded,
            Admission::Settled => return Ok(()),
        };
        let kind = job.kind.clone();
        match kind {
            JobKind::Wake { reason, payload } => {
                let moment = match &preloaded {
                    Some(snapshot) => snapshot.hook_moment_for_invocation(&job.invocation_id),
                    None => self
                        .store
                        .load(context, &job.execution)
                        .await?
                        .and_then(|snapshot| {
                            snapshot.hook_moment_for_invocation(&job.invocation_id)
                        }),
                };
                if let Some(moment) = moment {
                    return boxed(|| self.handle_hook_wake(context, job, moment, reason, payload))
                        .await;
                }
                boxed(|| self.handle_wake(context, job, reason, payload)).await
            }
            JobKind::ExtensionWake { .. } => {
                boxed(|| self.handle_run_from(context, job, preloaded)).await
            }
            JobKind::CancelOn { payload } => {
                boxed(|| self.handle_cancel_on(context, job, payload)).await
            }
            JobKind::ControlStep { .. } => boxed(|| self.handle_control_step(context, job)).await,
            JobKind::StreamCoordinator { .. } => {
                boxed(|| self.handle_stream_coordinator(context, job)).await
            }
            JobKind::StreamWindow { .. } => boxed(|| self.handle_stream_window(context, job)).await,
            JobKind::Hook { .. } => boxed(|| self.handle_hook_run(context, job)).await,
            JobKind::Run | JobKind::Compensate { .. } => {
                boxed(|| self.handle_run_from(context, job, preloaded)).await
            }
            JobKind::WorkflowCallCancellation => {
                boxed(|| self.handle_workflow_call_cancellation_job(context, &job)).await
            }
            JobKind::PublishEvent => boxed(|| self.handle_publish_event(context, job)).await,
        }
    }

    async fn handle_workflow_timeout(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<(), CoreError> {
        let Some(snapshot) = self.store.load(context, execution).await? else {
            return Ok(());
        };
        if !snapshot.status.is_terminal()
            && snapshot
                .metadata
                .workflow_timeout_at
                .is_some_and(|deadline| deadline <= self.clock.now())
        {
            self.cancel(context, execution, "EXECUTION_TIMEOUT").await?;
        }
        Ok(())
    }

    pub(crate) async fn handle_publish_event(
        &self,
        context: &NodeContext,
        job: Job,
    ) -> Result<(), CoreError> {
        let intent = serde_json::from_value::<PublishEventIntent>(Value::Object(job.node.input))
            .map_err(|_error| CoreError::InvalidCommand {
                reason: format!("invalid publication intent: {error}", error = "<redacted>"),
            })?;
        intent.validate()?;
        let sink = self.ports.publication_sink.as_deref().ok_or_else(|| {
            CoreError::AdapterNotConfigured {
                adapter: "publication sink".into(),
            }
        })?;
        sink.publish(context, intent).await
    }

    pub(crate) async fn handle_cancel_on(
        &self,
        context: &NodeContext,
        job: Job,
        payload: WakePayload,
    ) -> Result<(), CoreError> {
        let snapshot = self
            .store
            .load(context, &job.execution)
            .await?
            .ok_or(CoreError::ExecutionNotFound)?;
        if !job.is_current_in(&snapshot) || !event_wake_matches(&job, &payload)? {
            return Ok(());
        }
        let event_name = payload.event_name.unwrap_or_else(|| "event".into());
        self.cancel(
            context,
            &job.execution,
            format!("cancelOn event {event_name}"),
        )
        .await?;
        Ok(())
    }
}

pub(crate) fn apply_pending_statuses(
    statuses: &mut HashMap<String, NodeStatus>,
    initial: &[ScheduledNode],
    has_init_hook: bool,
) {
    if !has_init_hook {
        return;
    }
    for scheduled in initial {
        statuses.insert(scheduled.spec.id.clone(), NodeStatus::Pending);
    }
}

pub(crate) fn build_start_timeline(
    initial: &[ScheduledNode],
    initial_skips: &[SkippedNode],
    started_at: DateTime<Utc>,
    definition: &WorkflowDocument,
) -> Timeline {
    let mut timeline = Timeline::from(vec![TimelineEntry {
        kind: EventKind::WorkflowStarted,
        at: started_at,
        ..TimelineEntry::default()
    }]);
    timeline.extend(initial_skips.iter().map(|skipped| TimelineEntry {
        kind: EventKind::NodeSkipped,
        node_id: skipped.name.clone(),
        at: started_at,
        terminal_status: NodeStatus::Skipped.to_string(),
        skip_reason: Some(skipped.reason.clone()),
        ..TimelineEntry::default()
    }));
    if definition.hooks.init.is_none() {
        timeline.append_node_starts(initial, started_at, 0);
    } else if let Some(init) = definition.hooks.init.as_deref() {
        timeline.push(TimelineEntry {
            kind: EventKind::NodeStarted,
            node_id: HookMoment::Init.node_id(&init.id),
            at: started_at,
            ..TimelineEntry::default()
        });
    }
    timeline
}

pub(crate) fn validate_start_input(
    validated: &ValidatedDocument,
    input: JsonMap,
    options: &StartOptions,
) -> Result<JsonMap, CoreError> {
    let Some(validator) = validated.input_validator() else {
        return Ok(input);
    };
    let mode = schema_mode(&options.metadata);
    let canonical = validator
        .coerce_and_validate_with_mode(&Value::Object(input), mode)
        .map_err(|error| invalid_input_error(&error))?;
    canonical.as_object().cloned().ok_or_else(|| {
        invalid_input_error(&SchemaViolation {
            pointer: String::new(),
            rule: "type",
            detail: "workflow input must be an object".into(),
        })
    })
}

pub(crate) fn derive_start_identity(
    _id_gen: &dyn IdGenerator,
    options: &StartOptions,
    invocation_target: &InvocationTarget,
    request_payload: &Value,
    definition_hash: &str,
    profile_binding: &Option<RuntimeProfileBinding>,
) -> Result<(Option<RequestFingerprint>, String), CoreError> {
    let idempotency = &options.idempotency;
    let target = invocation_target.canonical();
    let profile_fingerprints = profile_binding
        .as_ref()
        .map(|binding| {
            Ok::<_, CoreError>((binding.identity_fingerprint()?, binding.effective.version))
        })
        .transpose()?;
    let feature_decision_snapshot_fingerprint = &options.feature_decision_snapshot.fingerprint;
    let feature_decision_catalog_digest = options.feature_decision_catalog_digest.as_str();
    let fingerprint = options
        .fingerprint
        .as_ref()
        .map(|provided| {
            RequestFingerprint::of(
                &target,
                &options.metadata.namespace,
                &serde_json::json!({
                    "providedFingerprint": provided.as_str(),
                    "featureDecisionCatalogDigest": feature_decision_catalog_digest,
                    "featureDecisionSnapshotFingerprint": feature_decision_snapshot_fingerprint,
                }),
            )
        })
        .or_else(|| {
            idempotency.key().map(|_| {
                RequestFingerprint::for_identity(
                    &RequestIdentity::new(&target, &options.metadata.namespace, request_payload)
                        .with_definition_hash(definition_hash)
                        .with_profile(profile_fingerprints.as_ref().map(
                            |(fingerprint, version)| ProfileIdentity {
                                fingerprint: fingerprint.as_str(),
                                version: *version,
                            },
                        )),
                )
            })
        });
    let id = if let Some(key) = idempotency.key() {
        IdempotencyKey::derive_execution_id_for_invocation(
            invocation_target,
            &options.metadata.namespace,
            key,
        )?
    } else if let Some(execution) = options
        .execution
        .as_ref()
        .map(|execution| execution.execution_id.as_str())
        .filter(|value| !value.trim().is_empty())
    {
        execution.to_owned()
    } else {
        derive_keyless_execution_id(
            invocation_target,
            &options.metadata.namespace,
            request_payload,
            feature_decision_catalog_digest,
            feature_decision_snapshot_fingerprint,
            options.keyless_bucket_count,
            options.keyless_bucket,
        )?
    };
    let fingerprint = fingerprint.or_else(|| {
        (idempotency.key().is_none() && options.execution.is_none()).then(|| {
            let input = request_payload.get("input").unwrap_or(request_payload);
            RequestFingerprint::of(
                &target,
                &options.metadata.namespace,
                &serde_json::json!({
                    "input": input,
                    "featureDecisionCatalogDigest": feature_decision_catalog_digest,
                    "featureDecisionSnapshotFingerprint": feature_decision_snapshot_fingerprint,
                }),
            )
        })
    });
    Ok((fingerprint, id))
}

pub(crate) fn derive_keyless_execution_id(
    invocation_target: &InvocationTarget,
    namespace: &str,
    request_payload: &Value,
    feature_decision_catalog_digest: &str,
    feature_decision_snapshot_fingerprint: &str,
    keyless_bucket_count: Option<u16>,
    keyless_bucket: Option<u16>,
) -> Result<String, CoreError> {
    if keyless_bucket_count == Some(0) {
        return Err(CoreError::InvalidCommand {
            reason: "keyless bucket count must be greater than zero".into(),
        });
    }
    let input = request_payload.get("input").unwrap_or(request_payload);
    let identity_input = serde_json::json!({
        "input": input,
        "featureDecisionCatalogDigest": feature_decision_catalog_digest,
        "featureDecisionSnapshotFingerprint": feature_decision_snapshot_fingerprint,
    });
    Ok(IdempotencyKey::derive_keyless_execution_id(
        &invocation_target.canonical(),
        namespace,
        &identity_input,
        keyless_bucket_count,
        keyless_bucket,
    ))
}

pub(crate) fn start_view_status(
    has_init_hook: bool,
    initial_is_empty: bool,
    planner: &Planner,
) -> WorkflowStatus {
    if has_init_hook {
        WorkflowStatus::Running
    } else if initial_is_empty {
        planner.workflow_status_public()
    } else {
        WorkflowStatus::Running
    }
}

pub(crate) struct StartAdmission<'a> {
    pub(super) idempotency: &'a Idempotency,
    pub(super) fingerprint: Option<RequestFingerprint>,
    pub(super) idempotency_expires_at: Option<DateTime<Utc>>,
}

pub(crate) struct StartEvents {
    pub(super) initial: Vec<ScheduledNode>,
    pub(super) initial_skips: Vec<SkippedNode>,
}

pub(crate) async fn commit_start_view(
    engine: &Engine,
    start_context: &NodeContext,
    snapshot: &ExecutionView,
    jobs: Vec<Job>,
    admission: &StartAdmission<'_>,
    events: StartEvents,
) -> Result<InvocationReceipt, CoreError> {
    let committed = engine
        .store
        .start(
            start_context,
            StartRequest {
                view: snapshot.clone(),
                jobs,
                idempotency: admission.idempotency.clone(),
                fingerprint: admission.fingerprint.clone(),
                idempotency_expires_at: admission.idempotency_expires_at,
                restart: None,
            },
        )
        .await?;
    let outcome = committed.outcome;
    let created = matches!(&outcome, InvocationOutcome::Created);
    let committed_snapshot = match &outcome {
        InvocationOutcome::Conflict { existing } => {
            return Err(CoreError::IdempotencyConflict {
                execution_id: committed.execution.execution_id.to_string(),
                existing: existing.to_string(),
                received: admission
                    .fingerprint
                    .as_ref()
                    .map_or_else(|| "missing".into(), ToString::to_string),
            });
        }
        InvocationOutcome::Created | InvocationOutcome::Deduplicated => committed.view,
    };
    if created {
        engine
            .register_cancel_on_waits(start_context, &committed_snapshot)
            .await?;
        engine
            .emit_start_events(
                start_context,
                &committed_snapshot,
                events.initial,
                &events.initial_skips,
            )
            .await;
        if !committed_snapshot.status.is_terminal()
            && let Some(deadline) = committed_snapshot.metadata.workflow_timeout_at
        {
            engine
                .schedule_workflow_timeout(start_context, &committed_snapshot.execution, deadline)
                .await?;
        }
    }
    Ok(InvocationReceipt {
        execution: committed.execution,
        outcome,
        view: committed_snapshot,
    })
}

pub(crate) fn referenced_blob_nodes(view: &ExecutionView) -> BTreeSet<String> {
    let mut nodes = BTreeSet::new();
    if let Some(response_node) = &view.definition.workflow.response_node {
        nodes.insert(response_node.clone());
    }
    for node in &view.definition.nodes {
        if matches!(&node.operation, Operation::End) {
            nodes.insert(node.id.clone());
        }
        if let Ok(value) = serde_json::to_value(node) {
            nodes.extend(ReferenceSet::collect_node_output_refs(&value));
        }
    }
    nodes
}

pub(crate) fn collect_artifact_refs(value: &Value, references: &mut Vec<ArtifactRef>) {
    if let Some(values) = value.as_object() {
        collect_artifact_refs_in_map(values, references);
        return;
    }
    match value {
        Value::Array(values) => {
            for value in values {
                collect_artifact_refs(value, references);
            }
        }
        Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) | Value::Object(_) => {}
    }
}

pub(crate) fn collect_artifact_refs_in_map(values: &JsonMap, references: &mut Vec<ArtifactRef>) {
    if values.contains_key("artifactId")
        && let Ok(reference) = ArtifactRef::deserialize(values)
        && reference.validate().is_ok()
    {
        references.push(reference);
        return;
    }
    for value in values.values() {
        collect_artifact_refs(value, references);
    }
}

pub(crate) fn artifact_refs_in_snapshot(snapshot: &ExecutionView) -> Vec<ArtifactRef> {
    let started = MonotonicInstant::now();
    let mut references = Vec::new();
    for node in snapshot.nodes.values() {
        collect_artifact_refs_in_map(&node.output, &mut references);
    }
    Metrics::artifact_scan_observed(started.elapsed());
    references
}

pub(crate) async fn attach_artifact_provenance(
    store: &dyn ArtifactStorePort,
    context: &NodeContext,
    snapshot: &mut ExecutionView,
) -> Result<(), CoreError> {
    let previous = snapshot
        .state
        .get(STATE_ARTIFACT_PROVENANCE)
        .cloned()
        .map(|value| {
            serde_json::from_value::<Vec<ExecutionArtifactProvenance>>(value).map_err(|_error| {
                CoreError::InvalidCommand {
                    reason: format!(
                        "artifact provenance state is invalid: {error}",
                        error = "<redacted>"
                    ),
                }
            })
        })
        .transpose()?
        .unwrap_or_default();
    let mut previous = previous
        .into_iter()
        .map(|record| {
            record.validate()?;
            Ok((
                artifact_provenance_key(&record.activity, &record.artifact_ref),
                record,
            ))
        })
        .collect::<Result<BTreeMap<_, _>, CoreError>>()?;
    let mut records = BTreeMap::new();
    for (node_id, node) in snapshot.nodes.iter() {
        let activity = ActivityRef {
            execution: snapshot.execution.clone(),
            node_id: node_id.clone(),
            attempt: node.attempts.max(0) as u32,
        };
        let mut references = Vec::new();
        collect_artifact_refs_in_map(&node.output, &mut references);
        let mut seen = BTreeSet::new();
        for reference in references {
            if !seen.insert(reference.artifact_id.clone()) {
                continue;
            }
            let key = artifact_provenance_key(&activity, &reference);
            if let Some(record) = previous.remove(&key) {
                if record.artifact_ref != reference {
                    return Err(CoreError::Message {
                        message: format!(
                            "artifact reference changed for provenance key {key}",
                            key = "<redacted>"
                        ),
                    });
                }
                records.insert(key, record);
                continue;
            }
            let digest = store.content_digest(context, &reference).await?;
            let record = ExecutionArtifactProvenance {
                artifact_ref: reference,
                digest,
                activity: activity.clone(),
                definition_provenance: snapshot
                    .pins
                    .definition_provenance
                    .clone()
                    .unwrap_or_else(DefinitionProvenance::local),
            };
            record.validate()?;
            records.insert(key, record);
        }
    }
    if records.is_empty() {
        snapshot.state.remove(STATE_ARTIFACT_PROVENANCE);
    } else {
        let values = records
            .into_values()
            .map(|record| {
                serde_json::to_value(record).map_err(|error| CoreError::Message {
                    message: error.to_string(),
                })
            })
            .collect::<Result<Vec<_>, _>>()?;
        snapshot
            .state
            .insert(STATE_ARTIFACT_PROVENANCE.into(), Value::Array(values));
    }
    Ok(())
}

fn artifact_provenance_key(activity: &ActivityRef, reference: &ArtifactRef) -> String {
    format!(
        "{}:{}:{}:{}",
        activity.execution.canonical(),
        activity.node_id,
        activity.attempt,
        reference.artifact_id
    )
}

pub(crate) fn view_has_blob_refs(
    view: &ExecutionView,
    referenced_nodes: &BTreeSet<String>,
) -> Result<bool, CoreError> {
    for (name, node) in view.nodes.iter() {
        if !referenced_nodes.contains(name) {
            continue;
        }
        if blob_ref_from_map(&node.output)?.is_some() {
            return Ok(true);
        }
    }
    Ok(false)
}

fn blob_ref_from_map(values: &JsonMap) -> Result<Option<BlobRef>, CoreError> {
    match values.get(BLOB_MARKER) {
        None | Some(Value::Bool(false)) => Ok(None),
        Some(Value::Bool(true)) => {
            let reference = BlobRef::deserialize(values).map_err(|_error| CoreError::Blob {
                reason: format!("invalid blob reference: {error}", error = "<redacted>"),
            })?;
            reference.validate()?;
            Ok(Some(reference))
        }
        Some(_) => Err(CoreError::Blob {
            reason: "__flektor_blob__ must be a boolean".into(),
        }),
    }
}

pub(crate) fn validate_keys_only_hydration(
    view: &ExecutionView,
    referenced_nodes: &BTreeSet<String>,
) -> Result<(), CoreError> {
    if view_has_blob_refs(view, referenced_nodes)? {
        return Err(CoreError::Blob {
            reason: "keys_only hydration cannot resolve a referenced BlobRef; \
             use eager or bounded hydration"
                .into(),
        });
    }
    Ok(())
}

pub async fn offload_output_value(
    store: &dyn BlobStorePort,
    context: &NodeContext,
    value: &Value,
    config: &BlobOffloadConfig,
) -> Result<Value, CoreError> {
    if BlobRef::from_value(value)?.is_some() {
        return Ok(value.clone());
    }
    let bytes = BlobRef::serialize_json(value)?;
    if bytes.len() < config.threshold_bytes {
        return Ok(value.clone());
    }
    if json_depth(value) > config.max_depth {
        return Err(CoreError::Blob {
            reason: format!(
                "JSON payload exceeds the {} level depth limit",
                config.max_depth
            ),
        });
    }
    if bytes.len() > config.max_bytes {
        return Err(CoreError::Blob {
            reason: format!(
                "JSON payload is {} bytes, above the {} byte blob limit",
                bytes.len(),
                config.max_bytes
            ),
        });
    }
    let expected_size = bytes.len() as u64;
    let expected_hash = BlobRef::content_hash(&bytes);
    let reference = store.put_if_absent(context, BlobInput::json(bytes)).await?;
    Metrics::blob_offload_observed(expected_size as usize, reference.size as usize);
    reference.validate()?;
    if reference.size != expected_size
        || reference.hash != expected_hash
        || reference.content_type != "application/json"
    {
        return Err(CoreError::Blob {
            reason: "BlobStorePort returned a reference that does not match its JSON payload"
                .into(),
        });
    }
    reference.to_value()
}

pub async fn materialize_output_value(
    store: &dyn BlobStorePort,
    context: &NodeContext,
    value: &Value,
    config: &BlobOffloadConfig,
    hydrated_bytes: &mut usize,
) -> Result<Value, CoreError> {
    let Some(reference) = BlobRef::from_value(value)? else {
        return Ok(value.clone());
    };
    if reference.size > config.max_bytes as u64 {
        return Err(CoreError::Blob {
            reason: format!(
                "blob is {} bytes, above the {} byte read limit",
                reference.size, config.max_bytes
            ),
        });
    }
    *hydrated_bytes = hydrated_bytes
        .checked_add(reference.size as usize)
        .ok_or_else(|| CoreError::Blob {
            reason: "hydrated output byte budget overflow".into(),
        })?;
    if *hydrated_bytes > config.max_bytes {
        return Err(CoreError::Blob {
            reason: format!(
                "hydration requires {} bytes, above the {} byte limit",
                *hydrated_bytes, config.max_bytes
            ),
        });
    }
    let bytes = store.get(context, &reference).await?;
    if bytes.len() as u64 != reference.size || BlobRef::content_hash(&bytes) != reference.hash {
        return Err(CoreError::Blob {
            reason: format!("blob integrity check failed for {}", reference.hash),
        });
    }
    let decoded: Value = serde_json::from_slice(&bytes).map_err(|_error| CoreError::Blob {
        reason: format!("decode blob JSON: {error}", error = "<redacted>"),
    })?;
    Metrics::blob_materialized_observed(bytes.len());
    if json_depth(&decoded) > config.max_depth {
        return Err(CoreError::Blob {
            reason: format!(
                "blob JSON exceeds the {} level depth limit",
                config.max_depth
            ),
        });
    }
    Ok(decoded)
}

pub(crate) async fn materialize_output_value_cached(
    store: &dyn BlobStorePort,
    context: &NodeContext,
    value: &Value,
    config: &BlobOffloadConfig,
    session: &mut HydrationSession,
) -> Result<Value, CoreError> {
    let Some(reference) = BlobRef::from_value(value)? else {
        return Ok(value.clone());
    };
    let key = (
        reference.hash.clone(),
        reference.size,
        reference.schema_version,
    );
    if let Some(decoded) = session.cache.get(&key) {
        return Ok(decoded.clone());
    }
    if matches!(config.hydration_mode, BlobHydrationMode::Bounded)
        && session.cache.len() >= config.max_outputs
    {
        return Err(CoreError::Blob {
            reason: format!(
                "hydration requires more than {} distinct outputs",
                config.max_outputs
            ),
        });
    }
    let decoded =
        materialize_output_value(store, context, value, config, &mut session.hydrated_bytes)
            .await?;
    session.cache.insert(key, decoded.clone());
    Ok(decoded)
}

#[derive(Default)]
pub(crate) struct HydrationSession {
    cache: HashMap<(String, u64, u16), Value>,
    hydrated_bytes: usize,
}

pub(crate) fn json_depth(value: &Value) -> usize {
    match value {
        Value::Array(items) => items.iter().map(json_depth).max().unwrap_or(0) + 1,
        Value::Object(object) => object.values().map(json_depth).max().unwrap_or(0) + 1,
        _ => 0,
    }
}

#[cfg(test)]
mod tests;
