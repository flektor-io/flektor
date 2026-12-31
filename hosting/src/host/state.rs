use crate::application::operators::{BuiltinOperators, OperatorCatalog};
use crate::contracts::ports::{
    AuthorizationPort, DurableActivationConnectorKey, ExecutionStore, IdGenerator, JobConsumer,
    JobQueue, MetricsSink, NodeFactory, OperatorDescriptor, PlacementPort, Registry, RuntimePort,
    RuntimePortSet, RuntimePorts, SecretProvider,
};
use crate::contracts::telemetry::DynamicMetricRegistration;
use crate::core_runtime::internal::EngineIdentityOptions;
#[cfg(any(test, feature = "testing", feature = "protocol"))]
use crate::core_runtime::internal::VolatileExecutionCleanup;
use crate::domain::context::{Clock, Locality, ProfileSelector, WorkerSelector};
use crate::domain::node::ControlNode;
use crate::domain::utils::JsonMap;
use crate::domain::workflow::{DefinitionTrustRootPort, DocumentHash, LimitSet, WorkflowDocument};
#[cfg(all(flektor_host_s3, not(target_arch = "wasm32")))]
use crate::host_archive::HostArchive;
use flektor_core::application::workflow_metrics::WorkflowMetricPlan;
use flektor_plugin_sdk::ConnectorPackageManifest;
use serde_json::Value;
use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex, PoisonError};

use crate::contracts::ports;
use crate::engine_core::host::builder::EventSourceConsumer;
use crate::engine_core::host::config::{
    AdapterRef, BuiltinsConfig, DecisionTraceConfig, HostConfig, LaneBindingConfig,
    OperationBindingConfig, ProfileBindingConfig, RemotePortConfig, WorkerBindingConfig,
};
use crate::engine_core::host::diagnostics::{
    HostDiagnostic, HostDiagnosticCode, ReadinessDiagnostic,
};
use crate::engine_core::internal::FunctionResolver;
#[cfg(feature = "ingress-http")]
use crate::ingress_http::HttpIngressSettings;

pub use crate::contracts::host::HostMode;

#[derive(Clone, Debug, Default)]
pub struct LaneBinding {
    pub name: Option<String>,
    pub max_concurrent: Option<usize>,
    pub limits: Option<LimitSet>,
}

impl LaneBinding {
    pub fn accepts(&self, name: &str) -> bool {
        self.name.as_deref().is_none_or(|bound| bound == name)
    }
}

#[derive(Clone, Debug, Default)]
pub struct WorkerBinding {
    pub labels: BTreeMap<String, String>,
    pub capabilities: BTreeSet<String>,
    pub locality: Option<Locality>,
}

impl WorkerBinding {
    pub fn from_config(config: WorkerBindingConfig) -> Self {
        Self::from_parts(
            &config.labels,
            config.capabilities,
            Self::locality_from_config(&config.locality),
        )
    }

    pub(crate) fn from_parts(
        labels: &JsonMap,
        capabilities: impl IntoIterator<Item = impl Into<String>>,
        locality: Option<Locality>,
    ) -> Self {
        Self {
            labels: Self::labels_from_json(labels),
            capabilities: capabilities.into_iter().map(Into::into).collect(),
            locality,
        }
    }

    pub fn matches(&self, selector: &WorkerSelector) -> bool {
        let labels_ok = selector
            .required_labels
            .iter()
            .all(|(key, value)| self.labels.get(key) == Some(value));
        let capabilities_ok = selector
            .required_capabilities
            .iter()
            .all(|capability| self.capabilities.contains(capability.as_str()));
        let locality_ok = match self.locality {
            None | Some(Locality::Any) => true,
            Some(worker_locality) => {
                selector.locality == worker_locality || selector.locality == Locality::Any
            }
        };
        labels_ok && capabilities_ok && locality_ok
    }

    fn labels_from_json(values: &JsonMap) -> BTreeMap<String, String> {
        values
            .iter()
            .filter_map(|(key, value)| value.as_str().map(|text| (key.clone(), text.to_string())))
            .collect()
    }

    fn locality_from_config(value: &Option<String>) -> Option<Locality> {
        match value.as_deref().map(str::trim) {
            Some("local") => Some(Locality::Local),
            Some("remote") => Some(Locality::Remote),
            _ => None,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct ProfileBinding {
    pub id: Option<String>,
    pub version: Option<u64>,
    pub namespace: Option<String>,
    pub config: JsonMap,
}

impl ProfileBinding {
    pub fn accepts(&self, selector: &ProfileSelector) -> bool {
        if self
            .id
            .as_deref()
            .is_some_and(|id| id != selector.profile_id)
        {
            return false;
        }
        if let Some(namespace) = &self.namespace
            && selector.namespace.as_deref() != Some(namespace)
        {
            return false;
        }
        if let Some(version) = self.version
            && !selector.version.accepts(version)
        {
            return false;
        }
        true
    }
}

#[derive(Clone)]
pub enum OperationKind {
    Handler(NodeFactory),
    Endpoint(String),
}

#[derive(Clone)]
pub struct OperationBinding {
    pub name: Option<String>,
    pub kind: OperationKind,
    pub token: Option<String>,
    pub version: u32,
}

impl OperationBinding {
    pub fn accepts(&self, kind: &str) -> bool {
        self.name
            .as_deref()
            .is_none_or(|name| name.eq_ignore_ascii_case(kind))
    }
}

#[derive(Clone, Default)]
pub struct Bindings {
    pub lanes: Vec<LaneBinding>,
    pub workers: Vec<WorkerBinding>,
    pub profiles: Vec<ProfileBinding>,
    pub operations: Vec<OperationBinding>,
}

pub struct HostState {
    /// Listener that the product runtime opens with its event source and binding registry.
    #[cfg(feature = "ingress-http")]
    pub(crate) http_ingress: Option<HttpIngressSettings>,
    #[cfg(all(flektor_host_s3, not(target_arch = "wasm32")))]
    pub(crate) archive: Option<HostArchive>,
    pub mode: HostMode,
    pub engine_identity: EngineIdentityOptions,
    pub ports: RuntimePorts,
    pub(crate) event_consumers: Vec<Arc<dyn EventSourceConsumer>>,
    /// Whether the composer set `ports.limits`, rather than leaving the port default.
    pub limits_declared: bool,
    pub metrics: Option<Arc<dyn MetricsSink>>,
    pub registry: Arc<dyn Registry>,
    pub expression_functions: Arc<dyn FunctionResolver>,
    pub jobs: Option<Arc<dyn JobQueue>>,
    pub consumer: Option<Arc<dyn JobConsumer>>,
    pub store: Option<Arc<dyn ExecutionStore>>,
    pub clock: Option<Arc<dyn Clock>>,
    pub id_generator: Option<Arc<dyn IdGenerator>>,
    pub authorization: Option<Arc<dyn AuthorizationPort>>,
    pub placement: Option<Arc<dyn PlacementPort>>,
    pub secrets: Option<Arc<dyn SecretProvider>>,
    pub trust_roots: Vec<Arc<dyn DefinitionTrustRootPort>>,
    pub bindings: Bindings,
    pub declared_adapters: BTreeSet<String>,
    pub admitted: Vec<WorkflowDocument>,
    pub metric_registrations: Mutex<BTreeMap<String, DynamicMetricRegistration>>,
    pub builtins: Option<BuiltinsConfig>,
    pub config_ports: BTreeSet<String>,
    pub remote_ports: Vec<RemotePortConfig>,
    pub package_manifests: Vec<ConnectorPackageManifest>,
    pub unavailable_optional_capabilities: BTreeMap<String, BTreeSet<String>>,
    #[cfg(any(test, feature = "testing", feature = "protocol"))]
    pub volatile_cleanup: Option<Arc<VolatileExecutionCleanup>>,
}

impl HostState {
    pub fn named_adapter_resolves(&self, reference: &AdapterRef) -> bool {
        self.declared_adapters.contains(reference.name.trim())
    }

    pub fn record_admission(&mut self, document: &WorkflowDocument) {
        let digest = DocumentHash::definition_hash(document).unwrap_or_default();
        if !self
            .admitted
            .iter()
            .any(|admitted| DocumentHash::definition_hash(admitted).unwrap_or_default() == digest)
        {
            self.admitted.push(document.clone());
        }
    }

    pub fn persistence_diagnostics(&self) -> Vec<ReadinessDiagnostic> {
        if self.mode == HostMode::InMemory {
            return Vec::new();
        }

        let mut diagnostics = Vec::new();
        if (!self.admitted.is_empty() || (self.store.is_some() && self.jobs.is_some()))
            && self.ports.engine_membership().is_none()
        {
            diagnostics.push(ReadinessDiagnostic::error(
                HostDiagnosticCode::MissingEngineMembership,
                "engine-membership",
                "engine_membership",
                "EngineMembershipPort is required for production durable execution",
                "configure HostBuilder::engine_membership_port with a durable authority",
            ));
        }
        if self.store.is_none() {
            diagnostics.push(ReadinessDiagnostic::error(
                HostDiagnosticCode::MissingExecutionStore,
                "persistence",
                "execution_store",
                "ExecutionStore is not configured",
                "configure HostBuilder::persistence or store",
            ));
        } else if let Some(store) = &self.store {
            let missing = store.capabilities().missing();
            if !missing.is_empty() {
                diagnostics.push(ReadinessDiagnostic::error(
                    HostDiagnosticCode::InsufficientPersistenceCapability,
                    "persistence",
                    "execution_store",
                    format!(
                        "ExecutionStore is missing required capabilities: {}",
                        missing.join(", ")
                    ),
                    "provide atomic commit, idempotent commit, replay, lease, and outbox guarantees",
                ));
            }
        }
        if self.jobs.is_none() {
            diagnostics.push(ReadinessDiagnostic::error(
                HostDiagnosticCode::MissingJobQueue,
                "persistence",
                "job_queue",
                "JobQueue is not configured",
                "configure HostBuilder::persistence or queue",
            ));
        }
        if self.consumer.is_none() {
            diagnostics.push(ReadinessDiagnostic::error(
                HostDiagnosticCode::MissingJobConsumer,
                "persistence",
                "job_consumer",
                "JobConsumer is not configured",
                "configure HostBuilder::persistence or queue",
            ));
        }
        if self.requires_state_store() && self.ports.state.is_none() {
            diagnostics.push(ReadinessDiagnostic::error(
                HostDiagnosticCode::MissingStateStore,
                "persistence",
                "state_store",
                "a registered workflow requires StateStorePort but no state store is configured",
                "configure PersistenceBundle::with_state_store or the state runtime port",
            ));
        }
        if self.mode == HostMode::Production
            && self
                .ports
                .available_extensions
                .contains("worker_activation")
        {
            match self.ports.connector::<DurableActivationConnectorKey>() {
                Ok(authority) => {
                    let missing =
                        ports::missing_durable_activation_capabilities(&authority.capabilities());
                    if !missing.is_empty() {
                        diagnostics.push(ReadinessDiagnostic::error(
                            HostDiagnosticCode::InsufficientPersistenceCapability,
                            "worker-activation",
                            "durableActivation",
                            format!(
                                "DurableActivationPort is missing required capabilities: {}",
                                missing.join(", ")
                            ),
                            "install a v1 DurableActivationPort that passes recovery, fencing, and retention conformance",
                        ));
                    }
                }
                Err(_) => diagnostics.push(ReadinessDiagnostic::error(
                    HostDiagnosticCode::MissingPort,
                    "worker-activation",
                    "durableActivation",
                    "durable worker activation requires a DurableActivationPort",
                    "install the durableActivation port before starting workers",
                )),
            }
        }
        diagnostics
    }

    pub fn package_diagnostics(&self) -> Vec<ReadinessDiagnostic> {
        let mut diagnostics = Vec::new();
        for manifest in &self.package_manifests {
            for service in &manifest.required_services {
                if !self.service_is_available(service) {
                    let mut diagnostic = ReadinessDiagnostic::error(
                        HostDiagnosticCode::MissingService,
                        "plugin-services",
                        service.clone(),
                        format!(
                            "package {} requires service \"{}\", but it is not available",
                            manifest.package_id, service
                        ),
                        format!("bind the \"{}\" service before starting the host", service),
                    );
                    diagnostic.package_id = Some(manifest.package_id.clone());
                    diagnostics.push(diagnostic);
                }
            }
        }
        diagnostics
    }

    fn optional_capability_diagnostics(&self) -> Vec<ReadinessDiagnostic> {
        self.unavailable_optional_capabilities
            .keys()
            .map(|capability| {
                ReadinessDiagnostic::warning(
                    HostDiagnosticCode::MissingService,
                    "capability-provider",
                    capability,
                    format!("optional capability provider \"{capability}\" is not bound"),
                    format!("bind a provider for \"{capability}\" to enable its operations"),
                )
            })
            .collect()
    }

    pub fn readiness_diagnostics(&self) -> Vec<ReadinessDiagnostic> {
        let mut diagnostics = self
            .admitted
            .iter()
            .flat_map(|document| self.admission(document).into_iter().map(Into::into))
            .collect::<Vec<_>>();
        diagnostics.extend(self.persistence_diagnostics());
        diagnostics.extend(self.package_diagnostics());
        diagnostics.extend(self.optional_capability_diagnostics());
        diagnostics
    }

    fn service_is_available(&self, service: &str) -> bool {
        let service = service.trim().to_ascii_lowercase();
        match service.as_str() {
            "secrets" => self.secrets.is_some() || self.ports.secrets.is_some(),
            "artifacts" => self.ports.artifact_store.is_some(),
            "telemetry" => {
                self.metrics.is_some()
                    || self.ports.event_sink.is_some()
                    || self.ports.span_sink.is_some()
                    || self.ports.log_sink.is_some()
                    || self.ports.decision_trace.is_some()
            }
            "state_store" => self.ports.state.is_some(),
            _ => self.declared_adapters.contains(&service),
        }
    }

    fn requires_state_store(&self) -> bool {
        self.admitted.iter().any(|document| {
            let mut required = RuntimePortSet::default();
            if let Ok(builtin) = BuiltinOperators::required_runtime_port_set_for(document) {
                for port in builtin.iter() {
                    required.insert(port.clone());
                }
            }
            if let Ok(catalog) = RuntimePortSet::required_runtime_port_set(
                document,
                &OperatorCatalog::new(self.registry.as_operator_registry()).descriptors(),
            ) {
                for port in catalog.iter() {
                    required.insert(port.clone());
                }
            }
            required.contains(&RuntimePort::State)
        })
    }

    pub fn declared_config(&self) -> HostConfig {
        HostConfig {
            profiles: self
                .bindings
                .profiles
                .iter()
                .filter_map(|binding| {
                    let id = binding.id.clone()?;
                    Some(ProfileBindingConfig {
                        id,
                        version: binding.version,
                        namespace: binding.namespace.clone(),
                        config: binding.config.clone(),
                    })
                })
                .collect(),
            workers: self
                .bindings
                .workers
                .iter()
                .map(|binding| WorkerBindingConfig {
                    labels: binding
                        .labels
                        .iter()
                        .map(|(key, value)| (key.clone(), Value::String(value.clone())))
                        .collect(),
                    capabilities: binding.capabilities.iter().cloned().collect(),
                    locality: binding.locality.map(|locality| match locality {
                        Locality::Local => "local".to_string(),
                        Locality::Remote => "remote".to_string(),
                        Locality::Any => "any".to_string(),
                    }),
                })
                .collect(),
            lanes: self
                .bindings
                .lanes
                .iter()
                .filter_map(|binding| {
                    let name = binding.name.clone()?;
                    Some(LaneBindingConfig {
                        name,
                        max_concurrent: binding.max_concurrent,
                        limits: binding.limits.clone(),
                    })
                })
                .collect(),
            jobs: self.jobs.as_ref().map(|_| AdapterRef::new("jobs")),
            operations: self
                .bindings
                .operations
                .iter()
                .filter_map(|binding| {
                    let name = binding.name.clone()?;
                    let endpoint = match &binding.kind {
                        OperationKind::Endpoint(endpoint) => Some(endpoint.clone()),
                        OperationKind::Handler(_) => None,
                    };
                    Some(OperationBindingConfig {
                        name,
                        endpoint,
                        token: binding.token.clone(),
                        version: binding.version,
                    })
                })
                .collect(),
            builtins: None,
            authorization: self
                .authorization
                .as_ref()
                .map(|_| AdapterRef::new("authorization")),
            secrets: self.secrets.as_ref().map(|_| AdapterRef::new("secrets")),
            trust_roots: Vec::new(),
            limits: Some(self.ports.limits.clone()),
            retention: Some(self.ports.retention.clone()),
            blob_offload: Some(self.ports.blob_offload.clone()),
            event_delivery: Some(self.ports.event_delivery.clone()),
            decision_budget: Some(self.ports.decision_budget.clone()),
            decision_trace: Some(DecisionTraceConfig {
                adapter: self
                    .ports
                    .decision_trace
                    .as_ref()
                    .map(|_| AdapterRef::new("decision_trace")),
                level: Some(self.ports.decision_trace_level),
                limits: Some(self.ports.decision_trace_limits.clone()),
            }),
            event_sink: self
                .ports
                .event_sink
                .as_ref()
                .map(|_| AdapterRef::new("event_sink")),
            span_sink: self
                .ports
                .span_sink
                .as_ref()
                .map(|_| AdapterRef::new("span_sink")),
            log_sink: self
                .ports
                .log_sink
                .as_ref()
                .map(|_| AdapterRef::new("log_sink")),
            extensions: self.ports.available_extensions.iter().cloned().collect(),
            connector_ports: Vec::new(),
            ports: Vec::new(),
            remote_ports: self.remote_ports.clone(),
            resources: Vec::new(),
        }
    }
}

impl HostState {
    pub fn admission(&self, document: &WorkflowDocument) -> Vec<HostDiagnostic> {
        let mut out = Vec::new();

        let mut required = RuntimePortSet::default();
        if let Ok(builtin) = BuiltinOperators::required_runtime_port_set_for(document) {
            for port in builtin.iter() {
                required.insert(port.clone());
            }
        }
        if let Ok(catalog) = RuntimePortSet::required_runtime_port_set(
            document,
            &OperatorCatalog::new(self.registry.as_operator_registry()).descriptors(),
        ) {
            for port in catalog.iter() {
                required.insert(port.clone());
            }
        }
        for port in required.iter() {
            if !self.ports.has_port(port) && !self.config_ports.contains(port.as_str()) {
                let name = port.as_str().to_owned();
                out.push(HostDiagnostic::new(
                    HostDiagnosticCode::MissingPort,
                    name.clone(),
                    None,
                    format!("runtime port \"{name}\" is required by the document but not bound"),
                ));
            }
        }

        if !self.ports.node_cache_policy_disabled
            && self.ports.cache.is_none()
            && document
                .located_nodes()
                .iter()
                .any(|(_, node)| node.policies.cache.is_some())
        {
            out.push(HostDiagnostic::new(
                HostDiagnosticCode::MissingPort,
                "cache",
                None,
                "active node cache policies require a CacheProvider",
            ));
        }

        if let Some(selector) = &document.workflow.runtime_profile {
            let bound = self
                .bindings
                .profiles
                .iter()
                .any(|binding| binding.accepts(selector));
            if !bound {
                let selector_name = selector.canonical();
                out.push(HostDiagnostic::new(
                    HostDiagnosticCode::UnboundProfile,
                    selector_name.clone(),
                    None,
                    format!("profile \"{selector_name}\" has no binding"),
                ));
            }
        }

        if let Some(queue) = document
            .workflow
            .queue
            .as_deref()
            .map(str::trim)
            .filter(|value| !value.is_empty())
        {
            let bound = self.bindings.lanes.iter().any(|lane| lane.accepts(queue));
            if !bound {
                out.push(HostDiagnostic::new(
                    HostDiagnosticCode::UnboundQueue,
                    queue.to_owned(),
                    None,
                    format!("queue \"{queue}\" has no lane binding"),
                ));
            }
        }

        if self.mode != HostMode::InMemory {
            for (path, selector) in Self::placement_selectors(document) {
                let Some(selector) = selector else {
                    continue;
                };
                let bound = self
                    .bindings
                    .workers
                    .iter()
                    .any(|worker| worker.matches(&selector));
                if !bound {
                    out.push(HostDiagnostic::new(
                        HostDiagnosticCode::UnsatisfiablePlacement,
                        path.clone(),
                        None,
                        format!("no declared worker satisfies the placement at {path}"),
                    ));
                }
            }
        }

        for (_, node) in document.located_nodes() {
            let kind = node.execution_kind().into_owned();
            if ControlNode::from_kind(&kind).is_some() {
                continue;
            }
            for (capability, operations) in &self.unavailable_optional_capabilities {
                if operations.contains(&kind) {
                    out.push(HostDiagnostic::new(
                        HostDiagnosticCode::MissingService,
                        capability,
                        Some(node.id.clone()),
                        format!(
                            "operation \"{kind}\" requires unavailable capability provider \"{capability}\""
                        ),
                    ));
                }
            }
            let executable = node.is_remote()
                || self.registry.lookup(&kind).is_some()
                || self.builtins_cover(&kind)
                || self
                    .bindings
                    .operations
                    .iter()
                    .any(|binding| binding.accepts(&kind));
            if !executable {
                out.push(HostDiagnostic::new(
                    HostDiagnosticCode::UnknownOperation,
                    kind.clone(),
                    None,
                    format!("operation \"{kind}\" is not registered on this host"),
                ));
            }
        }

        let plan = WorkflowMetricPlan::resolve(document, &self.ports.workflow_metrics.snapshot());
        for issue in &plan.issues {
            if issue.warning {
                tracing::warn!(code = issue.code, "workflow metric disabled by Host budget");
                continue;
            }
            let code = match issue.code {
                "METRICS_OPEN_VALUES_DENIED" => HostDiagnosticCode::MetricsOpenValuesDenied,
                "METRICS_DESCRIPTOR_CONFLICT" => HostDiagnosticCode::MetricsDescriptorConflict,
                "METRICS_SOURCE_FORBIDDEN" => HostDiagnosticCode::MetricsSourceForbidden,
                "METRICS_NODE_LABEL_INVALID" => HostDiagnosticCode::MetricsNodeLabelInvalid,
                _ => HostDiagnosticCode::MetricsBudgetExceeded,
            };
            out.push(HostDiagnostic::new(
                code,
                &issue.path,
                None,
                format!(
                    "{} at {} (count {:?}, limit {:?})",
                    issue.code, issue.path, issue.count, issue.limit
                ),
            ));
        }
        if out.is_empty() && !plan.descriptors.is_empty() {
            let digest = DocumentHash::definition_hash(document).unwrap_or_default();
            let mut registrations = self
                .metric_registrations
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if let Entry::Vacant(entry) = registrations.entry(digest) {
                match DynamicMetricRegistration::register(&plan.descriptors) {
                    Ok(registration) => {
                        entry.insert(registration);
                    }
                    Err(code) => out.push(HostDiagnostic::new(
                        HostDiagnosticCode::MetricsDescriptorConflict,
                        "workflow.metricsPolicy",
                        None,
                        code,
                    )),
                }
            }
        }
        out
    }

    fn builtins_cover(&self, kind: &str) -> bool {
        let Some(builtins) = &self.builtins else {
            return false;
        };
        let normalized = OperatorDescriptor::normalize_kind(kind);
        if builtins.all {
            return BuiltinOperators::builtin_kinds().contains(normalized.as_ref());
        }
        builtins
            .kinds
            .iter()
            .any(|candidate| OperatorDescriptor::normalize_kind(candidate) == normalized)
    }

    fn placement_selectors(document: &WorkflowDocument) -> Vec<(String, Option<WorkerSelector>)> {
        let mut out = vec![(
            "workflow.placement".to_string(),
            document.workflow.placement.clone(),
        )];
        for (index, node) in document.nodes.iter().enumerate() {
            out.push((format!("nodes[{index}].placement"), node.placement.clone()));
        }
        out
    }
}
