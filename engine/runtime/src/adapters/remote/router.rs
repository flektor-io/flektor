use crate::contracts::port_bridge::{
    PortBridgeHealth, PortBridgeRequest, PortBridgeStream, PortBridgeTransport,
};
use crate::contracts::ports::{BlobInput, BlobRef};
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use async_trait::async_trait;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::time::timeout;

use super::REMOTE_PORT_NAMES;

pub const MAX_ADAPTER_SERVICES: usize = 32;
pub const MAX_PORT_BINDINGS: usize = 256;
const MAX_SERVICE_PORTS: usize = 64;
const MAX_ATOMIC_GROUPS: usize = 64;
const MAX_DESCRIPTOR_CAPABILITIES: usize = 256;
const MAX_DESCRIPTOR_LIMITS: usize = 128;
const MAX_DESCRIPTOR_DEPENDENCIES: usize = 64;
const MAX_REPORTED_CAPABILITIES: usize = 4096;
const MAX_ATOMIC_GROUP_NAME_BYTES: usize = 220;
const DEFAULT_PREFLIGHT_TIMEOUT: Duration = Duration::from_secs(5);

/// Describes the wire contract and capabilities advertised by one adapter service.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PortBridgeAdapterDescriptor {
    instance: String,
    provider_id: String,
    target: Option<String>,
    contract_version: u32,
    schema_version: u32,
    ports: BTreeSet<String>,
    authorities: BTreeSet<String>,
    atomic_groups: Vec<BTreeSet<String>>,
    capabilities: BTreeSet<String>,
    limits: BTreeMap<String, u64>,
    dependencies: BTreeSet<String>,
}

impl PortBridgeAdapterDescriptor {
    /// Creates a descriptor for one adapter instance and its bound PortBridge ports.
    pub fn new(
        instance: impl Into<String>,
        provider_id: impl Into<String>,
        contract_version: u32,
        schema_version: u32,
        ports: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        Self {
            instance: instance.into(),
            provider_id: provider_id.into(),
            target: None,
            contract_version,
            schema_version,
            ports: ports.into_iter().map(Into::into).collect(),
            authorities: BTreeSet::new(),
            atomic_groups: Vec::new(),
            capabilities: BTreeSet::new(),
            limits: BTreeMap::new(),
            dependencies: BTreeSet::new(),
        }
    }

    /// Requires the service to report the exact verified artifact target before readiness.
    pub fn with_target(mut self, target: impl Into<String>) -> Self {
        self.target = Some(target.into());
        self
    }

    /// Declares a Host authority family owned by this adapter service.
    pub fn with_authority(mut self, authority: impl Into<String>) -> Self {
        self.authorities.insert(authority.into());
        self
    }

    /// Declares ports that must remain in one adapter service transaction boundary.
    pub fn with_atomic_group<I, S>(mut self, ports: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.atomic_groups
            .push(ports.into_iter().map(Into::into).collect());
        self
    }

    /// Adds a capability that the service must advertise before readiness.
    pub fn with_capability(mut self, capability: impl Into<String>) -> Self {
        self.capabilities.insert(capability.into());
        self
    }

    /// Adds a positive, versioned limit that the service must advertise before readiness.
    pub fn with_limit(mut self, name: impl Into<String>, value: u64) -> Self {
        self.limits.insert(name.into(), value);
        self
    }

    /// Declares a provider dependency that the service must advertise before readiness.
    pub fn with_dependency(mut self, provider_id: impl Into<String>) -> Self {
        self.dependencies.insert(provider_id.into());
        self
    }

    /// Returns the configured instance identifier.
    pub fn instance(&self) -> &str {
        &self.instance
    }

    /// Returns the configured backend/provider identity.
    pub fn provider_id(&self) -> &str {
        &self.provider_id
    }

    /// Returns the verified artifact target required from the service, when configured.
    pub fn target(&self) -> Option<&str> {
        self.target.as_deref()
    }

    /// Returns the PortBridge contract version required from the service.
    pub const fn contract_version(&self) -> u32 {
        self.contract_version
    }

    /// Returns the provider schema version required from the service.
    pub const fn schema_version(&self) -> u32 {
        self.schema_version
    }

    /// Returns the PortBridge ports assigned to this service.
    pub fn ports(&self) -> impl Iterator<Item = &str> {
        self.ports.iter().map(String::as_str)
    }

    /// Returns the Host authority families owned by this adapter service.
    pub fn authorities(&self) -> impl Iterator<Item = &str> {
        self.authorities.iter().map(String::as_str)
    }

    /// Returns the port groups that must be implemented by this service as one transaction owner.
    pub fn atomic_groups(&self) -> &[BTreeSet<String>] {
        &self.atomic_groups
    }

    /// Returns the additional capabilities that the service must advertise.
    pub fn capabilities(&self) -> impl Iterator<Item = &str> {
        self.capabilities.iter().map(String::as_str)
    }

    /// Returns the positive limits that the service must advertise.
    pub fn limits(&self) -> impl Iterator<Item = (&str, u64)> {
        self.limits
            .iter()
            .map(|(name, value)| (name.as_str(), *value))
    }

    /// Returns the provider dependencies that the service must advertise.
    pub fn dependencies(&self) -> impl Iterator<Item = &str> {
        self.dependencies.iter().map(String::as_str)
    }

    fn validate(&self) -> Result<(), PortBridgeRouterError> {
        if !Self::valid_atom(&self.instance)
            || !Self::valid_atom(&self.provider_id)
            || self
                .target
                .as_ref()
                .is_some_and(|target| !Self::valid_atom(target))
            || self.contract_version == 0
            || self.schema_version == 0
            || self.ports.is_empty()
            || self.ports.len() > MAX_SERVICE_PORTS
            || self.authorities.len() > 64
            || self.atomic_groups.len() > MAX_ATOMIC_GROUPS
            || self.capabilities.len() > MAX_DESCRIPTOR_CAPABILITIES
            || self.limits.len() > MAX_DESCRIPTOR_LIMITS
            || self.dependencies.len() > MAX_DESCRIPTOR_DEPENDENCIES
        {
            return Err(PortBridgeRouterError::InvalidDescriptor);
        }
        if self
            .ports
            .iter()
            .any(|port| !REMOTE_PORT_NAMES.contains(&port.as_str()))
        {
            return Err(PortBridgeRouterError::UnknownPort);
        }
        if self
            .capabilities
            .iter()
            .any(|capability| !Self::valid_atom(capability))
            || self
                .limits
                .iter()
                .any(|(name, value)| !Self::valid_atom(name) || *value == 0)
            || self
                .dependencies
                .iter()
                .any(|dependency| !Self::valid_atom(dependency) || dependency == &self.provider_id)
            || self
                .authorities
                .iter()
                .any(|authority| !Self::valid_atom(authority))
        {
            return Err(PortBridgeRouterError::InvalidDescriptor);
        }
        let mut unique_groups = BTreeSet::new();
        for group in &self.atomic_groups {
            let encoded_group_length =
                group.iter().map(String::len).sum::<usize>() + group.len().saturating_sub(1);
            if group.len() < 2
                || group.len() > self.ports.len()
                || encoded_group_length > MAX_ATOMIC_GROUP_NAME_BYTES
                || group.iter().any(|port| !self.ports.contains(port))
            {
                return Err(PortBridgeRouterError::InvalidAtomicGroup);
            }
            if !unique_groups.insert(group) {
                return Err(PortBridgeRouterError::DuplicateAtomicGroup);
            }
        }
        Ok(())
    }

    /// Returns the capability strings the service must advertise before readiness.
    ///
    /// The set includes provider, target, contract, schema, port, capability, limit, and
    /// dependency declarations. It describes a contract to check; it is not conformance evidence
    /// for the backend implementation.
    pub fn required_wire_capabilities(&self) -> BTreeSet<String> {
        let mut required = self.capabilities.clone();
        required.extend(self.ports.iter().cloned());
        for group in &self.atomic_groups {
            let mut encoded_group = String::from("adapter.atomic_group=");
            for (index, port) in group.iter().enumerate() {
                if index > 0 {
                    encoded_group.push(',');
                }
                encoded_group.push_str(port);
            }
            required.insert(encoded_group);
        }
        required.insert(format!("adapter.provider_id={}", self.provider_id));
        required.extend(
            self.authorities
                .iter()
                .map(|authority| format!("adapter.authority={authority}")),
        );
        if let Some(target) = &self.target {
            required.insert(format!("adapter.target={target}"));
        }
        required.insert(format!(
            "adapter.contract_version={}",
            self.contract_version
        ));
        required.insert(format!("adapter.schema_version={}", self.schema_version));
        required.extend(
            self.limits
                .iter()
                .map(|(name, value)| format!("adapter.limit.{name}={value}")),
        );
        required.extend(
            self.dependencies
                .iter()
                .map(|dependency| format!("adapter.dependency.{dependency}")),
        );
        required
    }

    fn valid_atom(value: &str) -> bool {
        !value.is_empty()
            && value.len() <= 128
            && value.bytes().all(|byte| {
                byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b':')
            })
    }
}

/// One backend service and the complete set of ports it owns.
pub struct PortBridgeAdapterService {
    descriptor: PortBridgeAdapterDescriptor,
    transport: Arc<dyn PortBridgeTransport>,
}

impl PortBridgeAdapterService {
    /// Binds one authenticated PortBridge transport to its service descriptor.
    pub fn new(
        descriptor: PortBridgeAdapterDescriptor,
        transport: Arc<dyn PortBridgeTransport>,
    ) -> Result<Self, PortBridgeRouterError> {
        descriptor.validate()?;
        Ok(Self {
            descriptor,
            transport,
        })
    }

    /// Discovers and validates a remote service against the identity and authority contract in a
    /// component project before it can be added to a router.
    pub async fn discover(
        instance: impl Into<String>,
        expected_identity: impl Into<String>,
        contract_version: u32,
        schema_version: u32,
        expected_authorities: impl IntoIterator<Item = impl Into<String>>,
        transport: Arc<dyn PortBridgeTransport>,
    ) -> Result<Self, PortBridgeRouterError> {
        let instance = instance.into();
        let expected_identity = expected_identity.into();
        let expected_authorities = expected_authorities
            .into_iter()
            .map(Into::into)
            .collect::<BTreeSet<String>>();
        if expected_authorities.is_empty() || expected_authorities.len() > 64 {
            return Err(PortBridgeRouterError::InvalidDescriptor);
        }

        let discovery = async {
            let health = transport
                .health()
                .await
                .map_err(|_| PortBridgeRouterError::UnhealthyService)?;
            if !health.ok {
                return Err(PortBridgeRouterError::UnhealthyService);
            }
            let capabilities = transport
                .capabilities_detailed()
                .await
                .map_err(|_| PortBridgeRouterError::IncompatibleService)?;
            Self::descriptor_from_advertisement(
                instance,
                expected_identity,
                contract_version,
                schema_version,
                &expected_authorities,
                &capabilities,
            )
        };
        let descriptor = timeout(DEFAULT_PREFLIGHT_TIMEOUT, discovery)
            .await
            .map_err(|_| PortBridgeRouterError::PreflightTimeout)??;
        Self::new(descriptor, transport)
    }

    fn descriptor_from_advertisement(
        instance: String,
        expected_identity: String,
        contract_version: u32,
        schema_version: u32,
        expected_authorities: &BTreeSet<String>,
        capabilities: &[String],
    ) -> Result<PortBridgeAdapterDescriptor, PortBridgeRouterError> {
        if capabilities.len() > MAX_REPORTED_CAPABILITIES
            || capabilities.iter().any(|capability| capability.len() > 256)
        {
            return Err(PortBridgeRouterError::IncompatibleService);
        }
        let advertised = capabilities
            .iter()
            .map(String::as_str)
            .collect::<BTreeSet<_>>();
        let provider_id = Self::single_metadata_value(&advertised, "adapter.provider_id=")?;
        let advertised_contract =
            Self::single_metadata_value(&advertised, "adapter.contract_version=")?
                .parse::<u32>()
                .map_err(|_| PortBridgeRouterError::IncompatibleService)?;
        let advertised_schema =
            Self::single_metadata_value(&advertised, "adapter.schema_version=")?
                .parse::<u32>()
                .map_err(|_| PortBridgeRouterError::IncompatibleService)?;
        let authorities = advertised
            .iter()
            .filter_map(|capability| capability.strip_prefix("adapter.authority="))
            .map(str::to_owned)
            .collect::<BTreeSet<_>>();
        if provider_id != expected_identity
            || advertised_contract != contract_version
            || advertised_schema != schema_version
            || &authorities != expected_authorities
        {
            return Err(PortBridgeRouterError::IncompatibleService);
        }

        let ports = advertised
            .iter()
            .filter(|capability| REMOTE_PORT_NAMES.contains(capability))
            .map(|capability| (*capability).to_owned())
            .collect::<Vec<_>>();
        let mut descriptor = PortBridgeAdapterDescriptor::new(
            instance,
            expected_identity,
            contract_version,
            schema_version,
            ports,
        );
        for authority in authorities {
            descriptor = descriptor.with_authority(authority);
        }
        if let Some(target) = Self::optional_metadata_value(&advertised, "adapter.target=")? {
            descriptor = descriptor.with_target(target);
        }
        for capability in &advertised {
            if let Some(group) = capability.strip_prefix("adapter.atomic_group=") {
                let ports = group.split(',').map(str::to_owned).collect::<Vec<_>>();
                descriptor = descriptor.with_atomic_group(ports);
            } else if let Some(limit) = capability.strip_prefix("adapter.limit.") {
                let (name, value) = limit
                    .split_once('=')
                    .ok_or(PortBridgeRouterError::IncompatibleService)?;
                let value = value
                    .parse::<u64>()
                    .map_err(|_| PortBridgeRouterError::IncompatibleService)?;
                descriptor = descriptor.with_limit(name, value);
            } else if let Some(dependency) = capability.strip_prefix("adapter.dependency.") {
                descriptor = descriptor.with_dependency(dependency);
            } else if [
                "adapter.provider_id=",
                "adapter.authority=",
                "adapter.target=",
                "adapter.contract_version=",
                "adapter.schema_version=",
            ]
            .iter()
            .any(|prefix| capability.starts_with(prefix))
            {
                continue;
            } else if capability.starts_with("adapter.") {
                return Err(PortBridgeRouterError::IncompatibleService);
            } else if !REMOTE_PORT_NAMES.contains(capability) {
                descriptor = descriptor.with_capability(*capability);
            }
        }
        descriptor
            .validate()
            .map_err(|_| PortBridgeRouterError::IncompatibleService)?;
        if !descriptor
            .required_wire_capabilities()
            .is_subset(&advertised.iter().map(|value| (*value).to_owned()).collect())
        {
            return Err(PortBridgeRouterError::IncompatibleService);
        }
        Ok(descriptor)
    }

    fn single_metadata_value<'a>(
        advertised: &BTreeSet<&'a str>,
        prefix: &str,
    ) -> Result<&'a str, PortBridgeRouterError> {
        let mut values = advertised
            .iter()
            .filter_map(|capability| capability.strip_prefix(prefix));
        let value = values
            .next()
            .ok_or(PortBridgeRouterError::IncompatibleService)?;
        if values.next().is_some() {
            return Err(PortBridgeRouterError::IncompatibleService);
        }
        Ok(value)
    }

    fn optional_metadata_value<'a>(
        advertised: &BTreeSet<&'a str>,
        prefix: &str,
    ) -> Result<Option<&'a str>, PortBridgeRouterError> {
        let mut values = advertised
            .iter()
            .filter_map(|capability| capability.strip_prefix(prefix));
        let value = values.next();
        if values.next().is_some() {
            return Err(PortBridgeRouterError::IncompatibleService);
        }
        Ok(value)
    }

    /// Returns the service descriptor used for routing and readiness checks.
    pub fn descriptor(&self) -> &PortBridgeAdapterDescriptor {
        &self.descriptor
    }
}

/// Routes each PortBridge operation to the single service that owns its port.
///
/// A service owns whole port operations. The router never splits an operation
/// or a declared atomic group across transports. Remote services are treated as
/// caller-owned resources: closing the router closes its transports and never
/// terminates the remote processes.
#[must_use]
pub struct PortBridgeRouter {
    services: Vec<PortBridgeAdapterService>,
    ports: BTreeMap<String, usize>,
    preflight_timeout: Duration,
}

impl PortBridgeRouter {
    /// Creates a bounded router after checking unique instance and port ownership.
    pub fn new(services: Vec<PortBridgeAdapterService>) -> Result<Self, PortBridgeRouterError> {
        if services.is_empty() {
            return Err(PortBridgeRouterError::NoServices);
        }
        if services.len() > MAX_ADAPTER_SERVICES {
            return Err(PortBridgeRouterError::TooManyServices);
        }

        let mut instances = BTreeSet::new();
        let mut ports = BTreeMap::new();
        let mut port_count = 0_usize;
        for (service_index, service) in services.iter().enumerate() {
            service.descriptor.validate()?;
            if !instances.insert(service.descriptor.instance.as_str()) {
                return Err(PortBridgeRouterError::DuplicateInstance);
            }
            port_count = port_count.saturating_add(service.descriptor.ports.len());
            if port_count > MAX_PORT_BINDINGS {
                return Err(PortBridgeRouterError::TooManyBindings);
            }
            for port in &service.descriptor.ports {
                if ports.insert(port.clone(), service_index).is_some() {
                    return Err(PortBridgeRouterError::DuplicatePortBinding);
                }
            }
        }
        let provider_ids = services
            .iter()
            .map(|service| service.descriptor.provider_id.as_str())
            .collect::<BTreeSet<_>>();
        if services.iter().any(|service| {
            service
                .descriptor
                .dependencies
                .iter()
                .any(|dependency| !provider_ids.contains(dependency.as_str()))
        }) {
            return Err(PortBridgeRouterError::MissingDependency);
        }
        Self::validate_dependency_graph(&services)?;

        Ok(Self {
            services,
            ports,
            preflight_timeout: DEFAULT_PREFLIGHT_TIMEOUT,
        })
    }

    /// Sets the total deadline shared across services for each health or capability preflight call.
    ///
    /// The default is five seconds. A zero duration is normalized to one millisecond so that
    /// readiness checks always have a bounded opportunity to complete.
    pub fn with_preflight_timeout(mut self, timeout: Duration) -> Self {
        self.preflight_timeout = timeout.max(Duration::from_millis(1));
        self
    }

    fn validate_dependency_graph(
        services: &[PortBridgeAdapterService],
    ) -> Result<(), PortBridgeRouterError> {
        let mut unresolved = services
            .iter()
            .map(|service| service.descriptor.provider_id.as_str())
            .collect::<BTreeSet<_>>();

        while !unresolved.is_empty() {
            let ready = unresolved
                .iter()
                .copied()
                .filter(|provider_id| {
                    services
                        .iter()
                        .filter(|service| service.descriptor.provider_id == *provider_id)
                        .all(|service| {
                            service
                                .descriptor
                                .dependencies
                                .iter()
                                .all(|dependency| !unresolved.contains(dependency.as_str()))
                        })
                })
                .collect::<Vec<_>>();
            if ready.is_empty() {
                return Err(PortBridgeRouterError::CyclicDependency);
            }
            for provider_id in ready {
                unresolved.remove(provider_id);
            }
        }
        Ok(())
    }

    /// Returns the descriptors in deterministic configuration order.
    pub fn descriptors(&self) -> impl Iterator<Item = &PortBridgeAdapterDescriptor> {
        self.services.iter().map(|service| &service.descriptor)
    }

    fn service_for(&self, port: &str) -> Result<&PortBridgeAdapterService, CoreError> {
        self.ports
            .get(port)
            .and_then(|index| self.services.get(*index))
            .ok_or_else(|| CoreError::Store {
                reason: "port bridge has no adapter bound to this port".into(),
            })
    }

    async fn advertised_capabilities(&self) -> Result<BTreeSet<String>, CoreError> {
        let mut advertised = BTreeSet::new();
        for service in &self.services {
            let service_capabilities = self.service_capabilities(service).await?;
            let declared_capabilities = service.descriptor.required_wire_capabilities();
            if !declared_capabilities.is_subset(&service_capabilities) {
                return Err(CoreError::Store {
                    reason: "adapter service capabilities do not match its descriptor".into(),
                });
            }
            advertised.extend(declared_capabilities);
        }
        Ok(advertised)
    }

    async fn service_capabilities(
        &self,
        service: &PortBridgeAdapterService,
    ) -> Result<BTreeSet<String>, CoreError> {
        let capabilities = service
            .transport
            .capabilities_detailed()
            .await
            .map_err(|_| CoreError::Store {
                reason: "adapter service capability check failed".into(),
            })?;
        if capabilities.len() > MAX_REPORTED_CAPABILITIES
            || capabilities.iter().any(|capability| capability.len() > 256)
        {
            return Err(CoreError::Store {
                reason: "adapter service capability response exceeds its limit".into(),
            });
        }
        Ok(capabilities.into_iter().collect())
    }

    async fn check_health(&self) -> Result<PortBridgeHealth, CoreError> {
        for service in &self.services {
            let health = service
                .transport
                .health()
                .await
                .map_err(|_| CoreError::Store {
                    reason: "adapter service health check failed".into(),
                })?;
            if !health.ok {
                return Ok(PortBridgeHealth {
                    ok: false,
                    status: "unhealthy".into(),
                    reason: Some("an adapter service did not pass health checks".into()),
                });
            }
        }

        for service in &self.services {
            let advertised = self.service_capabilities(service).await?;
            if !service
                .descriptor
                .required_wire_capabilities()
                .is_subset(&advertised)
            {
                return Ok(PortBridgeHealth {
                    ok: false,
                    status: "incompatible".into(),
                    reason: Some(
                        "an adapter service descriptor does not match its contract".into(),
                    ),
                });
            }
        }

        Ok(PortBridgeHealth {
            ok: true,
            status: "ready".into(),
            reason: None,
        })
    }
}

#[async_trait]
impl PortBridgeTransport for PortBridgeRouter {
    async fn invoke(&self, request: PortBridgeRequest) -> Result<serde_json::Value, CoreError> {
        self.service_for(&request.port)?
            .transport
            .invoke(request)
            .await
    }

    async fn put_blob(&self, context: &NodeContext, blob: BlobInput) -> Result<BlobRef, CoreError> {
        self.service_for("blobStorePort")?
            .transport
            .put_blob(context, blob)
            .await
    }

    async fn get_blob(
        &self,
        context: &NodeContext,
        reference: &BlobRef,
    ) -> Result<Vec<u8>, CoreError> {
        self.service_for("blobStorePort")?
            .transport
            .get_blob(context, reference)
            .await
    }

    async fn capabilities(&self) -> Result<Vec<String>, CoreError> {
        self.capabilities_detailed().await
    }

    async fn capabilities_detailed(&self) -> Result<Vec<String>, CoreError> {
        timeout(self.preflight_timeout, self.advertised_capabilities())
            .await
            .map_err(|_| CoreError::Store {
                reason: "adapter service preflight exceeded its deadline".into(),
            })?
            .map(|capabilities| capabilities.into_iter().collect())
    }

    async fn health(&self) -> Result<PortBridgeHealth, CoreError> {
        match timeout(self.preflight_timeout, PortBridgeRouter::check_health(self)).await {
            Ok(result) => result,
            Err(_) => Ok(PortBridgeHealth {
                ok: false,
                status: "timeout".into(),
                reason: Some("adapter service readiness exceeded its deadline".into()),
            }),
        }
    }

    async fn open_stream(
        &self,
        request: PortBridgeRequest,
        initial_credit: u32,
    ) -> Result<PortBridgeStream, CoreError> {
        self.service_for(&request.port)?
            .transport
            .open_stream(request, initial_credit)
            .await
    }

    async fn close(&self) -> Result<(), CoreError> {
        let mut first_error = None;
        for service in &self.services {
            if let Err(error) = service.transport.close().await
                && first_error.is_none()
            {
                first_error = Some(error);
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

#[derive(Debug, Error, PartialEq, Eq)]
pub enum PortBridgeRouterError {
    #[error("at least one adapter service is required")]
    NoServices,
    #[error("adapter service count exceeds the configured limit")]
    TooManyServices,
    #[error("adapter port bindings exceed the configured limit")]
    TooManyBindings,
    #[error("adapter service descriptor is invalid")]
    InvalidDescriptor,
    #[error("adapter service did not pass health checks")]
    UnhealthyService,
    #[error("adapter service does not match its expected identity or contract")]
    IncompatibleService,
    #[error("adapter service discovery exceeded its deadline")]
    PreflightTimeout,
    #[error("adapter service declares a port that is not supported by PortBridge")]
    UnknownPort,
    #[error("adapter services have duplicate instance identifiers")]
    DuplicateInstance,
    #[error("a PortBridge port is bound by more than one adapter service")]
    DuplicatePortBinding,
    #[error("an adapter service dependency is not present in the router")]
    MissingDependency,
    #[error("adapter service dependencies contain a cycle")]
    CyclicDependency,
    #[error("adapter service atomic group must contain at least two bound ports")]
    InvalidAtomicGroup,
    #[error("adapter service declares the same atomic group more than once")]
    DuplicateAtomicGroup,
}

#[cfg(test)]
mod tests {
    use super::{
        PortBridgeAdapterDescriptor, PortBridgeAdapterService, PortBridgeRouter,
        PortBridgeRouterError,
    };
    use crate::contracts::port_bridge::{
        PortBridgeCallContext, PortBridgeHealth, PortBridgeRequest, PortBridgeTransport,
    };
    use crate::domain::error::CoreError;
    use async_trait::async_trait;
    use serde_json::{Value, json};
    use std::future::pending;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::time::Duration;

    struct FixtureTransport {
        name: String,
        capabilities: Vec<String>,
        calls: Mutex<Vec<String>>,
        closed: Mutex<bool>,
    }

    impl FixtureTransport {
        fn new(name: &str, capabilities: Vec<String>) -> Self {
            Self {
                name: name.into(),
                capabilities,
                calls: Mutex::new(Vec::new()),
                closed: Mutex::new(false),
            }
        }
    }

    #[async_trait]
    impl PortBridgeTransport for FixtureTransport {
        async fn invoke(&self, request: PortBridgeRequest) -> Result<Value, CoreError> {
            self.calls
                .lock()
                .expect("fixture call mutex")
                .push(request.port);
            Ok(json!({"service": self.name}))
        }

        async fn capabilities(&self) -> Result<Vec<String>, CoreError> {
            Ok(self.capabilities.clone())
        }

        async fn health(&self) -> Result<PortBridgeHealth, CoreError> {
            Ok(PortBridgeHealth {
                ok: true,
                status: "ready".into(),
                reason: None,
            })
        }

        async fn close(&self) -> Result<(), CoreError> {
            *self.closed.lock().expect("fixture close mutex") = true;
            Ok(())
        }
    }

    #[derive(Clone, Copy)]
    enum StalledPreflightOperation {
        Health,
        Capabilities,
    }

    struct StalledPreflightTransport {
        capabilities: Vec<String>,
        stalled_operation: StalledPreflightOperation,
    }

    #[async_trait]
    impl PortBridgeTransport for StalledPreflightTransport {
        async fn invoke(&self, _request: PortBridgeRequest) -> Result<Value, CoreError> {
            Ok(Value::Null)
        }

        async fn capabilities(&self) -> Result<Vec<String>, CoreError> {
            if matches!(
                self.stalled_operation,
                StalledPreflightOperation::Capabilities
            ) {
                pending().await
            } else {
                Ok(self.capabilities.clone())
            }
        }

        async fn health(&self) -> Result<PortBridgeHealth, CoreError> {
            if matches!(self.stalled_operation, StalledPreflightOperation::Health) {
                pending().await
            } else {
                Ok(PortBridgeHealth {
                    ok: true,
                    status: "ready".into(),
                    reason: None,
                })
            }
        }
    }

    fn descriptor(instance: &str, provider: &str, ports: &[&str]) -> PortBridgeAdapterDescriptor {
        PortBridgeAdapterDescriptor::new(instance, provider, 1, 1, ports.iter().copied())
    }

    fn request(port: &str) -> PortBridgeRequest {
        PortBridgeRequest {
            version: "1".into(),
            call_id: "call-1".into(),
            port: port.into(),
            operation: "get".into(),
            args: Value::Null,
            context: PortBridgeCallContext {
                request_id: "request-1".into(),
                correlation_id: None,
                idempotency_key: None,
                attempt: 0,
                deadline_at: None,
                trace_context: None,
                principal: None,
                baggage: None,
                metadata: None,
            },
        }
    }

    fn service(descriptor: PortBridgeAdapterDescriptor, name: &str) -> PortBridgeAdapterService {
        let capabilities = descriptor.required_wire_capabilities();
        let transport = Arc::new(FixtureTransport::new(
            name,
            capabilities.into_iter().collect(),
        ));
        PortBridgeAdapterService::new(descriptor, transport).expect("valid adapter service")
    }

    #[tokio::test]
    async fn discovers_a_remote_service_only_when_its_identity_and_authorities_match() {
        // Arrange
        let capabilities = vec![
            "adapter.provider_id=fixture-storage".into(),
            "adapter.contract_version=1".into(),
            "adapter.schema_version=2".into(),
            "adapter.authority=ExecutionAuthority".into(),
            "adapter.authority=InternalQueue".into(),
            "adapter.atomic_group=executionStore,stateStore".into(),
            "executionStore".into(),
            "stateStore".into(),
            "jobQueue".into(),
            "executionStore.atomic_commit.v1".into(),
        ];
        let transport = Arc::new(FixtureTransport::new("fixture-storage", capabilities));

        // Act
        let result = PortBridgeAdapterService::discover(
            "local-test",
            "fixture-storage",
            1,
            2,
            ["ExecutionAuthority", "InternalQueue"],
            transport,
        )
        .await;

        // Assert
        let service = result.expect("service descriptor matches the declared endpoint");
        assert_eq!(service.descriptor().provider_id(), "fixture-storage");
        assert_eq!(
            service.descriptor().authorities().collect::<Vec<_>>(),
            ["ExecutionAuthority", "InternalQueue"]
        );
        assert_eq!(
            service.descriptor().ports().collect::<Vec<_>>(),
            ["executionStore", "jobQueue", "stateStore"]
        );
        assert_eq!(service.descriptor().atomic_groups().len(), 1);
        assert_eq!(
            service.descriptor().capabilities().collect::<Vec<_>>(),
            ["executionStore.atomic_commit.v1"]
        );
    }

    #[tokio::test]
    async fn rejects_remote_services_with_unexpected_authorities() {
        // Arrange
        let transport = Arc::new(FixtureTransport::new(
            "fixture-storage",
            vec![
                "adapter.provider_id=fixture-storage".into(),
                "adapter.contract_version=1".into(),
                "adapter.schema_version=1".into(),
                "adapter.authority=ExecutionAuthority".into(),
                "executionStore".into(),
            ],
        ));

        // Act
        let result = PortBridgeAdapterService::discover(
            "local-test",
            "fixture-storage",
            1,
            1,
            ["ExecutionAuthority", "InternalQueue"],
            transport,
        )
        .await;

        // Assert
        assert!(matches!(
            result,
            Err(PortBridgeRouterError::IncompatibleService)
        ));
    }

    #[tokio::test]
    async fn routes_whole_port_calls_to_the_bound_service() {
        // Arrange
        let persistence_descriptor = descriptor(
            "persistence",
            "postgresql",
            &["executionStore", "stateStore"],
        )
        .with_target("x86_64-unknown-linux-gnu")
        .with_atomic_group(["executionStore", "stateStore"])
        .with_capability("executionStore.atomic_commit.v1")
        .with_limit("max_payload_bytes", 1_048_576)
        .with_dependency("postgresql-catalog");
        let expected_capabilities = persistence_descriptor.required_wire_capabilities();
        let transport = Arc::new(FixtureTransport::new(
            "postgres",
            expected_capabilities.into_iter().collect(),
        ));
        let router = PortBridgeRouter::new(vec![
            PortBridgeAdapterService::new(persistence_descriptor, transport.clone())
                .expect("valid persistence service"),
            service(descriptor("queue", "kafka", &["jobQueue"]), "kafka"),
            service(
                descriptor("catalog", "postgresql-catalog", &["runtimeProfilePort"]),
                "catalog",
            ),
        ])
        .expect("valid router");
        let descriptor = router
            .descriptors()
            .find(|descriptor| descriptor.instance() == "persistence")
            .expect("persistence descriptor");

        // Act
        let result = router.invoke(request("executionStore")).await;
        let health = router.health().await;

        // Assert
        assert_eq!(result.expect("routed call")["service"], "postgres");
        assert_eq!(
            transport
                .calls
                .lock()
                .expect("fixture call mutex")
                .as_slice(),
            ["executionStore"]
        );
        assert!(health.expect("router health").ok);
        assert_eq!(descriptor.provider_id(), "postgresql");
        assert_eq!(descriptor.target(), Some("x86_64-unknown-linux-gnu"));
        assert_eq!(descriptor.contract_version(), 1);
        assert_eq!(descriptor.schema_version(), 1);
        assert_eq!(descriptor.atomic_groups().len(), 1);
        assert_eq!(
            descriptor.capabilities().collect::<Vec<_>>(),
            ["executionStore.atomic_commit.v1"]
        );
        assert_eq!(
            descriptor.limits().collect::<Vec<_>>(),
            [("max_payload_bytes", 1_048_576)]
        );
        assert_eq!(
            descriptor.dependencies().collect::<Vec<_>>(),
            ["postgresql-catalog"]
        );
    }

    #[test]
    fn rejects_duplicate_port_ownership_before_startup() {
        // Arrange
        let first = service(
            descriptor("first", "postgresql", &["executionStore"]),
            "first",
        );
        let second = service(
            descriptor("second", "fixture-storage", &["executionStore"]),
            "second",
        );

        // Act
        let result = PortBridgeRouter::new(vec![first, second]);

        // Assert
        assert_eq!(
            result.err(),
            Some(PortBridgeRouterError::DuplicatePortBinding)
        );
    }

    #[test]
    fn rejects_service_dependencies_missing_from_the_router() {
        // Arrange
        let persistence = service(
            descriptor("objects", "s3", &["blobStorePort"]).with_dependency("postgresql-catalog"),
            "s3",
        );

        // Act
        let result = PortBridgeRouter::new(vec![persistence]);

        // Assert
        assert_eq!(result.err(), Some(PortBridgeRouterError::MissingDependency));
    }

    #[test]
    fn rejects_cyclic_service_dependencies_before_startup() {
        // Arrange
        let persistence = service(
            descriptor("persistence", "postgresql", &["executionStore"]).with_dependency("catalog"),
            "postgresql",
        );
        let catalog = service(
            descriptor("catalog", "catalog", &["runtimeProfilePort"]).with_dependency("postgresql"),
            "catalog",
        );

        // Act
        let result = PortBridgeRouter::new(vec![persistence, catalog]);

        // Assert
        assert_eq!(result.err(), Some(PortBridgeRouterError::CyclicDependency));
    }

    #[test]
    fn rejects_atomic_groups_that_are_not_owned_by_one_service() {
        // Arrange
        let descriptor = descriptor("persistence", "postgresql", &["executionStore"])
            .with_atomic_group(["executionStore", "stateStore"]);

        // Act
        let result = PortBridgeAdapterService::new(
            descriptor,
            Arc::new(FixtureTransport::new("postgres", Vec::new())),
        );

        // Assert
        assert_eq!(
            result.err(),
            Some(PortBridgeRouterError::InvalidAtomicGroup)
        );
    }

    #[tokio::test]
    async fn fails_health_when_service_does_not_advertise_its_descriptor() {
        // Arrange
        let descriptor = descriptor("cache", "redis", &["cacheProvider"]);
        let service = PortBridgeAdapterService::new(
            descriptor,
            Arc::new(FixtureTransport::new("redis", Vec::new())),
        )
        .expect("valid adapter service");
        let router = PortBridgeRouter::new(vec![service]).expect("valid router");

        // Act
        let health = router.health().await.expect("health response");

        // Assert
        assert!(!health.ok);
        assert_eq!(health.status, "incompatible");
    }

    #[tokio::test]
    async fn fails_health_when_service_target_differs_from_verified_descriptor() {
        // Arrange
        let descriptor = descriptor("persistence", "fixture-storage", &["executionStore"])
            .with_target("aarch64-apple-darwin");
        let mut capabilities = descriptor.required_wire_capabilities();
        capabilities.retain(|capability| !capability.starts_with("adapter.target="));
        capabilities.insert("adapter.target=x86_64-unknown-linux-gnu".into());
        let service = PortBridgeAdapterService::new(
            descriptor,
            Arc::new(FixtureTransport::new(
                "fixture-storage",
                capabilities.into_iter().collect(),
            )),
        )
        .expect("valid adapter service");
        let router = PortBridgeRouter::new(vec![service]).expect("valid router");

        // Act
        let health = router.health().await.expect("health response");

        // Assert
        assert!(!health.ok);
        assert_eq!(health.status, "incompatible");
    }

    #[test]
    fn rejects_invalid_service_targets() {
        // Arrange
        let descriptor = descriptor("persistence", "fixture-storage", &["executionStore"])
            .with_target("x86_64 unknown linux");

        // Act
        let result = PortBridgeAdapterService::new(
            descriptor,
            Arc::new(FixtureTransport::new("fixture-storage", Vec::new())),
        );

        // Assert
        assert_eq!(result.err(), Some(PortBridgeRouterError::InvalidDescriptor));
    }

    #[tokio::test]
    async fn requires_atomic_group_metadata_before_readiness() {
        // Arrange
        let descriptor = descriptor(
            "persistence",
            "postgresql",
            &["executionStore", "stateStore"],
        )
        .with_atomic_group(["executionStore", "stateStore"]);
        let mut capabilities = descriptor.required_wire_capabilities();
        capabilities.retain(|capability| !capability.starts_with("adapter.atomic_group="));
        let service = PortBridgeAdapterService::new(
            descriptor,
            Arc::new(FixtureTransport::new(
                "postgresql",
                capabilities.into_iter().collect(),
            )),
        )
        .expect("valid adapter service");
        let router = PortBridgeRouter::new(vec![service]).expect("valid router");

        // Act
        let health = router.health().await.expect("health response");

        // Assert
        assert!(!health.ok);
        assert_eq!(health.status, "incompatible");
    }

    #[tokio::test]
    async fn close_closes_client_transports_for_every_service() {
        // Arrange
        let persistence_descriptor = descriptor("persistence", "postgresql", &["executionStore"]);
        let persistence_capabilities = persistence_descriptor.required_wire_capabilities();
        let persistence_transport = Arc::new(FixtureTransport::new(
            "postgresql",
            persistence_capabilities.into_iter().collect(),
        ));
        let persistence =
            PortBridgeAdapterService::new(persistence_descriptor, persistence_transport.clone())
                .expect("valid persistence service");
        let queue_descriptor = descriptor("queue", "kafka", &["jobQueue"]);
        let queue_capabilities = queue_descriptor.required_wire_capabilities();
        let queue_transport = Arc::new(FixtureTransport::new(
            "kafka",
            queue_capabilities.into_iter().collect(),
        ));
        let queue = PortBridgeAdapterService::new(queue_descriptor, queue_transport.clone())
            .expect("valid queue service");
        let router = PortBridgeRouter::new(vec![persistence, queue]).expect("valid router");

        // Act
        router.close().await.expect("client transports close");

        // Assert
        assert!(
            *persistence_transport
                .closed
                .lock()
                .expect("fixture close mutex")
        );
        assert!(*queue_transport.closed.lock().expect("fixture close mutex"));
    }

    #[tokio::test]
    async fn does_not_accept_one_services_capabilities_from_another_service() {
        // Arrange
        let persistence = descriptor("persistence", "postgresql", &["executionStore"])
            .with_capability("executionStore.atomic_commit.v1");
        let persistence_capabilities = persistence.required_wire_capabilities();
        let queue = descriptor("queue", "kafka", &["jobQueue"]);
        let mut queue_capabilities = queue.required_wire_capabilities();
        queue_capabilities.extend(persistence_capabilities);
        let router = PortBridgeRouter::new(vec![
            PortBridgeAdapterService::new(
                persistence,
                Arc::new(FixtureTransport::new("postgres", Vec::new())),
            )
            .expect("valid persistence service"),
            PortBridgeAdapterService::new(
                queue,
                Arc::new(FixtureTransport::new(
                    "kafka",
                    queue_capabilities.into_iter().collect(),
                )),
            )
            .expect("valid queue service"),
        ])
        .expect("valid router");

        // Act
        let health = router.health().await.expect("health response");

        // Assert
        assert!(!health.ok);
        assert_eq!(health.status, "incompatible");
    }

    #[tokio::test]
    async fn does_not_forward_capabilities_omitted_from_a_service_descriptor() {
        // Arrange
        let descriptor = descriptor("persistence", "postgresql", &["executionStore"]);
        let mut capabilities = descriptor.required_wire_capabilities();
        capabilities.insert("jobQueue".into());
        let service = PortBridgeAdapterService::new(
            descriptor,
            Arc::new(FixtureTransport::new(
                "postgresql",
                capabilities.into_iter().collect(),
            )),
        )
        .expect("valid service");
        let router = PortBridgeRouter::new(vec![service]).expect("valid router");

        // Act
        let capabilities = router.capabilities_detailed().await.expect("capabilities");

        // Assert
        assert!(
            !capabilities
                .iter()
                .any(|capability| capability == "jobQueue")
        );
        assert!(
            capabilities
                .iter()
                .any(|capability| capability == "executionStore")
        );
    }

    #[tokio::test]
    async fn readiness_and_capability_checks_stop_at_the_preflight_deadline() {
        // Arrange
        let health_descriptor = descriptor("health", "test-health", &["executionStore"]);
        let health_transport = Arc::new(StalledPreflightTransport {
            capabilities: health_descriptor
                .required_wire_capabilities()
                .into_iter()
                .collect(),
            stalled_operation: StalledPreflightOperation::Health,
        });
        let health_router = PortBridgeRouter::new(vec![
            PortBridgeAdapterService::new(health_descriptor, health_transport)
                .expect("valid health service"),
        ])
        .expect("valid health router")
        .with_preflight_timeout(Duration::from_millis(10));

        let capabilities_descriptor =
            descriptor("capabilities", "test-capabilities", &["stateStore"]);
        let capabilities_transport = Arc::new(StalledPreflightTransport {
            capabilities: capabilities_descriptor
                .required_wire_capabilities()
                .into_iter()
                .collect(),
            stalled_operation: StalledPreflightOperation::Capabilities,
        });
        let capabilities_router = PortBridgeRouter::new(vec![
            PortBridgeAdapterService::new(capabilities_descriptor, capabilities_transport)
                .expect("valid capabilities service"),
        ])
        .expect("valid capabilities router")
        .with_preflight_timeout(Duration::from_millis(10));

        // Act
        let health = health_router.health().await.expect("health response");
        let capabilities = capabilities_router.capabilities_detailed().await;

        // Assert
        assert!(!health.ok);
        assert_eq!(health.status, "timeout");
        assert!(matches!(
            capabilities,
            Err(CoreError::Store { reason: message })
                if message == "adapter service preflight exceeded its deadline"
        ));
    }
}
