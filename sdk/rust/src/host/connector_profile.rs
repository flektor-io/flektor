use crate::host::connector_limits::ConnectorLimitPolicy;
#[cfg(all(
    feature = "protocol",
    feature = "plugin-host",
    feature = "plugin-manager",
    not(target_arch = "wasm32")
))]
use crate::plugins::api::CapabilityRequirement;
use crate::plugins::api::{
    CAPABILITY_INVALID, CAPABILITY_MISSING, CAPABILITY_PROVIDER_FAILED,
    CAPABILITY_SCHEMA_INCOMPATIBLE, CAPABILITY_UNAUTHORIZED, CapabilityDescriptor,
    CapabilityInvocationRequest, CapabilityInvoker, CapabilityProvider, ConnectorPackage,
    ConnectorProfile, EGRESS_DENIED, OperatorDescriptor, OperatorError, ProviderDescriptor,
};
use async_trait::async_trait;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::error::{ErrorCode, StructuredError};
use flektor_host::CapabilityBinding;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::{Instant, timeout, timeout_at};

const HEALTH_TIMEOUT: Duration = Duration::from_secs(30);

/// Classifies a connector-profile startup failure into the stable Host error codes.
pub fn startup_error(error: OperatorError) -> CoreError {
    let classified = match error.code.as_str() {
        CAPABILITY_MISSING => CoreError::CapabilityUnavailable {
            capability: error.message,
        },
        CAPABILITY_PROVIDER_FAILED => CoreError::CapabilityUnavailable {
            capability: "connector provider health".into(),
        },
        CAPABILITY_SCHEMA_INCOMPATIBLE => CoreError::CapabilityIncompatible {
            capability: "connector profile".into(),
            reason: error.message,
        },
        EGRESS_DENIED => CoreError::PolicyRejected {
            reason: "connector profile egress is denied".into(),
        },
        CAPABILITY_UNAUTHORIZED => CoreError::AuthorizationDenied {
            permission: error.message,
            decision_id: "connector-profile".into(),
        },
        _ => CoreError::InvalidCommand {
            reason: error.message,
        },
    };
    StructuredError::new(
        ErrorCode::from(&classified).as_str(),
        classified.to_string(),
    )
    .with_origin("flektor.connector-profile", error.code)
    .into_error()
}

/// Binds one package requirement to the first provider that offers exactly its contract.
#[cfg(all(
    feature = "protocol",
    feature = "plugin-host",
    feature = "plugin-manager",
    not(target_arch = "wasm32")
))]
pub(crate) fn bind_requirement(
    requirement: &CapabilityRequirement,
    providers: &[Arc<dyn CapabilityProvider>],
    host_egress_configured: bool,
    limits: &ConnectorLimitPolicy,
) -> Result<Option<CapabilityBinding>, OperatorError> {
    let Some((provider, descriptor)) = providers.iter().find_map(|provider| {
        let descriptor = provider.catalog().capability(&requirement.name)?;
        Some((provider, descriptor))
    }) else {
        return Ok(None);
    };
    if descriptor.request_schema_digest != requirement.request_schema_digest
        || descriptor.response_schema_digest != requirement.response_schema_digest
    {
        return Err(OperatorError::capability_schema_incompatible(
            &requirement.name,
        ));
    }
    if descriptor.egress && !host_egress_configured {
        return Err(OperatorError::new(
            EGRESS_DENIED,
            "connector package requires host-authorized egress",
        ));
    }
    CapabilityBinding::with_schema_digests(
        &requirement.name,
        &requirement.request_schema_digest,
        &requirement.response_schema_digest,
        Arc::new(HealthyProvider {
            provider: Arc::clone(provider),
            limits: Some(limits.clone()),
        }),
    )
    .map(Some)
}

pub(crate) async fn bind_profile(
    profile: &ConnectorProfile,
    packages: &mut Vec<Box<dyn ConnectorPackage>>,
    providers: &[Arc<dyn CapabilityProvider>],
    host_egress_configured: bool,
    limits: Option<&ConnectorLimitPolicy>,
) -> Result<ConnectorProfileBindings, OperatorError> {
    profile.validate()?;
    let mut package_ids = BTreeSet::new();
    for package in packages.iter() {
        if !package_ids.insert(&package.manifest().package_id) {
            return Err(OperatorError::new(
                CAPABILITY_INVALID,
                "duplicate registered package",
            ));
        }
    }
    let mut requirements = BTreeMap::new();
    for pin in &profile.packages {
        let package = packages
            .iter()
            .find(|package| package.manifest().package_id == pin.package_id)
            .ok_or_else(|| OperatorError::capability_missing(&pin.package_id))?;
        pin.verify(package.as_ref())?;
        for permission in &package.manifest().permissions {
            if !profile.permissions.contains(permission) {
                return Err(OperatorError::capability_unauthorized(permission));
            }
        }
        for requirement in &package.manifest().capability_requirements {
            if let Some((previous, _)) =
                requirements.insert(&requirement.name, (requirement, &pin.package_id))
                && previous != requirement
            {
                return Err(OperatorError::capability_schema_incompatible(
                    &requirement.name,
                ));
            }
        }
    }
    let mut registered = BTreeMap::new();
    for provider in providers {
        ProviderDescriptor::from_catalog(provider.catalog())
            .map_err(|_| OperatorError::new(CAPABILITY_INVALID, "provider catalog is invalid"))?;
        if registered
            .insert(&provider.catalog().provider.id, provider)
            .is_some()
        {
            return Err(OperatorError::new(
                CAPABILITY_INVALID,
                "duplicate registered provider",
            ));
        }
    }
    let mut selected = BTreeSet::new();
    let mut bound = Vec::with_capacity(profile.bindings.len());
    for binding in &profile.bindings {
        let (requirement, package_id) = requirements
            .get(&binding.capability)
            .ok_or_else(|| OperatorError::capability_missing(&binding.capability))?;
        if &binding.requirement() != *requirement {
            return Err(OperatorError::capability_schema_incompatible(
                &binding.capability,
            ));
        }
        let provider = registered
            .get(&binding.provider.id)
            .ok_or_else(|| OperatorError::capability_missing(&binding.provider.id))?;
        if binding.provider != provider.catalog().provider {
            return Err(OperatorError::capability_schema_incompatible(
                &binding.capability,
            ));
        }
        let descriptor = provider
            .catalog()
            .capability(&binding.capability)
            .ok_or_else(|| OperatorError::capability_missing(&binding.capability))?;
        binding.verify(descriptor)?;
        if &descriptor.package_id != *package_id {
            return Err(OperatorError::capability_schema_incompatible(
                &binding.capability,
            ));
        }
        for permission in &descriptor.permissions {
            if !profile.permissions.contains(permission) {
                return Err(OperatorError::capability_unauthorized(permission));
            }
        }
        if descriptor.egress && (!profile.allow_egress || !host_egress_configured) {
            return Err(OperatorError::new(
                EGRESS_DENIED,
                "connector profile requires host-authorized egress",
            ));
        }
        selected.insert(&binding.provider.id);
        // Each capability shares the host-owned provider. The Arc keeps that provider alive for
        // registry invocations after startup and avoids duplicating clients or health state.
        let invoker = Arc::new(HealthyProvider {
            provider: Arc::clone(provider),
            limits: limits.cloned(),
        });
        bound.push(CapabilityBinding::with_schema_digests(
            &binding.capability,
            &binding.request_schema_digest,
            &binding.response_schema_digest,
            invoker,
        )?);
    }
    let bound_capabilities = profile
        .bindings
        .iter()
        .map(|binding| binding.capability.as_str())
        .collect::<BTreeSet<_>>();
    let mut unavailable_optional = BTreeMap::<String, BTreeSet<String>>::new();
    for (name, (_, package_id)) in &requirements {
        if bound_capabilities.contains(name.as_str()) {
            continue;
        }
        let operations = packages
            .iter()
            .filter(|package| package.manifest().package_id == **package_id)
            .flat_map(|package| package.operators())
            .filter(|operator| {
                operator
                    .descriptor
                    .capability_requirements
                    .iter()
                    .any(|requirement| requirement.name == **name)
            })
            .map(|operator| OperatorDescriptor::normalize_kind(&operator.descriptor.kind));
        unavailable_optional
            .entry((*name).into())
            .or_default()
            .extend(operations);
    }
    // All identity and policy checks complete before any provider is asked to probe its backend.
    let health_deadline = Instant::now() + HEALTH_TIMEOUT;
    for name in selected {
        timeout_at(health_deadline, registered[name].health())
            .await
            .map_err(|_| {
                OperatorError::capability_provider_failed("connector provider health timed out")
            })?
            .map_err(|_| {
                OperatorError::capability_provider_failed("connector provider is not healthy")
            })?;
    }
    packages.retain(|package| {
        profile
            .packages
            .iter()
            .any(|pin| pin.package_id == package.manifest().package_id)
    });
    Ok(ConnectorProfileBindings {
        capabilities: bound,
        unavailable_optional,
    })
}

#[derive(Default)]
pub(crate) struct ConnectorProfileBindings {
    pub capabilities: Vec<CapabilityBinding>,
    pub unavailable_optional: BTreeMap<String, BTreeSet<String>>,
}

struct HealthyProvider {
    provider: Arc<dyn CapabilityProvider>,
    limits: Option<ConnectorLimitPolicy>,
}

#[async_trait]
impl CapabilityInvoker for HealthyProvider {
    async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
        self.invoke_with_context(CapabilityInvocationRequest {
            capability: capability.into(),
            operation: String::new(),
            descriptor_digest: String::new(),
            request_schema_digest: String::new(),
            response_schema_digest: String::new(),
            input,
            context: Default::default(),
        })
        .await
    }

    fn capability_descriptor(&self, capability: &str) -> Option<&CapabilityDescriptor> {
        self.provider.catalog().capability(capability)
    }

    fn max_in_flight(&self, capability: &str) -> Option<usize> {
        self.provider.max_in_flight(capability)
    }

    async fn invoke_with_context(
        &self,
        mut request: CapabilityInvocationRequest,
    ) -> Result<Value, OperatorError> {
        let descriptor = self
            .provider
            .catalog()
            .capability(&request.capability)
            .ok_or_else(|| OperatorError::capability_missing(&request.capability))?;
        if (!request.operation.is_empty() && request.operation != descriptor.operation)
            || (!request.descriptor_digest.is_empty()
                && request.descriptor_digest != descriptor.digest)
            || (!request.request_schema_digest.is_empty()
                && request.request_schema_digest != descriptor.request_schema_digest)
            || (!request.response_schema_digest.is_empty()
                && request.response_schema_digest != descriptor.response_schema_digest)
        {
            return Err(OperatorError::capability_schema_incompatible(
                &request.capability,
            ));
        }
        if let Some(limits) = &self.limits {
            limits.admit(&descriptor.package_id, &request.input).await?;
        }
        let bound = if let Some(deadline) = request.context.deadline_unix_ms {
            let remaining =
                deadline.saturating_sub(chrono::Utc::now().timestamp_millis().max(0) as u64);
            if remaining == 0 {
                return Err(OperatorError::deadline_exceeded());
            }
            Duration::from_millis(remaining).min(HEALTH_TIMEOUT)
        } else {
            HEALTH_TIMEOUT
        };
        timeout(bound, self.provider.health())
            .await
            .map_err(|_| {
                if bound < HEALTH_TIMEOUT {
                    OperatorError::deadline_exceeded()
                } else {
                    OperatorError::capability_provider_failed("connector provider health timed out")
                }
            })?
            .map_err(|_| {
                OperatorError::capability_provider_failed("connector provider is not healthy")
            })?;
        if request
            .context
            .deadline_unix_ms
            .is_some_and(|deadline| deadline <= chrono::Utc::now().timestamp_millis().max(0) as u64)
        {
            return Err(OperatorError::deadline_exceeded());
        }
        request.operation = descriptor.operation.clone();
        request.descriptor_digest = descriptor.digest.clone();
        request.request_schema_digest = descriptor.request_schema_digest.clone();
        request.response_schema_digest = descriptor.response_schema_digest.clone();
        self.provider.invoke(request).await
    }
}
