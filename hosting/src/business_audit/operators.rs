//! The `FLEKTOR.AUDIT` connector package and the producer router of the append capability.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use flektor_contracts::ports::{AUDIT_APPEND_CAPABILITY, AUDIT_QUERY_CAPABILITY, AuditError};
use flektor_plugin_sdk::{
    CapabilityInvocationRequest, CapabilityInvoker, CapabilityRequirement, ConnectorError,
    ConnectorErrorKind, ConnectorPackageManifest, EffectClass, EffectDeclaration, Invocation,
    OperatorDescriptor, OperatorError, OperatorHandler, OperatorOutput, OperatorRegistration,
    StaticConnectorPackage,
};
use serde_json::{Map, Value, json};

use crate::CapabilityBinding;
use crate::business_audit::AuditAppendCapability;

/// Operator that appends one business audit event.
pub const AUDIT_APPEND_OPERATOR: &str = "FLEKTOR.AUDIT.APPEND";
/// Operator that reads one page of business audit events of the execution scope.
pub const AUDIT_QUERY_OPERATOR: &str = "FLEKTOR.AUDIT.QUERY";
const PACKAGE_ID: &str = "flektor-audit";
const NAMESPACE: &str = "flektor.audit";
const PRODUCER_FIELD: &str = "producerId";

/// Sends an append to the producer that owns the schema identity of the request.
///
/// A Host binds one provider to a capability, and each producer has its own attributes schema.
pub struct AuditProducerRouter {
    producers: BTreeMap<String, Arc<AuditAppendCapability>>,
}

impl AuditProducerRouter {
    /// Builds the router, the binding of the append capability, and the requirement of each
    /// producer by its identifier.
    pub fn bind(
        producers: Vec<(String, AuditAppendCapability)>,
    ) -> Result<(CapabilityBinding, BTreeMap<String, CapabilityRequirement>), AuditError> {
        let mut router = Self {
            producers: BTreeMap::new(),
        };
        let mut requirements = BTreeMap::new();
        for (producer_id, capability) in producers {
            let requirement = capability.requirement();
            if requirements
                .insert(producer_id, requirement.clone())
                .is_some()
            {
                return Err(AuditError::Invalid("producerId values must be unique"));
            }
            router
                .producers
                .insert(requirement.request_schema_digest, Arc::new(capability));
        }
        let requirement = requirements.values().next().ok_or(AuditError::Invalid(
            "businessAudit needs at least one producer",
        ))?;
        let binding = CapabilityBinding::with_schema_digests(
            AUDIT_APPEND_CAPABILITY,
            requirement.request_schema_digest.clone(),
            requirement.response_schema_digest.clone(),
            Arc::new(router),
        )
        .map_err(|_| AuditError::Invalid("the append capability binding is invalid"))?;
        Ok((binding, requirements))
    }
}

#[async_trait]
impl CapabilityInvoker for AuditProducerRouter {
    async fn invoke(&self, capability: &str, _input: Value) -> Result<Value, OperatorError> {
        if capability != AUDIT_APPEND_CAPABILITY {
            return Err(OperatorError::capability_missing(capability));
        }
        Err(OperatorError::new(
            "AUTHORIZATION_DENIED",
            "audit append requires Host-authenticated execution context",
        )
        .with_kind(ConnectorErrorKind::Authorization))
    }

    fn has_capability(&self, capability: &str) -> bool {
        capability == AUDIT_APPEND_CAPABILITY
    }

    fn max_in_flight(&self, capability: &str) -> Option<usize> {
        self.producers
            .values()
            .next()
            .and_then(|producer| producer.max_in_flight(capability))
    }

    async fn invoke_with_context(
        &self,
        request: CapabilityInvocationRequest,
    ) -> Result<Value, OperatorError> {
        self.producers
            .get(&request.request_schema_digest)
            .ok_or_else(|| OperatorError::capability_schema_incompatible(AUDIT_APPEND_CAPABILITY))?
            .invoke_with_context(request)
            .await
    }
}

struct AppendHandler {
    requirements: BTreeMap<String, CapabilityRequirement>,
}

impl AppendHandler {
    /// `producerId` can be omitted when the Host has only one producer.
    fn requirement(
        &self,
        input: &mut Map<String, Value>,
    ) -> Result<&CapabilityRequirement, OperatorError> {
        let requirement = match input.remove(PRODUCER_FIELD) {
            Some(Value::String(producer_id)) => self.requirements.get(&producer_id),
            Some(_) => None,
            None if self.requirements.len() == 1 => self.requirements.values().next(),
            None => None,
        };
        requirement.ok_or_else(|| {
            OperatorError::new(
                "AUDIT_EVENT_INVALID",
                "producerId does not name a producer of the Host",
            )
            .with_kind(ConnectorErrorKind::Validation)
        })
    }
}

#[async_trait]
impl OperatorHandler for AppendHandler {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        let mut input = invocation
            .input
            .as_object()
            .cloned()
            .ok_or_else(|| OperatorError::invalid("audit event must be an object"))?;
        let requirement = self.requirement(&mut input)?;
        let output = invocation
            .services
            .capabilities
            .invoke_required(requirement, Value::Object(input))
            .await?;
        Ok(OperatorOutput {
            output,
            ..Default::default()
        })
    }
}

struct QueryHandler {
    requirement: CapabilityRequirement,
}

#[async_trait]
impl OperatorHandler for QueryHandler {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        invocation.services.check_cancelled()?;
        let output = invocation
            .services
            .capabilities
            .invoke_required(&self.requirement, invocation.input.clone())
            .await?;
        Ok(OperatorOutput {
            output,
            ..Default::default()
        })
    }
}

/// Returns the connector package with the append and query operators.
pub fn audit_package(
    producers: BTreeMap<String, CapabilityRequirement>,
    query: CapabilityRequirement,
) -> Result<StaticConnectorPackage, ConnectorError> {
    let append = OperatorRegistration::new(
        append_descriptor(),
        Arc::new(AppendHandler {
            requirements: producers,
        }),
    );
    let query = OperatorRegistration::new(
        query_descriptor(),
        Arc::new(QueryHandler { requirement: query }),
    );
    Ok(StaticConnectorPackage::from_registrations_with_manifest(
        ConnectorPackageManifest::new(PACKAGE_ID, NAMESPACE, env!("CARGO_PKG_VERSION")),
        vec![append, query],
        Arc::new(|_| Ok(())),
    ))
}

fn object(value: Value) -> Map<String, Value> {
    match value {
        Value::Object(fields) => fields,
        _ => Map::new(),
    }
}

fn descriptor(kind: &str, label: &str, description: &str, capability: &str) -> OperatorDescriptor {
    OperatorDescriptor {
        kind: kind.into(),
        schema_version: 1,
        label: label.into(),
        description: description.into(),
        category: "governance".into(),
        icon: "clipboard".into(),
        output_schema: object(json!({"type": "object"})),
        graph_rules: object(json!({"terminal": false})),
        capabilities: vec![capability.into(), "external".into()],
        ..Default::default()
    }
}

fn append_descriptor() -> OperatorDescriptor {
    OperatorDescriptor {
        config_schema: object(json!({
            "type": "object",
            "required": [
                "eventKey", "eventType", "occurredAt", "resource", "action", "result",
                "attributes"
            ],
            "properties": {
                "producerId": {"type": "string", "minLength": 1, "maxLength": 128},
                "eventKey": {"type": "string", "minLength": 1, "maxLength": 256},
                "eventType": {"type": "string", "minLength": 1, "maxLength": 128},
                "occurredAt": {"type": "string"},
                "resource": {"type": "object"},
                "action": {"type": "string", "minLength": 1, "maxLength": 128},
                "result": {"type": "string", "minLength": 1, "maxLength": 128},
                "attributes": {"type": "object"}
            }
        })),
        // The store deduplicates by `(tenant, producer, eventKey)`.
        effect: Some(EffectDeclaration {
            key_placement: Some("eventKey".into()),
            ..EffectDeclaration::fixed(EffectClass::IdempotentByKey)
        }),
        ..descriptor(
            AUDIT_APPEND_OPERATOR,
            "Append audit event",
            "Records one immutable business fact.",
            AUDIT_APPEND_CAPABILITY,
        )
    }
}

fn query_descriptor() -> OperatorDescriptor {
    OperatorDescriptor {
        config_schema: object(json!({
            "type": "object",
            "properties": {
                "filter": {"type": "object"},
                "pageSize": {"type": "integer", "minimum": 1, "maximum": 100},
                "cursor": {"type": "string"}
            }
        })),
        effect: Some(EffectDeclaration::fixed(EffectClass::Pure)),
        ..descriptor(
            AUDIT_QUERY_OPERATOR,
            "Query audit events",
            "Reads one page of business facts of the execution scope.",
            AUDIT_QUERY_CAPABILITY,
        )
    }
}
