use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::fmt::{Display, Formatter, Result as FmtResult};

use crate::domain::context::{EntityKey, ExecutionRef};
use crate::domain::error::CoreError;
use crate::domain::runtime::IdempotencyKey;
use crate::domain::utils::{Component, Version};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Controls state access for an entity invocation target.
pub enum EntityAccess {
    /// Allows the invocation to read and write entity state exclusively.
    #[default]
    Exclusive,
    /// Allows the invocation to read entity state without writing it.
    Shared,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Ord, PartialOrd, Serialize, Deserialize)]
/// A bounded caller-defined scope included in the invocation context.
pub struct Scope(String);

impl Scope {
    /// Maximum number of bytes accepted in a scope value.
    pub const MAX_LEN: usize = 128;

    /// Creates a scope after validating that its value is non-empty and bounded.
    pub fn new(value: impl Into<String>) -> Result<Self, CoreError> {
        let value = value.into();
        Component::validate_bounded(&value, "scope", Self::MAX_LEN)?;
        Ok(Self(value))
    }

    /// Returns the scope value without allocating.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Display for Scope {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str(self.as_str())
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
#[non_exhaustive]
/// Identifies the workflow, service, or entity operation receiving an invocation.
///
/// Targets also define availability and state capabilities used by invocation planning.
pub enum InvocationTarget {
    /// Runs the workflow version as a workflow execution.
    WorkflowRun {
        /// Identifier of the workflow definition.
        #[serde(rename = "workflowId", alias = "workflow_id")]
        workflow_id: String,
        /// Version of the workflow definition.
        version: Version,
        /// Optional caller scope carried with the invocation.
        #[serde(default)]
        scope: Option<Scope>,
    },
    /// Invokes a named handler on a workflow definition.
    WorkflowHandler {
        /// Identifier of the workflow definition.
        #[serde(rename = "workflowId", alias = "workflow_id")]
        workflow_id: String,
        /// Version of the workflow definition.
        version: Version,
        /// Name of the workflow handler to invoke.
        operation: String,
        /// Optional caller scope carried with the invocation.
        #[serde(default)]
        scope: Option<Scope>,
    },
    /// Invokes an operation on a keyed workflow instance.
    WorkflowInstance {
        /// Namespace containing the workflow instance.
        namespace: String,
        /// Identifier of the workflow definition.
        #[serde(rename = "workflowId", alias = "workflow_id")]
        workflow_id: String,
        /// Version of the workflow definition.
        version: Version,
        /// Key identifying the workflow instance.
        key: String,
        /// Name of the instance operation to invoke.
        operation: String,
        /// Optional caller scope carried with the invocation.
        #[serde(default)]
        scope: Option<Scope>,
    },
    /// Invokes a named service handler.
    Service {
        /// Identifier of the service.
        service: String,
        /// Name of the service handler to invoke.
        handler: String,
        /// Optional caller scope carried with the invocation.
        #[serde(default)]
        scope: Option<Scope>,
    },
    /// Invokes a handler on a scoped durable entity.
    Entity {
        /// Organization that owns the entity.
        #[serde(rename = "organizationId", alias = "organization_id")]
        organization_id: String,
        /// Project that owns the entity.
        #[serde(rename = "projectId", alias = "project_id")]
        project_id: String,
        /// Environment containing the entity.
        environment: String,
        /// Service that owns the entity.
        service: String,
        /// Key identifying the entity.
        key: EntityKey,
        /// Name of the entity handler to invoke.
        handler: String,
        /// State access granted to the invocation.
        access: EntityAccess,
        /// Optional caller scope carried with the invocation.
        #[serde(default)]
        scope: Option<Scope>,
    },
}

impl Default for InvocationTarget {
    fn default() -> Self {
        Self::WorkflowRun {
            workflow_id: "default-workflow".into(),
            version: Version::init(),
            scope: None,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Capabilities available for a particular invocation target.
pub struct TargetCapabilities {
    /// Whether the target identifies one keyed workflow or entity instance.
    pub keyed: bool,
    /// Whether the invocation can read state.
    pub can_read_state: bool,
    /// Whether the invocation can write state.
    pub can_write_state: bool,
    /// Whether clients can attach to an execution for this target.
    pub supports_attach: bool,
    /// Whether the target kind can currently be invoked.
    pub available: bool,
}

impl InvocationTarget {
    /// Derives a stable execution reference from this target and an idempotency key.
    pub fn derive_execution(&self, key: &IdempotencyKey) -> Result<ExecutionRef, CoreError> {
        if !self.is_available() {
            return Err(CoreError::UnsupportedTarget {
                target: self.canonical(),
            });
        }
        let id = IdempotencyKey::derive_execution_id_for_target(self, key)?;
        ExecutionRef::new(id, "run-0")
    }

    /// Derives a stable execution reference from this target and a keyless request.
    pub fn derive_keyless_execution(
        &self,
        input: &Value,
        bucket_count: Option<u16>,
        bucket: Option<u16>,
    ) -> Result<ExecutionRef, CoreError> {
        if !self.is_available() {
            return Err(CoreError::UnsupportedTarget {
                target: self.canonical(),
            });
        }
        let id = IdempotencyKey::derive_keyless_execution_id_for_target(
            self,
            input,
            bucket_count,
            bucket,
        )?;
        ExecutionRef::new(id, "run-0")
    }

    /// Derives a stable execution reference within a caller-provided namespace.
    pub fn derive_execution_in_namespace(
        &self,
        namespace: &str,
        key: &IdempotencyKey,
    ) -> Result<ExecutionRef, CoreError> {
        if !self.is_available() {
            return Err(CoreError::UnsupportedTarget {
                target: self.canonical(),
            });
        }
        let id = IdempotencyKey::derive_execution_id_for_invocation(self, namespace, key)?;
        ExecutionRef::new(id, "run-0")
    }

    /// Validates all target components and scope constraints.
    pub fn validate(&self) -> Result<(), CoreError> {
        match self {
            Self::WorkflowRun {
                workflow_id, scope, ..
            } => {
                InvocationTarget::validate_target_component(workflow_id, "workflow_id")?;
                InvocationTarget::validate_scope(scope)?;
            }
            Self::WorkflowHandler {
                workflow_id,
                operation,
                scope,
                ..
            } => {
                InvocationTarget::validate_target_component(workflow_id, "workflow_id")?;
                InvocationTarget::validate_target_component(operation, "operation")?;
                InvocationTarget::validate_scope(scope)?;
            }
            Self::WorkflowInstance {
                namespace,
                workflow_id,
                key,
                operation,
                scope,
                ..
            } => {
                InvocationTarget::validate_target_component(namespace, "namespace")?;
                InvocationTarget::validate_target_component(workflow_id, "workflow_id")?;
                InvocationTarget::validate_target_component(key, "key")?;
                InvocationTarget::validate_target_component(operation, "operation")?;
                InvocationTarget::validate_scope(scope)?;
            }
            Self::Service {
                service,
                handler,
                scope,
            } => {
                InvocationTarget::validate_target_component(service, "service")?;
                InvocationTarget::validate_target_component(handler, "handler")?;
                InvocationTarget::validate_scope(scope)?;
            }
            Self::Entity {
                organization_id,
                project_id,
                environment,
                service,
                handler,
                key,
                scope,
                ..
            } => {
                InvocationTarget::validate_target_component(organization_id, "organization_id")?;
                InvocationTarget::validate_target_component(project_id, "project_id")?;
                InvocationTarget::validate_target_component(environment, "environment")?;
                InvocationTarget::validate_target_component(service, "service")?;
                InvocationTarget::validate_target_component(handler, "handler")?;
                InvocationTarget::validate_scope(scope)?;
                EntityKey::new(key.as_str().to_owned())?;
            }
        }
        Ok(())
    }

    /// Returns the canonical, escaped identifier for this target.
    pub fn canonical(&self) -> String {
        match self {
            Self::WorkflowRun {
                workflow_id,
                version,
                ..
            } => format!(
                "workflow:{}@{version}",
                InvocationTarget::canonical_component(workflow_id)
            ),
            Self::WorkflowHandler {
                workflow_id,
                version,
                operation,
                ..
            } => format!(
                "workflow-handler:{}@{version}#{}",
                InvocationTarget::canonical_component(workflow_id),
                InvocationTarget::canonical_component(operation)
            ),
            Self::WorkflowInstance {
                namespace,
                workflow_id,
                version,
                key,
                operation,
                ..
            } => format!(
                "workflow-instance:{}/{}@{}:{}#{}",
                InvocationTarget::canonical_component(namespace),
                InvocationTarget::canonical_component(workflow_id),
                version,
                InvocationTarget::canonical_component(key),
                InvocationTarget::canonical_component(operation)
            ),
            Self::Service {
                service, handler, ..
            } => format!(
                "service:{}#{}",
                InvocationTarget::canonical_component(service),
                InvocationTarget::canonical_component(handler)
            ),
            Self::Entity {
                organization_id,
                project_id,
                environment,
                service,
                key,
                handler,
                access,
                ..
            } => format!(
                "entity:{}/{}/{}/{}/{}#{}:{}",
                InvocationTarget::canonical_component(organization_id),
                InvocationTarget::canonical_component(project_id),
                InvocationTarget::canonical_component(environment),
                InvocationTarget::canonical_component(service),
                InvocationTarget::canonical_component(key.as_str()),
                InvocationTarget::canonical_component(handler),
                match access {
                    EntityAccess::Exclusive => "exclusive",
                    EntityAccess::Shared => "shared",
                }
            ),
        }
    }

    /// Returns the optional caller scope carried by this target.
    pub fn scope(&self) -> Option<&Scope> {
        match self {
            Self::WorkflowRun { scope, .. }
            | Self::WorkflowHandler { scope, .. }
            | Self::WorkflowInstance { scope, .. }
            | Self::Service { scope, .. }
            | Self::Entity { scope, .. } => scope.as_ref(),
        }
    }

    /// Returns whether this target identifies a keyed workflow or entity instance.
    pub const fn is_keyed(&self) -> bool {
        matches!(self, Self::Entity { .. } | Self::WorkflowInstance { .. })
    }

    /// Returns whether an invocation of this target can read state.
    pub const fn can_read_state(&self) -> bool {
        !matches!(self, Self::Service { .. })
    }

    /// Returns whether an invocation of this target can write state.
    pub const fn can_write_state(&self) -> bool {
        matches!(
            self,
            Self::WorkflowRun { .. }
                | Self::WorkflowHandler { .. }
                | Self::WorkflowInstance { .. }
                | Self::Entity {
                    access: EntityAccess::Exclusive,
                    ..
                }
        )
    }

    /// Returns whether clients can attach to executions for this target.
    pub const fn supports_attach(&self) -> bool {
        matches!(
            self,
            Self::WorkflowRun { .. } | Self::WorkflowHandler { .. } | Self::WorkflowInstance { .. }
        )
    }

    /// Returns whether this target kind is supported for invocation.
    pub const fn is_available(&self) -> bool {
        matches!(
            self,
            Self::WorkflowRun { .. }
                | Self::WorkflowHandler { .. }
                | Self::WorkflowInstance { .. }
                | Self::Entity { .. }
        )
    }

    /// Summarizes the invocation and state capabilities of this target.
    pub const fn capabilities(&self) -> TargetCapabilities {
        TargetCapabilities {
            keyed: self.is_keyed(),
            can_read_state: self.can_read_state(),
            can_write_state: self.can_write_state(),
            supports_attach: self.supports_attach(),
            available: self.is_available(),
        }
    }

    /// Validates the target and returns an error if its kind cannot be invoked.
    pub fn ensure_invokable(&self) -> Result<(), CoreError> {
        self.validate()?;
        if self.is_available() {
            Ok(())
        } else {
            Err(CoreError::UnsupportedTarget {
                target: self.canonical(),
            })
        }
    }
}

impl InvocationTarget {
    pub(crate) fn canonical_component(value: &str) -> String {
        let mut result = String::with_capacity(value.len());
        for byte in value.bytes() {
            if byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-' | b'~') {
                result.push(byte as char);
            } else {
                result.push('%');
                result.push(char::from(b"0123456789ABCDEF"[(byte >> 4) as usize]));
                result.push(char::from(b"0123456789ABCDEF"[(byte & 0x0f) as usize]));
            }
        }
        result
    }

    fn validate_target_component(value: &str, label: &str) -> Result<(), CoreError> {
        Component::validate_bounded(value, label, 256)
    }

    fn validate_scope(scope: &Option<Scope>) -> Result<(), CoreError> {
        if let Some(scope) = scope {
            Scope::new(scope.as_str().to_owned())?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::Scope;
    use crate::domain::context::{
        CoreError, EntityAccess, EntityKey, IdempotencyKey, InvocationTarget, TargetCapabilities,
        Version,
    };
    use serde_json::json;

    fn entity_key() -> EntityKey {
        EntityKey::new("cart-1").expect("valid entity key")
    }

    fn workflow_run() -> InvocationTarget {
        InvocationTarget::WorkflowRun {
            workflow_id: "orders".into(),
            version: Version::init(),
            scope: None,
        }
    }

    fn workflow_handler() -> InvocationTarget {
        InvocationTarget::WorkflowHandler {
            workflow_id: "orders".into(),
            version: Version::init(),
            operation: "cancel".into(),
            scope: Some(Scope::new("tenant").expect("valid scope")),
        }
    }

    fn workflow_instance() -> InvocationTarget {
        InvocationTarget::WorkflowInstance {
            namespace: "prod".into(),
            workflow_id: "orders".into(),
            version: Version::init(),
            key: "k-1".into(),
            operation: "status".into(),
            scope: None,
        }
    }

    fn service() -> InvocationTarget {
        InvocationTarget::Service {
            service: "billing".into(),
            handler: "charge".into(),
            scope: None,
        }
    }

    fn entity(access: EntityAccess) -> InvocationTarget {
        InvocationTarget::Entity {
            organization_id: "org".into(),
            project_id: "proj".into(),
            environment: "prod".into(),
            service: "carts".into(),
            key: entity_key(),
            handler: "add".into(),
            access,
            scope: None,
        }
    }

    #[test]
    fn a_service_target_reports_the_scope_it_carries() {
        // Arrange
        let target = InvocationTarget::Service {
            service: "billing".into(),
            handler: "charge".into(),
            scope: Some(Scope::new("tenant").expect("scope")),
        };

        // Act
        let scope = target.scope();

        // Assert
        assert_eq!(scope, Some(&Scope::new("tenant").expect("scope")));
    }

    #[test]
    fn a_scope_is_bounded_and_renders_as_its_text() {
        // Arrange
        let raw = "tenant-a";

        // Act
        let scope = Scope::new(raw).expect("valid scope");
        let too_long = Scope::new("x".repeat(Scope::MAX_LEN + 1));
        let empty = Scope::new("   ");

        // Assert
        assert_eq!(scope.as_str(), raw);
        assert_eq!(scope.to_string(), raw);
        assert!(too_long.is_err());
        assert!(empty.is_err());
    }

    #[test]
    fn the_default_target_is_an_available_workflow_run() {
        // Arrange
        let target = InvocationTarget::default();

        // Act
        let capabilities = target.capabilities();

        // Assert
        assert!(matches!(target, InvocationTarget::WorkflowRun { .. }));
        assert!(capabilities.available);
        assert!(!capabilities.keyed);
    }

    #[test]
    fn every_variant_validates_when_its_components_are_well_formed() {
        // Arrange
        let targets = [
            workflow_run(),
            workflow_handler(),
            workflow_instance(),
            service(),
            entity(EntityAccess::Exclusive),
        ];

        // Act
        let results: Vec<Result<(), CoreError>> =
            targets.iter().map(InvocationTarget::validate).collect();

        // Assert
        assert!(results.iter().all(Result::is_ok));
    }

    #[test]
    fn a_blank_component_is_rejected_in_every_variant() {
        // Arrange
        let targets = [
            InvocationTarget::WorkflowRun {
                workflow_id: "  ".into(),
                version: Version::init(),
                scope: None,
            },
            InvocationTarget::WorkflowHandler {
                workflow_id: "orders".into(),
                version: Version::init(),
                operation: "  ".into(),
                scope: None,
            },
            InvocationTarget::WorkflowInstance {
                namespace: "  ".into(),
                workflow_id: "orders".into(),
                version: Version::init(),
                key: "k".into(),
                operation: "status".into(),
                scope: None,
            },
            InvocationTarget::Service {
                service: "billing".into(),
                handler: "  ".into(),
                scope: None,
            },
            InvocationTarget::Entity {
                organization_id: "  ".into(),
                project_id: "proj".into(),
                environment: "prod".into(),
                service: "carts".into(),
                key: entity_key(),
                handler: "add".into(),
                access: EntityAccess::Shared,
                scope: None,
            },
        ];

        // Act
        let results: Vec<Result<(), CoreError>> =
            targets.iter().map(InvocationTarget::validate).collect();

        // Assert
        assert!(results.iter().all(Result::is_err));
    }

    #[test]
    fn an_oversized_scope_is_rejected_during_validation() {
        // Arrange
        let target = InvocationTarget::WorkflowRun {
            workflow_id: "orders".into(),
            version: Version::init(),
            scope: Some(Scope("x".repeat(Scope::MAX_LEN + 1))),
        };

        // Act
        let result = target.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn the_canonical_form_is_stable_for_every_variant() {
        // Arrange
        let targets = [
            workflow_run(),
            workflow_handler(),
            workflow_instance(),
            service(),
            entity(EntityAccess::Exclusive),
            entity(EntityAccess::Shared),
        ];

        // Act
        let canonical: Vec<String> = targets.iter().map(InvocationTarget::canonical).collect();

        // Assert
        assert_eq!(canonical[0], "workflow:orders@1.0.0");
        assert_eq!(canonical[1], "workflow-handler:orders@1.0.0#cancel");
        assert_eq!(
            canonical[2],
            "workflow-instance:prod/orders@1.0.0:k-1#status"
        );
        assert_eq!(canonical[3], "service:billing#charge");
        assert_eq!(
            canonical[4],
            "entity:org/proj/prod/carts/cart-1#add:exclusive"
        );
        assert!(canonical[5].ends_with(":shared"));
    }

    #[test]
    fn canonical_component_percent_encodes_every_reserved_byte() {
        // Arrange
        let raw = "a/b c~d.e_f-g";

        // Act
        let encoded = InvocationTarget::canonical_component(raw);

        // Assert
        assert_eq!(encoded, "a%2Fb%20c~d.e_f-g");
    }

    #[test]
    fn scope_reads_back_the_declared_scope_for_every_variant() {
        // Arrange
        let scoped = workflow_handler();
        let unscoped = workflow_run();

        // Act
        let present = scoped.scope().map(Scope::as_str).map(str::to_owned);
        let absent = unscoped.scope();

        // Assert
        assert_eq!(present.as_deref(), Some("tenant"));
        assert!(absent.is_none());
    }

    #[test]
    fn the_capability_matrix_matches_each_variant() {
        // Arrange
        let run = workflow_run();
        let handler = workflow_handler();
        let instance = workflow_instance();
        let service_target = service();
        let exclusive = entity(EntityAccess::Exclusive);
        let shared = entity(EntityAccess::Shared);

        // Act
        let matrix: Vec<TargetCapabilities> = [
            &run,
            &handler,
            &instance,
            &service_target,
            &exclusive,
            &shared,
        ]
        .iter()
        .map(|target| target.capabilities())
        .collect();

        // Assert
        assert_eq!(
            matrix[0],
            TargetCapabilities {
                keyed: false,
                can_read_state: true,
                can_write_state: true,
                supports_attach: true,
                available: true,
            }
        );
        assert!(matrix[2].keyed);
        assert_eq!(
            matrix[3],
            TargetCapabilities {
                keyed: false,
                can_read_state: false,
                can_write_state: false,
                supports_attach: false,
                available: false,
            }
        );
        assert!(matrix[4].can_write_state);
        assert!(!matrix[5].can_write_state);
        assert!(!matrix[5].supports_attach);
    }

    #[test]
    fn ensure_invokable_accepts_available_targets_and_rejects_the_service_target() {
        // Arrange
        let available = workflow_run();
        let unavailable = service();

        // Act
        let ok = available.ensure_invokable();
        let rejected = unavailable.ensure_invokable();

        // Assert
        assert!(ok.is_ok());
        assert!(matches!(rejected, Err(CoreError::UnsupportedTarget { .. })));
    }

    #[test]
    fn ensure_invokable_reports_the_validation_error_before_availability() {
        // Arrange
        let target = InvocationTarget::Service {
            service: "  ".into(),
            handler: "charge".into(),
            scope: None,
        };

        // Act
        let result = target.ensure_invokable();

        // Assert
        assert!(matches!(result, Err(CoreError::InvalidCommand { .. })));
    }

    #[test]
    fn derive_execution_builds_a_stable_reference_for_an_available_target() {
        // Arrange
        let target = workflow_run();
        let key = IdempotencyKey::new("order-1").expect("valid key");

        // Act
        let first = target.derive_execution(&key).expect("derives");
        let second = target.derive_execution(&key).expect("derives");

        // Assert
        assert_eq!(first, second);
        assert_eq!(first.run_id.as_ref(), "run-0");
        assert!(!first.execution_id.is_empty());
    }

    #[test]
    fn derive_execution_rejects_an_unavailable_target() {
        // Arrange
        let target = service();
        let key = IdempotencyKey::new("order-1").expect("valid key");

        // Act
        let result = target.derive_execution(&key);

        // Assert
        assert!(matches!(result, Err(CoreError::UnsupportedTarget { .. })));
    }

    #[test]
    fn derive_keyless_execution_uses_a_stable_fanout_identity() {
        // Arrange
        let target = workflow_run();
        let input = json!({"b": 2, "a": 1});

        // Act
        let first = target
            .derive_keyless_execution(&input, Some(32), None)
            .expect("derives");
        let second = target
            .derive_keyless_execution(&json!({"a": 1, "b": 2}), Some(32), None)
            .expect("derives");

        // Assert
        assert_eq!(first, second);
        assert!(first.execution_id.starts_with("fanout_"));
    }

    #[test]
    fn derive_execution_in_namespace_separates_two_namespaces() {
        // Arrange
        let target = workflow_run();
        let key = IdempotencyKey::new("order-1").expect("valid key");

        // Act
        let first = target
            .derive_execution_in_namespace("prod", &key)
            .expect("derives");
        let second = target
            .derive_execution_in_namespace("staging", &key)
            .expect("derives");
        let rejected = service().derive_execution_in_namespace("prod", &key);

        // Assert
        assert_ne!(first.execution_id, second.execution_id);
        assert!(matches!(rejected, Err(CoreError::UnsupportedTarget { .. })));
    }

    #[test]
    fn a_target_round_trips_through_json_with_its_type_tag() {
        // Arrange
        let target = entity(EntityAccess::Shared);

        // Act
        let encoded = serde_json::to_value(&target).expect("serialize");
        let decoded: InvocationTarget = serde_json::from_value(encoded.clone()).expect("decode");
        let aliased: InvocationTarget = serde_json::from_value(json!({
            "type": "entity",
            "organization_id": "org",
            "project_id": "proj",
            "environment": "prod",
            "service": "carts",
            "key": "cart-1",
            "handler": "add",
            "access": "shared"
        }))
        .expect("snake case aliases decode");

        // Assert
        assert_eq!(encoded["type"], json!("entity"));
        assert_eq!(decoded, target);
        assert_eq!(aliased, target);

        let workflow_encoded = serde_json::to_value(workflow_run()).expect("serialize workflow");
        let workflow_aliased: InvocationTarget = serde_json::from_value(json!({
            "type": "workflowRun",
            "workflow_id": "orders",
            "version": "1.0.0"
        }))
        .expect("workflow snake case alias decodes");
        assert_eq!(workflow_encoded["workflowId"], json!("orders"));
        assert_eq!(workflow_aliased, workflow_run());
    }

    #[test]
    fn the_entity_access_default_is_exclusive_and_round_trips() {
        // Arrange
        let access = EntityAccess::default();

        // Act
        let encoded = serde_json::to_value(access).expect("serialize");
        let decoded: EntityAccess = serde_json::from_value(encoded.clone()).expect("decode");

        // Assert
        assert_eq!(access, EntityAccess::Exclusive);
        assert_eq!(encoded, json!("exclusive"));
        assert_eq!(decoded, access);
    }
}
