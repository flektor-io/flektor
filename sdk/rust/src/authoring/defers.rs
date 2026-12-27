#[derive(Clone, Copy, Debug, PartialEq, Eq, Ord, PartialOrd)]
#[non_exhaustive]
/// Workflow outcomes that can trigger a deferred invocation.
pub enum DeferRunOn {
    /// Run after the workflow completes successfully.
    Success,
    /// Run after the workflow fails.
    Failure,
    /// Run after the workflow is cancelled.
    Cancelled,
}

impl DeferRunOn {
    pub(super) fn into_engine(self) -> EngineDeferRunOn {
        match self {
            Self::Success => EngineDeferRunOn::Success,
            Self::Failure => EngineDeferRunOn::Failure,
            Self::Cancelled => EngineDeferRunOn::Cancelled,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
/// Reason a deferred invocation could not be converted into a valid runtime request.
pub enum DeferBuildError {
    #[error("defer target version is invalid")]
    /// The configured target version is not a supported workflow version.
    InvalidVersion,
    #[error("defer target scope is invalid")]
    /// The configured target scope is invalid.
    InvalidScope,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
/// Workflow identity and optional scope used as the target of a deferred invocation.
#[allow(missing_docs)]
pub struct DeferTarget {
    pub workflow: String,
    pub version: String,
    pub scope: Option<String>,
}

impl DeferTarget {
    /// Selects a workflow and version as the deferred invocation target.
    pub fn new(workflow: impl Into<String>, version: impl Into<String>) -> Self {
        Self {
            workflow: workflow.into(),
            version: version.into(),
            scope: None,
        }
    }

    /// Restricts the target workflow to the supplied scope.
    pub fn scope(mut self, scope: impl Into<String>) -> Self {
        self.scope = Some(scope.into());
        self
    }
}

#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
/// Input or idempotency value evaluated when a deferred invocation is scheduled.
pub enum DeferExpression {
    /// Uses the supplied JSON value directly.
    Literal(Value),
    /// Resolves a value from the current workflow context by path.
    Path(String),
}

impl DeferExpression {
    /// Creates an expression that returns a fixed JSON value.
    pub fn literal(value: Value) -> Self {
        Self::Literal(value)
    }

    /// Creates an expression that resolves the supplied workflow data path.
    pub fn path(path: impl Into<String>) -> Self {
        Self::Path(path.into())
    }

    fn into_engine(self) -> ValueExpression {
        match self {
            Self::Literal(value) => ValueExpression::Literal(value),
            Self::Path(path) => ValueExpression::Path(path),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
/// Invocation settings for running another workflow after a selected outcome.
#[allow(missing_docs)]
pub struct DeferSpec {
    pub id: String,
    pub target: DeferTarget,
    pub run_on: BTreeSet<DeferRunOn>,
    pub input: DeferExpression,
    pub idempotency: DeferExpression,
    pub max_depth: u32,
}

#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
/// Builder for validating and registering an entity definition.
pub struct EntityDefinitionBuilder {
    definition: EntityDefinition,
}

impl EntityDefinitionBuilder {
    /// Starts an entity definition with an identifier and version.
    pub fn new(id: impl Into<String>, version: Version) -> Self {
        Self {
            definition: EntityDefinition::new(id, version),
        }
    }

    /// Sets the JSON schema used to validate entity state.
    pub fn state_schema(mut self, schema: Value) -> Self {
        self.definition = self.definition.state_schema(schema);
        self
    }

    /// Adds a command handler by name.
    pub fn command(mut self, name: impl Into<String>) -> Self {
        self.definition = self
            .definition
            .handler(EntityHandlerDefinition::command(name));
        self
    }

    /// Adds a query handler by name.
    pub fn query(mut self, name: impl Into<String>) -> Self {
        self.definition = self
            .definition
            .handler(EntityHandlerDefinition::query(name));
        self
    }

    /// Adds a fully configured command or query handler.
    pub fn handler(mut self, handler: EntityHandlerDefinition) -> Self {
        self.definition = self.definition.handler(handler);
        self
    }

    /// Validates and returns the entity definition.
    pub fn build(self) -> Result<EntityDefinition, EntityDefinitionError> {
        self.definition.validate()?;
        Ok(self.definition)
    }

    /// Builds a scoped entity registration with the supplied provenance.
    pub fn registration(
        self,
        scope: ProductScope,
        provenance: DefinitionProvenance,
    ) -> Result<EntityRegistration, EntityDefinitionError> {
        let definition = self.build()?;
        let artifact = definition.artifact(provenance)?;
        Ok(EntityRegistration {
            scope,
            definition_id: definition.id.clone(),
            version: definition.version,
            artifact,
            lifecycle: Default::default(),
            definition,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
/// Builder for an invocation target that addresses an entity handler.
pub struct EntityTargetBuilder {
    organization_id: String,
    project_id: String,
    environment: String,
    service: String,
    key: String,
    handler: String,
    access: EntityAccess,
    scope: Option<Scope>,
}

impl EntityTargetBuilder {
    /// Selects an exclusive entity command handler.
    pub fn command(
        organization_id: impl Into<String>,
        project_id: impl Into<String>,
        environment: impl Into<String>,
        service: impl Into<String>,
        key: impl Into<String>,
        handler: impl Into<String>,
    ) -> Self {
        Self {
            organization_id: organization_id.into(),
            project_id: project_id.into(),
            environment: environment.into(),
            service: service.into(),
            key: key.into(),
            handler: handler.into(),
            access: EntityAccess::Exclusive,
            scope: None,
        }
    }

    /// Selects a shared entity query handler.
    pub fn query(
        organization_id: impl Into<String>,
        project_id: impl Into<String>,
        environment: impl Into<String>,
        service: impl Into<String>,
        key: impl Into<String>,
        handler: impl Into<String>,
    ) -> Self {
        let mut target = Self::command(
            organization_id,
            project_id,
            environment,
            service,
            key,
            handler,
        );
        target.access = EntityAccess::Shared;
        target
    }

    /// Changes the target access mode to shared.
    pub fn shared(mut self) -> Self {
        self.access = EntityAccess::Shared;
        self
    }

    /// Adds an optional invocation scope.
    pub fn scope(mut self, scope: impl Into<String>) -> Result<Self, CoreError> {
        self.scope = Some(Scope::new(scope)?);
        Ok(self)
    }

    /// Validates and returns the entity invocation target.
    pub fn build(self) -> Result<InvocationTarget, CoreError> {
        let target = InvocationTarget::Entity {
            organization_id: self.organization_id,
            project_id: self.project_id,
            environment: self.environment,
            service: self.service,
            key: EntityKey::new(self.key)?,
            handler: self.handler,
            access: self.access,
            scope: self.scope,
        };
        target.validate()?;
        Ok(target)
    }
}

#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
/// Builder for an entity command source with an optional key expression.
pub struct EntityCommandBindingBuilder {
    organization_id: String,
    project_id: String,
    namespace: String,
    environment: String,
    service: String,
    handler: String,
    key: Option<ValueExpression>,
}

impl EntityCommandBindingBuilder {
    /// Selects the scoped entity command handler to invoke.
    pub fn new(
        organization_id: impl Into<String>,
        project_id: impl Into<String>,
        namespace: impl Into<String>,
        environment: impl Into<String>,
        service: impl Into<String>,
        handler: impl Into<String>,
    ) -> Self {
        Self {
            organization_id: organization_id.into(),
            project_id: project_id.into(),
            namespace: namespace.into(),
            environment: environment.into(),
            service: service.into(),
            handler: handler.into(),
            key: None,
        }
    }

    /// Sets the expression used to resolve the entity key at invocation time.
    pub fn key(mut self, key: ValueExpression) -> Self {
        self.key = Some(key);
        self
    }

    pub(super) fn build(self) -> SourceBindingTarget {
        SourceBindingTarget::EntityCommand {
            organization_id: self.organization_id,
            project_id: self.project_id,
            namespace: self.namespace,
            environment: self.environment,
            service: self.service,
            handler: self.handler,
            key: self.key.unwrap_or(ValueExpression::Literal(Value::Null)),
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
/// Builder for a durable event or workflow source binding.
pub struct SourceBindingBuilder {
    binding: SourceBinding,
}

impl SourceBindingBuilder {
    /// Starts a source binding with its scope, identifier, source kind, and topic.
    pub fn new(
        scope: ProductScope,
        binding_id: impl Into<String>,
        source_kind: impl Into<String>,
        topic: impl Into<String>,
    ) -> Self {
        Self {
            binding: SourceBinding {
                scope,
                binding_id: binding_id.into(),
                source_kind: source_kind.into(),
                topic: topic.into(),
                revision: 1,
                target: SourceBindingTarget::WorkflowTrigger {
                    trigger_id: "unset".into(),
                },
                enabled: true,
            },
        }
    }

    /// Sets the binding revision used for optimistic updates.
    pub fn revision(mut self, revision: u64) -> Self {
        self.binding.revision = revision;
        self
    }

    /// Enables or disables this source binding.
    pub fn enabled(mut self, enabled: bool) -> Self {
        self.binding.enabled = enabled;
        self
    }

    /// Routes matching events to a durable workflow event wait.
    pub fn event_wait(
        mut self,
        event_name: impl Into<String>,
        correlation_key: impl Into<String>,
        catalog_digest: impl Into<String>,
    ) -> Self {
        self.binding.target = SourceBindingTarget::EventWait {
            event_name: event_name.into(),
            correlation_key: correlation_key.into(),
            catalog_digest: catalog_digest.into(),
        };
        self
    }

    /// Routes source events to a declared workflow trigger.
    pub fn workflow_trigger(mut self, trigger_id: impl Into<String>) -> Self {
        self.binding.target = SourceBindingTarget::WorkflowTrigger {
            trigger_id: trigger_id.into(),
        };
        self
    }

    /// Routes source events to an entity command handler.
    pub fn entity_command(mut self, target: EntityCommandBindingBuilder) -> Self {
        self.binding.target = target.build();
        self
    }

    /// Validates and returns the source binding.
    pub fn build(self) -> Result<SourceBinding, CoreError> {
        self.binding.validate()?;
        Ok(self.binding)
    }
}

impl DeferSpec {
    /// Creates a bounded deferred invocation with its input and idempotency expressions.
    pub fn new(
        id: impl Into<String>,
        target: DeferTarget,
        run_on: impl IntoIterator<Item = DeferRunOn>,
        input: DeferExpression,
        idempotency: DeferExpression,
        max_depth: u32,
    ) -> Self {
        Self {
            id: id.into(),
            target,
            run_on: run_on.into_iter().collect(),
            input,
            idempotency,
            max_depth,
        }
    }

    pub(super) fn into_engine(self) -> Result<EngineDeferSpec, DeferBuildError> {
        let version =
            Version::parse(&self.target.version).map_err(|_| DeferBuildError::InvalidVersion)?;
        let scope = self
            .target
            .scope
            .map(Scope::new)
            .transpose()
            .map_err(|_| DeferBuildError::InvalidScope)?;
        Ok(EngineDeferSpec {
            id: self.id,
            target: InvocationTarget::WorkflowRun {
                workflow_id: self.target.workflow,
                version,
                scope,
            },
            run_on: self
                .run_on
                .into_iter()
                .map(DeferRunOn::into_engine)
                .collect(),
            input: self.input.into_engine(),
            idempotency: self.idempotency.into_engine(),
            max_depth: self.max_depth,
        })
    }
}
