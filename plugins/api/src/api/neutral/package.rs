//! Connector package manifests, operator descriptors, and registrations.

#[cfg(feature = "json-schema-derive")]
use crate::api::json_schema::SchemaIssue;
use crate::plugins::api::neutral::capability::{CapabilityRequirement, IdempotencyDeclaration};
use crate::plugins::api::neutral::invocation::{OperatorHandler, UnavailableHandler};
use crate::plugins::api::neutral::payload::{
    CONNECTOR_PACKAGE_API_VERSION, CapabilityId, ConnectorPermissions, OpaqueBackend, PayloadBounds,
};
#[cfg(feature = "json-schema-derive")]
use crate::plugins::api::neutral::typed::TypedOperator;
#[cfg(feature = "json-schema-derive")]
use crate::plugins::api::neutral::typed::generated_schema;
use crate::plugins::api::neutral::{ConnectorError, canonical_json_bytes};
use crate::plugins::api::types::sha256_hex;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::sync::Arc;

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind")]
/// Execution backend selected for a connector operator.
#[non_exhaustive]
pub enum BackendDescriptor {
    /// Execute through the Host's in-process operator handler.
    InProcess,
    /// Execute through a gRPC sidecar artifact.
    Grpc {
        /// Sidecar artifact used to start the gRPC backend.
        artifact: String,
    },
    /// Execute through a WebAssembly component.
    Wasm {
        /// WebAssembly component selected for this operator.
        component: String,
    },
    /// Execute through a Host-registered external backend.
    External {
        /// Host-registered identifier for the external backend.
        backend_id: String,
    },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
/// Execution mode supported by a connector package.
#[non_exhaustive]
pub enum ExecutionMode {
    #[default]
    /// Run the connector in the Host process.
    InProcess,
    /// Run the connector through the gRPC sidecar protocol.
    Grpc,
    /// Run the connector as a WebAssembly component.
    Wasm,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
/// Execution posture selected by the component owner.
#[non_exhaustive]
pub enum ComponentExecutionPolicy {
    /// Run trusted native code according to the Host's process policy.
    TrustedNative,
    /// Run the component behind an isolated execution boundary.
    Isolated,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// State schema generations written and read by a connector package.
pub struct StateCompatibility {
    /// Generation written by the current package version.
    #[serde(default = "default_state_generation")]
    pub writes: i32,
    /// Oldest generation that this package can read.
    #[serde(default = "default_state_generation")]
    pub min_reads: i32,
}

impl Default for StateCompatibility {
    fn default() -> Self {
        Self {
            writes: 1,
            min_reads: 1,
        }
    }
}

const fn default_state_generation() -> i32 {
    1
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Authoring, runtime, and compatibility contract for one operator kind.
pub struct OperatorDescriptor {
    /// Canonical uppercase, namespaced operator kind.
    pub kind: String,
    /// Positive version of the operator's input/output contract.
    pub schema_version: i32,
    /// Human-readable operator name.
    pub label: String,
    /// Summary of the operator's behavior for workflow authors.
    pub description: String,
    /// Category used to organize the operator in authoring tools.
    pub category: String,
    /// Icon identifier used by authoring tools.
    pub icon: String,
    /// JSON Schema profile for operator configuration.
    pub config_schema: Map<String, Value>,
    /// JSON Schema profile for operator output.
    #[serde(default)]
    pub output_schema: Map<String, Value>,
    /// Graph-level validation rules for this operator.
    pub graph_rules: Map<String, Value>,
    /// Host capabilities used by this operator.
    #[serde(default)]
    pub capabilities: Vec<String>,
    /// Host service ports required by this operator.
    #[serde(default)]
    pub required_ports: Vec<String>,
    /// Versioned assets required by this operator.
    #[serde(default)]
    pub required_assets: Vec<String>,
    /// Payload limits applied to this operator's inputs and outputs.
    #[serde(default)]
    pub payload_bounds: PayloadBounds,
    /// Stable error codes that this operator may return.
    #[serde(default)]
    pub error_codes: Vec<String>,
    /// Capability names and schema digests required by this operator.
    #[serde(default)]
    pub capability_requirements: Vec<CapabilityRequirement>,
    /// Idempotency behavior declared for this operator's effects.
    #[serde(default)]
    pub idempotency: IdempotencyDeclaration,
    /// Fixed or configuration-selected effect behavior.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effect: Option<EffectDeclaration>,
    /// Effect behavior variants indexed by a configuration enum value.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub effect_variants: BTreeMap<String, EffectVariant>,
}

/// Declared behavior when an operator invocation is repeated.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum EffectClass {
    /// The operator performs no external side effect.
    Pure,
    /// Repeating the operation has the same externally visible outcome.
    Idempotent,
    /// The external system deduplicates using a forwarded key.
    IdempotentByKey,
    /// Repeated execution may create duplicate effects.
    AtLeastOnce,
}

impl EffectClass {
    /// Returns the stable serialized spelling of this effect class.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pure => "pure",
            Self::Idempotent => "idempotent",
            Self::IdempotentByKey => "idempotent_by_key",
            Self::AtLeastOnce => "at_least_once",
        }
    }
}

/// A resolved effect class and the provider's idempotency boundary, when present.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EffectVariant {
    /// Effect semantics selected for this variant.
    pub class: EffectClass,
    /// Location where an idempotency key is placed in the provider request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_placement: Option<String>,
    /// Provider deduplication retention window in milliseconds, if declared.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dedup_window_ms: Option<u64>,
}

/// Fixed or configuration-selected retry behavior for an operator.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EffectDeclaration {
    /// Fixed effect class when the behavior does not depend on configuration.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub class: Option<EffectClass>,
    /// Dotted configuration field whose enum value selects an effect variant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effect_from: Option<String>,
    /// Idempotency key placement for a fixed effect class.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key_placement: Option<String>,
    /// Deduplication retention window for a fixed effect class, in milliseconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dedup_window_ms: Option<u64>,
}

impl EffectDeclaration {
    /// Creates a declaration with one fixed effect class.
    pub fn fixed(class: EffectClass) -> Self {
        Self {
            class: Some(class),
            ..Self::default()
        }
    }

    /// Creates a declaration whose effect class is selected by a config field.
    pub fn from_config(field: impl Into<String>) -> Self {
        Self {
            effect_from: Some(field.into()),
            ..Self::default()
        }
    }

    /// Validates fixed or configuration-selected effect behavior against its config schema.
    pub fn validate(
        &self,
        variants: &BTreeMap<String, EffectVariant>,
        config_schema: &Map<String, Value>,
        kind: &str,
    ) -> Result<(), ConnectorError> {
        match (self.class, self.effect_from.as_deref()) {
            (Some(class), None) if variants.is_empty() => validate_effect_variant(
                &EffectVariant {
                    class,
                    key_placement: self.key_placement.clone(),
                    dedup_window_ms: self.dedup_window_ms,
                },
                kind,
            ),
            (None, Some(field))
                if !field.trim().is_empty()
                    && self.key_placement.is_none()
                    && self.dedup_window_ms.is_none()
                    && !variants.is_empty() =>
            {
                let Some(schema) = schema_field(config_schema, field) else {
                    return Err(ConnectorError::InvalidOperator(format!(
                        "operator {kind} effectFrom names an unknown configuration field"
                    )));
                };
                let Some(values) = schema.get("enum").and_then(Value::as_array) else {
                    return Err(ConnectorError::InvalidOperator(format!(
                        "operator {kind} effectFrom must name a string enum field"
                    )));
                };
                let allowed = values
                    .iter()
                    .filter_map(Value::as_str)
                    .collect::<BTreeSet<_>>();
                if allowed.len() != values.len()
                    || allowed.len() != variants.len()
                    || allowed.iter().any(|value| !variants.contains_key(*value))
                    || variants.iter().any(|(value, variant)| {
                        !allowed.contains(value.as_str())
                            || validate_effect_variant(variant, kind).is_err()
                    })
                {
                    return Err(ConnectorError::InvalidOperator(format!(
                        "operator {kind} effect variants must exactly cover the configuration enum"
                    )));
                }
                let required = config_schema
                    .get("required")
                    .and_then(Value::as_array)
                    .is_some_and(|fields| fields.iter().any(|value| value.as_str() == Some(field)));
                let has_default = schema
                    .get("default")
                    .and_then(Value::as_str)
                    .is_some_and(|value| variants.contains_key(value));
                if !required && !has_default {
                    return Err(ConnectorError::InvalidOperator(format!(
                        "operator {kind} effectFrom field must be required or have a valid default"
                    )));
                }
                Ok(())
            }
            _ => Err(ConnectorError::InvalidOperator(format!(
                "operator {kind} must declare one fixed effect class or a complete effectFrom mapping"
            ))),
        }
    }

    /// Resolves the effect behavior for the supplied operator configuration.
    pub fn resolve(
        &self,
        variants: &BTreeMap<String, EffectVariant>,
        config_schema: &Map<String, Value>,
        config: &Map<String, Value>,
    ) -> Option<EffectVariant> {
        if let Some(class) = self.class {
            return Some(EffectVariant {
                class,
                key_placement: self.key_placement.clone(),
                dedup_window_ms: self.dedup_window_ms,
            });
        }
        let field = self.effect_from.as_deref()?;
        let schema = schema_field(config_schema, field)?;
        let value = config_field(config, field)
            .or_else(|| schema.get("default"))?
            .as_str()?;
        variants.get(value).cloned()
    }
}

fn validate_effect_variant(variant: &EffectVariant, kind: &str) -> Result<(), ConnectorError> {
    if variant
        .key_placement
        .as_deref()
        .is_some_and(|placement| placement.trim().is_empty() || placement.len() > 256)
        || variant.dedup_window_ms == Some(0)
        || (variant.dedup_window_ms.is_some() && variant.class != EffectClass::IdempotentByKey)
        || (variant.class == EffectClass::IdempotentByKey && variant.key_placement.is_none())
    {
        return Err(ConnectorError::InvalidOperator(format!(
            "operator {kind} has an invalid effect key placement or deduplication window"
        )));
    }
    Ok(())
}

fn schema_field<'a>(schema: &'a Map<String, Value>, field: &str) -> Option<&'a Value> {
    let mut properties = schema.get("properties")?.as_object()?;
    let mut found = None;
    let mut segments = field.split('.').peekable();
    while let Some(segment) = segments.next() {
        found = properties.get(segment);
        if segments.peek().is_some() {
            properties = found?.get("properties")?.as_object()?;
        }
    }
    found
}

fn config_field<'a>(config: &'a Map<String, Value>, field: &str) -> Option<&'a Value> {
    let mut current = config.get(field.split('.').next()?)?;
    for segment in field.split('.').skip(1) {
        current = current.get(segment)?;
    }
    Some(current)
}

impl OperatorDescriptor {
    /// Builds a descriptor whose input and output schemas come from the typed operator's Rust types.
    ///
    /// Schemars documentation annotations are omitted. Any remaining schema keyword outside the
    /// Flektor profile returns its bounded schema diagnostic instead of producing a descriptor
    /// that the Host will later reject.
    #[cfg(feature = "json-schema-derive")]
    pub fn typed<T>(kind: impl Into<String>) -> Result<Self, Vec<SchemaIssue>>
    where
        T: TypedOperator,
        T::Input: schemars::JsonSchema,
        T::Output: schemars::JsonSchema,
    {
        let kind = kind.into();
        let config_schema = generated_schema::<T::Input>()?;
        let output_schema = generated_schema::<T::Output>()?;

        Ok(Self {
            kind: kind.clone(),
            schema_version: 1,
            label: kind,
            config_schema,
            output_schema,
            ..Self::default()
        })
    }

    /// Trims and uppercases an operator kind for canonical comparison.
    pub fn normalize_kind(kind: &str) -> String {
        kind.trim().to_ascii_uppercase()
    }

    /// Reports whether `kind` follows the supported namespace and uppercase format.
    pub fn is_namespaced_kind(kind: &str) -> bool {
        let kind = kind.trim();
        if kind.is_empty() || !kind.is_ascii() || kind.matches(':').count() > 1 {
            return false;
        }
        if !kind.bytes().all(|byte| {
            byte.is_ascii_uppercase() || byte.is_ascii_digit() || matches!(byte, b'_' | b'.' | b':')
        }) {
            return false;
        }
        let valid_segment = |segment: &str| {
            !segment.is_empty()
                && segment
                    .bytes()
                    .all(|byte| byte.is_ascii_uppercase() || byte.is_ascii_digit() || byte == b'_')
        };
        if let Some((namespace, operator)) = kind.split_once(':') {
            namespace.split('.').count() >= 2
                && namespace.split('.').all(valid_segment)
                && valid_segment(operator)
        } else {
            let segments = kind.split('.').collect::<Vec<_>>();
            segments.len() >= 2 && segments.iter().copied().all(valid_segment)
        }
    }

    /// Validates required schema, names, bounds, capability, effect, and retry declarations.
    pub fn validate_descriptor_contract(&self) -> Result<(), ConnectorError> {
        if self.kind.trim().is_empty() {
            return Err(ConnectorError::InvalidOperator("kind is required".into()));
        }
        if self.schema_version <= 0 {
            return Err(ConnectorError::InvalidOperator(format!(
                "operator {} must declare a positive schema version",
                self.kind
            )));
        }
        if self.config_schema.is_empty() || self.output_schema.is_empty() {
            return Err(ConnectorError::InvalidOperator(format!(
                "operator {} must declare configuration and output schemas",
                self.kind
            )));
        }
        if self
            .required_ports
            .iter()
            .chain(self.capabilities.iter())
            .chain(self.required_assets.iter())
            .any(|value| value.trim().is_empty())
        {
            return Err(ConnectorError::InvalidOperator(format!(
                "operator {} contains an empty service, capability, or asset name",
                self.kind
            )));
        }
        for requirement in &self.capability_requirements {
            requirement.validate()?;
        }
        self.payload_bounds
            .validate()
            .map_err(|error| ConnectorError::InvalidOperator(error.to_string()))?;
        self.idempotency
            .validate()
            .map_err(|error| ConnectorError::InvalidOperator(error.to_string()))?;
        self.effect
            .as_ref()
            .ok_or_else(|| {
                ConnectorError::InvalidOperator(format!(
                    "operator {} must declare an effect class",
                    self.kind
                ))
            })?
            .validate(&self.effect_variants, &self.config_schema, &self.kind)?;
        Ok(())
    }
}

/// Thread-safe function that validates an operator's JSON configuration.
pub type ConfigValidator =
    Arc<dyn Fn(&Map<String, Value>) -> Result<(), ConnectorError> + Send + Sync>;

#[derive(Clone)]
/// Operator descriptor, configuration validator, handler, and opaque backend registration.
pub struct OperatorRegistration {
    /// Public authoring and execution contract for the operator.
    pub descriptor: OperatorDescriptor,
    /// Validates the operator's JSON configuration before invocation.
    pub validator: ConfigValidator,
    /// In-process handler used when the registration selects that backend.
    pub handler: Arc<dyn OperatorHandler>,
    backend: Option<OpaqueBackend>,
}

impl OperatorRegistration {
    /// Creates an in-process registration with a validator that accepts any configuration.
    pub fn new(descriptor: OperatorDescriptor, handler: Arc<dyn OperatorHandler>) -> Self {
        Self {
            descriptor,
            validator: Arc::new(|_| Ok(())),
            handler,
            backend: None,
        }
    }

    /// Sets the configuration validator used by this registration.
    pub fn with_validator(mut self, validator: ConfigValidator) -> Self {
        self.validator = validator;
        self
    }

    /// Attaches opaque backend data for Host-specific provider composition.
    pub fn with_backend(mut self, backend: OpaqueBackend) -> Self {
        self.backend = Some(backend);
        self
    }

    /// Returns the opaque backend data, when configured.
    pub fn backend(&self) -> Option<&OpaqueBackend> {
        self.backend.as_ref()
    }

    /// Validates a configuration value using this registration's validator.
    pub fn validate_config(&self, config: &Map<String, Value>) -> Result<(), ConnectorError> {
        (self.validator)(config)
    }
}

#[derive(Clone)]
/// Fully composed operator definition with its supported execution backends.
pub struct ConnectorOperatorDefinition {
    /// Public authoring and execution contract for the operator.
    pub descriptor: OperatorDescriptor,
    /// Validates operator configuration before invocation.
    pub validator: ConfigValidator,
    /// Optional in-process handler implementation.
    pub in_process: Option<Arc<dyn OperatorHandler>>,
    /// Opaque backend data for Host-specific composition.
    pub backend: Option<OpaqueBackend>,
    /// Execution backends supported by this definition.
    pub backends: Vec<BackendDescriptor>,
}

impl ConnectorOperatorDefinition {
    /// Creates a definition from an explicit validator, handler, and backend list.
    pub fn new(
        descriptor: OperatorDescriptor,
        validator: ConfigValidator,
        in_process: Option<Arc<dyn OperatorHandler>>,
        backends: Vec<BackendDescriptor>,
    ) -> Self {
        Self {
            descriptor,
            validator,
            in_process,
            backend: None,
            backends,
        }
    }

    /// Creates a definition selecting the in-process handler from a registration.
    pub fn in_process(registration: OperatorRegistration) -> Self {
        let mut descriptor = registration.descriptor;
        if descriptor.error_codes.is_empty() {
            descriptor
                .error_codes
                .push("FLEKTOR.OPERATOR.INVALID_INVOCATION".into());
        }
        Self {
            descriptor,
            validator: registration.validator,
            in_process: Some(registration.handler),
            backend: registration.backend,
            backends: vec![BackendDescriptor::InProcess],
        }
    }

    /// Returns the operator's public descriptor.
    pub fn descriptor(&self) -> &OperatorDescriptor {
        &self.descriptor
    }

    /// Returns the execution backends supported by this definition.
    pub fn backends(&self) -> &[BackendDescriptor] {
        &self.backends
    }

    /// Returns the configuration validator used by this definition.
    pub fn validator(&self) -> &ConfigValidator {
        &self.validator
    }

    /// Replaces the configuration validator used by this definition.
    pub fn with_validator(mut self, validator: ConfigValidator) -> Self {
        self.validator = validator;
        self
    }

    /// Attaches opaque backend data for Host-specific provider composition.
    pub fn with_backend(mut self, backend: OpaqueBackend) -> Self {
        self.backend = Some(backend);
        self
    }

    /// Validates a configuration value using this definition's validator.
    pub fn validate_config(&self, config: &Map<String, Value>) -> Result<(), ConnectorError> {
        (self.validator)(config)
    }

    /// Converts this definition into an operator registration.
    pub fn operator_registration(&self) -> OperatorRegistration {
        OperatorRegistration {
            descriptor: self.descriptor.clone(),
            validator: self.validator.clone(),
            handler: self
                .in_process
                .clone()
                .unwrap_or_else(|| Arc::new(UnavailableHandler)),
            backend: self.backend.clone(),
        }
    }

    /// Returns the opaque backend data, when configured.
    pub fn backend(&self) -> Option<&OpaqueBackend> {
        self.backend.as_ref()
    }
}

#[derive(Clone)]
/// Owner and operator registrations used to build a static connector package.
pub struct ConnectorPackageRegistration {
    /// Organization or package owner responsible for this registration.
    pub owner: String,
    /// Operators included in the package.
    pub operators: Vec<OperatorRegistration>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Package identity, capabilities, execution modes, and compatibility declarations.
pub struct ConnectorPackageManifest {
    /// Stable package identifier.
    pub package_id: String,
    /// Namespace that owns the package's operator kinds.
    pub namespace: String,
    /// Semantic version of this package.
    pub version: String,
    /// Connector package API version implemented by this manifest.
    #[serde(default = "default_api_version")]
    pub api_version: u32,
    /// Host capabilities used by the package's operators.
    #[serde(default)]
    pub capabilities: BTreeSet<CapabilityId>,
    /// Host service ports required by the package.
    #[serde(default)]
    pub required_services: Vec<String>,
    /// Permissions requested by the package.
    #[serde(default)]
    pub permissions: ConnectorPermissions,
    /// Execution modes supported by the package.
    #[serde(default)]
    pub execution_modes: BTreeSet<ExecutionMode>,
    /// State schema generations read and written by this package.
    #[serde(default)]
    pub state_compatibility: StateCompatibility,
    /// Capability names and schema digests required by the package.
    #[serde(default)]
    pub capability_requirements: Vec<CapabilityRequirement>,
    /// Payload limits applied to the package's operations.
    #[serde(default)]
    pub payload_bounds: PayloadBounds,
    /// Stable error codes returned by the package's operators.
    #[serde(default)]
    pub error_codes: Vec<String>,
    /// Idempotency behavior declared for external effects.
    #[serde(default)]
    pub idempotency: IdempotencyDeclaration,
}

const fn default_api_version() -> u32 {
    CONNECTOR_PACKAGE_API_VERSION
}

impl ConnectorPackageManifest {
    /// Creates a manifest with the current API version and conservative defaults.
    pub fn new(
        package_id: impl Into<String>,
        namespace: impl Into<String>,
        version: impl Into<String>,
    ) -> Self {
        Self {
            package_id: package_id.into(),
            namespace: namespace.into(),
            version: version.into(),
            api_version: CONNECTOR_PACKAGE_API_VERSION,
            capabilities: BTreeSet::new(),
            required_services: Vec::new(),
            permissions: BTreeSet::new(),
            execution_modes: BTreeSet::from([ExecutionMode::InProcess]),
            state_compatibility: StateCompatibility::default(),
            capability_requirements: Vec::new(),
            payload_bounds: PayloadBounds::default(),
            error_codes: Vec::new(),
            idempotency: IdempotencyDeclaration::default(),
        }
    }

    /// Validates package identity, namespace, execution modes, and declarations.
    pub fn validate(&self) -> Result<(), ConnectorError> {
        for (field, value) in [
            ("package_id", self.package_id.as_str()),
            ("namespace", self.namespace.as_str()),
            ("version", self.version.as_str()),
        ] {
            if value.trim().is_empty() {
                return Err(ConnectorError::InvalidManifest(format!(
                    "{field} is required"
                )));
            }
        }
        if self.api_version == 0 {
            return Err(ConnectorError::InvalidManifest(
                "api_version must be greater than zero".into(),
            ));
        }
        if !is_valid_namespace(&self.namespace) {
            return Err(ConnectorError::InvalidManifest(
                "namespace must contain lowercase ASCII namespace segments".into(),
            ));
        }
        if (self.namespace == "flektor.core") != (self.package_id == "flektor.core") {
            return Err(ConnectorError::InvalidManifest(
                "flektor.core is reserved for the core package".into(),
            ));
        }
        semver::Version::parse(&self.version).map_err(|_| {
            ConnectorError::InvalidManifest("version is not semantic: <redacted>".into())
        })?;
        if self.state_compatibility.writes < 0
            || self.state_compatibility.min_reads < 0
            || self.state_compatibility.min_reads > self.state_compatibility.writes
        {
            return Err(ConnectorError::InvalidManifest(
                "state_compatibility must satisfy 0 <= min_reads <= writes".into(),
            ));
        }
        if self
            .required_services
            .iter()
            .chain(self.capabilities.iter())
            .chain(self.permissions.iter())
            .any(|value| value.trim().is_empty())
        {
            return Err(ConnectorError::InvalidManifest(
                "service, capability, and permission names must not be empty".into(),
            ));
        }
        if self.execution_modes.is_empty() {
            return Err(ConnectorError::InvalidManifest(
                "at least one execution mode is required".into(),
            ));
        }
        for requirement in &self.capability_requirements {
            requirement.validate()?;
        }
        self.payload_bounds
            .validate()
            .map_err(|error| ConnectorError::InvalidManifest(error.to_string()))?;
        self.idempotency
            .validate()
            .map_err(|error| ConnectorError::InvalidManifest(error.to_string()))?;
        if self.error_codes.iter().any(|code| code.trim().is_empty()) {
            return Err(ConnectorError::InvalidManifest(
                "manifest error codes must not be empty".into(),
            ));
        }
        Ok(())
    }

    /// Reports whether this manifest belongs to the reserved Flektor core package.
    pub fn is_core(&self) -> bool {
        self.namespace == "flektor.core"
    }
}

/// Read-only package contract consumed by plugin hosts and package managers.
pub trait ConnectorPackage: Send + Sync {
    /// Returns the package manifest.
    fn manifest(&self) -> &ConnectorPackageManifest;
    /// Returns the package's operator definitions.
    fn operators(&self) -> &[ConnectorOperatorDefinition];

    /// Validates the manifest and each operator's namespace and descriptor contract.
    fn validate(&self) -> Result<(), ConnectorError> {
        self.manifest().validate()?;
        let namespace = self.manifest().namespace.to_ascii_uppercase();
        let mut kinds = BTreeSet::new();
        for operator in self.operators() {
            let kind = OperatorDescriptor::normalize_kind(&operator.descriptor.kind);
            operator.descriptor.validate_descriptor_contract()?;
            if !self.manifest().is_core()
                && (!OperatorDescriptor::is_namespaced_kind(&kind)
                    || !(kind.starts_with(&format!("{namespace}:"))
                        || kind.starts_with(&format!("{namespace}."))))
            {
                return Err(ConnectorError::OperatorOutsideNamespace {
                    kind,
                    namespace: self.manifest().namespace.clone(),
                });
            }
            if operator.descriptor.kind.trim() != kind {
                return Err(ConnectorError::InvalidOperator(format!(
                    "operator {kind} must use its normalized uppercase kind"
                )));
            }
            if !kinds.insert(kind.clone()) {
                return Err(ConnectorError::DuplicateOperator(kind));
            }
            for requirement in &operator.descriptor.capability_requirements {
                if !self
                    .manifest()
                    .capability_requirements
                    .iter()
                    .any(|declared| declared == requirement)
                {
                    return Err(ConnectorError::InvalidManifest(format!(
                        "operator {kind} uses an undeclared capability requirement {}",
                        requirement.name
                    )));
                }
            }
            if operator.backends.is_empty() {
                return Err(ConnectorError::InvalidOperator(format!(
                    "operator {kind} must advertise at least one backend"
                )));
            }
            let has_in_process = operator
                .backends
                .iter()
                .any(|backend| matches!(backend, BackendDescriptor::InProcess));
            if has_in_process != operator.in_process.is_some() {
                return Err(ConnectorError::InvalidOperator(format!(
                    "operator {kind} must align its in-process handler and backend"
                )));
            }
            for backend in &operator.backends {
                let mode = match backend {
                    BackendDescriptor::InProcess => ExecutionMode::InProcess,
                    BackendDescriptor::Grpc { artifact } => {
                        if artifact.trim().is_empty() {
                            return Err(ConnectorError::InvalidOperator(format!(
                                "operator {kind} declares an empty gRPC artifact"
                            )));
                        }
                        ExecutionMode::Grpc
                    }
                    BackendDescriptor::Wasm { component } => {
                        if component.trim().is_empty() {
                            return Err(ConnectorError::InvalidOperator(format!(
                                "operator {kind} declares an empty WASM component"
                            )));
                        }
                        ExecutionMode::Wasm
                    }
                    BackendDescriptor::External { backend_id } => {
                        if backend_id.trim().is_empty() {
                            return Err(ConnectorError::InvalidOperator(format!(
                                "operator {kind} declares an empty external backend"
                            )));
                        }
                        continue;
                    }
                };
                if !self.manifest().execution_modes.contains(&mode) {
                    return Err(ConnectorError::InvalidOperator(format!(
                        "operator {kind} uses an undeclared execution mode"
                    )));
                }
            }
        }
        Ok(())
    }

    /// Reports whether this package uses the reserved Flektor core namespace.
    fn is_core(&self) -> bool {
        self.manifest().is_core()
    }

    /// Converts this package into an owner and operator registration bundle.
    fn registration(&self) -> ConnectorPackageRegistration {
        ConnectorPackageRegistration {
            owner: self.manifest().package_id.clone(),
            operators: self
                .operators()
                .iter()
                .map(ConnectorOperatorDefinition::operator_registration)
                .collect(),
        }
    }

    /// Computes a stable digest over the normalized manifest and operator descriptors.
    fn catalog_fingerprint(&self) -> String {
        let mut manifest = self.manifest().clone();
        manifest.required_services.sort();
        manifest.required_services.dedup();
        let mut operators = self
            .operators()
            .iter()
            .map(|operator| {
                let mut descriptor = operator.descriptor.clone();
                descriptor.capabilities.sort();
                descriptor.required_ports.sort();
                descriptor.required_assets.sort();
                let mut backends = operator.backends.clone();
                backends.sort();
                (descriptor, backends)
            })
            .collect::<Vec<_>>();
        operators.sort_by(|left, right| left.0.kind.cmp(&right.0.kind));
        let payload = (manifest, operators);
        let bytes = canonical_json_bytes(&payload);
        format!("sha256:{}", sha256_hex(&bytes))
    }
}

fn is_valid_namespace(namespace: &str) -> bool {
    let segments = namespace.split('.').collect::<Vec<_>>();
    segments.len() >= 2
        && segments.iter().all(|segment| {
            !segment.is_empty()
                && segment.bytes().all(|byte| {
                    byte.is_ascii_lowercase()
                        || byte.is_ascii_digit()
                        || matches!(byte, b'_' | b'-')
                })
        })
}

#[cfg(test)]
mod tests {
    use super::ComponentExecutionPolicy;

    #[test]
    fn component_execution_policy_uses_stable_kebab_case_values() {
        // Arrange
        let trusted = ComponentExecutionPolicy::TrustedNative;
        let isolated = ComponentExecutionPolicy::Isolated;

        // Act
        let trusted_json = serde_json::to_string(&trusted).expect("trusted policy JSON");
        let isolated_json = serde_json::to_string(&isolated).expect("isolated policy JSON");

        // Assert
        assert_eq!(trusted_json, "\"trusted-native\"");
        assert_eq!(isolated_json, "\"isolated\"");
    }
}
