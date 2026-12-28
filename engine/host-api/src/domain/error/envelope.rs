use serde::de::Error as DeError;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use std::collections::HashMap;
use std::error::Error;
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::sync::OnceLock;

use crate::domain::error::{
    CoreError, ERROR_CONTRACT_VERSION, ErrorCode, ErrorOrigin, ErrorPhase, ValidationIssue,
};
use crate::domain::utils::{REDACTED_VALUE, Version, redact_text};

#[derive(Debug, Clone, PartialEq, Eq)]
/// Versioned engine or SDK error envelope with stable classification and redaction.
pub struct FlektorError {
    /// Contract namespace that owns the error code.
    pub scope: String,
    /// Typed engine code, falling back to `Internal` for unknown external codes.
    pub code: ErrorCode,
    raw_code: Option<String>,
    /// Classification used by clients to group related failures.
    pub category: String,
    /// Workflow phase in which the failure occurred.
    pub phase: ErrorPhase,
    /// Redacted human-readable explanation safe to cross the API boundary.
    pub message: String,
    /// Whether retrying the failed operation may succeed.
    pub retryable: bool,
    /// Whether the failure is terminal for the current operation.
    pub terminal: bool,
    /// Whether the operation may pause and resume after intervention.
    pub pausable: bool,
    /// Workflow node associated with the failure, when known.
    pub node: Option<String>,
    /// Bounded machine-readable details attached to the failure.
    pub details: serde_json::Map<String, serde_json::Value>,
    /// Safe source origin associated with the failure, when available.
    pub origin: Option<ErrorOrigin>,
    /// Optional identifier used to correlate the failure with a request.
    pub correlation_id: Option<String>,
    /// Version of the serialized error contract.
    pub contract_version: Version,
    local_cause: Option<LocalErrorCause>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct LocalErrorCause(String);

impl Display for LocalErrorCause {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str(&self.0)
    }
}

impl Error for LocalErrorCause {}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct FlektorErrorRef<'a> {
    scope: &'a str,
    code: &'a str,
    category: &'a str,
    phase: ErrorPhase,
    message: &'a str,
    retryable: bool,
    terminal: bool,
    pausable: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    node: Option<&'a str>,
    #[serde(skip_serializing_if = "serde_json::Map::is_empty")]
    details: &'a serde_json::Map<String, serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    origin: Option<&'a ErrorOrigin>,
    #[serde(skip_serializing_if = "Option::is_none")]
    correlation_id: Option<&'a str>,
    contract_version: Version,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FlektorErrorOwned {
    scope: String,
    code: String,
    category: String,
    phase: ErrorPhase,
    message: String,
    retryable: bool,
    terminal: bool,
    pausable: bool,
    #[serde(default)]
    node: Option<String>,
    #[serde(default)]
    details: serde_json::Map<String, serde_json::Value>,
    #[serde(default)]
    origin: Option<ErrorOrigin>,
    #[serde(default)]
    correlation_id: Option<String>,
    contract_version: Version,
}

#[derive(Deserialize)]
struct ErrorContract {
    version: String,
    errors: Vec<ErrorContractEntry>,
}

#[derive(Deserialize)]
struct ErrorContractEntry {
    scope: String,
    code: String,
    category: String,
    retryable: bool,
    terminal: bool,
    pausable: bool,
    description: String,
    #[serde(rename = "recommendedAction")]
    recommended_action: String,
}

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: versioned error registry must be valid JSON."
)]
fn error_catalog() -> &'static HashMap<(String, String), ErrorContractEntry> {
    static CATALOG: OnceLock<HashMap<(String, String), ErrorContractEntry>> = OnceLock::new();
    CATALOG.get_or_init(|| {
        let contract: ErrorContract = serde_json::from_str(include_str!("errors.json"))
            .expect("versioned error registry must be valid JSON");
        assert_eq!(
            contract.version, "1.0.0",
            "error registry version must match SDK"
        );
        contract
            .errors
            .into_iter()
            .map(|entry| ((entry.scope.clone(), entry.code.clone()), entry))
            .collect()
    })
}

fn catalog_entry(scope: &str, code: &str) -> Option<&'static ErrorContractEntry> {
    error_catalog().get(&(scope.to_owned(), code.to_owned()))
}

fn redact_details(
    details: &serde_json::Map<String, serde_json::Value>,
) -> serde_json::Map<String, serde_json::Value> {
    details
        .iter()
        .map(|(key, value)| (key.clone(), redact_detail_value(key, value)))
        .collect()
}

fn redact_detail_value(key: &str, value: &serde_json::Value) -> serde_json::Value {
    let normalized = key
        .chars()
        .filter(char::is_ascii_alphanumeric)
        .flat_map(char::to_lowercase)
        .collect::<String>();
    if matches!(
        normalized.as_str(),
        "authorization"
            | "accesstoken"
            | "refreshtoken"
            | "idtoken"
            | "token"
            | "bearer"
            | "password"
            | "passwd"
            | "secret"
            | "clientsecret"
            | "apikey"
            | "accesskey"
            | "secretkey"
            | "privatekey"
            | "credential"
            | "credentials"
            | "session"
            | "cookie"
            | "signature"
            | "prompt"
            | "messages"
            | "completion"
            | "payload"
            | "request"
            | "response"
            | "body"
            | "headers"
            | "input"
            | "output"
    ) {
        return serde_json::Value::String(REDACTED_VALUE.into());
    }

    match value {
        serde_json::Value::String(text) => serde_json::Value::String(redact_text(text)),
        serde_json::Value::Array(items) => serde_json::Value::Array(
            items
                .iter()
                .map(|item| redact_detail_value("", item))
                .collect(),
        ),
        serde_json::Value::Object(object) => serde_json::Value::Object(
            object
                .iter()
                .map(|(child_key, child)| {
                    (child_key.clone(), redact_detail_value(child_key, child))
                })
                .collect(),
        ),
        _ => value.clone(),
    }
}

impl Serialize for FlektorError {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let message = redact_text(&self.message);
        let details = redact_details(&self.details);
        let code = self.code_str();
        let descriptor = (self.contract_version == ERROR_CONTRACT_VERSION)
            .then(|| catalog_entry(&self.scope, code))
            .flatten();
        let category = descriptor.map_or("unknown", |entry| entry.category.as_str());
        let retryable = descriptor.is_some_and(|entry| entry.retryable);
        let terminal = descriptor.is_some_and(|entry| entry.terminal);
        let pausable = descriptor.is_some_and(|entry| entry.pausable);
        let origin = self.origin.as_ref().filter(|value| value.is_safe());
        FlektorErrorRef {
            scope: &self.scope,
            code,
            category,
            phase: self.phase,
            message: &message,
            retryable,
            terminal,
            pausable,
            node: self.node.as_deref(),
            details: &details,
            origin,
            correlation_id: self.correlation_id.as_deref(),
            contract_version: self.contract_version,
        }
        .serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for FlektorError {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let wire = FlektorErrorOwned::deserialize(deserializer)?;
        if wire.contract_version != ERROR_CONTRACT_VERSION {
            return Err(DeError::custom(
                "error envelope contract version is incompatible",
            ));
        }
        if !matches!(wire.scope.as_str(), "engine" | "sdk") {
            return Err(DeError::custom("error envelope scope is invalid"));
        }
        let code = ErrorCode::from_wire(&wire.code);
        let known_engine_code =
            code != ErrorCode::Internal || wire.code == ErrorCode::Internal.as_str();
        let known_engine_error = wire.scope == "engine" && known_engine_code;
        let descriptor = catalog_entry(&wire.scope, &wire.code);
        if let Some(descriptor) = descriptor {
            if wire.category != descriptor.category
                || wire.retryable != descriptor.retryable
                || wire.terminal != descriptor.terminal
                || wire.pausable != descriptor.pausable
            {
                return Err(DeError::custom(
                    "error envelope classification does not match the catalog",
                ));
            }
        } else if wire.category != "unknown" || wire.retryable || wire.terminal || wire.pausable {
            return Err(DeError::custom(
                "unknown error envelopes cannot declare classifications",
            ));
        }
        if wire.origin.as_ref().is_some_and(|origin| !origin.is_safe()) {
            return Err(DeError::custom("error envelope origin is invalid"));
        }
        Ok(Self {
            scope: wire.scope,
            code: if known_engine_error {
                code
            } else {
                ErrorCode::Internal
            },
            raw_code: (!known_engine_error).then_some(wire.code),
            category: descriptor.map_or_else(|| "unknown".into(), |entry| entry.category.clone()),
            phase: wire.phase,
            message: redact_text(&wire.message),
            retryable: descriptor.is_some_and(|entry| entry.retryable),
            terminal: descriptor.is_some_and(|entry| entry.terminal),
            pausable: descriptor.is_some_and(|entry| entry.pausable),
            node: wire.node,
            details: redact_details(&wire.details),
            origin: wire.origin,
            correlation_id: wire.correlation_id,
            contract_version: wire.contract_version,
            local_cause: None,
        })
    }
}

impl FlektorError {
    /// Returns the explanatory description registered for this error code.
    pub fn description(&self) -> Option<&'static str> {
        catalog_entry(&self.scope, self.code_str()).map(|entry| entry.description.as_str())
    }

    /// Returns the registered recommended action for this error code.
    pub fn recommended_action(&self) -> Option<&'static str> {
        catalog_entry(&self.scope, self.code_str()).map(|entry| entry.recommended_action.as_str())
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: every engine error has a category."
    )]
    /// Creates an engine-scoped envelope using the registered error metadata.
    pub fn new(code: ErrorCode, phase: ErrorPhase, message: impl Into<String>) -> Self {
        Self {
            scope: "engine".into(),
            code,
            raw_code: None,
            category: code
                .category()
                .expect("every engine error has a category")
                .into(),
            phase,
            message: redact_text(&message.into()),
            retryable: code.is_retryable(),
            terminal: code.is_terminal(),
            pausable: code.is_pausable(),
            node: None,
            details: serde_json::Map::new(),
            origin: None,
            correlation_id: None,
            contract_version: ERROR_CONTRACT_VERSION,
            local_cause: None,
        }
    }

    /// Builds an SDK or engine envelope from the versioned `(scope, code)` registry.
    /// Creates an envelope using the registered `(scope, code)` contract entry.
    pub fn scoped(
        scope: impl Into<String>,
        code: impl Into<String>,
        phase: ErrorPhase,
        message: impl Into<String>,
    ) -> Self {
        let scope = scope.into();
        let wire_code = code.into();
        let engine_code = ErrorCode::from_wire(&wire_code);
        let known_engine_code =
            engine_code != ErrorCode::Internal || wire_code == ErrorCode::Internal.as_str();
        let descriptor = catalog_entry(&scope, &wire_code);
        let known_engine_error = scope == "engine" && known_engine_code;
        Self {
            scope,
            code: if known_engine_error {
                engine_code
            } else {
                ErrorCode::Internal
            },
            raw_code: (!known_engine_error).then_some(wire_code),
            category: descriptor.map_or_else(|| "unknown".into(), |entry| entry.category.clone()),
            phase,
            message: redact_text(&message.into()),
            retryable: descriptor.is_some_and(|entry| entry.retryable),
            terminal: descriptor.is_some_and(|entry| entry.terminal),
            pausable: descriptor.is_some_and(|entry| entry.pausable),
            node: None,
            details: serde_json::Map::new(),
            origin: None,
            correlation_id: None,
            contract_version: ERROR_CONTRACT_VERSION,
            local_cause: None,
        }
    }

    /// Attaches a local diagnostic cause without adding it to the serialized envelope.
    pub fn with_cause(mut self, cause: impl Display) -> Self {
        self.local_cause = Some(LocalErrorCause(redact_text(&cause.to_string())));
        self
    }

    /// Associates the error with a workflow node.
    pub fn with_node(mut self, node: impl Into<String>) -> Self {
        self.node = Some(node.into());
        self
    }

    /// Sets the serialized contract version for this envelope.
    pub fn with_contract_version(mut self, contract_version: Version) -> Self {
        self.contract_version = contract_version;
        self
    }

    /// Adds a list of detail values after redacting sensitive content.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn with_details(mut self, details: Vec<serde_json::Value>) -> Self {
        self.details = redact_details(&object_from_details(&details));
        self
    }

    /// Adds an object of detail values after redacting sensitive content.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn with_details_object(mut self, details: serde_json::Value) -> Self {
        self.details = details.as_object().map(redact_details).unwrap_or_default();
        self
    }

    /// Adds an origin only when the origin passes the contract's safety checks.
    pub fn with_origin(mut self, origin: ErrorOrigin) -> Self {
        self.origin = origin.is_safe().then_some(origin);
        self
    }

    /// Preserves an unknown wire code and marks its classification as unknown.
    pub fn with_unknown_code(mut self, code: impl Into<String>) -> Self {
        self.raw_code = Some(code.into());
        self.category = "unknown".into();
        self.retryable = false;
        self.terminal = false;
        self.pausable = false;
        self
    }

    /// Returns the wire code, including an unknown code preserved from input.
    pub fn code_str(&self) -> &str {
        self.raw_code
            .as_deref()
            .unwrap_or_else(|| self.code.as_str())
    }

    /// Associates a request correlation identifier with this envelope.
    pub fn with_correlation_id(mut self, correlation_id: impl Into<String>) -> Self {
        self.correlation_id = Some(correlation_id.into());
        self
    }

    #[doc(hidden)]
    pub fn sanitize_for_boundary(&mut self) {
        self.message = redact_text(&self.message);
        self.details = redact_details(&self.details);
        if self.origin.as_ref().is_some_and(|origin| !origin.is_safe()) {
            self.origin = None;
        }
    }

    /// Converts validation issues into a structured validation error envelope.
    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn from_validation(issues: Vec<ValidationIssue>) -> Self {
        let message = match issues.len() {
            0 => "workflow is invalid".to_string(),
            1 => issues[0].message.clone(),
            n => format!("{n} validation issues; see details"),
        };
        let mut errors = issues.iter().filter(|issue| issue.is_error());
        let code = match (errors.next(), errors.next()) {
            (Some(issue), None) if issue.code == "extension_not_installed" => {
                ErrorCode::OperatorUnavailable
            }
            _ => ErrorCode::InvalidWorkflow,
        };
        let issues = issues
            .iter()
            .filter_map(|issue| serde_json::to_value(issue).ok())
            .collect::<Vec<_>>();
        Self::new(code, ErrorPhase::Validation, message)
            .with_details_object(serde_json::json!({"issues": issues}))
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: details object; adapter error has a category."
    )]
    /// Converts a core error into an envelope for the supplied workflow phase.
    pub fn from_core(error: &CoreError, phase: ErrorPhase) -> Self {
        if let CoreError::Validation(report) = error {
            let mut envelope = Self::from_validation(report.issues.clone());
            envelope.phase = phase;
            return envelope;
        }

        let mut envelope = Self::new(ErrorCode::from(error), phase, error.to_string());

        match error {
            CoreError::ExecutionHistoryLimit { limit } => {
                envelope
                    .details
                    .insert("limit".into(), serde_json::Value::from(*limit as u64));
            }
            CoreError::HistoryNotRetained { operation } => {
                envelope.details.insert(
                    "operation".into(),
                    serde_json::Value::String(operation.clone()),
                );
                envelope.details.insert(
                    "profile".into(),
                    serde_json::Value::String("stateless".into()),
                );
            }
            CoreError::PinnedDependencyMismatch {
                operator: Some(operator),
                pinned_version: Some(pinned_version),
                live_version: Some(live_version),
                ..
            } => {
                envelope.details = serde_json::json!({
                    "operator": operator,
                    "pinnedVersion": pinned_version,
                    "liveVersion": live_version,
                })
                .as_object()
                .cloned()
                .expect("details object");
            }
            CoreError::HostAdmissionPaused {
                retry_after_ms: Some(retry_after_ms),
            } => {
                envelope.details.insert(
                    "retryAfterMs".into(),
                    serde_json::Value::from(*retry_after_ms),
                );
            }
            CoreError::HostAdmissionPaused {
                retry_after_ms: None,
            } => {}
            CoreError::TenantQuotaExceeded {
                organization,
                quota,
                limit,
                retry_after_ms,
            } => {
                envelope.details = serde_json::Map::from_iter([
                    (
                        "organization".into(),
                        serde_json::Value::String(organization.clone()),
                    ),
                    ("quota".into(), serde_json::Value::String(quota.clone())),
                    ("limit".into(), serde_json::Value::from(*limit)),
                ]);
                if let Some(retry_after_ms) = retry_after_ms {
                    envelope.details.insert(
                        "retryAfterMs".into(),
                        serde_json::Value::from(*retry_after_ms),
                    );
                }
            }
            CoreError::HostBacklogPressure {
                outbox,
                oldest_pending_age_ms,
                pause_admission_after_ms,
            } => {
                envelope.details = serde_json::Map::from_iter([
                    ("outbox".into(), serde_json::Value::from(*outbox)),
                    (
                        "oldestPendingAgeMs".into(),
                        serde_json::Value::from(*oldest_pending_age_ms),
                    ),
                    (
                        "pauseAdmissionAfterMs".into(),
                        serde_json::Value::from(*pause_admission_after_ms),
                    ),
                ]);
            }
            CoreError::HostExecutionAdmissionFull {
                current_count,
                limit,
            } => {
                envelope.details = serde_json::Map::from_iter([
                    (
                        "currentCount".into(),
                        serde_json::Value::from(*current_count),
                    ),
                    ("limit".into(), serde_json::Value::from(*limit)),
                ]);
            }
            CoreError::HostQueueFull {
                queue_depth,
                capacity,
                waited_ms,
            } => {
                envelope.details = serde_json::Map::from_iter([
                    ("queueDepth".into(), serde_json::Value::from(*queue_depth)),
                    ("capacity".into(), serde_json::Value::from(*capacity)),
                    ("waitedMs".into(), serde_json::Value::from(*waited_ms)),
                ]);
            }
            CoreError::HostMemoryPressure {
                retained_payload_bytes,
                limit,
            } => {
                envelope.details = serde_json::Map::from_iter([
                    (
                        "retainedPayloadBytes".into(),
                        serde_json::Value::from(*retained_payload_bytes),
                    ),
                    ("limit".into(), serde_json::Value::from(*limit)),
                ]);
            }
            CoreError::AdminRevisionConflict { expected, actual } => {
                envelope.details = serde_json::Map::from_iter([
                    (
                        "expectedRevision".into(),
                        serde_json::Value::from(*expected),
                    ),
                    ("actualRevision".into(), serde_json::Value::from(*actual)),
                ]);
            }
            CoreError::TenantOperatorDenied { kind, organization } => {
                envelope.details = serde_json::Map::from_iter([
                    ("operator".into(), serde_json::Value::String(kind.clone())),
                    (
                        "policy".into(),
                        serde_json::Value::from("organization_allow_set"),
                    ),
                    (
                        "organization".into(),
                        serde_json::Value::String(organization.clone()),
                    ),
                ]);
            }
            CoreError::AdminRateLimited {
                retry_after_ms: Some(retry_after_ms),
            } => {
                envelope.details.insert(
                    "retryAfterMs".into(),
                    serde_json::Value::from(*retry_after_ms),
                );
            }
            CoreError::AdminRateLimited {
                retry_after_ms: None,
            } => {}
            CoreError::IdempotencyConflict {
                execution_id,
                existing,
                received,
            } => {
                envelope.details = serde_json::json!({
                    "executionId": execution_id,
                    "existing": existing,
                    "received": received,
                })
                .as_object()
                .cloned()
                .expect("details object");
            }
            CoreError::MessagePayloadTooLarge { max_bytes } => {
                envelope
                    .details
                    .insert("maxBytes".into(), serde_json::Value::from(*max_bytes));
            }
            CoreError::MessageInflightLimitExceeded { limit } => {
                envelope
                    .details
                    .insert("limit".into(), serde_json::Value::from(*limit));
            }
            CoreError::InvalidCommand { reason: message }
            | CoreError::PolicyRejected { reason: message }
            | CoreError::ScopeInvalid { reason: message }
            | CoreError::AuthorizationUnavailable { reason: message }
            | CoreError::AdapterNotConfigured { adapter: message }
            | CoreError::Blob { reason: message }
            | CoreError::Queue { reason: message }
            | CoreError::Store { reason: message }
            | CoreError::Message { message } => {
                envelope.message.clone_from(message);
            }
            CoreError::UnsupportedSchema(version) => {
                envelope.message = format!("unsupported durable schema version {version}");
            }
            CoreError::PayloadTooLarge {
                limit,
                measured,
                max,
                offloadable,
            } => {
                envelope.details = serde_json::json!({
                    "limit": limit,
                    "measured": measured,
                    "max": max,
                    "offloadable": offloadable,
                })
                .as_object()
                .cloned()
                .expect("details object");
            }
            CoreError::PayloadTooDeep {
                limit,
                measured,
                max,
            } => {
                envelope.details = serde_json::json!({
                    "limit": limit,
                    "measured": measured,
                    "max": max,
                })
                .as_object()
                .cloned()
                .expect("details object");
            }
            CoreError::WorkflowCallDepthExceeded { depth, limit } => {
                envelope.details = serde_json::json!({
                    "depth": depth,
                    "limit": limit,
                })
                .as_object()
                .cloned()
                .expect("details object");
            }
            CoreError::MissingTransitionTimestamp { node, .. } => {
                envelope.phase = ErrorPhase::Planning;
                envelope.node = Some(node.clone());
            }
            CoreError::Structured(structured) => {
                envelope.phase = structured.phase.unwrap_or(phase);
                envelope.node.clone_from(&structured.node);
                envelope.details = object_from_details(&structured.details);
                envelope
                    .correlation_id
                    .clone_from(&structured.correlation_id);
                let code = structured.code.as_str();
                let unknown_code = ErrorCode::from_wire(code) == ErrorCode::Internal
                    && code != ErrorCode::Internal.as_str();
                let inferred_origin = unknown_code.then(|| ErrorOrigin {
                    namespace: code
                        .rsplit_once('.')
                        .map_or("provider", |(ns, _)| ns)
                        .to_owned(),
                    code: code.to_owned(),
                });
                let origin = structured
                    .origin
                    .clone()
                    .filter(ErrorOrigin::is_safe)
                    .or_else(|| {
                        inferred_origin.filter(|origin| code.contains('.') && origin.is_safe())
                    });
                if let Some(origin) = origin {
                    envelope.origin = Some(origin);
                    if unknown_code {
                        envelope.code = ErrorCode::AdapterFailed;
                        envelope.raw_code = None;
                        envelope.category = ErrorCode::AdapterFailed
                            .category()
                            .expect("adapter error has a category")
                            .into();
                        envelope.retryable = ErrorCode::AdapterFailed.is_retryable();
                        envelope.terminal = ErrorCode::AdapterFailed.is_terminal();
                        envelope.pausable = ErrorCode::AdapterFailed.is_pausable();
                    }
                } else if unknown_code {
                    envelope = envelope.with_unknown_code(code);
                }
                envelope.contract_version = structured
                    .contract_version
                    .unwrap_or(ERROR_CONTRACT_VERSION);
            }
            _ => {}
        }

        envelope.message = redact_text(&envelope.message);
        envelope.details = redact_details(&envelope.details);
        envelope
    }
}

#[expect(
    clippy::expect_used,
    reason = "The function's established invariants are: details object."
)]
fn object_from_details(
    details: &[serde_json::Value],
) -> serde_json::Map<String, serde_json::Value> {
    match details {
        [] => serde_json::Map::new(),
        [serde_json::Value::Object(object)] => object.clone(),
        _ => serde_json::json!({"items": details})
            .as_object()
            .cloned()
            .expect("details object"),
    }
}

impl Display for FlektorError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        write!(formatter, "[{}] ", self.code)?;
        formatter.write_str(&redact_text(&self.message))
    }
}

impl Error for FlektorError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.local_cause
            .as_ref()
            .map(|cause| cause as &(dyn Error + 'static))
    }
}

impl From<&CoreError> for ErrorCode {
    fn from(error: &CoreError) -> Self {
        match error {
            CoreError::Cancelled => ErrorCode::Cancelled,
            CoreError::ExecutionNotFound => ErrorCode::ExecutionNotFound,
            CoreError::ExecutionStateInvalid => ErrorCode::ExecutionStateInvalid,
            CoreError::ExecutionHistoryLimit { .. } => ErrorCode::ExecutionHistoryLimit,
            CoreError::HistoryNotRetained { .. } => ErrorCode::HistoryNotRetained,
            CoreError::ExecutionConflict => ErrorCode::ExecutionConflict,
            CoreError::MigrationNotAvailable => ErrorCode::MigrationNotAvailable,
            CoreError::MigrationPlanStale => ErrorCode::MigrationPlanStale,
            CoreError::MigrationBlocked => ErrorCode::MigrationBlocked,
            CoreError::MigrationCommandConflict => ErrorCode::MigrationCommandConflict,
            CoreError::MigrationFenceStale => ErrorCode::MigrationFenceStale,
            CoreError::MigrationUnsupported => ErrorCode::MigrationUnsupported,
            CoreError::ScheduleNotFound => ErrorCode::ScheduleNotFound,
            CoreError::ScheduleRevisionConflict { .. } => ErrorCode::ScheduleRevisionConflict,
            CoreError::SchedulesUnavailable => ErrorCode::SchedulesUnavailable,
            CoreError::SchedulePolicyUnsupported => ErrorCode::SchedulePolicyUnsupported,
            CoreError::ScheduleBackfillTooLarge => ErrorCode::ScheduleBackfillTooLarge,
            CoreError::ScheduleTriggerConflict => ErrorCode::ScheduleTriggerConflict,
            CoreError::ScheduleBackfillBusy => ErrorCode::ScheduleBackfillBusy,
            CoreError::BuildNotRegistered | CoreError::DeploymentBuildConflict => {
                ErrorCode::BuildNotRegistered
            }
            CoreError::BuildStateInvalid => ErrorCode::BuildStateInvalid,
            CoreError::BuildInUse { .. } => ErrorCode::BuildInUse,
            CoreError::RolloutPolicyInvalid => ErrorCode::RolloutPolicyInvalid,
            CoreError::NoCompatibleBuild => ErrorCode::NoCompatibleBuild,
            CoreError::DeploymentLimitExceeded => ErrorCode::DeploymentLimitExceeded,
            CoreError::DeploymentRevisionConflict { .. } => ErrorCode::DeploymentRevisionConflict,
            CoreError::DeploymentRegistryUnavailable => ErrorCode::DeploymentRegistryUnavailable,
            CoreError::HostAdmissionPaused { .. } => ErrorCode::HostAdmissionPaused,
            CoreError::TenantQuotaExceeded { .. } => ErrorCode::TenantQuotaExceeded,
            CoreError::HostBacklogPressure { .. } => ErrorCode::HostBacklogPressure,
            CoreError::HostExecutionAdmissionFull { .. } => ErrorCode::HostBacklogPressure,
            CoreError::HostMemoryPressure { .. } => ErrorCode::HostMemoryPressure,
            CoreError::HostQueueFull { .. } => ErrorCode::HostQueueFull,
            CoreError::AdminRevisionConflict { .. } => ErrorCode::AdminRevisionConflict,
            CoreError::AdminCommandConflict => ErrorCode::AdminCommandConflict,
            CoreError::AdminRateLimited { .. } => ErrorCode::AdminRateLimited,
            CoreError::AdminAuditUnavailable => ErrorCode::AdminAuditUnavailable,
            CoreError::AdminUnavailable => ErrorCode::AdminUnavailable,
            CoreError::PendingGateNotAdmissible => ErrorCode::PendingGateNotAdmissible,
            CoreError::RestartNotTerminal { .. } => ErrorCode::RestartNotTerminal,
            CoreError::JournalRangeUnavailable { .. } => ErrorCode::JournalRangeUnavailable,
            CoreError::JournalBoundaryInvalid { .. } => ErrorCode::JournalBoundaryInvalid,
            CoreError::DanglingEffect { .. } => ErrorCode::DanglingEffect,
            CoreError::DefinitionFingerprintMismatch { .. } => {
                ErrorCode::DefinitionFingerprintMismatch
            }
            CoreError::OutputNotRetained { .. } => ErrorCode::OutputNotRetained,
            CoreError::CapabilityIncompatible { .. } => ErrorCode::CapabilityIncompatible,
            CoreError::CapabilityUnavailable { .. } => ErrorCode::CapabilityUnavailable,
            CoreError::ProfileProviderUnavailable { .. } => ErrorCode::AdapterFailed,
            CoreError::OperatorUnavailable { .. } | CoreError::TenantOperatorDenied { .. } => {
                ErrorCode::OperatorUnavailable
            }
            CoreError::PinnedDependencyUnavailable { .. } => ErrorCode::PinnedDependencyUnavailable,
            CoreError::PinnedDependencyMismatch { .. } => ErrorCode::PinnedDependencyMismatch,
            CoreError::ProfileVersionUnavailable { .. } => ErrorCode::ProfileVersionUnavailable,
            CoreError::RuntimeProfileNotFound { .. } => ErrorCode::RuntimeProfileNotFound,
            CoreError::RuntimeProfileDisabled { .. } => ErrorCode::RuntimeProfileDisabled,
            CoreError::WorkflowVersionDisabled { .. } => ErrorCode::WorkflowVersionDisabled,
            CoreError::WorkflowVersionTagInUse => ErrorCode::WorkflowVersionTagInUse,
            CoreError::WorkflowRegistrationConflict => ErrorCode::WorkflowRegistrationConflict,
            CoreError::RuntimeProfileScopeDenied { .. } => ErrorCode::RuntimeProfileScopeDenied,
            CoreError::RuntimeProfileConflict { .. } => ErrorCode::RuntimeProfileConflict,
            CoreError::SecretReferenceNotFound { .. } => ErrorCode::SecretReferenceNotFound,
            CoreError::SecretVersionRevoked { .. } => ErrorCode::SecretVersionRevoked,
            CoreError::SecretProviderUnavailable { .. } => ErrorCode::SecretProviderUnavailable,
            CoreError::SecretResolutionLimitExceeded { .. } => {
                ErrorCode::SecretResolutionLimitExceeded
            }
            CoreError::PreviewExpired { .. } => ErrorCode::PreviewExpired,
            CoreError::RestartIdentityConflict { .. } => ErrorCode::RestartIdentityConflict,
            CoreError::RestartLimitExceeded { .. } => ErrorCode::PayloadTooLarge,
            CoreError::SnapshotInvalid { .. }
            | CoreError::SnapshotOriginMismatch { .. }
            | CoreError::SnapshotSchemaTooNew { .. }
            | CoreError::SnapshotIncomplete { .. } => ErrorCode::PolicyRejected,
            CoreError::FeatureDecisionInvalid { .. } => ErrorCode::FeatureDecisionInvalid,
            CoreError::FeatureDecisionIncompatible { .. } => ErrorCode::FeatureDecisionIncompatible,
            CoreError::FeatureDecisionConflict => ErrorCode::FeatureDecisionConflict,
            CoreError::VirtualQueue(_) => ErrorCode::PolicyRejected,
            CoreError::RuleBookInvalid { .. } | CoreError::LimitPermitLost { .. } => {
                ErrorCode::PolicyRejected
            }
            CoreError::BacklogFull { .. } => ErrorCode::PolicyRejected,
            CoreError::AttachTimeout => ErrorCode::AttachTimeout,
            CoreError::EntityLocked { .. } => ErrorCode::EntityLocked,
            CoreError::EntityConflict => ErrorCode::EntityConflict,
            CoreError::StateConflict { .. } => ErrorCode::StateConflict,
            CoreError::StateRevisionGone { .. } => ErrorCode::StateRevisionGone,
            CoreError::StateKeyNotHydrated { .. } => ErrorCode::StateKeyNotHydrated,
            CoreError::InboxFull { .. } => ErrorCode::InboxFull,
            CoreError::MessageTargetNotFound => ErrorCode::MessageTargetNotFound,
            CoreError::MessageTargetTerminal => ErrorCode::MessageTargetTerminal,
            CoreError::MessagePayloadTooLarge { .. } => ErrorCode::MessagePayloadTooLarge,
            CoreError::MessageInflightLimitExceeded { .. } => {
                ErrorCode::MessageInflightLimitExceeded
            }
            CoreError::MessageIdempotencyConflict => ErrorCode::MessageIdempotencyConflict,
            CoreError::MessageUpdateNotFound => ErrorCode::MessageUpdateNotFound,
            CoreError::MessageHandlerUnavailable => ErrorCode::MessageHandlerUnavailable,
            CoreError::DurableAuthorityRequired => ErrorCode::DurableAuthorityRequired,
            CoreError::CommandNotFound { .. } => ErrorCode::CommandNotFound,
            CoreError::CommandAlreadyTerminal { .. } => ErrorCode::CommandAlreadyTerminal,
            CoreError::IdempotencyConflict { .. } => ErrorCode::IdempotencyConflict,
            CoreError::IdempotencyRequired => ErrorCode::IdempotencyRequired,
            CoreError::RetentionViolation { .. } => ErrorCode::RetentionViolation,
            CoreError::InvalidCommand { .. } => ErrorCode::InvalidInput,
            CoreError::UnsupportedSchema(_) => ErrorCode::PolicyRejected,
            CoreError::InvalidFencing => ErrorCode::ExecutionConflict,
            CoreError::PolicyRejected { .. } => ErrorCode::PolicyRejected,
            CoreError::ScopeInvalid { .. } => ErrorCode::ScopeInvalid,
            CoreError::ScopeNotFound => ErrorCode::ScopeNotFound,
            CoreError::AuthorizationDenied { .. } => ErrorCode::AuthorizationDenied,
            CoreError::AuthorizationUnavailable { .. } => ErrorCode::AuthorizationUnavailable,
            CoreError::PromiseConflict => ErrorCode::PromiseConflict,
            CoreError::PromiseAlreadySettled => ErrorCode::PromiseAlreadySettled,
            CoreError::PromiseNotFound => ErrorCode::PromiseNotFound,
            CoreError::PromiseUnauthorized => ErrorCode::PromiseUnauthorized,
            CoreError::PromiseExpired => ErrorCode::PromiseExpired,
            CoreError::PromiseLimitExceeded { .. } => ErrorCode::PayloadTooLarge,
            CoreError::CombinatorTooLarge { .. } => ErrorCode::CombinatorTooLarge,
            CoreError::CombinatorTooDeep { .. } => ErrorCode::CombinatorTooDeep,
            CoreError::CombinatorInvalid { .. } => ErrorCode::CombinatorInvalid,
            CoreError::HumanTaskNotFound => ErrorCode::HumanTaskNotFound,
            CoreError::HumanTaskAlreadyCompleted => ErrorCode::HumanTaskAlreadyCompleted,
            CoreError::HumanTaskNotAwaiting => ErrorCode::HumanTaskNotAwaiting,
            CoreError::HumanTaskInputInvalid { .. } => ErrorCode::HumanTaskInputInvalid,
            CoreError::HumanTaskUnauthorized => ErrorCode::HumanTaskUnauthorized,
            CoreError::HumanTaskExpired => ErrorCode::HumanTaskExpired,
            CoreError::HumanTaskLimitExceeded { .. } => ErrorCode::HumanTaskLimitExceeded,
            CoreError::UnsupportedNode => ErrorCode::UnsupportedOperator,
            CoreError::UnsupportedTarget { .. } => ErrorCode::PolicyRejected,
            CoreError::ExtensionUnavailable { .. } => ErrorCode::ExtensionUnavailable,
            CoreError::AdapterNotConfigured { .. } => ErrorCode::AdapterNotConfigured,
            CoreError::Blob { .. } => ErrorCode::AdapterFailed,
            CoreError::Validation(_) => ErrorCode::InvalidWorkflow,
            CoreError::Queue { .. } => ErrorCode::QueueFailed,
            CoreError::Store { .. } => ErrorCode::StoreFailed,
            CoreError::StorageFailure(_) => ErrorCode::StoreFailed,
            CoreError::PayloadTooLarge { .. } => ErrorCode::PayloadTooLarge,
            CoreError::PayloadTooDeep { .. } => ErrorCode::PayloadTooDeep,
            CoreError::WorkflowCallDepthExceeded { .. } => ErrorCode::WorkflowCallDepthExceeded,
            CoreError::MissingTransitionTimestamp { .. } => ErrorCode::MissingTransitionTimestamp,
            CoreError::Message { .. } => ErrorCode::Internal,
            CoreError::Structured(structured) => ErrorCode::from_wire(&structured.code),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{ErrorContract, catalog_entry};
    use crate::domain::error::FlektorError;
    use crate::domain::error::{
        CoreError, ERROR_CONTRACT_VERSION, ErrorCode, ErrorOrigin, ErrorPhase, StructuredError,
        ValidationIssue, ValidationReport, VirtualQueueError, VirtualQueueTransitionReason,
    };
    use crate::domain::utils::Version;
    use std::error::Error;
    use std::io::Error as IoError;

    #[test]
    fn invalid_execution_state_uses_the_registered_stable_code() {
        let core_error = CoreError::ExecutionStateInvalid;

        let envelope = FlektorError::from_core(&core_error, ErrorPhase::Dispatch);
        let encoded = serde_json::to_value(&envelope).expect("error envelope serializes");

        assert_eq!(envelope.code, ErrorCode::ExecutionStateInvalid);
        assert_eq!(encoded["code"], "EXECUTION_STATE_INVALID");
        assert_eq!(encoded["terminal"], true);
        assert!(catalog_entry("engine", "EXECUTION_STATE_INVALID").is_some());
    }

    #[test]
    fn envelope_builders_preserve_context_and_structured_details() {
        // Arrange
        let issue = ValidationIssue::error("name", "required", "name is required");
        let report = ValidationReport::new(vec![issue]);
        let validation = CoreError::Validation(Box::new(report));
        let payload = CoreError::PayloadTooLarge {
            limit: "input".to_string(),
            measured: 12,
            max: 10,
            offloadable: true,
        };

        // Act
        let validation_error = FlektorError::from_core(&validation, ErrorPhase::Planning);
        let payload_error = FlektorError::from_core(&payload, ErrorPhase::NodeRun)
            .with_node("submit")
            .with_correlation_id("corr-1");
        let encoded = serde_json::to_value(&payload_error).unwrap();

        // Assert
        assert_eq!(validation_error.code, ErrorCode::InvalidWorkflow);
        assert_eq!(validation_error.phase, ErrorPhase::Planning);
        assert_eq!(
            validation_error.details["issues"].as_array().unwrap().len(),
            1
        );
        assert_eq!(payload_error.code, ErrorCode::PayloadTooLarge);
        assert_eq!(payload_error.node.as_deref(), Some("submit"));
        assert_eq!(payload_error.correlation_id.as_deref(), Some("corr-1"));
        assert_eq!(encoded["details"]["offloadable"], true);
    }

    #[test]
    fn profile_provider_failures_are_typed_and_retryable() {
        // Arrange
        let failure = CoreError::ProfileProviderUnavailable {
            capability: "distributed_control".into(),
        };

        // Act
        let envelope = FlektorError::from_core(&failure, ErrorPhase::Dispatch);

        // Assert
        assert_eq!(envelope.code, ErrorCode::AdapterFailed);
        assert!(envelope.retryable);
        assert_eq!(envelope.category, "internal");
    }

    #[test]
    fn stateless_history_unavailability_has_a_stable_code_and_operation_details() {
        // Arrange
        let failure = CoreError::HistoryNotRetained {
            operation: "ExportReplay".into(),
        };

        // Act
        let envelope = FlektorError::from_core(&failure, ErrorPhase::Dispatch);

        // Assert
        assert_eq!(envelope.code, ErrorCode::HistoryNotRetained);
        assert_eq!(envelope.code.category(), Some("unavailable"));
        assert!(!envelope.retryable);
        assert_eq!(envelope.details["operation"], "ExportReplay");
        assert_eq!(envelope.details["profile"], "stateless");
    }

    #[test]
    fn envelope_display_and_basic_errors_expose_wire_metadata() {
        // Arrange
        let error = FlektorError::new(ErrorCode::InvalidInput, ErrorPhase::Validation, "bad input")
            .with_details(vec![serde_json::json!({"field": "id"})]);

        // Act
        let display = error.to_string();
        let encoded = serde_json::to_value(&error).unwrap();

        // Assert
        assert_eq!(display, "[INVALID_INPUT] bad input");
        assert_eq!(encoded["message"], "bad input");
        assert_eq!(error.details["field"], "id");
        assert_eq!(error.contract_version, ERROR_CONTRACT_VERSION);

        let sparse = serde_json::to_value(FlektorError::new(
            ErrorCode::Cancelled,
            ErrorPhase::InputResolution,
            "gone",
        ))
        .unwrap();
        assert!(sparse.get("node").is_none());
        assert!(sparse.get("details").is_none());
        assert!(sparse.get("correlationId").is_none());
    }

    #[test]
    fn serialized_envelopes_preserve_scoped_identity_and_catalog_classification() {
        // Arrange
        let known = FlektorError::new(
            ErrorCode::InvalidInput,
            ErrorPhase::Validation,
            "invalid input",
        )
        .with_details_object(serde_json::json!({"field": "name"}));
        let unknown =
            FlektorError::new(ErrorCode::Internal, ErrorPhase::Dispatch, "future failure")
                .with_unknown_code("FUTURE_CODE");

        // Act
        let known_wire = serde_json::to_value(&known).unwrap();
        let known_roundtrip: FlektorError = serde_json::from_value(known_wire.clone()).unwrap();
        let unknown_wire = serde_json::to_value(&unknown).unwrap();
        let unknown_roundtrip: FlektorError = serde_json::from_value(unknown_wire.clone()).unwrap();
        let mut contradictory = known_wire.clone();
        contradictory["category"] = serde_json::json!("internal");

        // Assert
        assert_eq!(known_wire["scope"], "engine");
        assert_eq!(known_wire["category"], "validation");
        assert!(known_wire["details"].is_object());
        assert_eq!(known_roundtrip, known);
        assert_eq!(unknown_wire["code"], "FUTURE_CODE");
        assert_eq!(unknown_wire["category"], "unknown");
        assert_eq!(unknown_roundtrip, unknown);
        assert!(serde_json::from_value::<FlektorError>(contradictory).is_err());
    }

    #[test]
    fn shared_error_fixtures_round_trip_with_safe_context() {
        // Arrange
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../../contracts/1.0.0/fixtures/error-envelopes.json"
        ))
        .expect("shared error fixtures are valid JSON");
        let cases = fixture["cases"].as_array().expect("fixture cases");

        // Act
        let projected = cases
            .iter()
            .map(|case| {
                let error: FlektorError = serde_json::from_value(case["envelope"].clone())
                    .expect("valid error fixture must deserialize");
                (
                    case,
                    serde_json::to_value(error).expect("serialize normalized error"),
                )
            })
            .collect::<Vec<_>>();

        // Assert
        assert_eq!(fixture["contractVersion"], "1.0.0");
        for (case, envelope) in projected {
            let expected = &case["expected"];
            for field in [
                "scope",
                "code",
                "category",
                "retryable",
                "terminal",
                "pausable",
                "phase",
                "node",
                "contractVersion",
                "correlationId",
                "origin",
            ] {
                if !expected[field].is_null() {
                    assert_eq!(
                        envelope[field], expected[field],
                        "fixture {} field {field}",
                        case["id"]
                    );
                }
            }
            if let Some(delivery_state) = expected["deliveryState"].as_str() {
                assert_eq!(envelope["details"]["deliveryState"], delivery_state);
            }
            if let Some(application_code) = expected["applicationCode"].as_str() {
                assert_eq!(envelope["details"]["applicationCode"], application_code);
            }
            let serialized = envelope.to_string();
            assert!(!serialized.contains("fixture-message-secret"));
            assert!(!serialized.contains("fixture-detail-secret"));
        }
        for case in fixture["negativeCases"].as_array().expect("negative cases") {
            assert!(
                serde_json::from_value::<FlektorError>(case["envelope"].clone()).is_err(),
                "Rust reader must reject {}",
                case["id"]
            );
        }
    }

    #[test]
    fn local_error_cause_is_available_without_entering_the_wire_envelope() {
        // Arrange
        let cause = IoError::other("provider password=local-secret");
        let error = FlektorError::new(ErrorCode::Internal, ErrorPhase::Dispatch, "request failed")
            .with_cause(cause);

        // Act
        let source = Error::source(&error);
        let wire = serde_json::to_string(&error).expect("serialize error envelope");

        // Assert
        assert!(source.is_some());
        assert!(!wire.contains("local-secret"));
    }

    #[test]
    fn deserialized_envelopes_require_supported_versions_and_complete_classification() {
        // Arrange
        let valid = serde_json::to_value(FlektorError::new(
            ErrorCode::InvalidInput,
            ErrorPhase::Validation,
            "invalid input",
        ))
        .expect("valid envelope");
        let mut unsupported_version = valid.clone();
        unsupported_version["contractVersion"] = serde_json::json!("2.0.0");
        let mut invalid_scope = valid.clone();
        invalid_scope["scope"] = serde_json::json!("connector");
        let mut missing_category = valid.clone();
        missing_category
            .as_object_mut()
            .expect("object envelope")
            .remove("category");
        let mut missing_pausable = valid;
        missing_pausable
            .as_object_mut()
            .expect("object envelope")
            .remove("pausable");

        // Act
        let rejected = [
            unsupported_version,
            invalid_scope,
            missing_category,
            missing_pausable,
        ]
        .map(|value| serde_json::from_value::<FlektorError>(value).is_err());

        // Assert
        assert!(rejected.into_iter().all(|is_rejected| is_rejected));
    }

    #[test]
    fn scoped_sdk_errors_use_their_own_registry_classification() {
        // Arrange
        let wire = serde_json::json!({
            "scope": "sdk",
            "code": "INTERNAL",
            "category": "internal",
            "phase": "dispatch",
            "message": "client failure",
            "retryable": false,
            "terminal": true,
            "pausable": false,
            "contractVersion": "1.0.0"
        });

        // Act
        let error: FlektorError = serde_json::from_value(wire).expect("catalogued sdk error");
        let encoded = serde_json::to_value(&error).expect("serialized sdk error");

        // Assert
        assert_eq!(error.scope, "sdk");
        assert_eq!(error.code_str(), "INTERNAL");
        assert_eq!(error.category, "internal");
        assert!(!error.retryable);
        assert!(error.terminal);
        assert_eq!(encoded["scope"], "sdk");
    }

    #[test]
    fn every_scoped_catalog_entry_round_trips_its_registered_classification() {
        // Arrange
        let catalog: ErrorContract = serde_json::from_str(include_str!("errors.json"))
            .expect("canonical error catalog is valid");

        // Act
        let projected = catalog
            .errors
            .iter()
            .map(|entry| {
                let error = FlektorError::scoped(
                    entry.scope.clone(),
                    entry.code.clone(),
                    ErrorPhase::Dispatch,
                    "catalog parity",
                );
                let wire = serde_json::to_value(&error).expect("catalog error serializes");
                let decoded: FlektorError =
                    serde_json::from_value(wire.clone()).expect("catalog error round trips");
                (entry, wire, decoded)
            })
            .collect::<Vec<_>>();

        // Assert
        assert_eq!(catalog.version, ERROR_CONTRACT_VERSION.to_string());
        assert_eq!(projected.len(), catalog.errors.len());
        for ((entry, wire, decoded), catalog_entry) in projected.iter().zip(&catalog.errors) {
            assert_eq!(entry.scope, catalog_entry.scope);
            assert_eq!(entry.code, catalog_entry.code);
            assert_eq!(wire["scope"], catalog_entry.scope);
            assert_eq!(wire["code"], catalog_entry.code);
            assert_eq!(wire["category"], catalog_entry.category);
            assert_eq!(wire["retryable"], catalog_entry.retryable);
            assert_eq!(wire["terminal"], catalog_entry.terminal);
            assert_eq!(wire["pausable"], catalog_entry.pausable);
            assert_eq!(decoded.scope, catalog_entry.scope);
            assert_eq!(decoded.code_str(), catalog_entry.code);
        }
    }

    #[test]
    fn serialized_error_boundaries_redact_credentials_and_business_payloads() {
        // Arrange
        let mut error = FlektorError::new(
            ErrorCode::Internal,
            ErrorPhase::Dispatch,
            "authorization=Bearer bearer-secret",
        );
        error
            .details
            .insert("password".into(), serde_json::json!("password-secret"));
        error.details.insert(
            "nested".into(),
            serde_json::json!({
                "payload": {"customer": "private payload"},
                "message": "token=token-secret",
                "safe": "provider unavailable"
            }),
        );
        error.origin = Some(ErrorOrigin {
            namespace: "token=origin-secret".into(),
            code: "FLEKTOR.SQL.CONNECTION_TIMEOUT".into(),
        });

        // Act
        let encoded = serde_json::to_string(&error).expect("serialized error");

        // Assert
        assert!(!encoded.contains("bearer-secret"));
        assert!(!encoded.contains("password-secret"));
        assert!(!encoded.contains("private payload"));
        assert!(!encoded.contains("token-secret"));
        assert!(!encoded.contains("origin-secret"));
        assert!(encoded.contains("provider unavailable"));
    }

    #[test]
    fn serialization_uses_scoped_catalog_classification_even_after_mutation() {
        // Arrange
        let mut known = FlektorError::new(
            ErrorCode::InvalidInput,
            ErrorPhase::Validation,
            "invalid input",
        );
        known.category = "internal".into();
        known.retryable = true;
        known.terminal = true;
        known.pausable = true;
        let mut unknown =
            FlektorError::new(ErrorCode::Internal, ErrorPhase::Dispatch, "future error")
                .with_unknown_code("FUTURE_CODE");
        unknown.category = "timeout".into();
        unknown.retryable = true;
        let incompatible = FlektorError::scoped(
            "engine",
            "NODE_TIMEOUT",
            ErrorPhase::NodeRun,
            "future timeout",
        )
        .with_unknown_code("NODE_TIMEOUT")
        .with_contract_version(Version::new(2, 0, 0));

        // Act
        let known_wire = serde_json::to_value(known).expect("known envelope");
        let unknown_wire = serde_json::to_value(unknown).expect("unknown envelope");
        let incompatible_wire = serde_json::to_value(incompatible).expect("incompatible envelope");

        // Assert
        assert_eq!(known_wire["category"], "validation");
        assert_eq!(known_wire["retryable"], false);
        assert_eq!(known_wire["terminal"], true);
        assert_eq!(known_wire["pausable"], false);
        assert_eq!(unknown_wire["category"], "unknown");
        assert_eq!(unknown_wire["retryable"], false);
        assert_eq!(unknown_wire["terminal"], false);
        assert_eq!(unknown_wire["pausable"], false);
        assert_eq!(incompatible_wire["contractVersion"], "2.0.0");
        assert_eq!(incompatible_wire["category"], "unknown");
        assert_eq!(incompatible_wire["retryable"], false);
        assert_eq!(incompatible_wire["terminal"], false);
        assert_eq!(incompatible_wire["pausable"], false);
    }

    #[test]
    fn envelope_maps_special_core_errors_to_observable_fields() {
        // Arrange
        let idempotency = CoreError::IdempotencyConflict {
            execution_id: "exec-1".into(),
            existing: "old".into(),
            received: "new".into(),
        };
        let unsupported = CoreError::UnsupportedSchema(7);
        let timestamp = CoreError::MissingTransitionTimestamp {
            node: "finish".into(),
            field: "finishedAt".into(),
        };
        let structured = CoreError::Structured(Box::new(StructuredError {
            code: "CUSTOM".into(),
            message: "custom failure".into(),
            phase: Some(ErrorPhase::Dispatch),
            retryable: Some(true),
            terminal: Some(false),
            node: Some("send".into()),
            details: vec![serde_json::json!({"reason": "busy"})],
            correlation_id: None,
            contract_version: Some(Version::new(9, 1, 0)),
            origin: None,
        }));

        // Act
        let idempotency_error = FlektorError::from_core(&idempotency, ErrorPhase::Persistence);
        let unsupported_error = FlektorError::from_core(&unsupported, ErrorPhase::Validation);
        let timestamp_error = FlektorError::from_core(&timestamp, ErrorPhase::NodeRun);
        let structured_error = FlektorError::from_core(&structured, ErrorPhase::Planning);

        // Assert
        assert_eq!(idempotency_error.code, ErrorCode::IdempotencyConflict);
        assert_eq!(idempotency_error.details["executionId"], "exec-1");
        assert!(unsupported_error.message.contains("7"));
        assert_eq!(timestamp_error.phase, ErrorPhase::Planning);
        assert_eq!(timestamp_error.node.as_deref(), Some("finish"));
        assert_eq!(structured_error.phase, ErrorPhase::Dispatch);
        assert!(!structured_error.retryable);
        assert!(!structured_error.terminal);
        assert_eq!(structured_error.details["reason"], "busy");
        assert_eq!(structured_error.contract_version, Version::new(9, 1, 0));
    }

    #[test]
    fn admission_errors_preserve_retry_and_revision_details() {
        // Arrange
        let paused = CoreError::HostAdmissionPaused {
            retry_after_ms: Some(5_000),
        };
        let conflict = CoreError::AdminRevisionConflict {
            expected: 4,
            actual: 5,
        };
        let full = CoreError::HostExecutionAdmissionFull {
            current_count: 3,
            limit: 3,
        };

        // Act
        let paused_error = FlektorError::from_core(&paused, ErrorPhase::Persistence);
        let conflict_error = FlektorError::from_core(&conflict, ErrorPhase::Persistence);
        let full_error = FlektorError::from_core(&full, ErrorPhase::Dispatch);

        // Assert
        assert_eq!(paused_error.code, ErrorCode::HostAdmissionPaused);
        assert!(paused_error.retryable);
        assert_eq!(paused_error.details["retryAfterMs"], 5_000);
        assert_eq!(conflict_error.code, ErrorCode::AdminRevisionConflict);
        assert_eq!(conflict_error.details["expectedRevision"], 4);
        assert_eq!(conflict_error.details["actualRevision"], 5);
        assert_eq!(full_error.code, ErrorCode::HostBacklogPressure);
        assert!(full_error.retryable);
        assert_eq!(full_error.details["currentCount"], 3);
        assert_eq!(full_error.details["limit"], 3);
    }

    #[test]
    fn from_validation_covers_empty_single_and_multiple_issues() {
        // Arrange
        let one_issue = vec![ValidationIssue::error("a", "required", "missing")];
        let many_issues = vec![
            ValidationIssue::error("a", "required", "one"),
            ValidationIssue::error("b", "required", "two"),
        ];

        // Act
        let empty = FlektorError::from_validation(Vec::new());
        let one = FlektorError::from_validation(one_issue);
        let many = FlektorError::from_validation(many_issues);

        // Assert
        assert_eq!(empty.message, "workflow is invalid");
        assert!(empty.details["issues"].as_array().unwrap().is_empty());
        assert_eq!(one.message, "missing");
        assert_eq!(one.details["issues"].as_array().unwrap().len(), 1);
        assert!(many.message.contains("2 validation issues"));
        assert_eq!(many.details["issues"].as_array().unwrap().len(), 2);
    }

    #[test]
    fn from_validation_classifies_a_missing_extension_as_operator_unavailable() {
        // Arrange
        let issues = vec![
            ValidationIssue::error(
                "nodes[0].operation",
                "extension_not_installed",
                "node requires an extension that is not installed",
            ),
            ValidationIssue::info(
                "nodes[1].input.result",
                "cross_schema_uncheckable",
                "node output has no declared schema",
            ),
        ];

        // Act
        let error = FlektorError::from_validation(issues);

        // Assert
        assert_eq!(error.code, ErrorCode::OperatorUnavailable);
        assert_eq!(error.phase, ErrorPhase::Validation);
        assert_eq!(
            error.details["issues"][0]["code"],
            "extension_not_installed"
        );
    }

    #[test]
    fn organization_operator_denial_keeps_the_unavailable_code_and_policy_details() {
        let error = FlektorError::from_core(
            &CoreError::TenantOperatorDenied {
                kind: "FLEKTOR.HTTP:REQUEST".into(),
                organization: "acme".into(),
            },
            ErrorPhase::Validation,
        );

        assert_eq!(error.code, ErrorCode::OperatorUnavailable);
        assert_eq!(error.details["operator"], "FLEKTOR.HTTP:REQUEST");
        assert_eq!(error.details["policy"], "organization_allow_set");
        assert_eq!(error.details["organization"], "acme");
    }

    #[test]
    fn workflow_call_depth_error_uses_its_stable_code_and_details() {
        let error = FlektorError::from_core(
            &CoreError::WorkflowCallDepthExceeded {
                depth: 65,
                limit: 64,
            },
            ErrorPhase::NodeRun,
        );

        assert_eq!(error.code, ErrorCode::WorkflowCallDepthExceeded);
        assert_eq!(error.details["depth"], 65);
        assert_eq!(error.details["limit"], 64);
        assert!(!error.retryable);
        assert!(error.terminal);
    }

    #[test]
    fn pinned_operator_mismatch_includes_versions_in_stable_error_details() {
        // Arrange
        let mismatch = CoreError::PinnedDependencyMismatch {
            dependency: "operator core.mapping".into(),
            operator: Some("core.mapping".into()),
            pinned_version: Some("1".into()),
            live_version: Some("2".into()),
        };

        // Act
        let error = FlektorError::from_core(&mismatch, ErrorPhase::Dispatch);

        // Assert
        assert_eq!(error.code, ErrorCode::PinnedDependencyMismatch);
        assert_eq!(error.details["operator"], "core.mapping");
        assert_eq!(error.details["pinnedVersion"], "1");
        assert_eq!(error.details["liveVersion"], "2");
    }

    #[test]
    fn from_core_maps_message_payload_and_structured_defaults() {
        // Arrange
        let message_errors = [
            CoreError::InvalidCommand {
                reason: "cmd".into(),
            },
            CoreError::PolicyRejected {
                reason: "policy".into(),
            },
            CoreError::ScopeInvalid {
                reason: "scope".into(),
            },
            CoreError::AuthorizationUnavailable {
                reason: "auth".into(),
            },
            CoreError::AdapterNotConfigured {
                adapter: "http".into(),
            },
            CoreError::Blob {
                reason: "blob".into(),
            },
            CoreError::Queue {
                reason: "queue".into(),
            },
            CoreError::Store {
                reason: "store".into(),
            },
            CoreError::Message {
                message: "internal".into(),
            },
        ];

        // Act
        let messages = message_errors
            .iter()
            .map(|error| FlektorError::from_core(error, ErrorPhase::Persistence).message)
            .collect::<Vec<_>>();
        let deep = FlektorError::from_core(
            &CoreError::PayloadTooDeep {
                limit: "depth".into(),
                measured: 9,
                max: 8,
            },
            ErrorPhase::InputResolution,
        );
        let structured = FlektorError::from_core(
            &CoreError::Structured(Box::new(StructuredError {
                code: "INTERNAL".into(),
                message: "fallback".into(),
                phase: None,
                retryable: None,
                terminal: None,
                node: None,
                details: Vec::new(),
                correlation_id: None,
                contract_version: None,
                origin: None,
            })),
            ErrorPhase::Dispatch,
        );

        // Assert
        assert!(messages.iter().all(|message| !message.is_empty()));
        assert_eq!(deep.details["measured"], 9);
        assert_eq!(structured.phase, ErrorPhase::Dispatch);
        assert_eq!(structured.contract_version, ERROR_CONTRACT_VERSION);
        assert!(!structured.retryable);
        assert!(!structured.terminal);
        assert!(Error::source(&structured).is_none());
    }

    #[test]
    fn provider_errors_keep_safe_origin_and_redact_untrusted_cause_data() {
        // Arrange
        let structured = StructuredError::new(
            "FLEKTOR.SQL.CONNECTION_TIMEOUT",
            "authorization=Bearer provider-secret",
        )
        .with_origin("connector.sql", "FLEKTOR.SQL.CONNECTION_TIMEOUT");
        let core_error = CoreError::Structured(Box::new(structured));

        // Act
        let envelope = FlektorError::from_core(&core_error, ErrorPhase::NodeRun);
        let encoded = serde_json::to_string(&envelope).expect("serialized provider error");

        // Assert
        assert_eq!(envelope.code, ErrorCode::AdapterFailed);
        assert_eq!(
            envelope.origin,
            Some(ErrorOrigin {
                namespace: "connector.sql".into(),
                code: "FLEKTOR.SQL.CONNECTION_TIMEOUT".into(),
            })
        );
        assert!(!encoded.contains("provider-secret"));
        assert!(encoded.contains("FLEKTOR.SQL.CONNECTION_TIMEOUT"));
    }

    #[test]
    fn deployment_registry_errors_use_stable_codes_and_safe_messages() {
        // Arrange
        let errors = [
            CoreError::BuildNotRegistered,
            CoreError::BuildStateInvalid,
            CoreError::BuildInUse {
                active_leases: 2,
                active_executions: 3,
            },
            CoreError::DeploymentBuildConflict,
            CoreError::RolloutPolicyInvalid,
            CoreError::NoCompatibleBuild,
            CoreError::DeploymentRegistryUnavailable,
        ];

        // Act
        let envelopes = errors
            .iter()
            .map(|error| FlektorError::from_core(error, ErrorPhase::Persistence))
            .collect::<Vec<_>>();
        let encoded = serde_json::to_string(&envelopes).expect("deployment error envelopes");

        // Assert
        assert_eq!(
            envelopes.iter().map(|error| error.code).collect::<Vec<_>>(),
            [
                ErrorCode::BuildNotRegistered,
                ErrorCode::BuildStateInvalid,
                ErrorCode::BuildInUse,
                ErrorCode::BuildNotRegistered,
                ErrorCode::RolloutPolicyInvalid,
                ErrorCode::NoCompatibleBuild,
                ErrorCode::DeploymentRegistryUnavailable,
            ]
        );
        assert!(!encoded.contains("sha256:"));
        assert!(!encoded.contains("credential"));
    }

    #[test]
    fn every_core_error_maps_to_an_error_code() {
        // Arrange
        let errors = sample_core_errors();

        // Act
        let rendered = errors
            .iter()
            .map(|error| {
                let _ = ErrorCode::from(error);
                FlektorError::from_core(error, ErrorPhase::Validation).to_string()
            })
            .collect::<Vec<_>>();

        // Assert
        assert!(rendered.iter().all(|envelope| !envelope.is_empty()));
    }

    #[test]
    fn virtual_queue_errors_preserve_their_wire_classification_and_redaction() {
        // Arrange
        let errors = [
            (
                CoreError::VirtualQueue(VirtualQueueError::ItemNotFound {
                    item_id: "sensitive-queue-item".into(),
                }),
                "virtual queue item not found: <redacted>",
            ),
            (
                CoreError::VirtualQueue(VirtualQueueError::InvalidTransition(
                    VirtualQueueTransitionReason::FinishedItem,
                )),
                "invalid virtual queue transition: <redacted>",
            ),
            (
                CoreError::VirtualQueue(VirtualQueueError::Paused),
                "virtual queue is paused",
            ),
        ];

        // Act / Assert
        for (core_error, message) in errors {
            let error = FlektorError::from_core(&core_error, ErrorPhase::Validation);
            let encoded = serde_json::to_string(&error).expect("error serializes");

            assert_eq!(error.code, ErrorCode::PolicyRejected);
            assert_eq!(error.message, message);
            assert!(!encoded.contains("sensitive-queue-item"));
        }
    }

    #[test]
    fn entity_command_errors_preserve_their_wire_classification_and_redaction() {
        // Arrange
        let errors = [
            (
                CoreError::CommandNotFound {
                    identifier: "sensitive-command".into(),
                },
                ErrorCode::CommandNotFound,
                "entity command was not found: <redacted>",
            ),
            (
                CoreError::CommandAlreadyTerminal {
                    identifier: "sensitive-command".into(),
                },
                ErrorCode::CommandAlreadyTerminal,
                "entity command is already terminal: <redacted>",
            ),
        ];

        // Act / Assert
        for (core_error, code, message) in errors {
            let error = FlektorError::from_core(&core_error, ErrorPhase::Validation);
            let encoded = serde_json::to_string(&error).expect("error serializes");

            assert_eq!(error.code, code);
            assert_eq!(error.message, message);
            assert!(!encoded.contains("sensitive-command"));
        }
    }

    fn sample_core_errors() -> Vec<CoreError> {
        vec![
            CoreError::ExecutionNotFound,
            CoreError::ExecutionConflict,
            CoreError::RestartNotTerminal { status: "s".into() },
            CoreError::JournalRangeUnavailable {
                requested: 1,
                available_from: 2,
            },
            CoreError::JournalBoundaryInvalid {
                sequence: 1,
                reason: "r".into(),
            },
            CoreError::DanglingEffect {
                sequence: 1,
                node: "n".into(),
            },
            CoreError::DefinitionFingerprintMismatch {
                expected: "a".into(),
                found: "b".into(),
            },
            CoreError::OutputNotRetained { node: "n".into() },
            CoreError::CapabilityIncompatible {
                capability: "c".into(),
                reason: "r".into(),
            },
            CoreError::ProfileProviderUnavailable {
                capability: "durable_state".into(),
            },
            CoreError::ProfileVersionUnavailable {
                profile: "p".into(),
                version: "1".into(),
            },
            CoreError::RuntimeProfileNotFound {
                profile: "p".into(),
                scope: "s".into(),
            },
            CoreError::RuntimeProfileDisabled {
                profile: "p".into(),
                version: 1,
            },
            CoreError::RuntimeProfileScopeDenied {
                profile: "p".into(),
                scope: "s".into(),
                reason: "r".into(),
            },
            CoreError::RuntimeProfileConflict { reason: "r".into() },
            CoreError::SecretReferenceNotFound { secret: "s".into() },
            CoreError::SecretVersionRevoked {
                secret: "s".into(),
                version: "1".into(),
            },
            CoreError::SecretProviderUnavailable { reason: "r".into() },
            CoreError::SecretResolutionLimitExceeded {
                limit: "l".into(),
                measured: 2,
                max: 1,
            },
            CoreError::PreviewExpired { reason: "r".into() },
            CoreError::RestartIdentityConflict {
                execution_id: "e".into(),
            },
            CoreError::RestartLimitExceeded {
                limit: "l".into(),
                measured: 2,
                max: 1,
            },
            CoreError::SnapshotInvalid { reason: "r".into() },
            CoreError::SnapshotOriginMismatch {
                expected: "a".into(),
                found: "b".into(),
            },
            CoreError::SnapshotSchemaTooNew {
                found: 2,
                supported: 1,
            },
            CoreError::SnapshotIncomplete { reason: "r".into() },
            CoreError::FeatureDecisionInvalid {
                reason: "invalid snapshot".into(),
            },
            CoreError::FeatureDecisionIncompatible {
                reason: "unsupported catalog".into(),
            },
            CoreError::FeatureDecisionConflict,
            CoreError::VirtualQueue(VirtualQueueError::ItemNotFound {
                item_id: "q".into(),
            }),
            CoreError::VirtualQueue(VirtualQueueError::InvalidTransition(
                VirtualQueueTransitionReason::FinishedItem,
            )),
            CoreError::VirtualQueue(VirtualQueueError::Paused),
            CoreError::RuleBookInvalid { reason: "r".into() },
            CoreError::LimitPermitLost { reason: "l".into() },
            CoreError::BacklogFull {
                reason: "r".into(),
                retry_after_ms: Some(10),
            },
            CoreError::HostExecutionAdmissionFull {
                current_count: 1,
                limit: 1,
            },
            CoreError::AttachTimeout,
            CoreError::IdempotencyConflict {
                execution_id: "e".into(),
                existing: "a".into(),
                received: "b".into(),
            },
            CoreError::IdempotencyRequired,
            CoreError::RetentionViolation {
                execution_id: "e".into(),
                reason: "r".into(),
            },
            CoreError::InvalidCommand { reason: "c".into() },
            CoreError::UnsupportedSchema(1),
            CoreError::InvalidFencing,
            CoreError::PolicyRejected { reason: "p".into() },
            CoreError::ScopeInvalid { reason: "s".into() },
            CoreError::ScopeNotFound,
            CoreError::AuthorizationDenied {
                permission: "p".into(),
                decision_id: "d".into(),
            },
            CoreError::AuthorizationUnavailable { reason: "a".into() },
            CoreError::EntityLocked { holder: "h".into() },
            CoreError::EntityConflict,
            CoreError::InboxFull { max: 1 },
            CoreError::CommandNotFound {
                identifier: "c".into(),
            },
            CoreError::CommandAlreadyTerminal {
                identifier: "c".into(),
            },
            CoreError::StateConflict {
                key: "k".into(),
                expected: Some(1),
                actual: Some(2),
            },
            CoreError::StateRevisionGone { revision: 1 },
            CoreError::StateKeyNotHydrated { key: "k".into() },
            CoreError::UnsupportedNode,
            CoreError::UnsupportedTarget { target: "t".into() },
            CoreError::AdapterNotConfigured {
                adapter: "a".into(),
            },
            CoreError::Blob { reason: "b".into() },
            CoreError::Validation(Box::new(ValidationReport::new(Vec::new()))),
            CoreError::Queue { reason: "q".into() },
            CoreError::Store { reason: "s".into() },
            CoreError::PayloadTooLarge {
                limit: "l".into(),
                measured: 2,
                max: 1,
                offloadable: false,
            },
            CoreError::PayloadTooDeep {
                limit: "l".into(),
                measured: 2,
                max: 1,
            },
            CoreError::WorkflowCallDepthExceeded { depth: 2, limit: 1 },
            CoreError::PromiseConflict,
            CoreError::PromiseAlreadySettled,
            CoreError::PromiseNotFound,
            CoreError::PromiseUnauthorized,
            CoreError::PromiseExpired,
            CoreError::PromiseLimitExceeded { max: 1 },
            CoreError::CombinatorTooLarge { max: 1, actual: 2 },
            CoreError::CombinatorTooDeep { max: 1 },
            CoreError::CombinatorInvalid { reason: "c".into() },
            CoreError::HumanTaskNotFound,
            CoreError::HumanTaskAlreadyCompleted,
            CoreError::HumanTaskNotAwaiting,
            CoreError::HumanTaskInputInvalid {
                pointer: "/".into(),
                rule: "r".into(),
            },
            CoreError::HumanTaskUnauthorized,
            CoreError::HumanTaskExpired,
            CoreError::HumanTaskLimitExceeded { max: 1 },
            CoreError::MissingTransitionTimestamp {
                node: "n".into(),
                field: "f".into(),
            },
            CoreError::Message {
                message: "m".into(),
            },
            CoreError::Structured(Box::new(StructuredError {
                code: "INTERNAL".into(),
                message: "m".into(),
                phase: None,
                retryable: None,
                terminal: None,
                node: None,
                details: Vec::new(),
                correlation_id: None,
                contract_version: None,
                origin: None,
            })),
        ]
    }
}
