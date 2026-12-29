//! Tenant-scoped append-only business audit contracts.

use async_trait::async_trait;
use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, SecondsFormat, Timelike, Utc};
use hmac::{Hmac, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use thiserror::Error;
use zeroize::Zeroizing;

/// Capability identifier for append-only audit events.
pub const AUDIT_APPEND_CAPABILITY: &str = "flektor.audit.append.v1";
/// Capability identifier for tenant-scoped audit queries.
pub const AUDIT_QUERY_CAPABILITY: &str = "flektor.audit.query.v1";
/// Trusted Host metadata key used to pass audit identity context.
pub const AUDIT_TRUSTED_CONTEXT_METADATA_KEY: &str = "flektor.audit.trustedContext";
/// Maximum canonical event size in bytes.
pub const AUDIT_EVENT_MAX_BYTES: usize = 64 * 1024;
/// Maximum number of scalar attribute fields in one event.
pub const AUDIT_ATTRIBUTES_MAX_FIELDS: usize = 128;
/// Maximum nested depth for audit attributes and schemas.
pub const AUDIT_ATTRIBUTES_MAX_DEPTH: usize = 8;
/// Default number of audit events returned in one page.
pub const AUDIT_DEFAULT_PAGE_SIZE: u16 = 50;
/// Maximum number of audit events returned in one page.
pub const AUDIT_MAX_PAGE_SIZE: u16 = 100;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Identity of the actor recorded on an audit event.
pub struct AuditActor {
    /// Actor category, such as a user, service, or workflow.
    pub r#type: String,
    /// Stable identifier within the actor category.
    pub id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Execution identifiers attached to an audit event.
pub struct AuditExecutionRef {
    /// Stable execution identifier.
    pub execution_id: String,
    /// Run identifier associated with the execution.
    pub run_id: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Typed identity of the resource affected by an audit event.
pub struct AuditResource {
    /// Resource category.
    pub r#type: String,
    /// Stable resource identifier within that category.
    pub id: String,
}

/// Caller supplied business fields. Tenant, actor, receipt identity, and receive time are absent
/// by design and are added from Host-owned context by the configured adapter.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AuditEventInput {
    /// Producer-scoped idempotency key for the event.
    pub event_key: String,
    /// Business event category.
    pub event_type: String,
    /// Event occurrence time in RFC 3339 form; normalized to UTC on append.
    pub occurred_at: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Execution associated with the event, when applicable.
    pub execution_ref: Option<AuditExecutionRef>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Workflow node associated with the event, when applicable.
    pub node_id: Option<String>,
    /// Resource affected by the event.
    pub resource: AuditResource,
    /// Business action performed.
    pub action: String,
    /// Outcome of the business action.
    pub result: String,
    /// Bounded producer-supplied business attributes.
    pub attributes: Value,
}

impl AuditEventInput {
    /// Validate bounded fields and normalize occurrence time to fixed-precision UTC.
    pub fn normalize(&mut self) -> Result<(), AuditError> {
        validate_text(&self.event_key, 256, "eventKey")?;
        validate_text(&self.event_type, 128, "eventType")?;
        validate_text(&self.action, 128, "action")?;
        validate_text(&self.result, 128, "result")?;
        validate_text(&self.resource.r#type, 256, "resource.type")?;
        validate_text(&self.resource.id, 256, "resource.id")?;
        if let Some(node_id) = self.node_id.as_deref() {
            validate_text(node_id, 256, "nodeId")?;
        }
        if let Some(execution_ref) = self.execution_ref.as_ref() {
            validate_text(&execution_ref.execution_id, 256, "executionRef.executionId")?;
            validate_text(&execution_ref.run_id, 256, "executionRef.runId")?;
        }

        let timestamp = DateTime::parse_from_rfc3339(&self.occurred_at)
            .map_err(|_| AuditError::Invalid("occurredAt must be RFC3339 with a timezone"))?;
        if timestamp.second() == 60 || fraction_digits(&self.occurred_at).is_some_and(|n| n > 9) {
            return Err(AuditError::Invalid(
                "occurredAt must not contain leap seconds or more than nine fractional digits",
            ));
        }
        self.occurred_at = timestamp
            .with_timezone(&Utc)
            .to_rfc3339_opts(SecondsFormat::Nanos, true);

        let Some(attributes) = self.attributes.as_object() else {
            return Err(AuditError::Invalid("attributes must be an object"));
        };
        if attributes.len() > AUDIT_ATTRIBUTES_MAX_FIELDS {
            return Err(AuditError::Invalid("attributes contains too many fields"));
        }
        let mut field_count = 0;
        validate_attribute_values(&self.attributes, 1, &mut field_count)?;
        if field_count > AUDIT_ATTRIBUTES_MAX_FIELDS {
            return Err(AuditError::Invalid("attributes contains too many fields"));
        }
        Ok(())
    }

    /// Canonical representation used for event identity and the idempotency hash.
    pub fn canonical_bytes(
        &self,
        tenant_id: &str,
        producer_id: &str,
        actor: &AuditActor,
    ) -> Result<Vec<u8>, AuditError> {
        let mut normalized = self.clone();
        normalized.normalize()?;
        validate_text(tenant_id, 256, "tenantId")?;
        validate_text(producer_id, 128, "producerId")?;
        if !producer_id.is_ascii()
            || producer_id.trim() != producer_id
            || producer_id.bytes().any(|byte| byte.is_ascii_control())
        {
            return Err(AuditError::Invalid(
                "producerId must contain 1 to 128 stable ASCII bytes",
            ));
        }
        validate_text(&actor.r#type, 128, "actor.type")?;
        validate_text(&actor.id, 256, "actor.id")?;

        let mut object = serde_json::to_value(normalized)
            .map_err(|_| AuditError::Invalid("event could not be canonicalized"))?
            .as_object()
            .cloned()
            .ok_or(AuditError::Invalid("event could not be canonicalized"))?;
        object.insert(
            "actor".into(),
            serde_json::to_value(actor)
                .map_err(|_| AuditError::Invalid("event could not be canonicalized"))?,
        );
        object.insert("producerId".into(), Value::String(producer_id.to_owned()));
        object.insert("tenantId".into(), Value::String(tenant_id.to_owned()));
        let canonical = canonicalize(Value::Object(object));
        let bytes = serde_json::to_vec(&canonical)
            .map_err(|_| AuditError::Invalid("event could not be canonicalized"))?;
        if bytes.len() > AUDIT_EVENT_MAX_BYTES {
            return Err(AuditError::Invalid("canonical event exceeds 64 KiB"));
        }
        Ok(bytes)
    }

    /// Computes the domain-separated SHA-256 digest of the canonical event.
    pub fn content_digest(
        &self,
        tenant_id: &str,
        producer_id: &str,
        actor: &AuditActor,
    ) -> Result<[u8; 32], AuditError> {
        let bytes = self.canonical_bytes(tenant_id, producer_id, actor)?;
        let mut hasher = Sha256::new();
        hasher.update(b"flektor.audit.event.v1\0");
        hasher.update(bytes);
        Ok(hasher.finalize().into())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Host-trusted tenant, producer, and actor identity used when appending an event.
pub struct AuditAppendContext {
    /// Tenant that owns the audit stream.
    pub tenant_id: String,
    /// Stable identifier of the event-producing integration.
    pub producer_id: String,
    /// Actor identity supplied by Host-owned context.
    pub actor: AuditActor,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Persisted audit event with Host-owned identity and receive metadata.
pub struct AuditEvent {
    /// Tenant that owns the event.
    pub tenant_id: String,
    /// Producer that submitted the event.
    pub producer_id: String,
    /// Actor identity associated with the event.
    pub actor: AuditActor,
    /// UTC time when the Host accepted the event.
    pub received_at: String,
    /// Stable identifier assigned to the event.
    pub event_id: String,
    /// Monotonic sequence within the tenant audit stream.
    pub sequence: u64,
    #[serde(flatten)]
    /// Producer-supplied business event fields.
    pub input: AuditEventInput,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Receipt returned after an audit event is appended.
pub struct AuditReceipt {
    /// Stable identifier assigned to the event.
    pub event_id: String,
    /// Monotonic sequence assigned in the tenant audit stream.
    pub sequence: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Tenant-scoped predicates for querying audit events.
pub struct AuditQueryFilter {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Resource identity to match.
    pub resource: Option<AuditResource>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Execution identity to match.
    pub execution_ref: Option<AuditExecutionRef>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    /// Event types to include, sorted during normalization.
    pub event_types: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Inclusive lower occurrence-time bound.
    pub occurred_at_from: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Exclusive upper occurrence-time bound.
    pub occurred_at_until: Option<String>,
}

impl AuditQueryFilter {
    /// Validates and normalizes query terms and occurrence-time bounds.
    pub fn normalize(&mut self) -> Result<(), AuditError> {
        if let Some(resource) = self.resource.as_ref() {
            validate_text(&resource.r#type, 256, "resource.type")?;
            validate_text(&resource.id, 256, "resource.id")?;
        }
        if let Some(execution_ref) = self.execution_ref.as_ref() {
            validate_text(&execution_ref.execution_id, 256, "executionRef.executionId")?;
            validate_text(&execution_ref.run_id, 256, "executionRef.runId")?;
        }
        if self.event_types.len() > 32 {
            return Err(AuditError::Invalid(
                "eventTypes must contain at most 32 values",
            ));
        }
        for event_type in &self.event_types {
            validate_text(event_type, 128, "eventTypes")?;
        }
        self.event_types
            .sort_by(|left, right| left.as_bytes().cmp(right.as_bytes()));
        if self.event_types.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(AuditError::Invalid(
                "eventTypes must not contain duplicates",
            ));
        }
        normalize_filter_timestamp(&mut self.occurred_at_from)?;
        normalize_filter_timestamp(&mut self.occurred_at_until)?;
        if self
            .occurred_at_from
            .as_ref()
            .zip(self.occurred_at_until.as_ref())
            .is_some_and(|(from, until)| from >= until)
        {
            return Err(AuditError::Invalid(
                "occurredAtUntil must be after occurredAtFrom",
            ));
        }
        Ok(())
    }

    /// Computes a stable digest of the normalized filter.
    pub fn canonical_digest(&self) -> Result<[u8; 32], AuditError> {
        let mut filter = self.clone();
        filter.normalize()?;
        let value = serde_json::to_value(filter)
            .map_err(|_| AuditError::Invalid("query filter could not be canonicalized"))?;
        let bytes = serde_json::to_vec(&canonicalize(value))
            .map_err(|_| AuditError::Invalid("query filter could not be canonicalized"))?;
        let mut hasher = Sha256::new();
        hasher.update(b"flektor.audit.query.v1\0");
        hasher.update(bytes);
        Ok(hasher.finalize().into())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Audit query filter, bounded page size, and continuation cursor.
pub struct AuditQuery {
    #[serde(default)]
    /// Tenant-scoped event predicates.
    pub filter: AuditQueryFilter,
    #[serde(default)]
    /// Requested result count, or the contract default when absent.
    pub page_size: Option<u16>,
    #[serde(default)]
    /// Signed cursor returned by a previous query page.
    pub cursor: Option<String>,
}

impl AuditQuery {
    /// Validates the query and returns its effective page size.
    pub fn normalize(&mut self) -> Result<u16, AuditError> {
        let page_size = self.page_size.unwrap_or(AUDIT_DEFAULT_PAGE_SIZE);
        if !(1..=AUDIT_MAX_PAGE_SIZE).contains(&page_size) {
            return Err(AuditError::Invalid("pageSize must be between 1 and 100"));
        }
        self.filter.normalize()?;
        if self
            .cursor
            .as_ref()
            .is_some_and(|cursor| cursor.len() > 4096)
        {
            return Err(AuditError::Invalid("cursor exceeds the maximum length"));
        }
        Ok(page_size)
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Page of audit events and its continuation cursor.
pub struct AuditEventPage {
    /// Events in sequence order matching the query.
    pub events: Vec<AuditEvent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Signed continuation token, when more events remain.
    pub next_cursor: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Persistence guarantee offered by an audit store.
pub enum AuditDurability {
    /// Events may be lost if the process or machine stops.
    Volatile,
    /// Events survive process restarts according to the store's durability contract.
    Durable,
}

#[derive(Debug, Error, Clone, PartialEq, Eq)]
/// Validation, authorization, cursor, and persistence failures for audit operations.
pub enum AuditError {
    #[error("<redacted>")]
    /// Event input violates a bounded field or canonicalization constraint.
    Invalid(&'static str),
    #[error("<redacted>")]
    /// Query input violates a filter-specific constraint.
    QueryInvalid(&'static str),
    #[error("audit event key conflicts with a different event")]
    /// An idempotency key already identifies different event content.
    EventConflict,
    #[error("audit cursor is invalid")]
    /// The supplied signed query cursor is invalid.
    CursorInvalid,
    #[error("audit read is not authorized")]
    /// The caller is not authorized to read the tenant audit stream.
    AuthorizationDenied,
    #[error("audit read authorization is unavailable")]
    /// The authorization service could not decide the query request.
    AuthorizationUnavailable,
    #[error("audit storage is unavailable")]
    /// The configured audit store could not service the operation.
    StorageUnavailable,
}

impl AuditError {
    /// Returns the stable external error code for this failure.
    pub const fn code(&self) -> &'static str {
        match self {
            Self::Invalid(_) => "AUDIT_EVENT_INVALID",
            Self::QueryInvalid(_) => "AUDIT_QUERY_INVALID",
            Self::EventConflict => "AUDIT_EVENT_CONFLICT",
            Self::CursorInvalid => "AUDIT_CURSOR_INVALID",
            Self::AuthorizationDenied => "AUTHORIZATION_DENIED",
            Self::AuthorizationUnavailable => "AUTHORIZATION_UNAVAILABLE",
            Self::StorageUnavailable => "AUDIT_STORAGE_UNAVAILABLE",
        }
    }

    /// Classifies event validation errors as query validation errors.
    pub fn as_query_error(self) -> Self {
        match self {
            Self::Invalid(message) => Self::QueryInvalid(message),
            error => error,
        }
    }
}

#[async_trait]
/// Append-only tenant audit storage and query interface.
pub trait AuditStorePort: Send + Sync {
    /// Returns whether events survive process restarts.
    fn durability(&self) -> AuditDurability;

    /// Appends an idempotent event using Host-trusted tenant and actor context.
    async fn append(
        &self,
        context: AuditAppendContext,
        input: AuditEventInput,
    ) -> Result<AuditReceipt, AuditError>;

    /// Queries one tenant's audit stream using bounded filters and a signed cursor.
    async fn query(&self, tenant_id: &str, query: AuditQuery)
    -> Result<AuditEventPage, AuditError>;
}

/// Host supplied policy check for the separately registered query capability.
#[async_trait]
/// Host-owned authorization check for the optional audit query capability.
pub trait AuditReadAuthorizationPort: Send + Sync {
    /// Decides whether the actor may query the tenant with the supplied filter.
    async fn authorize(
        &self,
        actor: &AuditActor,
        tenant_id: &str,
        filter: &AuditQueryFilter,
    ) -> Result<bool, AuditError>;
}

#[derive(Clone, Debug, PartialEq, Eq)]
/// Authenticated tenant and actor identity for an external audit query.
pub struct AuditExternalPrincipal {
    /// Tenant whose audit stream the principal may query.
    pub tenant_id: String,
    /// Authenticated actor identity.
    pub actor: AuditActor,
}

#[async_trait]
/// Authenticates external audit query bearer tokens.
pub trait AuditExternalQueryAuthenticatorPort: Send + Sync {
    /// Resolves a bearer token to a tenant-scoped principal.
    async fn authenticate_bearer_token(
        &self,
        bearer_token: &str,
    ) -> Result<Option<AuditExternalPrincipal>, AuditError>;
}

#[derive(Debug, Error)]
/// Authentication and audit failures from the external query service.
pub enum AuditExternalQueryError {
    #[error("audit query authentication is required")]
    /// No valid bearer token was supplied.
    Unauthenticated,
    #[error(transparent)]
    /// The audit query or storage operation failed.
    Audit(#[from] AuditError),
}

#[async_trait]
/// Authenticates an external principal and queries its tenant audit stream.
pub trait AuditExternalQueryServicePort: Send + Sync {
    /// Authenticates a bearer token and returns the tenant-scoped principal.
    async fn authenticate(
        &self,
        bearer_token: &str,
    ) -> Result<AuditExternalPrincipal, AuditExternalQueryError>;

    /// Executes a query on behalf of an already authenticated principal.
    async fn query_authenticated(
        &self,
        principal: &AuditExternalPrincipal,
        query: AuditQuery,
    ) -> Result<AuditEventPage, AuditExternalQueryError>;
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct AuditCursorClaims {
    version: u8,
    tenant_id: String,
    filter_digest: String,
    page_size: u16,
    last_sequence: u64,
    high_water_sequence: u64,
}

/// Signs stable query cursors with a Host-configured key that must survive restarts.
pub struct AuditCursorSigner {
    key: Zeroizing<Vec<u8>>,
}

impl AuditCursorSigner {
    /// Creates a cursor signer from a key containing at least 32 bytes.
    pub fn new(key: impl AsRef<[u8]>) -> Result<Self, AuditError> {
        let key = key.as_ref();
        if key.len() < 32 {
            return Err(AuditError::Invalid(
                "audit cursor MAC key must contain at least 32 bytes",
            ));
        }
        Ok(Self {
            key: Zeroizing::new(key.to_vec()),
        })
    }

    /// Signs a tenant, filter, page-size, and sequence-bound cursor.
    pub fn sign(
        &self,
        tenant_id: &str,
        filter_digest: [u8; 32],
        page_size: u16,
        last_sequence: u64,
        high_water_sequence: u64,
    ) -> Result<String, AuditError> {
        if tenant_id.trim().is_empty()
            || !(1..=AUDIT_MAX_PAGE_SIZE).contains(&page_size)
            || last_sequence > high_water_sequence
        {
            return Err(AuditError::CursorInvalid);
        }
        let claims = AuditCursorClaims {
            version: 1,
            tenant_id: tenant_id.to_owned(),
            filter_digest: hex::encode(filter_digest),
            page_size,
            last_sequence,
            high_water_sequence,
        };
        let value = serde_json::to_value(claims).map_err(|_| AuditError::CursorInvalid)?;
        let envelope =
            serde_json::to_vec(&canonicalize(value)).map_err(|_| AuditError::CursorInvalid)?;
        let encoded_envelope = URL_SAFE_NO_PAD.encode(envelope);
        let mut mac = Hmac::<Sha256>::new_from_slice(self.key.as_slice())
            .map_err(|_| AuditError::CursorInvalid)?;
        mac.update(encoded_envelope.as_bytes());
        Ok(format!(
            "{encoded_envelope}.{}",
            URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
        ))
    }

    /// Verifies cursor integrity and returns its last and high-water sequences.
    pub fn verify(
        &self,
        cursor: &str,
        tenant_id: &str,
        filter_digest: [u8; 32],
        page_size: u16,
    ) -> Result<(u64, u64), AuditError> {
        let (encoded_envelope, encoded_mac) =
            cursor.split_once('.').ok_or(AuditError::CursorInvalid)?;
        let envelope = URL_SAFE_NO_PAD
            .decode(encoded_envelope)
            .map_err(|_| AuditError::CursorInvalid)?;
        let supplied_mac = URL_SAFE_NO_PAD
            .decode(encoded_mac)
            .map_err(|_| AuditError::CursorInvalid)?;
        let value: Value =
            serde_json::from_slice(&envelope).map_err(|_| AuditError::CursorInvalid)?;
        let canonical = serde_json::to_vec(&canonicalize(value.clone()))
            .map_err(|_| AuditError::CursorInvalid)?;
        if canonical != envelope {
            return Err(AuditError::CursorInvalid);
        }
        let mut mac = Hmac::<Sha256>::new_from_slice(self.key.as_slice())
            .map_err(|_| AuditError::CursorInvalid)?;
        mac.update(encoded_envelope.as_bytes());
        mac.verify_slice(&supplied_mac)
            .map_err(|_| AuditError::CursorInvalid)?;
        let claims: AuditCursorClaims =
            serde_json::from_value(value).map_err(|_| AuditError::CursorInvalid)?;
        if claims.version != 1
            || claims.tenant_id != tenant_id
            || claims.filter_digest != hex::encode(filter_digest)
            || claims.page_size != page_size
            || claims.last_sequence > claims.high_water_sequence
        {
            return Err(AuditError::CursorInvalid);
        }
        Ok((claims.last_sequence, claims.high_water_sequence))
    }
}

/// Fixed, allow-listed JSON Schema subset for per-producer business attributes.
#[derive(Clone, Debug, PartialEq)]
pub struct AuditAttributesSchema {
    schema: Value,
    digest: String,
}

impl AuditAttributesSchema {
    /// Validates and stores the supported JSON Schema subset for event attributes.
    pub fn new(schema: Value) -> Result<Self, AuditError> {
        validate_schema_node(&schema, 1)?;
        let canonical = serde_json::to_vec(&canonicalize(schema.clone()))
            .map_err(|_| AuditError::Invalid("attributes schema is invalid"))?;
        let digest = format!(
            "sha256:{}",
            Sha256::digest(canonical)
                .iter()
                .map(|byte| format!("{byte:02x}"))
                .collect::<String>()
        );
        Ok(Self { schema, digest })
    }

    /// Returns the stable SHA-256 digest of the canonical schema.
    pub fn digest(&self) -> &str {
        &self.digest
    }

    /// Returns the validated schema document.
    pub fn schema(&self) -> &Value {
        &self.schema
    }

    /// Validates a business attributes value against the stored schema.
    pub fn validate(&self, value: &Value) -> Result<(), AuditError> {
        validate_schema_value(&self.schema, value, 1)
    }
}

fn validate_schema_node(schema: &Value, depth: usize) -> Result<(), AuditError> {
    if depth > AUDIT_ATTRIBUTES_MAX_DEPTH {
        return Err(AuditError::Invalid(
            "attributes schema exceeds maximum depth",
        ));
    }
    let Some(object) = schema.as_object() else {
        return Err(AuditError::Invalid(
            "attributes schema must use object schemas",
        ));
    };
    if object.keys().any(|key| {
        !matches!(
            key.as_str(),
            "type"
                | "properties"
                | "required"
                | "additionalProperties"
                | "sensitive"
                | "x-sensitive"
        )
    }) {
        return Err(AuditError::Invalid(
            "attributes schema contains an unsupported keyword",
        ));
    }
    if object.get("type").and_then(Value::as_str) != Some("object")
        || object.get("additionalProperties") != Some(&Value::Bool(false))
    {
        return Err(AuditError::Invalid(
            "attributes schema must be a closed object schema",
        ));
    }
    if ["sensitive", "x-sensitive"]
        .iter()
        .any(|key| object.get(*key).is_some_and(|value| !value.is_boolean()))
    {
        return Err(AuditError::Invalid(
            "attributes schema sensitivity markers must be boolean",
        ));
    }
    if object.get("sensitive").and_then(Value::as_bool) == Some(true)
        || object.get("x-sensitive").and_then(Value::as_bool) == Some(true)
    {
        return Err(AuditError::Invalid("sensitive attributes are not allowed"));
    }
    let Some(properties) = object.get("properties").and_then(Value::as_object) else {
        return Err(AuditError::Invalid(
            "attributes schema properties must be an object",
        ));
    };
    if properties.len() > AUDIT_ATTRIBUTES_MAX_FIELDS {
        return Err(AuditError::Invalid(
            "attributes schema contains too many fields",
        ));
    }
    for (name, field) in properties {
        validate_text(name, 128, "attributes schema field")?;
        if is_sensitive_field_name(name) {
            return Err(AuditError::Invalid("sensitive attributes are not allowed"));
        }
        let Some(field_object) = field.as_object() else {
            return Err(AuditError::Invalid("attribute field schema is invalid"));
        };
        if field_object.keys().any(|key| {
            !matches!(
                key.as_str(),
                "type"
                    | "properties"
                    | "required"
                    | "additionalProperties"
                    | "sensitive"
                    | "x-sensitive"
            )
        }) {
            return Err(AuditError::Invalid(
                "attributes schema contains an unsupported keyword",
            ));
        }
        if ["sensitive", "x-sensitive"].iter().any(|key| {
            field_object
                .get(*key)
                .is_some_and(|value| !value.is_boolean())
        }) {
            return Err(AuditError::Invalid(
                "attributes schema sensitivity markers must be boolean",
            ));
        }
        if field_object.get("sensitive").and_then(Value::as_bool) == Some(true)
            || field_object.get("x-sensitive").and_then(Value::as_bool) == Some(true)
        {
            return Err(AuditError::Invalid("sensitive attributes are not allowed"));
        }
        match field_object.get("type").and_then(Value::as_str) {
            Some("string" | "integer" | "boolean") => {
                if field_object
                    .keys()
                    .any(|key| !matches!(key.as_str(), "type" | "sensitive" | "x-sensitive"))
                {
                    return Err(AuditError::Invalid(
                        "scalar attribute schema cannot contain object keywords",
                    ));
                }
            }
            Some("object") => validate_schema_node(field, depth + 1)?,
            _ => {
                return Err(AuditError::Invalid(
                    "attribute field schema type is unsupported",
                ));
            }
        }
    }
    if let Some(required) = object.get("required") {
        let Some(required) = required.as_array() else {
            return Err(AuditError::Invalid(
                "attributes schema required must be an array",
            ));
        };
        if required.iter().any(|name| {
            name.as_str()
                .is_none_or(|name| !properties.contains_key(name))
        }) {
            return Err(AuditError::Invalid(
                "attributes schema required field is unknown",
            ));
        }
    }
    Ok(())
}

fn validate_schema_value(schema: &Value, value: &Value, depth: usize) -> Result<(), AuditError> {
    let mut field_count = 0;
    validate_attribute_values(value, depth, &mut field_count)?;
    let object_schema = schema
        .as_object()
        .ok_or(AuditError::Invalid("attributes schema is invalid"))?;
    let value_object = value
        .as_object()
        .ok_or(AuditError::Invalid("attributes must be an object"))?;
    let properties = object_schema
        .get("properties")
        .and_then(Value::as_object)
        .ok_or(AuditError::Invalid("attributes schema is invalid"))?;
    if value_object.keys().any(|key| !properties.contains_key(key)) {
        return Err(AuditError::Invalid(
            "attributes contains an undeclared field",
        ));
    }
    if object_schema
        .get("required")
        .and_then(Value::as_array)
        .is_some_and(|required| {
            required
                .iter()
                .filter_map(Value::as_str)
                .any(|key| !value_object.contains_key(key))
        })
    {
        return Err(AuditError::Invalid(
            "attributes is missing a required field",
        ));
    }
    for (key, field_value) in value_object {
        let field_schema = properties.get(key).ok_or(AuditError::Invalid(
            "attributes contains an undeclared field",
        ))?;
        let kind = field_schema
            .get("type")
            .and_then(Value::as_str)
            .ok_or(AuditError::Invalid("attribute field schema is invalid"))?;
        let matches = match kind {
            "string" => field_value.is_string(),
            "integer" => field_value.as_i64().is_some() || field_value.as_u64().is_some(),
            "boolean" => field_value.is_boolean(),
            "object" => {
                validate_schema_value(field_schema, field_value, depth + 1)?;
                true
            }
            _ => false,
        };
        if !matches {
            return Err(AuditError::Invalid(
                "attribute value does not match its schema",
            ));
        }
    }
    Ok(())
}

fn validate_attribute_values(
    value: &Value,
    depth: usize,
    field_count: &mut usize,
) -> Result<(), AuditError> {
    if depth > AUDIT_ATTRIBUTES_MAX_DEPTH {
        return Err(AuditError::Invalid("attributes exceeds maximum depth"));
    }
    match value {
        Value::Object(object) => {
            *field_count = field_count.saturating_add(object.len());
            for (key, value) in object {
                if is_sensitive_field_name(key) {
                    return Err(AuditError::Invalid("sensitive attributes are not allowed"));
                }
                validate_attribute_values(value, depth + 1, field_count)?;
            }
        }
        Value::Array(values) => {
            for value in values {
                validate_attribute_values(value, depth + 1, field_count)?;
            }
        }
        Value::Number(number) if number.as_i64().is_none() && number.as_u64().is_none() => {
            return Err(AuditError::Invalid(
                "attributes numbers must be 64-bit integers",
            ));
        }
        _ => {}
    }
    if *field_count > AUDIT_ATTRIBUTES_MAX_FIELDS {
        return Err(AuditError::Invalid("attributes contains too many fields"));
    }
    Ok(())
}

fn validate_text(value: &str, max_bytes: usize, field: &'static str) -> Result<(), AuditError> {
    if value.trim().is_empty() || value.len() > max_bytes || value.bytes().any(|byte| byte == 0) {
        return Err(AuditError::Invalid(match field {
            "eventKey" => "eventKey must contain 1 to 256 UTF-8 bytes",
            "eventType" => "eventType must contain 1 to 128 UTF-8 bytes",
            "action" => "action must contain 1 to 128 UTF-8 bytes",
            "result" => "result must contain 1 to 128 UTF-8 bytes",
            "resource.type" => "resource.type must contain 1 to 256 UTF-8 bytes",
            "resource.id" => "resource.id must contain 1 to 256 UTF-8 bytes",
            "nodeId" => "nodeId must contain 1 to 256 UTF-8 bytes",
            "executionRef.executionId" => {
                "executionRef.executionId must contain 1 to 256 UTF-8 bytes"
            }
            "executionRef.runId" => "executionRef.runId must contain 1 to 256 UTF-8 bytes",
            "tenantId" => "tenantId must contain 1 to 256 UTF-8 bytes",
            "producerId" => "producerId must contain 1 to 128 UTF-8 bytes",
            "actor.type" => "actor.type must contain 1 to 128 UTF-8 bytes",
            "actor.id" => "actor.id must contain 1 to 256 UTF-8 bytes",
            _ => "attribute field name is invalid",
        }));
    }
    Ok(())
}

fn normalize_filter_timestamp(value: &mut Option<String>) -> Result<(), AuditError> {
    let Some(timestamp) = value.as_deref() else {
        return Ok(());
    };
    let parsed = DateTime::parse_from_rfc3339(timestamp)
        .map_err(|_| AuditError::Invalid("query timestamps must be RFC3339 with a timezone"))?;
    if parsed.second() == 60 || fraction_digits(timestamp).is_some_and(|n| n > 9) {
        return Err(AuditError::Invalid(
            "query timestamps must not contain leap seconds or more than nine fractional digits",
        ));
    }
    *value = Some(
        parsed
            .with_timezone(&Utc)
            .to_rfc3339_opts(SecondsFormat::Nanos, true),
    );
    Ok(())
}

fn fraction_digits(timestamp: &str) -> Option<usize> {
    let time = timestamp.split_once('T')?.1;
    let decimal = time.find('.')?;
    let fraction = time[decimal + 1..]
        .trim_end_matches('Z')
        .split(['+', '-'])
        .next()?;
    Some(fraction.len())
}

fn is_sensitive_field_name(name: &str) -> bool {
    let normalized = name
        .bytes()
        .filter(u8::is_ascii_alphanumeric)
        .map(|byte| byte.to_ascii_lowercase())
        .collect::<Vec<_>>();
    [
        b"password".as_slice(),
        b"secret",
        b"token",
        b"credential",
        b"authorization",
        b"pan",
        b"cvv",
        b"cardnumber",
    ]
    .iter()
    .any(|sensitive| {
        normalized
            .windows(sensitive.len())
            .any(|window| window == *sensitive)
    })
}

fn canonicalize(value: Value) -> Value {
    match value {
        Value::Object(object) => Value::Object(
            object
                .into_iter()
                .map(|(key, value)| (key, canonicalize(value)))
                .collect::<BTreeMap<_, _>>()
                .into_iter()
                .collect::<Map<_, _>>(),
        ),
        Value::Array(values) => Value::Array(values.into_iter().map(canonicalize).collect()),
        scalar => scalar,
    }
}

#[cfg(test)]
mod tests {
    use super::{
        AUDIT_EVENT_MAX_BYTES, AuditActor, AuditAttributesSchema, AuditError, AuditEventInput,
        AuditQueryFilter, AuditResource,
    };
    use serde_json::json;

    fn input(attributes: serde_json::Value) -> AuditEventInput {
        AuditEventInput {
            event_key: "payment:pay-1:requested:v1".into(),
            event_type: "payment.authorization.requested".into(),
            occurred_at: "2026-09-27T14:20:03Z".into(),
            execution_ref: None,
            node_id: Some("authorize-payment".into()),
            resource: AuditResource {
                r#type: "payment".into(),
                id: "pay-1".into(),
            },
            action: "authorize".into(),
            result: "requested".into(),
            attributes,
        }
    }

    fn schema() -> AuditAttributesSchema {
        AuditAttributesSchema::new(json!({
            "type":"object",
            "properties":{
                "order_id":{"type":"string"},
                "amount_minor":{"type":"integer"},
                "currency":{"type":"string"}
            },
            "required":["order_id", "amount_minor"],
            "additionalProperties":false
        }))
        .expect("valid schema")
    }

    #[test]
    fn event_normalization_canonicalizes_timestamps_and_rejects_float_attributes() {
        // Arrange
        let mut valid = input(json!({"amount_minor": 1299}));
        let mut invalid = input(json!({"amount_minor": 12.99}));
        let mut too_precise = input(json!({"amount_minor": 1299}));
        too_precise.occurred_at = "2026-09-27T14:20:03.1234567890Z".into();

        // Act
        let valid_result = valid.normalize();
        let invalid_result = invalid.normalize();
        let too_precise_result = too_precise.normalize();

        // Assert
        assert!(valid_result.is_ok());
        assert_eq!(valid.occurred_at, "2026-09-27T14:20:03.000000000Z");
        assert_eq!(
            invalid_result,
            Err(AuditError::Invalid(
                "attributes numbers must be 64-bit integers"
            ))
        );
        assert_eq!(
            too_precise_result,
            Err(AuditError::Invalid(
                "occurredAt must not contain leap seconds or more than nine fractional digits",
            ))
        );
    }

    #[test]
    fn event_identity_includes_host_owned_tenant_actor_and_producer() {
        // Arrange
        let event = input(json!({"amount_minor": 1299, "order_id": "ord-1"}));
        let actor = AuditActor {
            r#type: "user".into(),
            id: "u-1".into(),
        };

        // Act
        let digest = event.content_digest("org/project/prod", "checkout", &actor);
        let other_actor = event.content_digest(
            "org/project/prod",
            "checkout",
            &AuditActor {
                r#type: "user".into(),
                id: "u-2".into(),
            },
        );
        let invalid_producer = event.content_digest("org/project/prod", "café", &actor);

        // Assert
        assert!(digest.is_ok());
        assert_ne!(digest, other_actor);
        assert_eq!(
            invalid_producer,
            Err(AuditError::Invalid(
                "producerId must contain 1 to 128 stable ASCII bytes"
            ))
        );
    }

    #[test]
    fn attributes_schema_rejects_unknown_and_sensitive_fields() {
        // Arrange
        let schema = schema();
        let unknown = json!({"order_id":"ord-1", "amount_minor":1299, "extra":"x"});
        let sensitive_schema = json!({
            "type":"object",
            "properties":{"access_token":{"type":"string"}},
            "additionalProperties":false
        });
        let malformed_sensitivity_schema = json!({
            "type":"object",
            "properties":{"order_id":{"type":"string", "sensitive":"false"}},
            "additionalProperties":false
        });
        let scalar_with_object_keyword = json!({
            "type":"object",
            "properties":{"order_id":{"type":"string", "properties":{}}},
            "additionalProperties":false
        });

        // Act
        let unknown_result = schema.validate(&unknown);
        let sensitive_result = AuditAttributesSchema::new(sensitive_schema);
        let malformed_sensitivity_result = AuditAttributesSchema::new(malformed_sensitivity_schema);
        let scalar_with_object_keyword_result =
            AuditAttributesSchema::new(scalar_with_object_keyword);

        // Assert
        assert_eq!(
            unknown_result,
            Err(AuditError::Invalid(
                "attributes contains an undeclared field"
            ))
        );
        assert_eq!(
            sensitive_result,
            Err(AuditError::Invalid("sensitive attributes are not allowed"))
        );
        assert_eq!(
            malformed_sensitivity_result,
            Err(AuditError::Invalid(
                "attributes schema sensitivity markers must be boolean"
            ))
        );
        assert_eq!(
            scalar_with_object_keyword_result,
            Err(AuditError::Invalid(
                "scalar attribute schema cannot contain object keywords"
            ))
        );
    }

    #[test]
    fn canonical_event_limit_rejects_an_oversized_business_payload() {
        // Arrange
        let event = input(json!({"description":"x".repeat(AUDIT_EVENT_MAX_BYTES)}));
        let actor = AuditActor {
            r#type: "service".into(),
            id: "checkout".into(),
        };

        // Act
        let result = event.canonical_bytes("tenant", "producer", &actor);

        // Assert
        assert_eq!(
            result,
            Err(AuditError::Invalid("canonical event exceeds 64 KiB"))
        );
    }

    #[test]
    fn query_filter_is_normalized_before_its_digest() {
        // Arrange
        let mut first = AuditQueryFilter {
            event_types: vec!["payment.succeeded".into(), "payment.requested".into()],
            occurred_at_from: Some("2026-09-27T14:20:03-03:00".into()),
            ..Default::default()
        };
        let second = AuditQueryFilter {
            event_types: vec!["payment.requested".into(), "payment.succeeded".into()],
            occurred_at_from: Some("2026-09-27T17:20:03Z".into()),
            ..Default::default()
        };

        // Act
        let normalized = first.normalize();
        let first_digest = first.canonical_digest();
        let second_digest = second.canonical_digest();

        // Assert
        assert!(normalized.is_ok());
        assert_eq!(first_digest, second_digest);
        assert_eq!(
            first.occurred_at_from.as_deref(),
            Some("2026-09-27T17:20:03.000000000Z")
        );
    }

    #[test]
    fn audit_errors_map_to_stable_catalog_codes_and_query_classification() {
        // Arrange
        let errors = [
            AuditError::Invalid("bad event"),
            AuditError::EventConflict,
            AuditError::QueryInvalid("bad filter"),
            AuditError::CursorInvalid,
            AuditError::AuthorizationDenied,
            AuditError::AuthorizationUnavailable,
            AuditError::StorageUnavailable,
        ];

        // Act
        let codes = errors.map(|error| error.code());
        let query_error = AuditError::Invalid("bad page size").as_query_error();

        // Assert
        assert_eq!(
            codes,
            [
                "AUDIT_EVENT_INVALID",
                "AUDIT_EVENT_CONFLICT",
                "AUDIT_QUERY_INVALID",
                "AUDIT_CURSOR_INVALID",
                "AUTHORIZATION_DENIED",
                "AUTHORIZATION_UNAVAILABLE",
                "AUDIT_STORAGE_UNAVAILABLE",
            ]
        );
        assert_eq!(query_error.code(), "AUDIT_QUERY_INVALID");
    }
}
