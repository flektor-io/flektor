use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;

use crate::domain::context::{
    Baggage, EntityRef, ExecutionRef, HeaderAllowlist, Principal, ProductScope, RuntimeProfileRef,
};
use crate::domain::error::CoreError;
use crate::domain::runtime::TraceContext;
use crate::domain::state::FencingToken;
use crate::domain::state::{
    FeatureDecisionCatalogDigest, FeatureDecisionSnapshot, SemanticDecisionCatalog,
};
use crate::domain::utils::JsonMap;

pub const NODE_CACHE_METADATA_KEY: &str = "__flektor_node_cache";

const MAX_VISIBILITY_ATTRIBUTES: usize = 16;
const MAX_VISIBILITY_ATTRIBUTE_NAME_BYTES: usize = 256;
const MAX_VISIBILITY_ATTRIBUTE_VALUE_BYTES: usize = 256;

#[expect(
    clippy::trivially_copy_pass_by_ref,
    reason = "Serde skip_serializing_if callbacks require a reference"
)]
fn is_zero_depth(depth: &u16) -> bool {
    *depth == 0
}

/// Execution metadata shared by all nodes in one durable run.
///
/// The context carries identity, scope, propagation, profiles, idempotency,
/// deadlines, fencing, trace data, and negotiated feature decisions. Its
/// validation method protects tenant and execution identity consistency before
/// the context is used for durable work.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExecutionContext {
    #[serde(default = "ExecutionRef::legacy_default")]
    pub execution: ExecutionRef,

    #[serde(default)]
    pub invocation_id: String,

    #[serde(default)]
    pub workflow_id: String,

    #[serde(default)]
    pub version: String,

    #[serde(default)]
    pub hermetic: bool,

    /// Whether diagnostic traces for this execution may include final node outputs.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub include_node_outputs: bool,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capture_outputs_since: Option<DateTime<Utc>>,

    /// Whether failed-attempt inputs may be captured in the diagnostic trace.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capture_failed_attempt_inputs: Option<bool>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_capture_budget_bytes: Option<usize>,

    /// Bytes currently retained by captured attempt inputs under the trace budget.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trace_capture_budget_bytes_used: Option<usize>,

    #[serde(default)]
    pub scope: ProductScope,

    #[serde(default)]
    pub namespace: String,

    #[serde(default)]
    pub environment: String,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub root_execution: Option<ExecutionRef>,

    /// Immediate parent of this run; roots leave it unset while preserving `root_execution`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_execution: Option<ExecutionRef>,

    /// Number of `WORKFLOW_CALL` child edges from the root execution.
    ///
    /// This value is persisted with the execution context so replayed children
    /// continue to enforce the same nesting bound. Roots and legacy contexts
    /// default to zero.
    #[serde(default, skip_serializing_if = "is_zero_depth")]
    pub workflow_call_depth: u16,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub restarted_from: Option<ExecutionRef>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runtime_profile: Option<RuntimeProfileRef>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entity: Option<EntityRef>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub entity_fencing_token: Option<FencingToken>,

    #[serde(default)]
    pub trace_id: String,

    #[serde(default)]
    pub span_id: String,

    #[serde(default)]
    pub tracestate: String,

    #[serde(default)]
    pub idempotency_key: String,

    #[serde(default)]
    pub started_at: Option<DateTime<Utc>>,

    #[serde(default)]
    pub now: Option<DateTime<Utc>>,

    #[serde(default)]
    pub attempt: i64,

    #[serde(default)]
    pub deadline_at: Option<DateTime<Utc>>,

    /// Absolute deadline declared for the workflow execution, independent of decision budgets.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_timeout_at: Option<DateTime<Utc>>,

    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget_reserve_ms: Option<u32>,

    #[serde(default)]
    pub random_seed: Option<u64>,

    #[serde(default)]
    pub principal: Principal,

    #[serde(default)]
    pub baggage: Baggage,

    #[serde(skip)]
    pub header_allowlist: HeaderAllowlist,

    #[serde(skip)]
    pub propagated_headers: BTreeMap<String, String>,

    #[serde(default)]
    pub metadata: JsonMap,

    /// Bounded scalar attributes supplied explicitly at start for live-visibility indexing.
    #[serde(default, skip_serializing_if = "serde_json::Map::is_empty")]
    pub visibility_attributes: JsonMap,

    pub feature_decision_catalog_digest: FeatureDecisionCatalogDigest,
    pub feature_decision_snapshot: Arc<FeatureDecisionSnapshot>,
}

impl Default for ExecutionContext {
    fn default() -> Self {
        Self {
            execution: ExecutionRef::legacy_default(),
            invocation_id: Default::default(),
            workflow_id: Default::default(),
            version: Default::default(),
            hermetic: Default::default(),
            include_node_outputs: Default::default(),
            capture_outputs_since: Default::default(),
            capture_failed_attempt_inputs: Default::default(),
            trace_capture_budget_bytes: Default::default(),
            trace_capture_budget_bytes_used: Default::default(),
            scope: Default::default(),
            namespace: Default::default(),
            environment: Default::default(),
            root_execution: Default::default(),
            parent_execution: Default::default(),
            workflow_call_depth: Default::default(),
            restarted_from: Default::default(),
            runtime_profile: Default::default(),
            entity: Default::default(),
            entity_fencing_token: Default::default(),
            trace_id: Default::default(),
            span_id: Default::default(),
            tracestate: Default::default(),
            idempotency_key: Default::default(),
            started_at: Default::default(),
            now: Default::default(),
            attempt: Default::default(),
            deadline_at: Default::default(),
            workflow_timeout_at: Default::default(),
            budget_reserve_ms: Default::default(),
            random_seed: Default::default(),
            principal: Default::default(),
            baggage: Default::default(),
            header_allowlist: Default::default(),
            propagated_headers: Default::default(),
            metadata: Default::default(),
            visibility_attributes: Default::default(),
            feature_decision_catalog_digest: Default::default(),
            feature_decision_snapshot: Default::default(),
        }
    }
}

impl ExecutionContext {
    pub fn with_principal(mut self, principal: Principal) -> Self {
        self.principal = principal;
        self
    }

    pub fn execution_ref(&self) -> Result<ExecutionRef, CoreError> {
        self.execution.validate()?;
        Ok(self.execution.clone())
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        self.baggage.validate()?;
        SemanticDecisionCatalog::empty().validate_negotiated(
            &self.feature_decision_catalog_digest,
            &self.feature_decision_snapshot,
        )?;
        if let Some(root) = &self.root_execution {
            root.validate()?;
        }
        if let Some(parent) = &self.parent_execution {
            parent.validate()?;
        }
        self.validate_visibility_attributes()?;
        if let Some(entity) = &self.entity {
            entity.validate()?;
            if entity.namespace != self.namespace || entity.environment != self.environment {
                return Err(CoreError::InvalidCommand {
                    reason: "entity context must belong to the execution tenant".into(),
                });
            }
        }
        Ok(())
    }

    fn validate_visibility_attributes(&self) -> Result<(), CoreError> {
        if self.visibility_attributes.len() > MAX_VISIBILITY_ATTRIBUTES {
            return Err(CoreError::InvalidCommand {
                reason: "visibility attributes exceed the configured limit".into(),
            });
        }
        for (name, value) in &self.visibility_attributes {
            if name.trim().is_empty()
                || name.trim() != name
                || name.len() > MAX_VISIBILITY_ATTRIBUTE_NAME_BYTES
            {
                return Err(CoreError::InvalidCommand {
                    reason: "visibility attribute name is invalid".into(),
                });
            }
            let value_bytes = match value {
                serde_json::Value::String(value) => value.len(),
                serde_json::Value::Number(_) | serde_json::Value::Bool(_) => 0,
                serde_json::Value::Null
                | serde_json::Value::Array(_)
                | serde_json::Value::Object(_) => {
                    return Err(CoreError::InvalidCommand {
                        reason: "visibility attribute value must be scalar".into(),
                    });
                }
            };
            if value_bytes > MAX_VISIBILITY_ATTRIBUTE_VALUE_BYTES {
                return Err(CoreError::InvalidCommand {
                    reason: "visibility attribute value exceeds the configured size".into(),
                });
            }
        }
        Ok(())
    }

    pub fn with_headers<I, K, V>(&mut self, headers: I, allowlist: &HeaderAllowlist) -> usize
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: AsRef<str>,
    {
        let (headers, dropped) = allowlist.filter(headers);
        self.header_allowlist = allowlist.clone();
        self.propagated_headers = headers;
        dropped
    }

    pub fn trace_context(&self) -> TraceContext {
        let header = (!self.trace_id.is_empty() && !self.span_id.is_empty())
            .then(|| format!("00-{}-{}-01", self.trace_id, self.span_id));
        let seed = if self.trace_id.is_empty() {
            self.execution.execution_id.as_str()
        } else {
            self.trace_id.as_str()
        };
        TraceContext::adopt_or_start(header.as_deref(), Some(self.tracestate.as_str()), seed)
    }

    pub fn set_trace_context(&mut self, context: &TraceContext) {
        self.trace_id = context.traceparent.trace_id();
        self.span_id = context.traceparent.span_id();
        self.tracestate = context.tracestate.clone().unwrap_or_default();
    }

    pub fn outgoing_headers(&self, invocation_id: &str) -> BTreeMap<String, String> {
        let trace = self.trace_context().child(invocation_id);
        let mut headers = self.propagated_headers.clone();
        for (name, value) in trace.headers() {
            headers.insert(name.to_string(), value);
        }
        if !self.baggage.is_empty() {
            headers.insert("baggage".into(), self.baggage.to_header());
        }
        headers
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::{
        Baggage, CoreError, EntityRef, ExecutionContext, HeaderAllowlist, Principal,
    };
    use serde_json::json;

    use crate::domain::context::{EntityKey, ExecutionRef, PrincipalKind};

    fn context() -> ExecutionContext {
        ExecutionContext {
            execution: ExecutionRef::new("exec-1", "run-0").expect("execution"),
            invocation_id: "inv-1".into(),
            workflow_id: "orders".into(),
            namespace: "ns".into(),
            environment: "prod".into(),
            ..ExecutionContext::default()
        }
    }

    #[test]
    fn an_execution_context_requires_its_feature_decision_snapshot() {
        // Arrange
        let mut encoded = serde_json::to_value(context()).expect("serialize context");
        encoded
            .as_object_mut()
            .expect("context object")
            .remove("featureDecisionSnapshot");

        // Act
        let result = serde_json::from_value::<ExecutionContext>(encoded);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn an_execution_context_requires_its_catalog_digest() {
        // Arrange
        let mut encoded = serde_json::to_value(context()).expect("serialize context");
        encoded
            .as_object_mut()
            .expect("context object")
            .remove("featureDecisionCatalogDigest");

        // Act
        let result = serde_json::from_value::<ExecutionContext>(encoded);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn the_execution_reference_is_returned_once_it_validates() {
        // Arrange
        let context = context();

        // Act
        let reference = context.execution_ref().expect("valid reference");

        // Assert
        assert_eq!(reference, context.execution);
    }

    #[test]
    fn an_invalid_execution_reference_is_reported() {
        // Arrange
        let context = ExecutionContext::default();

        // Act
        let result = context.execution_ref();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn with_principal_replaces_the_principal() {
        // Arrange
        let context = context();
        let principal = Principal {
            subject: "user".into(),
            kind: PrincipalKind::User,
            on_behalf_of: None,
        };

        // Act
        let updated = context.with_principal(principal.clone());

        // Assert
        assert_eq!(updated.principal, principal);
    }

    #[test]
    fn a_context_validates_its_baggage_root_execution_and_entity() {
        // Arrange
        let context = context();

        // Act
        let result = context.validate();

        // Assert
        assert!(result.is_ok());
    }

    #[test]
    fn a_root_execution_that_does_not_validate_is_reported() {
        // Arrange
        let context = ExecutionContext {
            root_execution: Some(ExecutionRef::legacy_default()),
            ..context()
        };

        // Act
        let result = context.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn a_parent_execution_that_does_not_validate_is_reported() {
        // Arrange
        let context = ExecutionContext {
            parent_execution: Some(ExecutionRef::legacy_default()),
            ..context()
        };

        // Act
        let result = context.validate();

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn older_execution_contexts_default_visibility_metadata_and_parent() {
        // Arrange
        let mut encoded = serde_json::to_value(context()).expect("serialize context");
        let object = encoded.as_object_mut().expect("context object");
        object.remove("parentExecution");
        object.remove("visibilityAttributes");

        // Act
        let decoded = serde_json::from_value::<ExecutionContext>(encoded)
            .expect("older execution context remains readable");

        // Assert
        assert!(decoded.parent_execution.is_none());
        assert!(decoded.visibility_attributes.is_empty());
        assert_eq!(decoded.workflow_call_depth, 0);
    }

    #[test]
    fn zero_workflow_call_depth_keeps_legacy_serialization_stable() {
        let encoded = serde_json::to_value(context()).expect("serialize context");
        assert!(encoded.get("workflowCallDepth").is_none());

        let mut context = context();
        context.workflow_call_depth = 3;
        let encoded = serde_json::to_value(context).expect("serialize nested context");
        assert_eq!(encoded["workflowCallDepth"], 3);
        let decoded =
            serde_json::from_value::<ExecutionContext>(encoded).expect("decode nested context");
        assert_eq!(decoded.workflow_call_depth, 3);
    }

    #[test]
    fn visibility_attributes_accept_bounded_scalar_values() {
        // Arrange
        let mut context = context();
        context
            .visibility_attributes
            .insert("region".into(), json!("w".repeat(256)));
        context
            .visibility_attributes
            .insert("attempts".into(), json!(7));
        context
            .visibility_attributes
            .insert("active".into(), json!(true));

        // Act
        let result = context.validate();

        // Assert
        assert!(result.is_ok());
    }

    #[test]
    fn visibility_attributes_reject_oversized_or_non_scalar_values() {
        // Arrange
        let mut oversized = context();
        oversized
            .visibility_attributes
            .insert("region".into(), json!("w".repeat(257)));
        let mut non_scalar = context();
        non_scalar
            .visibility_attributes
            .insert("region".into(), json!({"nested": "value"}));

        // Act
        let oversized_result = oversized.validate();
        let non_scalar_result = non_scalar.validate();

        // Assert
        assert!(oversized_result.is_err());
        assert!(non_scalar_result.is_err());
    }

    #[test]
    fn visibility_attributes_reject_invalid_names_and_more_than_sixteen_values() {
        // Arrange
        let mut invalid_name = context();
        invalid_name
            .visibility_attributes
            .insert(" region".into(), json!("west"));
        let mut too_many = context();
        for index in 0..=16 {
            too_many
                .visibility_attributes
                .insert(format!("attribute_{index}"), json!(index));
        }

        // Act
        let invalid_name_result = invalid_name.validate();
        let too_many_result = too_many.validate();

        // Assert
        assert!(invalid_name_result.is_err());
        assert!(too_many_result.is_err());
    }

    #[test]
    fn an_entity_from_another_tenant_is_rejected() {
        // Arrange
        let matching = ExecutionContext {
            entity: Some(
                EntityRef::new(
                    "org",
                    "proj",
                    "ns",
                    "prod",
                    "carts",
                    EntityKey::new("cart-1").expect("key"),
                )
                .expect("entity"),
            ),
            ..context()
        };
        let mismatched = ExecutionContext {
            entity: Some(
                EntityRef::new(
                    "org",
                    "proj",
                    "other",
                    "prod",
                    "carts",
                    EntityKey::new("cart-1").expect("key"),
                )
                .expect("entity"),
            ),
            ..context()
        };

        // Act
        let matching_result = matching.validate();
        let mismatched_result = mismatched.validate();

        // Assert
        assert!(matching_result.is_ok());
        assert!(matches!(
            mismatched_result,
            Err(CoreError::InvalidCommand { .. })
        ));
    }

    #[test]
    fn with_headers_keeps_the_allowed_ones_and_reports_how_many_were_dropped() {
        // Arrange
        let mut context = context();
        let allowlist = HeaderAllowlist::new(["x-trace"]);

        // Act
        let dropped = context.with_headers([("x-trace", "1"), ("x-other", "2")], &allowlist);

        // Assert
        assert_eq!(dropped, 1);
        assert_eq!(context.propagated_headers.len(), 1);
        assert_eq!(context.header_allowlist, allowlist);
    }

    #[test]
    fn the_trace_context_is_adopted_from_the_declared_identifiers() {
        // Arrange
        let context = ExecutionContext {
            trace_id: "0af7651916cd43dd8448eb211c80319c".into(),
            span_id: "b7ad6b7169203331".into(),
            tracestate: "vendor=1".into(),
            ..context()
        };

        // Act
        let trace = context.trace_context();

        // Assert
        assert_eq!(trace.traceparent.trace_id(), context.trace_id);
        assert_eq!(trace.traceparent.span_id(), context.span_id);
        assert_eq!(trace.tracestate.as_deref(), Some("vendor=1"));
    }

    #[test]
    fn a_context_without_a_trace_starts_one_seeded_by_its_execution() {
        // Arrange
        let context = context();

        // Act
        let first = context.trace_context();
        let second = context.trace_context();

        // Assert
        assert_eq!(first.traceparent.trace_id(), second.traceparent.trace_id());
        assert!(!first.traceparent.trace_id().is_empty());
    }

    #[test]
    fn set_trace_context_copies_the_identifiers_back_into_the_context() {
        // Arrange
        let mut context = context();
        let trace = context.trace_context();

        // Act
        context.set_trace_context(&trace);

        // Assert
        assert_eq!(context.trace_id, trace.traceparent.trace_id());
        assert_eq!(context.span_id, trace.traceparent.span_id());
        assert_eq!(
            context.tracestate,
            trace.tracestate.clone().unwrap_or_default()
        );
    }

    #[test]
    fn outgoing_headers_carry_the_child_trace_and_the_baggage() {
        // Arrange
        let mut context = context();
        let (baggage, _) = Baggage::bounded([("tenant", "acme")]);
        context.baggage = baggage;
        context.with_headers([("x-trace", "1")], &HeaderAllowlist::new(["x-trace"]));

        // Act
        let headers = context.outgoing_headers("child");

        // Assert
        assert_eq!(headers.get("x-trace").map(String::as_str), Some("1"));
        assert_eq!(
            headers.get("baggage").map(String::as_str),
            Some("tenant=acme")
        );
        assert!(headers.contains_key("traceparent"));
    }

    #[test]
    fn outgoing_headers_omit_the_baggage_when_it_is_empty() {
        // Arrange
        let context = context();

        // Act
        let headers = context.outgoing_headers("child");

        // Assert
        assert!(!headers.contains_key("baggage"));
    }

    #[test]
    fn a_context_round_trips_through_camel_case_json() {
        // Arrange
        let context = context();

        // Act
        let encoded = serde_json::to_value(&context).expect("serialize");
        let decoded: ExecutionContext = serde_json::from_value(encoded.clone()).expect("decode");

        // Assert
        assert_eq!(encoded["invocationId"], json!("inv-1"));
        assert_eq!(decoded.execution, context.execution);
        assert!(encoded.get("rootExecution").is_none());
    }
}
