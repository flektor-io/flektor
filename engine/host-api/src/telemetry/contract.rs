use crate::domain::context::{ExecutionContext, NodeContext};
use crate::domain::runtime::{TraceContext, TraceParent};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use super::catalog::{TelemetryAttributeCatalog, TelemetryAttributeClass};

pub const TELEMETRY_SCHEMA: &str = "flektor.runtime.telemetry.v1";

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
#[serde(rename_all = "snake_case")]
pub enum SpanKind {
    #[serde(rename = "flektor.admission")]
    Admission,
    #[serde(rename = "flektor.queue")]
    Queue,
    #[serde(rename = "flektor.execution")]
    Execution,
    #[serde(rename = "flektor.attempt")]
    Attempt,
    #[serde(rename = "flektor.node")]
    NodeOperator,
    #[serde(rename = "flektor.suspension")]
    Suspension,
    #[serde(rename = "flektor.wake")]
    Wake,
    #[serde(rename = "flektor.workflow_call")]
    WorkflowCall,
    #[serde(rename = "flektor.child")]
    Child,
    #[serde(rename = "flektor.compensation")]
    Compensation,
    #[serde(rename = "flektor.commit")]
    Commit,
}

impl SpanKind {
    pub const ALL: [Self; 11] = [
        Self::Admission,
        Self::Queue,
        Self::Execution,
        Self::Attempt,
        Self::NodeOperator,
        Self::Suspension,
        Self::Wake,
        Self::WorkflowCall,
        Self::Child,
        Self::Compensation,
        Self::Commit,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Admission => "flektor.admission",
            Self::Queue => "flektor.queue",
            Self::Execution => "flektor.execution",
            Self::Attempt => "flektor.attempt",
            Self::NodeOperator => "flektor.node",
            Self::Suspension => "flektor.suspension",
            Self::Wake => "flektor.wake",
            Self::WorkflowCall => "flektor.workflow_call",
            Self::Child => "flektor.child",
            Self::Compensation => "flektor.compensation",
            Self::Commit => "flektor.commit",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SpanRelation {
    #[default]
    Parent,
    Link,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SpanLink {
    pub trace_id: String,
    pub span_id: String,
}

pub trait SpanLinkSource {
    fn span_link(&self) -> SpanLink;
}

impl SpanLinkSource for TraceContext {
    fn span_link(&self) -> SpanLink {
        SpanLink {
            trace_id: self.traceparent.trace_id(),
            span_id: self.traceparent.span_id(),
        }
    }
}

impl SpanLinkSource for TraceParent {
    fn span_link(&self) -> SpanLink {
        SpanLink {
            trace_id: self.trace_id(),
            span_id: self.span_id(),
        }
    }
}

impl SpanLinkSource for &TraceContext {
    fn span_link(&self) -> SpanLink {
        (*self).span_link()
    }
}

impl SpanLinkSource for &TraceParent {
    fn span_link(&self) -> SpanLink {
        (*self).span_link()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TelemetrySpan {
    pub kind: SpanKind,
    pub name: String,
    pub trace_id: String,
    pub span_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent: Option<SpanLink>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub links: Vec<SpanLink>,
    pub relation: SpanRelation,
    #[serde(default)]
    pub attributes: BTreeMap<String, String>,
}

impl SpanLinkSource for TelemetrySpan {
    fn span_link(&self) -> SpanLink {
        SpanLink {
            trace_id: self.trace_id.clone(),
            span_id: self.span_id.clone(),
        }
    }
}

impl SpanLinkSource for &TelemetrySpan {
    fn span_link(&self) -> SpanLink {
        (*self).span_link()
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct QueueTiming {
    pub enqueued_at: DateTime<Utc>,
    pub admitted_at: DateTime<Utc>,
}

impl QueueTiming {
    pub fn wait_ms(&self) -> i64 {
        self.admitted_at
            .signed_duration_since(self.enqueued_at)
            .num_milliseconds()
            .max(0)
    }
}

pub trait TelemetryContextSource {
    fn execution_context(&self) -> &ExecutionContext;
}

impl TelemetryContextSource for ExecutionContext {
    fn execution_context(&self) -> &ExecutionContext {
        self
    }
}

impl TelemetryContextSource for NodeContext {
    fn execution_context(&self) -> &ExecutionContext {
        &self.execution
    }
}

impl TelemetrySpan {
    pub fn new<C: TelemetryContextSource>(kind: SpanKind, context: &C) -> Self {
        let execution = context.execution_context();
        Self::new_with_seed(
            kind,
            context,
            &format!("{}:{}", kind.as_str(), execution.invocation_id),
        )
    }

    pub fn new_with_seed<C: TelemetryContextSource>(
        kind: SpanKind,
        context: &C,
        seed: &str,
    ) -> Self {
        let execution = context.execution_context();
        let trace = execution.trace_context();
        let span = trace.child(seed);
        let parent = Some(SpanLink {
            trace_id: trace.traceparent.trace_id(),
            span_id: trace.traceparent.span_id(),
        });
        let mut attributes = BTreeMap::new();
        for (key, value) in [
            ("workflow_id", execution.workflow_id.clone()),
            ("version", execution.version.clone()),
            ("namespace", execution.namespace.clone()),
            ("environment", execution.environment.clone()),
        ] {
            if !value.is_empty() {
                attributes.insert(key.into(), value);
            }
        }
        if execution.attempt > 0 {
            attributes.insert("attempt".into(), execution.attempt.to_string());
        }
        Self {
            kind,
            name: kind.as_str().into(),
            trace_id: span.traceparent.trace_id(),
            span_id: span.traceparent.span_id(),
            parent,
            links: Vec::new(),
            relation: SpanRelation::Parent,
            attributes,
        }
    }

    pub fn with_attribute(
        mut self,
        name: impl Into<String>,
        value: impl Into<String>,
    ) -> Result<Self, TelemetryContractError> {
        let name = name.into();
        let value = value.into();
        if !TelemetryAttributeCatalog::get(&name).is_some_and(|descriptor| {
            descriptor.spans && descriptor.class != TelemetryAttributeClass::Forbidden
        }) {
            return Err(TelemetryContractError::AttributeNotAllowed(name));
        }
        if value.len() > TelemetryLimits::default().max_attribute_bytes {
            return Err(TelemetryContractError::TooLarge {
                field: "span.attribute",
                bytes: value.len(),
                limit: TelemetryLimits::default().max_attribute_bytes,
            });
        }
        self.attributes.insert(name, value);
        Ok(self)
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn linked_to<L: SpanLinkSource>(mut self, trace: L) -> Self {
        self.relation = SpanRelation::Link;
        self.parent = None;
        self.links.push(trace.span_link());
        self
    }

    pub fn linked_to_traceparent(self, trace: TraceParent) -> Self {
        self.linked_to(trace)
    }

    pub fn waiting(self, waiting: bool) -> Result<Self, TelemetryContractError> {
        self.with_attribute("waiting", waiting.to_string())
    }

    pub fn replay(self, replay: bool) -> Result<Self, TelemetryContractError> {
        self.with_attribute("replay", replay.to_string())
    }

    pub fn replay_from(original: &Self, seed: &str) -> Self {
        let root = TraceParent::root(&format!("replay:{seed}"));
        let child = root.child(original.name.as_str());
        let mut span = Self {
            kind: original.kind,
            name: original.name.clone(),
            trace_id: child.trace_id(),
            span_id: child.span_id(),
            parent: None,
            links: vec![SpanLink {
                trace_id: original.trace_id.clone(),
                span_id: original.span_id.clone(),
            }],
            relation: SpanRelation::Link,
            attributes: original.attributes.clone(),
        };
        span.attributes.insert("replay".into(), "true".into());
        span
    }

    pub fn metric_labels(&self) -> Result<MetricLabels, TelemetryContractError> {
        MetricLabels::try_from_pairs(self.attributes.iter())
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum SpanName {
    WorkflowRun,
    NodeExecute,
    StoreCommit,
    DurableUpdate,
    ConnectorCall,
}

impl SpanName {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::WorkflowRun => "workflow.run",
            Self::NodeExecute => "node.execute",
            Self::StoreCommit => "store.commit",
            Self::DurableUpdate => "durable.update",
            Self::ConnectorCall => "connector.call",
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RuntimeTopology {
    #[default]
    Embedded,
    Remote,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ConnectorLimits {
    pub input_bytes: usize,
    pub output_bytes: usize,
    pub deadline_ms: u64,
    pub fuel: Option<u64>,
    pub memory_bytes: Option<usize>,
}

impl Default for ConnectorLimits {
    fn default() -> Self {
        Self {
            input_bytes: 16 * 1024 * 1024,
            output_bytes: 16 * 1024 * 1024,
            deadline_ms: 30_000,
            fuel: None,
            memory_bytes: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TelemetryLimits {
    pub max_attribute_bytes: usize,
    pub max_message_bytes: usize,
    pub max_collection_items: usize,
    pub max_tracestate_bytes: usize,
}

impl Default for TelemetryLimits {
    fn default() -> Self {
        Self {
            max_attribute_bytes: 4096,
            max_message_bytes: 4096,
            max_collection_items: 32,
            max_tracestate_bytes: 512,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RuntimeTelemetryMetadata {
    pub schema: String,
    pub namespace: Option<String>,
    pub environment: Option<String>,
    pub workflow_id: String,
    pub workflow_version: String,
    pub execution_id: Option<String>,
    pub run_id: Option<String>,
    pub invocation_id: Option<String>,
    pub node_id: Option<String>,
    pub attempt: Option<u32>,
    pub trace_id: Option<String>,
    pub span_id: Option<String>,
    pub tracestate: Option<String>,
    pub topology: RuntimeTopology,
    pub durable: bool,
    pub limits: ConnectorLimits,
}

impl RuntimeTelemetryMetadata {
    pub fn new(workflow_id: impl Into<String>, workflow_version: impl Into<String>) -> Self {
        Self {
            schema: TELEMETRY_SCHEMA.into(),
            namespace: None,
            environment: None,
            workflow_id: workflow_id.into(),
            workflow_version: workflow_version.into(),
            execution_id: None,
            run_id: None,
            invocation_id: None,
            node_id: None,
            attempt: None,
            trace_id: None,
            span_id: None,
            tracestate: None,
            topology: RuntimeTopology::Embedded,
            durable: false,
            limits: ConnectorLimits::default(),
        }
    }

    pub fn validate(&self, limits: &TelemetryLimits) -> Result<(), TelemetryContractError> {
        if self.schema != TELEMETRY_SCHEMA {
            return Err(TelemetryContractError::Schema(self.schema.clone()));
        }
        if self.workflow_id.trim().is_empty() {
            return Err(TelemetryContractError::Required("workflow_id"));
        }
        if self.workflow_version.trim().is_empty() {
            return Err(TelemetryContractError::Required("workflow_version"));
        }
        if let Some(state) = &self.tracestate
            && state.len() > limits.max_tracestate_bytes
        {
            return Err(TelemetryContractError::TooLarge {
                field: "tracestate",
                bytes: state.len(),
                limit: limits.max_tracestate_bytes,
            });
        }
        if self.limits.input_bytes == 0 || self.limits.output_bytes == 0 {
            return Err(TelemetryContractError::InvalidLimit("connector payload"));
        }
        Ok(())
    }

    pub fn fields(
        &self,
        limits: &TelemetryLimits,
    ) -> Result<BTreeMap<String, String>, TelemetryContractError> {
        self.validate(limits)?;
        let mut fields: BTreeMap<String, String> = BTreeMap::new();
        fields.insert("telemetry.schema".into(), self.schema.clone());
        fields.insert("workflow.id".into(), self.workflow_id.clone());
        fields.insert("workflow.version".into(), self.workflow_version.clone());
        fields.insert(
            "runtime.topology".into(),
            format!("{:?}", self.topology).to_ascii_lowercase(),
        );
        fields.insert("runtime.durable".into(), self.durable.to_string());
        for (key, value) in [
            ("namespace", self.namespace.as_deref()),
            ("environment", self.environment.as_deref()),
            ("execution.id", self.execution_id.as_deref()),
            ("run.id", self.run_id.as_deref()),
            ("invocation.id", self.invocation_id.as_deref()),
            ("node.id", self.node_id.as_deref()),
            ("trace_id", self.trace_id.as_deref()),
            ("span_id", self.span_id.as_deref()),
        ] {
            if let Some(value) = value.filter(|value| !value.is_empty()) {
                fields.insert(key.into(), value.into());
            }
        }
        if let Some(attempt) = self.attempt {
            fields.insert("attempt".into(), attempt.to_string());
        }
        let bytes = fields
            .iter()
            .map(|(key, value)| key.len() + value.len())
            .sum::<usize>();
        if bytes > limits.max_attribute_bytes {
            return Err(TelemetryContractError::TooLarge {
                field: "attributes",
                bytes,
                limit: limits.max_attribute_bytes,
            });
        }
        Ok(fields)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetricLabels(BTreeMap<String, String>);

impl MetricLabels {
    pub fn try_from_pairs<I, K, V>(pairs: I) -> Result<Self, TelemetryContractError>
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        let mut labels = BTreeMap::new();
        for (key, value) in pairs {
            let key = key.into();
            let value = value.into();
            if key.contains("execution")
                || key.contains("invocation")
                || key.contains("run_id")
                || key.contains("trace")
                || key.contains("event_id")
                || key == "entity_key"
                || key == "entity.key"
                || key == "scope"
            {
                return Err(TelemetryContractError::UnboundedLabel(key));
            }
            if key.is_empty() || value.len() > 128 {
                return Err(TelemetryContractError::InvalidLabel(key));
            }
            labels.insert(key, value);
        }
        if labels.len() > 8 {
            return Err(TelemetryContractError::TooManyLabels(labels.len()));
        }
        Ok(Self(labels))
    }

    pub fn as_map(&self) -> &BTreeMap<String, String> {
        &self.0
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum TelemetryContractError {
    #[error("unsupported telemetry schema <redacted>")]
    Schema(String),
    #[error("telemetry field <redacted> is required")]
    Required(&'static str),
    #[error("telemetry field {field:?} is {bytes} bytes, maximum is {limit}")]
    TooLarge {
        field: &'static str,
        bytes: usize,
        limit: usize,
    },
    #[error("telemetry limit <redacted> must be positive")]
    InvalidLimit(&'static str),
    #[error("span attribute <redacted> is not in the allowlist")]
    AttributeNotAllowed(String),
    #[error("metric label <redacted> has unbounded cardinality")]
    UnboundedLabel(String),
    #[error("metric label <redacted> is invalid")]
    InvalidLabel(String),
    #[error("metric label set has {0} labels; maximum is 8")]
    TooManyLabels(usize),
}

#[cfg(test)]
mod tests {
    use crate::domain::context::ExecutionRef;
    use proptest::prelude::{prop_assert, prop_assume, proptest};

    use crate::telemetry::contract::{
        DateTime, ExecutionContext, MetricLabels, QueueTiming, RuntimeTelemetryMetadata, SpanKind,
        SpanName, SpanRelation, TelemetryContractError, TelemetryLimits, TelemetrySpan,
        TraceParent, Utc,
    };

    #[test]
    fn every_span_name_is_stable_and_carries_no_payload() {
        // Arrange
        let names = [
            SpanName::WorkflowRun,
            SpanName::NodeExecute,
            SpanName::ConnectorCall,
        ];

        // Act
        let rendered = names.map(SpanName::as_str);

        // Assert
        assert_eq!(rendered[0], "workflow.run");
        assert_eq!(rendered[1], "node.execute");
        assert!(!rendered[2].contains("execution"));
    }

    #[test]
    fn the_span_catalogue_is_frozen_and_namespaced() {
        // Arrange
        let kinds = SpanKind::ALL;

        // Act
        let names = kinds.map(SpanKind::as_str);
        let encoded = serde_json::to_string(&SpanKind::Admission).expect("serializes");

        // Assert
        assert_eq!(names.len(), 11);
        assert_eq!(
            names,
            [
                "flektor.admission",
                "flektor.queue",
                "flektor.execution",
                "flektor.attempt",
                "flektor.node",
                "flektor.suspension",
                "flektor.wake",
                "flektor.workflow_call",
                "flektor.child",
                "flektor.compensation",
                "flektor.commit",
            ]
        );
        assert!(names.iter().all(|name| name.starts_with("flektor.")));
        assert_eq!(encoded, "\"flektor.admission\"");
    }

    #[test]
    fn a_replayed_span_links_to_its_original_without_reusing_its_ids() {
        // Arrange
        let context = ExecutionContext {
            execution: ExecutionRef::new("exec", "run").unwrap(),
            invocation_id: "attempt-1".into(),
            workflow_id: "orders".into(),
            version: "1.0.0".into(),
            ..Default::default()
        };

        // Act
        let attempt = TelemetrySpan::new(SpanKind::Attempt, &context)
            .with_attribute("node_id", "charge_card")
            .expect("attribute")
            .with_attribute("attempt", "1")
            .expect("attribute");
        let retry = TelemetrySpan::new(SpanKind::Attempt, &context).linked_to_traceparent(
            TraceParent::parse(&format!("00-{}-{}-01", attempt.trace_id, attempt.span_id))
                .expect("traceparent"),
        );
        let replay = TelemetrySpan::replay_from(&attempt, "support-run-1");

        // Assert
        assert_eq!(attempt.relation, SpanRelation::Parent);
        assert_eq!(retry.relation, SpanRelation::Link);
        assert!(retry.parent.is_none());
        assert_eq!(retry.links.len(), 1);
        assert_ne!(replay.trace_id, attempt.trace_id);
        assert_ne!(replay.span_id, attempt.span_id);
        assert_eq!(
            replay.attributes.get("replay").map(String::as_str),
            Some("true")
        );
        assert_eq!(replay.links[0].trace_id, attempt.trace_id);
    }

    #[test]
    fn span_attributes_allow_reviewed_correlation_identifiers() {
        // Arrange
        let span = TelemetrySpan::new(SpanKind::NodeOperator, &ExecutionContext::default());

        // Act
        let attributed = span
            .with_attribute("execution_id", "execution-1")
            .and_then(|span| span.with_attribute("run_id", "run-1"));

        // Assert
        assert!(attributed.is_ok());
    }

    #[test]
    fn correlation_identifiers_and_forbidden_fields_do_not_become_metric_labels() {
        // Arrange
        let span = TelemetrySpan::new(SpanKind::NodeOperator, &ExecutionContext::default());
        let execution_label = MetricLabels::try_from_pairs([("execution_id", "execution-1")]);
        let run_label = MetricLabels::try_from_pairs([("run_id", "run-1")]);

        // Act
        let refused = span.clone().with_attribute("correlation_id", "secret");
        let labels = span
            .with_attribute("workflow_id", "orders")
            .expect("attribute")
            .metric_labels()
            .expect("labels");

        // Assert
        assert!(matches!(
            refused,
            Err(TelemetryContractError::AttributeNotAllowed(_))
        ));
        assert!(matches!(
            execution_label,
            Err(TelemetryContractError::UnboundedLabel(_))
        ));
        assert!(matches!(
            run_label,
            Err(TelemetryContractError::UnboundedLabel(_))
        ));
        assert_eq!(
            labels.as_map().get("workflow_id").map(String::as_str),
            Some("orders")
        );
    }

    #[test]
    fn the_queue_wait_is_measured_and_never_goes_negative() {
        // Arrange
        let enqueued_at = DateTime::parse_from_rfc3339("2026-01-01T00:00:00Z")
            .expect("timestamp")
            .with_timezone(&Utc);
        let admitted_at = DateTime::parse_from_rfc3339("2026-01-01T00:00:31Z")
            .expect("timestamp")
            .with_timezone(&Utc);

        // Act
        let forward = QueueTiming {
            enqueued_at,
            admitted_at,
        }
        .wait_ms();
        let inverted = QueueTiming {
            enqueued_at: admitted_at,
            admitted_at: enqueued_at,
        }
        .wait_ms();

        // Assert
        assert_eq!(forward, 31_000);
        assert_eq!(inverted, 0);
    }

    proptest! {
        #[test]
        fn arbitrary_high_cardinality_names_never_become_span_attributes(suffix in "[a-z_]{0,32}") {
            // Arrange
            let name = format!("execution_{suffix}");
            // The catalog allows this correlation identifier on spans.
            prop_assume!(name != "execution_id");
            let span = TelemetrySpan::new(SpanKind::NodeOperator, &ExecutionContext::default());

            // Act
            let result = span.with_attribute(name, "value");

            // Assert
            prop_assert!(result.is_err());
        }
    }

    #[test]
    fn metadata_exposes_its_canonical_fields() {
        // Arrange
        let mut metadata = RuntimeTelemetryMetadata::new("orders", "7");
        metadata.execution_id = Some("exec-1".into());
        metadata.trace_id = Some("trace-1".into());

        // Act
        let fields = metadata
            .fields(&TelemetryLimits::default())
            .expect("fields");

        // Assert
        assert_eq!(fields["workflow.id"], "orders");
        assert_eq!(fields["execution.id"], "exec-1");
    }

    #[test]
    fn metric_labels_refuse_an_unbounded_key() {
        // Arrange
        let unbounded = [("execution_id", "exec-1")];
        let bounded = [("outcome", "ok"), ("operation", "MAPPING")];

        // Act
        let error = MetricLabels::try_from_pairs(unbounded).expect_err("unbounded label");
        let labels = MetricLabels::try_from_pairs(bounded).expect("labels");

        // Assert
        assert!(matches!(error, TelemetryContractError::UnboundedLabel(_)));
        assert_eq!(labels.as_map().len(), 2);
    }

    #[test]
    fn a_tracestate_over_its_limit_is_rejected() {
        // Arrange
        let mut metadata = RuntimeTelemetryMetadata::new("orders", "7");
        metadata.tracestate = Some("x".repeat(513));

        // Act
        let error = metadata
            .validate(&TelemetryLimits::default())
            .expect_err("too large");

        // Assert
        assert!(matches!(
            error,
            TelemetryContractError::TooLarge {
                field: "tracestate",
                ..
            }
        ));
    }
}
