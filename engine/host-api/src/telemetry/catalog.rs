use super::metrics::names;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Describes the recording operation used by a telemetry metric.
pub enum MetricKind {
    Counter,
    Gauge,
    Histogram,
}

impl MetricKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Counter => "counter",
            Self::Gauge => "gauge",
            Self::Histogram => "histogram",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Defines the compatibility and label contract for one runtime metric.
pub struct MetricDescriptor {
    pub name: &'static str,
    pub kind: MetricKind,
    pub unit: &'static str,
    pub labels: &'static [&'static str],
    pub alert_candidate: bool,
    pub description: &'static str,
}

#[derive(Clone, Copy, Debug, Default)]
/// Provides the stable metadata catalog for runtime metrics.
pub struct MetricCatalog;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Classifies a reviewed span or structured-event attribute.
pub(super) enum TelemetryAttributeClass {
    LowCardinality,
    CorrelationIdentifier,
    Forbidden,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Describes the permitted telemetry surfaces for one attribute key.
pub(super) struct TelemetryAttributeDescriptor {
    pub(super) key: &'static str,
    pub(super) class: TelemetryAttributeClass,
    pub(super) spans: bool,
    pub(super) events: bool,
    pub(super) metric_labels: bool,
}

#[derive(Clone, Copy, Debug, Default)]
/// Provides the reviewed attribute-key contract for spans and structured events.
pub(super) struct TelemetryAttributeCatalog;

impl TelemetryAttributeCatalog {
    pub(super) const ALL: &'static [TelemetryAttributeDescriptor] = &[
        TelemetryAttributeDescriptor {
            key: "action",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "authorization",
            class: TelemetryAttributeClass::Forbidden,
            spans: false,
            events: false,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "attempt",
            class: TelemetryAttributeClass::LowCardinality,
            spans: true,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "attempt_history",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "attempts",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "batch_recovery_transition",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "blocked_reason",
            class: TelemetryAttributeClass::LowCardinality,
            spans: true,
            events: false,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "capacity_keys",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "capacity_rule",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "cleanup_phase",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "code",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "connector",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "correlation_id",
            class: TelemetryAttributeClass::Forbidden,
            spans: false,
            events: false,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "deadline_ms",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "duration_ms",
            class: TelemetryAttributeClass::LowCardinality,
            spans: true,
            events: false,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "environment",
            class: TelemetryAttributeClass::LowCardinality,
            spans: true,
            events: false,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "error",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "finished_at",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "error_category",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "error_code",
            class: TelemetryAttributeClass::LowCardinality,
            spans: true,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "error_scope",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "event",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "execution_id",
            class: TelemetryAttributeClass::CorrelationIdentifier,
            spans: true,
            events: false,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "in_flight",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "idempotency_key",
            class: TelemetryAttributeClass::Forbidden,
            spans: false,
            events: false,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "message",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "namespace",
            class: TelemetryAttributeClass::LowCardinality,
            spans: true,
            events: false,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "owner_id",
            class: TelemetryAttributeClass::Forbidden,
            spans: false,
            events: false,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "node_id",
            class: TelemetryAttributeClass::CorrelationIdentifier,
            spans: true,
            events: false,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "policy",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "panic_strategy",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "phase",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "payload",
            class: TelemetryAttributeClass::Forbidden,
            spans: false,
            events: false,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "reason",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "request",
            class: TelemetryAttributeClass::Forbidden,
            spans: false,
            events: false,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "request_id",
            class: TelemetryAttributeClass::Forbidden,
            spans: false,
            events: false,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "rekeyed",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "remaining_ms",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "ready_at",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "replay",
            class: TelemetryAttributeClass::LowCardinality,
            spans: true,
            events: false,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "retained",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "result",
            class: TelemetryAttributeClass::LowCardinality,
            spans: true,
            events: false,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "revision",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "run_id",
            class: TelemetryAttributeClass::CorrelationIdentifier,
            spans: true,
            events: false,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "selector_kind",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "secret",
            class: TelemetryAttributeClass::Forbidden,
            spans: false,
            events: false,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "status",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "summary",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: true,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "tenant",
            class: TelemetryAttributeClass::Forbidden,
            spans: false,
            events: false,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "tenant_id",
            class: TelemetryAttributeClass::Forbidden,
            spans: false,
            events: false,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "token",
            class: TelemetryAttributeClass::Forbidden,
            spans: false,
            events: false,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "version",
            class: TelemetryAttributeClass::LowCardinality,
            spans: true,
            events: false,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "wake_reason",
            class: TelemetryAttributeClass::LowCardinality,
            spans: true,
            events: false,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "waiting",
            class: TelemetryAttributeClass::LowCardinality,
            spans: true,
            events: false,
            metric_labels: false,
        },
        TelemetryAttributeDescriptor {
            key: "node",
            class: TelemetryAttributeClass::LowCardinality,
            spans: false,
            events: false,
            metric_labels: true,
        },
        TelemetryAttributeDescriptor {
            key: "workflow_id",
            class: TelemetryAttributeClass::LowCardinality,
            spans: true,
            events: false,
            metric_labels: true,
        },
    ];

    #[must_use]
    pub(super) fn get(key: &str) -> Option<&'static TelemetryAttributeDescriptor> {
        Self::ALL.iter().find(|descriptor| descriptor.key == key)
    }
}

impl MetricCatalog {
    pub const ALL: &'static [MetricDescriptor] = &[
        MetricDescriptor {
            name: names::WORKFLOW_DURATION,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &["workflow_id", "terminal_state"],
            alert_candidate: false,
            description: "Flektor workflow duration measurement.",
        },
        MetricDescriptor {
            name: names::WORKFLOW_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["workflow_id", "terminal_state"],
            alert_candidate: false,
            description: "Flektor workflow total measurement.",
        },
        MetricDescriptor {
            name: names::WORKFLOW_NODE_DURATION,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &["workflow_id", "node", "outcome"],
            alert_candidate: false,
            description: "Node readiness to completion duration.",
        },
        MetricDescriptor {
            name: names::WORKFLOW_NODE_QUEUE_WAIT,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &["workflow_id", "node", "outcome"],
            alert_candidate: false,
            description: "Time before the first node attempt.",
        },
        MetricDescriptor {
            name: names::WORKFLOW_NODE_ATTEMPT_DURATION,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &["workflow_id", "node", "outcome"],
            alert_candidate: false,
            description: "Active time per node attempt.",
        },
        MetricDescriptor {
            name: names::WORKFLOW_NODE_ATTEMPTS,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["workflow_id", "node", "outcome"],
            alert_candidate: false,
            description: "Number of node attempts.",
        },
        MetricDescriptor {
            name: names::WORKFLOW_NODE_RETRIES,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["workflow_id", "node", "outcome"],
            alert_candidate: false,
            description: "Number of node retries.",
        },
        MetricDescriptor {
            name: names::NODE_DURATION,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &["operation", "outcome"],
            alert_candidate: false,
            description: "Node ready to finish latency.",
        },
        MetricDescriptor {
            name: names::NODE_QUEUE_WAIT,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &["operation"],
            alert_candidate: false,
            description: "Time from node readiness to the first attempt.",
        },
        MetricDescriptor {
            name: names::NODE_ATTEMPT_DURATION,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &["operation", "result"],
            alert_candidate: false,
            description: "Execution time per started node attempt.",
        },
        MetricDescriptor {
            name: names::NODE_ATTEMPTS,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["operation", "outcome"],
            alert_candidate: true,
            description: "Flektor node attempts measurement.",
        },
        MetricDescriptor {
            name: names::NODE_PANICS,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["operation"],
            alert_candidate: true,
            description: "Flektor node panics measurement.",
        },
        MetricDescriptor {
            name: names::HANDLER_PANICS,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: true,
            description: "Flektor handler panics measurement.",
        },
        MetricDescriptor {
            name: names::NODE_FAILURES_BY_BEHAVIOR,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["behavior"],
            alert_candidate: true,
            description: "Flektor node failures by behavior measurement.",
        },
        MetricDescriptor {
            name: names::SAGA_COMPENSATION_DURATION,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &["workflow_id", "outcome"],
            alert_candidate: false,
            description: "Flektor saga compensation duration measurement.",
        },
        MetricDescriptor {
            name: names::SAGA_STEPS,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["outcome"],
            alert_candidate: false,
            description: "Flektor saga steps measurement.",
        },
        MetricDescriptor {
            name: names::CAS_RETRIES,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: false,
            description: "Flektor cas retries measurement.",
        },
        MetricDescriptor {
            name: names::DECISION_BUDGET_EXHAUSTED,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["policy"],
            alert_candidate: false,
            description: "Flektor decision budget exhausted measurement.",
        },
        MetricDescriptor {
            name: names::RETRY_DENIED_BY_BUDGET,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: false,
            description: "Flektor retry denied by budget measurement.",
        },
        MetricDescriptor {
            name: names::RUNTIME_CONFIG_RELOADS,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["outcome"],
            alert_candidate: false,
            description: "Flektor runtime config reloads measurement.",
        },
        MetricDescriptor {
            name: names::RUNTIME_CONFIG_PENDING_RESTART,
            kind: MetricKind::Gauge,
            unit: "count",
            labels: &[],
            alert_candidate: false,
            description: "Flektor runtime config pending restart measurement.",
        },
        MetricDescriptor {
            name: names::HOST_LIFECYCLE_STATE,
            kind: MetricKind::Gauge,
            unit: "enum",
            labels: &[],
            alert_candidate: false,
            description: "Flektor Host lifecycle state: built=0, started=1, draining=2, shutdown=3.",
        },
        MetricDescriptor {
            name: names::HOST_ADMISSION_STATE,
            kind: MetricKind::Gauge,
            unit: "boolean",
            labels: &[],
            alert_candidate: false,
            description: "Flektor Host admission state: closed=0, open=1.",
        },
        MetricDescriptor {
            name: names::HOST_ADMISSION_PAUSED_SECONDS,
            kind: MetricKind::Gauge,
            unit: "seconds",
            labels: &[],
            alert_candidate: true,
            description: "Age of the oldest active Host admission pause.",
        },
        MetricDescriptor {
            name: names::HOST_ADMISSION_REJECTIONS_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: true,
            description: "New execution starts rejected by Host admission pauses.",
        },
        MetricDescriptor {
            name: names::HOST_BACKLOG_PRESSURE,
            kind: MetricKind::Gauge,
            unit: "boolean",
            labels: &[],
            alert_candidate: true,
            description: "Whether the Host is pausing new starts because of durable outbox age.",
        },
        MetricDescriptor {
            name: names::HOST_RETAINED_PAYLOAD_BYTES,
            kind: MetricKind::Gauge,
            unit: "bytes",
            labels: &[],
            alert_candidate: true,
            description: "Logical serialized payload bytes retained by the in-process Host.",
        },
        MetricDescriptor {
            name: names::HOST_RETAINED_PAYLOAD_LIMIT_BYTES,
            kind: MetricKind::Gauge,
            unit: "bytes",
            labels: &[],
            alert_candidate: false,
            description: "Configured retained-payload admission limit; zero means unlimited.",
        },
        MetricDescriptor {
            name: names::DURABLE_OUTBOX_PENDING,
            kind: MetricKind::Gauge,
            unit: "items",
            labels: &["outbox"],
            alert_candidate: true,
            description: "Pending items in a durable outbox, labeled by bounded outbox kind.",
        },
        MetricDescriptor {
            name: names::DURABLE_OUTBOX_OLDEST_AGE_SECONDS,
            kind: MetricKind::Gauge,
            unit: "seconds",
            labels: &["outbox"],
            alert_candidate: true,
            description: "Age of the oldest pending item in a durable outbox.",
        },
        MetricDescriptor {
            name: names::DURABLE_BACKLOG_OBSERVATION_FAILURES_TOTAL,
            kind: MetricKind::Counter,
            unit: "failures",
            labels: &[],
            alert_candidate: true,
            description: "Failed durable backlog observations; the backlog gauges keep their last values.",
        },
        MetricDescriptor {
            name: names::HOST_BACKLOG_WARN_THRESHOLD_SECONDS,
            kind: MetricKind::Gauge,
            unit: "seconds",
            labels: &[],
            alert_candidate: true,
            description: "Configured age at which a durable backlog raises a warning.",
        },
        MetricDescriptor {
            name: names::QUEUE_DELAYED_OLDEST_AGE_SECONDS,
            kind: MetricKind::Gauge,
            unit: "seconds",
            labels: &[],
            alert_candidate: true,
            description: "Age of the oldest delayed job, which admission uses when no durable outbox is pending.",
        },
        MetricDescriptor {
            name: names::HOST_DRAIN_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["phase"],
            alert_candidate: true,
            description: "Host drain phase transitions: started, draining, stopped, or forced.",
        },
        MetricDescriptor {
            name: names::HOST_DRAIN_DURATION_SECONDS,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &[],
            alert_candidate: true,
            description: "Elapsed time spent draining a Host.",
        },
        MetricDescriptor {
            name: names::LISTENER_CONNECTIONS_CURRENT,
            kind: MetricKind::Gauge,
            unit: "connections",
            labels: &["listener"],
            alert_candidate: true,
            description: "Current accepted connections by bounded Host listener kind.",
        },
        MetricDescriptor {
            name: names::LISTENER_CONNECTIONS_REJECTED,
            kind: MetricKind::Counter,
            unit: "connections",
            labels: &["listener"],
            alert_candidate: true,
            description: "Connections refused at accept time by bounded Host listener kind.",
        },
        MetricDescriptor {
            name: names::TELEMETRY_DROPPED_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["sink", "reason"],
            alert_candidate: true,
            description: "Flektor telemetry dropped total measurement.",
        },
        MetricDescriptor {
            name: names::RUNTIME_EVENT_OUTBOX_PENDING,
            kind: MetricKind::Gauge,
            unit: "items",
            labels: &[],
            alert_candidate: true,
            description: "Flektor runtime event outbox pending measurement.",
        },
        MetricDescriptor {
            name: names::RUNTIME_EVENT_DELIVERY,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["outcome"],
            alert_candidate: false,
            description: "Flektor runtime event delivery measurement.",
        },
        MetricDescriptor {
            name: names::RUNTIME_EVENT_DELIVERY_RETRY,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: false,
            description: "Flektor runtime event delivery retry measurement.",
        },
        MetricDescriptor {
            name: names::RUNTIME_EVENT_DELIVERY_DLQ,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: false,
            description: "Flektor runtime event delivery dlq measurement.",
        },
        MetricDescriptor {
            name: names::RUNTIME_EVENT_DELIVERY_FAILURE,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: true,
            description: "Flektor runtime event delivery failure measurement.",
        },
        MetricDescriptor {
            name: names::STATELESS_TERMINAL_CLEANUP_FAILURE,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["phase"],
            alert_candidate: true,
            description: "Flektor stateless terminal cleanup failure measurement.",
        },
        MetricDescriptor {
            name: names::STORE_COMMIT_DURATION,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &[],
            alert_candidate: true,
            description: "Flektor store commit duration measurement.",
        },
        MetricDescriptor {
            name: names::STORE_COMMIT_CONFLICTS,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: true,
            description: "Flektor store commit conflicts measurement.",
        },
        MetricDescriptor {
            name: names::STORE_MEMORY_APPLY_DURATION,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &[],
            alert_candidate: false,
            description: "Flektor store memory apply duration measurement.",
        },
        MetricDescriptor {
            name: names::JOB_DELIVERY_QUARANTINED,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["reason"],
            alert_candidate: false,
            description: "Flektor quarantined job deliveries by bounded reason.",
        },
        MetricDescriptor {
            name: names::EXECUTION_SNAPSHOT_CORRUPT,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: true,
            description: "Flektor corrupt execution snapshots encountered during recovery.",
        },
        MetricDescriptor {
            name: names::EXECUTION_HISTORY_LIMIT_WARNINGS,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: false,
            description: "Executions that journaled the one-time history limit warning.",
        },
        MetricDescriptor {
            name: names::STORE_OUTBOX_PENDING,
            kind: MetricKind::Gauge,
            unit: "items",
            labels: &[],
            alert_candidate: true,
            description: "Flektor store outbox pending measurement.",
        },
        MetricDescriptor {
            name: names::WORKER_ADMISSION_LIMIT,
            kind: MetricKind::Gauge,
            unit: "count",
            labels: &[],
            alert_candidate: false,
            description: "Flektor effective worker admission limit measurement.",
        },
        MetricDescriptor {
            name: names::DURABLE_MESSAGES,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["kind", "outcome"],
            alert_candidate: false,
            description: "Flektor durable messages measurement.",
        },
        MetricDescriptor {
            name: names::DURABLE_UPDATES,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["status"],
            alert_candidate: false,
            description: "Flektor durable updates measurement.",
        },
        MetricDescriptor {
            name: names::DURABLE_CHECKPOINTS,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["storage"],
            alert_candidate: false,
            description: "Flektor durable checkpoints measurement.",
        },
        MetricDescriptor {
            name: names::DURABLE_CHILD_RUNS,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["outcome"],
            alert_candidate: false,
            description: "Flektor durable child runs measurement.",
        },
        MetricDescriptor {
            name: names::DURABLE_CONTINUATIONS,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: false,
            description: "Flektor durable continuations measurement.",
        },
        MetricDescriptor {
            name: names::DURABLE_SCHEDULES,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["outcome"],
            alert_candidate: false,
            description: "Flektor durable schedules measurement.",
        },
        MetricDescriptor {
            name: names::BATCH_RECOVERY_ITEMS_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["outcome"],
            alert_candidate: false,
            description: "Batch recovery item counts with bounded outcome labels.",
        },
        MetricDescriptor {
            name: names::BATCH_RECOVERY_TRANSITIONS_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["transition"],
            alert_candidate: false,
            description: "Batch recovery lifecycle transitions with bounded transition labels.",
        },
        MetricDescriptor {
            name: names::BATCH_RECOVERY_ACTIVE_BATCHES,
            kind: MetricKind::Gauge,
            unit: "count",
            labels: &[],
            alert_candidate: false,
            description: "Batch recovery workers currently claimed by this Host process.",
        },
        MetricDescriptor {
            name: names::BATCH_RECOVERY_IN_FLIGHT,
            kind: MetricKind::Gauge,
            unit: "count",
            labels: &[],
            alert_candidate: false,
            description: "Batch recovery items concurrently executing in this Host process.",
        },
        MetricDescriptor {
            name: names::BATCH_RECOVERY_DURATION_SECONDS,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &[],
            alert_candidate: false,
            description: "Elapsed time for one claimed batch recovery worker run.",
        },
        MetricDescriptor {
            name: names::WORKER_BATCH_SIZE,
            kind: MetricKind::Histogram,
            unit: "count",
            labels: &["limit"],
            alert_candidate: false,
            description: "Flektor worker batch size measurement.",
        },
        MetricDescriptor {
            name: names::WORKER_QUEUE_DEPTH,
            kind: MetricKind::Gauge,
            unit: "items",
            labels: &[],
            alert_candidate: true,
            description: "Ready and delayed jobs in the worker queue.",
        },
        MetricDescriptor {
            name: names::WORKER_QUEUE_OLDEST_AGE_SECONDS,
            kind: MetricKind::Gauge,
            unit: "seconds",
            labels: &[],
            alert_candidate: true,
            description: "Age of the oldest queued worker job.",
        },
        MetricDescriptor {
            name: names::WORKER_ADMISSION_WAIT_SECONDS,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &[],
            alert_candidate: true,
            description: "Time the worker waits for admission capacity.",
        },
        MetricDescriptor {
            name: names::WORKER_IN_FLIGHT,
            kind: MetricKind::Gauge,
            unit: "count",
            labels: &[],
            alert_candidate: false,
            description: "Flektor worker in flight measurement.",
        },
        MetricDescriptor {
            name: names::WORKER_SUSPENDED_ACTIVATIONS,
            kind: MetricKind::Gauge,
            unit: "count",
            labels: &[],
            alert_candidate: false,
            description: "Activations that released their worker permit while awaiting a capability call.",
        },
        MetricDescriptor {
            name: names::WORKER_RESUME_WAIT_SECONDS,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &[],
            alert_candidate: false,
            description: "Time a suspended activation waits to reacquire its worker permit.",
        },
        MetricDescriptor {
            name: names::DEPENDENCY_INFLIGHT,
            kind: MetricKind::Gauge,
            unit: "requests",
            labels: &["dependency"],
            alert_candidate: false,
            description: "Requests currently executing for a bounded dependency binding.",
        },
        MetricDescriptor {
            name: names::DEPENDENCY_ACQUIRE_WAIT_SECONDS,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &["dependency"],
            alert_candidate: true,
            description: "Time spent waiting for a dependency admission permit.",
        },
        MetricDescriptor {
            name: names::DEPENDENCY_SATURATED_TOTAL,
            kind: MetricKind::Counter,
            unit: "requests",
            labels: &["dependency"],
            alert_candidate: true,
            description: "Dependency admission requests that exceeded their acquisition deadline.",
        },
        MetricDescriptor {
            name: names::DEPENDENCY_REQUEST_DURATION_SECONDS,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &["dependency"],
            alert_candidate: false,
            description: "Elapsed time executing one dependency request.",
        },
        MetricDescriptor {
            name: names::DEPENDENCY_ERRORS_TOTAL,
            kind: MetricKind::Counter,
            unit: "errors",
            labels: &["class", "dependency"],
            alert_candidate: true,
            description: "Dependency request errors classified by bounded error kind.",
        },
        MetricDescriptor {
            name: names::RESULT_RESERVATIONS,
            kind: MetricKind::Gauge,
            unit: "reservations",
            labels: &[],
            alert_candidate: true,
            description: "Active terminal-result reservations against the configured session limit.",
        },
        MetricDescriptor {
            name: names::PROCESS_RESIDENT_BYTES,
            kind: MetricKind::Gauge,
            unit: "bytes",
            labels: &[],
            alert_candidate: true,
            description: "Resident memory used by the Flektor Host process.",
        },
        MetricDescriptor {
            name: names::WORKER_ADMISSION_SATURATION,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: true,
            description: "Flektor worker admission saturation measurement.",
        },
        MetricDescriptor {
            name: names::WORKER_STREAM_CREDIT_STALLED,
            kind: MetricKind::Gauge,
            unit: "streams",
            labels: &["queue_class"],
            alert_candidate: true,
            description: "Connected worker streams with deliverable work and no available credit.",
        },
        MetricDescriptor {
            name: names::WORKER_STREAM_CREDIT_STALL_SECONDS,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &["queue_class"],
            alert_candidate: false,
            description: "Elapsed time until worker stream credit returns or the stream closes.",
        },
        MetricDescriptor {
            name: names::WORKFLOW_COMPILER_HITS,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: false,
            description: "Flektor workflow compiler hits measurement.",
        },
        MetricDescriptor {
            name: names::WORKFLOW_COMPILER_MISSES,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: false,
            description: "Flektor workflow compiler misses measurement.",
        },
        MetricDescriptor {
            name: names::WORKFLOW_COMPILER_EVICTIONS,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: false,
            description: "Flektor workflow compiler evictions measurement.",
        },
        MetricDescriptor {
            name: names::WORKFLOW_COMPILER_ENTRIES,
            kind: MetricKind::Gauge,
            unit: "items",
            labels: &[],
            alert_candidate: false,
            description: "Flektor workflow compiler entries measurement.",
        },
        MetricDescriptor {
            name: names::HOST_REGISTERED_WORKFLOW_VERSIONS,
            kind: MetricKind::Gauge,
            unit: "versions",
            labels: &[],
            alert_candidate: false,
            description: "Workflow definition versions retained in a Host process registry.",
        },
        MetricDescriptor {
            name: names::HOST_REGISTERED_DEFINITION_BYTES,
            kind: MetricKind::Gauge,
            unit: "bytes",
            labels: &[],
            alert_candidate: false,
            description: "Canonical JSON bytes retained in a Host process workflow registry.",
        },
        MetricDescriptor {
            name: names::HOST_WORKFLOW_LOADS,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["result"],
            alert_candidate: false,
            description: "On-demand Host workflow definition loader outcomes.",
        },
        MetricDescriptor {
            name: names::HOST_WORKFLOW_EVICTIONS,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: false,
            description: "Dynamic workflow versions evicted from a Host process registry.",
        },
        MetricDescriptor {
            name: names::VALIDATION_CACHE_HITS,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: false,
            description: "Flektor validation cache hits measurement.",
        },
        MetricDescriptor {
            name: names::VALIDATION_CACHE_MISSES,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: false,
            description: "Flektor validation cache misses measurement.",
        },
        MetricDescriptor {
            name: names::VALIDATION_CACHE_EVICTIONS,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: false,
            description: "Flektor validation cache evictions measurement.",
        },
        MetricDescriptor {
            name: names::VALIDATION_CACHE_ENTRIES,
            kind: MetricKind::Gauge,
            unit: "items",
            labels: &[],
            alert_candidate: false,
            description: "Flektor validation cache entries measurement.",
        },
        MetricDescriptor {
            name: names::JOURNAL_EVENTS_COMPACTED,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: false,
            description: "Flektor journal events compacted measurement.",
        },
        MetricDescriptor {
            name: names::EXECUTIONS_PURGED,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["scope"],
            alert_candidate: false,
            description: "Flektor executions purged measurement.",
        },
        MetricDescriptor {
            name: names::PROCESSED_ROWS_SWEPT,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["table"],
            alert_candidate: false,
            description: "Processed rows removed by the periodic sweep, by table.",
        },
        MetricDescriptor {
            name: names::PROCESSED_ROW_SWEEP_FAILURES,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: false,
            description: "Processed-row sweeps that failed and were retried on the next tick.",
        },
        MetricDescriptor {
            name: names::PROMISES_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["outcome"],
            alert_candidate: false,
            description: "Flektor promises total measurement.",
        },
        MetricDescriptor {
            name: names::PROMISE_WAIT_SECONDS,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &[],
            alert_candidate: false,
            description: "Flektor promise wait seconds measurement.",
        },
        MetricDescriptor {
            name: names::HUMAN_TASKS_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["outcome"],
            alert_candidate: false,
            description: "Flektor human tasks total measurement.",
        },
        MetricDescriptor {
            name: names::HUMAN_TASK_WAIT_SECONDS,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &[],
            alert_candidate: false,
            description: "Flektor human task wait seconds measurement.",
        },
        MetricDescriptor {
            name: names::SCHEDULER_SELECTIONS_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["reason"],
            alert_candidate: false,
            description: "Flektor scheduler selections total measurement.",
        },
        MetricDescriptor {
            name: names::BACKLOG_ADMISSIONS_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["verdict", "class"],
            alert_candidate: false,
            description: "Flektor backlog admissions total measurement.",
        },
        MetricDescriptor {
            name: names::FEATURE_DECISION_ADMISSIONS_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["outcome"],
            alert_candidate: false,
            description: "Flektor feature decision admissions total measurement.",
        },
        MetricDescriptor {
            name: names::FEATURE_DECISION_SNAPSHOT_BYTES,
            kind: MetricKind::Histogram,
            unit: "bytes",
            labels: &[],
            alert_candidate: false,
            description: "Flektor feature decision snapshot bytes measurement.",
        },
        MetricDescriptor {
            name: names::FEATURE_DECISION_VALIDATION_SECONDS,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &[],
            alert_candidate: false,
            description: "Flektor feature decision validation seconds measurement.",
        },
        MetricDescriptor {
            name: names::FEATURE_DECISION_REJECTIONS_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["reason"],
            alert_candidate: true,
            description: "Flektor feature decision rejections total measurement.",
        },
        MetricDescriptor {
            name: names::PLACEMENT_WORKERS,
            kind: MetricKind::Gauge,
            unit: "items",
            labels: &["state"],
            alert_candidate: false,
            description: "Flektor placement workers by lifecycle state.",
        },
        MetricDescriptor {
            name: names::PLACEMENT_OBSERVED_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["worker-id"],
            alert_candidate: false,
            description: "Flektor placement observed total measurement.",
        },
        MetricDescriptor {
            name: names::PLACEMENT_DRAINING_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: false,
            description: "Flektor placement draining total measurement.",
        },
        MetricDescriptor {
            name: names::PLACEMENT_DELIVERY_BLOCKED_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: true,
            description: "Flektor placement delivery blocked total measurement.",
        },
        MetricDescriptor {
            name: names::PLACEMENT_STALE_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: true,
            description: "Flektor placement stale total measurement.",
        },
        MetricDescriptor {
            name: names::ENGINE_MEMBERSHIP,
            kind: MetricKind::Gauge,
            unit: "count",
            labels: &["state"],
            alert_candidate: false,
            description: "Flektor engine membership measurement.",
        },
        MetricDescriptor {
            name: names::ENGINE_CLAIMS,
            kind: MetricKind::Gauge,
            unit: "count",
            labels: &["state"],
            alert_candidate: false,
            description: "Flektor engine claims measurement.",
        },
        MetricDescriptor {
            name: names::ENGINE_HEARTBEATS_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["outcome"],
            alert_candidate: false,
            description: "Flektor engine heartbeats total measurement.",
        },
        MetricDescriptor {
            name: names::ENGINE_LEASE_RECOVERIES_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: true,
            description: "Expired engine membership leases recovered by this Host.",
        },
        MetricDescriptor {
            name: names::NODE_CLAIM_RECLAIMS_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: true,
            description: "Expired workflow node claims successfully reclaimed by this Host.",
        },
        MetricDescriptor {
            name: names::ENGINE_FENCING_REJECTIONS_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["resource"],
            alert_candidate: true,
            description: "Flektor engine fencing rejections total measurement.",
        },
        MetricDescriptor {
            name: names::ENGINE_RECOVERY_SECONDS,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &["kind"],
            alert_candidate: false,
            description: "Flektor engine recovery seconds measurement.",
        },
        MetricDescriptor {
            name: names::ENGINE_DRAINS_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["outcome"],
            alert_candidate: false,
            description: "Flektor engine drains total measurement.",
        },
        MetricDescriptor {
            name: names::ENGINE_DRAIN_SECONDS,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &[],
            alert_candidate: false,
            description: "Flektor engine drain seconds measurement.",
        },
        MetricDescriptor {
            name: names::FLOW_CONTROL_RELEASE_PENDING,
            kind: MetricKind::Gauge,
            unit: "items",
            labels: &[],
            alert_candidate: false,
            description: "Flektor flow control release pending measurement.",
        },
        MetricDescriptor {
            name: names::FLOW_CONTROL_RELEASE_AGE_SECONDS,
            kind: MetricKind::Gauge,
            unit: "seconds",
            labels: &[],
            alert_candidate: true,
            description: "Flektor flow control release age seconds measurement.",
        },
        MetricDescriptor {
            name: names::WORKFLOW_CIRCUIT_ADMISSIONS,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["result", "state"],
            alert_candidate: false,
            description: "Workflow circuit-breaker admission decisions by result and breaker state.",
        },
        MetricDescriptor {
            name: names::WORKFLOW_CIRCUIT_TRANSITIONS,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["from", "to"],
            alert_candidate: false,
            description: "Workflow circuit-breaker state transitions.",
        },
        MetricDescriptor {
            name: names::WORKFLOW_CIRCUIT_STORE_ERRORS,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: false,
            description: "Workflow circuit-breaker store failures during admission or terminal recording.",
        },
        MetricDescriptor {
            name: names::WORKFLOW_CALL_DETACHED_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["result"],
            alert_candidate: false,
            description: "Detached child workflow start outcomes by admission result.",
        },
        MetricDescriptor {
            name: names::FLOW_CONTROL_RELEASE_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["outcome"],
            alert_candidate: false,
            description: "Flektor flow control release total measurement.",
        },
        MetricDescriptor {
            name: names::FLOW_CONTROL_RELEASE_ERRORS,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: false,
            description: "Flektor flow control release errors measurement.",
        },
        MetricDescriptor {
            name: names::FLOW_CONTROL_RELEASE_LAG_SECONDS,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &[],
            alert_candidate: false,
            description: "Flektor flow control release lag seconds measurement.",
        },
        MetricDescriptor {
            name: names::EXTERNAL_RESERVATIONS_ACTIVE,
            kind: MetricKind::Gauge,
            unit: "count",
            labels: &["connector"],
            alert_candidate: false,
            description: "Active external execution reservations by bounded connector label.",
        },
        MetricDescriptor {
            name: names::EXTERNAL_OUTCOMES_UNCERTAIN_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["connector"],
            alert_candidate: false,
            description: "Uncertain external execution outcomes by bounded connector label.",
        },
        MetricDescriptor {
            name: names::DISTRIBUTED_CONTROL_OPERATIONS,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["operation", "outcome"],
            alert_candidate: false,
            description: "Flektor distributed control operations with bounded operation and outcome labels.",
        },
        MetricDescriptor {
            name: names::VISIBILITY_LAG_MS,
            kind: MetricKind::Histogram,
            unit: "milliseconds",
            labels: &[],
            alert_candidate: false,
            description: "Observed age of the oldest pending visibility index update.",
        },
        MetricDescriptor {
            name: names::VISIBILITY_PENDING_UPDATES,
            kind: MetricKind::Histogram,
            unit: "items",
            labels: &[],
            alert_candidate: false,
            description: "Observed number of pending visibility index updates.",
        },
        MetricDescriptor {
            name: names::VISIBILITY_INDEXED_ROWS,
            kind: MetricKind::Histogram,
            unit: "items",
            labels: &[],
            alert_candidate: false,
            description: "Observed number of indexed visibility rows.",
        },
        MetricDescriptor {
            name: names::VISIBILITY_REBUILT_ROWS_TOTAL,
            kind: MetricKind::Counter,
            unit: "items",
            labels: &[],
            alert_candidate: false,
            description: "Visibility rows written by journal rebuild batches.",
        },
        MetricDescriptor {
            name: names::KAFKA_QUEUE_LAG,
            kind: MetricKind::Gauge,
            unit: "messages",
            labels: &["provider"],
            alert_candidate: true,
            description: "Unread messages on the internal Kafka job queue.",
        },
        MetricDescriptor {
            name: names::KAFKA_OUTBOX_PENDING,
            kind: MetricKind::Gauge,
            unit: "messages",
            labels: &["provider"],
            alert_candidate: true,
            description: "Unpublished jobs waiting in the PostgreSQL Kafka outbox.",
        },
        MetricDescriptor {
            name: names::KAFKA_OUTBOX_OLDEST_AGE_SECONDS,
            kind: MetricKind::Gauge,
            unit: "seconds",
            labels: &["provider"],
            alert_candidate: true,
            description: "Age of the oldest unpublished PostgreSQL Kafka outbox job.",
        },
        MetricDescriptor {
            name: names::KAFKA_IN_FLIGHT,
            kind: MetricKind::Gauge,
            unit: "deliveries",
            labels: &["provider"],
            alert_candidate: true,
            description: "Jobs currently held by the Kafka internal queue consumer.",
        },
        MetricDescriptor {
            name: names::KAFKA_BROKER_HEALTH,
            kind: MetricKind::Gauge,
            unit: "boolean",
            labels: &["provider"],
            alert_candidate: true,
            description: "Kafka internal job queue broker health, where one is healthy.",
        },
        MetricDescriptor {
            name: names::KAFKA_RELAY_PUBLISHED_TOTAL,
            kind: MetricKind::Counter,
            unit: "messages",
            labels: &["provider"],
            alert_candidate: false,
            description: "Jobs successfully published by the PostgreSQL Kafka outbox relay.",
        },
        MetricDescriptor {
            name: names::KAFKA_RELAY_FAILURES_TOTAL,
            kind: MetricKind::Counter,
            unit: "failures",
            labels: &["provider"],
            alert_candidate: true,
            description: "Failed PostgreSQL Kafka outbox relay publish attempts.",
        },
        MetricDescriptor {
            name: names::KAFKA_INGRESS_ACCEPTED_TOTAL,
            kind: MetricKind::Counter,
            unit: "messages",
            labels: &["provider"],
            alert_candidate: false,
            description: "Kafka ingress messages accepted after durable receipts.",
        },
        MetricDescriptor {
            name: names::KAFKA_INGRESS_DUPLICATE_TOTAL,
            kind: MetricKind::Counter,
            unit: "messages",
            labels: &["provider"],
            alert_candidate: false,
            description: "Kafka ingress duplicate messages accepted from durable receipts.",
        },
        MetricDescriptor {
            name: names::KAFKA_INGRESS_QUARANTINED_TOTAL,
            kind: MetricKind::Counter,
            unit: "messages",
            labels: &["provider", "code"],
            alert_candidate: true,
            description: "Kafka ingress poison messages stored in durable quarantine by stable code.",
        },
        MetricDescriptor {
            name: names::KAFKA_INGRESS_LAG,
            kind: MetricKind::Gauge,
            unit: "messages",
            labels: &["provider"],
            alert_candidate: true,
            description: "Unread messages on the Kafka event ingress source.",
        },
        MetricDescriptor {
            name: names::DATA_PLANE_CDC_LAG_SECONDS,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &[],
            alert_candidate: true,
            description: "Commit age observed while reading a finite Data Plane CDC window.",
        },
        MetricDescriptor {
            name: names::DATA_PLANE_CDC_LAG_BYTES,
            kind: MetricKind::Histogram,
            unit: "bytes",
            labels: &[],
            alert_candidate: true,
            description: "WAL bytes behind the server head when reading a finite Data Plane CDC window.",
        },
        MetricDescriptor {
            name: names::MESSAGING_PUBLISH_TOTAL,
            kind: MetricKind::Counter,
            unit: "messages",
            labels: &["outcome"],
            alert_candidate: true,
            description: "Kafka messaging publish attempts by bounded outcome.",
        },
        MetricDescriptor {
            name: names::SQL_POOL_WAIT_SECONDS,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &["binding"],
            alert_candidate: false,
            description: "Time spent waiting for a SQL connection from its bounded pool.",
        },
        MetricDescriptor {
            name: names::SQL_STATEMENT_DURATION_SECONDS,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &["binding", "operation"],
            alert_candidate: false,
            description: "Elapsed time for a SQL query, execute, batch, or transaction operation.",
        },
        MetricDescriptor {
            name: names::SQL_ROWS,
            kind: MetricKind::Histogram,
            unit: "rows",
            labels: &["binding", "operation"],
            alert_candidate: false,
            description: "Rows returned by a SQL operation for a connection binding.",
        },
        MetricDescriptor {
            name: names::SQL_BYTES,
            kind: MetricKind::Histogram,
            unit: "bytes",
            labels: &["binding", "operation"],
            alert_candidate: false,
            description: "Serialized result bytes returned by a SQL operation for a binding.",
        },
        MetricDescriptor {
            name: names::S3_OBJECT_OPERATIONS_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["operation", "outcome"],
            alert_candidate: true,
            description: "S3-compatible object operations by bounded operation and outcome.",
        },
        MetricDescriptor {
            name: names::S3_UPLOAD_OBLIGATIONS_PENDING,
            kind: MetricKind::Gauge,
            unit: "items",
            labels: &[],
            alert_candidate: true,
            description: "Pending PostgreSQL-backed S3 blob upload obligations.",
        },
        MetricDescriptor {
            name: names::ARCHIVE_EXPORTS_TOTAL,
            kind: MetricKind::Counter,
            unit: "exports",
            labels: &["outcome"],
            alert_candidate: false,
            description: "Archive exports completed by bounded outcome.",
        },
        MetricDescriptor {
            name: names::ARCHIVE_BYTES_TOTAL,
            kind: MetricKind::Counter,
            unit: "bytes",
            labels: &[],
            alert_candidate: false,
            description: "Bytes written by completed archive exports.",
        },
        MetricDescriptor {
            name: names::ARCHIVE_FAILURES_TOTAL,
            kind: MetricKind::Counter,
            unit: "failures",
            labels: &[],
            alert_candidate: true,
            description: "Failed archive export operations.",
        },
        MetricDescriptor {
            name: names::ARCHIVE_PURGES_TOTAL,
            kind: MetricKind::Counter,
            unit: "purges",
            labels: &["outcome"],
            alert_candidate: false,
            description: "Archive purge commands by bounded outcome.",
        },
        MetricDescriptor {
            name: names::ARCHIVE_PURGE_BLOCKERS_TOTAL,
            kind: MetricKind::Counter,
            unit: "blockers",
            labels: &["blocker"],
            alert_candidate: false,
            description: "Archive purge blockers observed by bounded blocker type.",
        },
        MetricDescriptor {
            name: names::ARCHIVE_RESTORES_TOTAL,
            kind: MetricKind::Counter,
            unit: "restores",
            labels: &["outcome"],
            alert_candidate: false,
            description: "Archive restore commands by bounded outcome.",
        },
        MetricDescriptor {
            name: names::CACHE_PROVIDER_OPERATIONS_TOTAL,
            kind: MetricKind::Counter,
            unit: "operations",
            labels: &["operation", "outcome"],
            alert_candidate: false,
            description: "Redis cache provider operations by bounded operation and outcome.",
        },
        MetricDescriptor {
            name: names::CACHE_PROVIDER_CORRUPT_ENVELOPES_TOTAL,
            kind: MetricKind::Counter,
            unit: "envelopes",
            labels: &[],
            alert_candidate: false,
            description: "Corrupt Redis cache envelopes discarded by the provider.",
        },
        MetricDescriptor {
            name: names::HTTP_INGRESS_DELIVERIES_TOTAL,
            kind: MetricKind::Counter,
            unit: "deliveries",
            labels: &["outcome"],
            alert_candidate: false,
            description: "HTTP source deliveries accepted or deduplicated.",
        },
        MetricDescriptor {
            name: names::HTTP_INGRESS_REJECTIONS_TOTAL,
            kind: MetricKind::Counter,
            unit: "rejections",
            labels: &["code"],
            alert_candidate: false,
            description: "HTTP source delivery rejections by stable response code.",
        },
        MetricDescriptor {
            name: names::HTTP_INGRESS_REQUEST_DURATION_SECONDS,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &["outcome"],
            alert_candidate: false,
            description: "HTTP source request duration by accepted or rejected outcome.",
        },
        MetricDescriptor {
            name: names::HTTP_INGRESS_GITHUB_SIGNATURE_REJECTIONS_TOTAL,
            kind: MetricKind::Counter,
            unit: "rejections",
            labels: &["reason"],
            alert_candidate: false,
            description: "GitHub webhook signature rejections by bounded failure reason.",
        },
        MetricDescriptor {
            name: names::HTTP_INGRESS_GITHUB_EVENT_MISMATCH_TOTAL,
            kind: MetricKind::Counter,
            unit: "rejections",
            labels: &[],
            alert_candidate: false,
            description: "GitHub webhook event names that do not match their payloads.",
        },
        MetricDescriptor {
            name: names::EGRESS_PINNED_CLIENT_POOL_REUSES_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: false,
            description: "Pinned HTTP clients reused from the Host client pool.",
        },
        MetricDescriptor {
            name: names::EGRESS_PINNED_CLIENT_POOL_MISSES_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &[],
            alert_candidate: true,
            description: "Pinned HTTP clients newly built after a Host client pool miss.",
        },
        MetricDescriptor {
            name: names::NODE_CACHE_TOTAL,
            kind: MetricKind::Counter,
            unit: "count",
            labels: &["result"],
            alert_candidate: false,
            description: "Node result cache lookups by bounded result classification.",
        },
        MetricDescriptor {
            name: names::NODE_CACHE_LOOKUP_SECONDS,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &[],
            alert_candidate: false,
            description: "Elapsed time spent looking up a node result in the cache.",
        },
        MetricDescriptor {
            name: names::HTTP_BINDING_EGRESS_PIN_MISSES_TOTAL,
            kind: MetricKind::Counter,
            unit: "misses",
            labels: &["binding"],
            alert_candidate: true,
            description: "HTTP connector egress pin misses by hashed resource binding.",
        },
        MetricDescriptor {
            name: names::HTTP_EGRESS_PIN_MISSES_TOTAL,
            kind: MetricKind::Counter,
            unit: "misses",
            labels: &[],
            alert_candidate: true,
            description: "HTTP connector egress pin misses across all bindings.",
        },
        MetricDescriptor {
            name: names::HTTP_REQUESTS_TOTAL,
            kind: MetricKind::Counter,
            unit: "requests",
            labels: &["binding", "status_class"],
            alert_candidate: false,
            description: "HTTP connector requests by hashed resource binding and status class.",
        },
        MetricDescriptor {
            name: names::HTTP_REQUEST_BYTES_TOTAL,
            kind: MetricKind::Counter,
            unit: "bytes",
            labels: &["binding"],
            alert_candidate: false,
            description: "HTTP connector request body bytes by hashed resource binding.",
        },
        MetricDescriptor {
            name: names::HTTP_RETRY_HINTS_TOTAL,
            kind: MetricKind::Counter,
            unit: "hints",
            labels: &["binding"],
            alert_candidate: false,
            description: "HTTP responses indicating a retry by hashed resource binding.",
        },
        MetricDescriptor {
            name: names::HTTP_REDIRECTS_TOTAL,
            kind: MetricKind::Counter,
            unit: "redirects",
            labels: &["binding", "cross_origin"],
            alert_candidate: false,
            description: "HTTP redirects by hashed resource binding and origin classification.",
        },
        MetricDescriptor {
            name: names::HTTP_REQUEST_DURATION_SECONDS,
            kind: MetricKind::Histogram,
            unit: "seconds",
            labels: &["binding", "status_class"],
            alert_candidate: false,
            description: "HTTP request duration by hashed resource binding.",
        },
        MetricDescriptor {
            name: names::HTTP_RESPONSE_BYTES_TOTAL,
            kind: MetricKind::Counter,
            unit: "bytes",
            labels: &["binding"],
            alert_candidate: false,
            description: "HTTP response body bytes by hashed resource binding.",
        },
        MetricDescriptor {
            name: names::CACHE_PROVIDER_CONFLICTS_TOTAL,
            kind: MetricKind::Counter,
            unit: "conflicts",
            labels: &[],
            alert_candidate: true,
            description: "Redis cache write conflicts across all bindings.",
        },
        MetricDescriptor {
            name: names::CACHE_PROVIDER_BATCH_SIZE,
            kind: MetricKind::Histogram,
            unit: "items",
            labels: &["operation"],
            alert_candidate: false,
            description: "Redis cache batch item counts by bounded operation.",
        },
    ];

    #[must_use]
    pub fn get(name: &str) -> Option<&'static MetricDescriptor> {
        Self::ALL.iter().find(|descriptor| descriptor.name == name)
    }

    pub fn names() -> impl Iterator<Item = &'static str> {
        Self::ALL.iter().map(|descriptor| descriptor.name)
    }

    pub fn allows_label(name: &str, label: &str) -> bool {
        Self::get(name).is_some_and(|descriptor| descriptor.labels.contains(&label))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;
    use std::env;
    use std::fs;
    use std::path::PathBuf;

    use serde_json::{Value, json};

    use super::{MetricCatalog, MetricKind, TelemetryAttributeCatalog, TelemetryAttributeClass};
    use crate::telemetry::SpanKind;
    use crate::telemetry::metrics::names;

    const ALERTS_SOURCE: &str = include_str!("../../../../docs/operations/alerts.yml");
    const RUNBOOKS_SOURCE: &str = include_str!("../../../../docs/operations/runbooks.md");
    const SNAPSHOT_RELATIVE_PATH: &str = "contracts/1.0.0/fixtures/observability-snapshot.json";
    const SNAPSHOT_SOURCE: &str =
        include_str!("../../../../contracts/1.0.0/fixtures/observability-snapshot.json");

    struct ObservabilitySnapshot;

    impl ObservabilitySnapshot {
        fn path() -> PathBuf {
            let current_directory = env::current_dir().expect("test working directory");
            for directory in current_directory.ancestors() {
                let source_path = directory.join(SNAPSHOT_RELATIVE_PATH);
                if source_path.exists() {
                    return source_path;
                }
                let resource_path = directory.join("resources").join(SNAPSHOT_RELATIVE_PATH);
                if resource_path.exists() {
                    return resource_path;
                }
            }
            current_directory
                .join("resources")
                .join(SNAPSHOT_RELATIVE_PATH)
        }

        fn render() -> Value {
            let mut metrics = MetricCatalog::ALL
                .iter()
                .map(|descriptor| {
                    let mut labels = descriptor.labels.to_vec();
                    labels.sort_unstable();
                    json!({
                        "name": descriptor.name,
                        "kind": descriptor.kind.as_str(),
                        "unit": descriptor.unit,
                        "labelKeys": labels,
                    })
                })
                .collect::<Vec<_>>();
            metrics.sort_by(|left, right| left["name"].as_str().cmp(&right["name"].as_str()));
            let mut attributes = TelemetryAttributeCatalog::ALL
                .iter()
                .map(|descriptor| {
                    json!({
                        "key": descriptor.key,
                        "class": match descriptor.class {
                            TelemetryAttributeClass::LowCardinality => "low_cardinality",
                            TelemetryAttributeClass::CorrelationIdentifier => "correlation_identifier",
                            TelemetryAttributeClass::Forbidden => "forbidden",
                        },
                        "spans": descriptor.spans,
                        "events": descriptor.events,
                        "metricLabels": descriptor.metric_labels,
                    })
                })
                .collect::<Vec<_>>();
            attributes.sort_by(|left, right| left["key"].as_str().cmp(&right["key"].as_str()));
            let span_kinds = SpanKind::ALL.map(SpanKind::as_str);
            let mut snapshot = json!({
                "contractVersion": "1.0.0",
                "metrics": metrics,
                "spanKinds": span_kinds,
                "traceAttributes": attributes,
            });
            if let Ok(existing) = fs::read(Self::path())
                && let Ok(existing) = serde_json::from_slice::<Value>(&existing)
                && let Some(reference_workflow) = existing.get("referenceWorkflow")
            {
                snapshot["referenceWorkflow"] = reference_workflow.clone();
            }
            snapshot
        }

        fn write_if_requested(snapshot: &Value) -> bool {
            if matches!(
                env::var("UPDATE_OBSERVABILITY_SNAPSHOT").as_deref(),
                Ok("1")
            ) {
                let rendered = serde_json::to_string_pretty(snapshot).expect("snapshot JSON");
                fs::write(Self::path(), format!("{rendered}\n")).expect("write snapshot");
                true
            } else {
                false
            }
        }

        fn expected() -> Value {
            serde_json::from_str(SNAPSHOT_SOURCE).expect("observability snapshot parses")
        }

        fn matches(expected: &Value, actual: &Value) -> bool {
            expected == actual
        }
    }

    #[test]
    fn catalog_names_equal_the_names_all_list_without_duplicates() {
        // Arrange
        let catalog_names = MetricCatalog::names().collect::<Vec<_>>();

        // Act
        let unique_names = catalog_names.iter().copied().collect::<HashSet<_>>();

        // Assert
        assert_eq!(catalog_names, names::ALL);
        assert_eq!(unique_names.len(), catalog_names.len());
    }

    #[test]
    fn trace_attribute_catalog_has_unique_keys_and_restricts_correlation_identifiers() {
        // Arrange
        let descriptors = TelemetryAttributeCatalog::ALL;

        // Act
        let keys = descriptors
            .iter()
            .map(|descriptor| descriptor.key)
            .collect::<HashSet<_>>();

        // Assert
        assert_eq!(keys.len(), descriptors.len());
        for key in ["execution_id", "run_id", "node_id"] {
            let descriptor = TelemetryAttributeCatalog::get(key).expect("correlation attribute");
            assert_eq!(
                descriptor.class,
                TelemetryAttributeClass::CorrelationIdentifier
            );
            assert!(descriptor.spans);
            assert!(!descriptor.events);
            assert!(!descriptor.metric_labels);
        }
        let workflow_id = TelemetryAttributeCatalog::get("workflow_id").expect("workflow id");
        assert!(workflow_id.metric_labels);
        assert_eq!(
            TelemetryAttributeCatalog::get("correlation_id")
                .expect("forbidden event correlation")
                .class,
            TelemetryAttributeClass::Forbidden
        );
    }

    #[test]
    fn descriptors_reject_unregistered_identifier_labels() {
        // Arrange
        let identifiers = [
            "execution_id",
            "run_id",
            "request_id",
            "node_id",
            "tenant",
            "owner_id",
            "idempotency_key",
        ];

        // Act
        let allowed = MetricCatalog::ALL.iter().all(|descriptor| {
            identifiers
                .iter()
                .all(|label| !descriptor.labels.contains(label))
        });

        // Assert
        assert!(allowed);
    }

    #[test]
    fn descriptors_have_units_descriptions_and_unique_allowed_labels() {
        // Arrange
        let descriptors = MetricCatalog::ALL;

        // Act
        let valid = descriptors.iter().all(|descriptor| {
            let labels = descriptor.labels.iter().copied().collect::<HashSet<_>>();
            descriptor.name.starts_with("flektor_")
                && !descriptor.unit.is_empty()
                && !descriptor.description.is_empty()
                && labels.len() == descriptor.labels.len()
        });

        // Assert
        assert!(valid);
    }

    #[test]
    fn host_state_metrics_are_low_cardinality_gauges() {
        // Arrange
        let host_metrics = [names::HOST_LIFECYCLE_STATE, names::HOST_ADMISSION_STATE];

        // Act
        let descriptors = host_metrics.map(|name| {
            MetricCatalog::ALL
                .iter()
                .find(|descriptor| descriptor.name == name)
        });

        // Assert
        assert!(descriptors.into_iter().all(|descriptor| {
            descriptor.is_some_and(|item| item.kind == MetricKind::Gauge && item.labels.is_empty())
        }));
    }

    #[test]
    fn messaging_publish_metric_uses_a_fixed_outcome_label() {
        // Arrange
        let descriptor = MetricCatalog::ALL
            .iter()
            .find(|descriptor| descriptor.name == names::MESSAGING_PUBLISH_TOTAL);

        // Act
        let is_bounded_counter = descriptor.is_some_and(|item| {
            item.kind == MetricKind::Counter
                && item.unit == "messages"
                && item.labels == ["outcome"]
        });

        // Assert
        assert!(is_bounded_counter);
    }

    #[test]
    fn sql_operation_metrics_use_only_binding_and_operation_labels() {
        // Arrange
        let expected = [
            (
                names::SQL_POOL_WAIT_SECONDS,
                MetricKind::Histogram,
                &["binding"][..],
            ),
            (
                names::SQL_STATEMENT_DURATION_SECONDS,
                MetricKind::Histogram,
                &["binding", "operation"][..],
            ),
            (
                names::SQL_ROWS,
                MetricKind::Histogram,
                &["binding", "operation"][..],
            ),
            (
                names::SQL_BYTES,
                MetricKind::Histogram,
                &["binding", "operation"][..],
            ),
        ];

        // Act
        let registered = expected.map(|(name, kind, labels)| {
            MetricCatalog::get(name)
                .is_some_and(|descriptor| descriptor.kind == kind && descriptor.labels == labels)
        });

        // Assert
        assert!(registered.into_iter().all(|is_registered| is_registered));
    }

    #[test]
    fn engine_lease_recoveries_are_a_counter_without_labels() {
        // Arrange
        let descriptor = MetricCatalog::get(names::ENGINE_LEASE_RECOVERIES_TOTAL)
            .expect("engine lease recovery counter");

        // Act
        let (kind, labels) = (descriptor.kind, descriptor.labels);

        // Assert
        assert_eq!(kind, MetricKind::Counter);
        assert!(labels.is_empty());
    }

    #[test]
    fn node_claim_reclaims_are_a_counter_without_labels() {
        // Arrange
        let descriptor = MetricCatalog::get(names::NODE_CLAIM_RECLAIMS_TOTAL)
            .expect("node claim reclaim counter");

        // Act
        let (kind, labels) = (descriptor.kind, descriptor.labels);

        // Assert
        assert_eq!(kind, MetricKind::Counter);
        assert_eq!(descriptor.unit, "count");
        assert!(labels.is_empty());
    }

    #[test]
    fn batch_recovery_metrics_use_only_bounded_labels() {
        // Arrange
        let expected = [
            (
                names::BATCH_RECOVERY_ITEMS_TOTAL,
                MetricKind::Counter,
                &["outcome"][..],
            ),
            (
                names::BATCH_RECOVERY_TRANSITIONS_TOTAL,
                MetricKind::Counter,
                &["transition"][..],
            ),
            (
                names::BATCH_RECOVERY_ACTIVE_BATCHES,
                MetricKind::Gauge,
                &[][..],
            ),
            (names::BATCH_RECOVERY_IN_FLIGHT, MetricKind::Gauge, &[][..]),
            (
                names::BATCH_RECOVERY_DURATION_SECONDS,
                MetricKind::Histogram,
                &[][..],
            ),
        ];

        // Act
        let descriptors = expected.map(|(name, _, _)| MetricCatalog::get(name));

        // Assert
        for ((name, kind, labels), descriptor) in expected.into_iter().zip(descriptors) {
            let descriptor = descriptor.expect("batch recovery metric descriptor");
            assert_eq!(descriptor.kind, kind, "{name}");
            assert_eq!(descriptor.labels, labels, "{name}");
        }
    }

    #[test]
    fn external_execution_metrics_use_bounded_connector_labels() {
        // Arrange
        let expected = [
            (
                names::EXTERNAL_RESERVATIONS_ACTIVE,
                MetricKind::Gauge,
                &["connector"][..],
            ),
            (
                names::EXTERNAL_OUTCOMES_UNCERTAIN_TOTAL,
                MetricKind::Counter,
                &["connector"][..],
            ),
        ];

        // Act
        let registered = expected.map(|(name, kind, labels)| {
            MetricCatalog::get(name)
                .is_some_and(|descriptor| descriptor.kind == kind && descriptor.labels == labels)
        });

        // Assert
        assert!(registered.into_iter().all(|is_registered| is_registered));
    }

    #[test]
    fn host_admission_and_drain_metrics_have_bounded_contracts() {
        // Arrange
        let expected = [
            (
                names::HOST_ADMISSION_PAUSED_SECONDS,
                MetricKind::Gauge,
                &[][..],
            ),
            (
                names::HOST_ADMISSION_REJECTIONS_TOTAL,
                MetricKind::Counter,
                &[][..],
            ),
            (names::HOST_DRAIN_TOTAL, MetricKind::Counter, &["phase"][..]),
            (
                names::HOST_DRAIN_DURATION_SECONDS,
                MetricKind::Histogram,
                &[][..],
            ),
        ];

        // Act
        let registered = expected.map(|(name, kind, labels)| {
            MetricCatalog::ALL
                .iter()
                .find(|descriptor| descriptor.name == name)
                .is_some_and(|descriptor| descriptor.kind == kind && descriptor.labels == labels)
        });

        // Assert
        assert!(registered.into_iter().all(|is_registered| is_registered));
    }

    #[test]
    fn worker_credit_stall_metrics_use_only_the_queue_class_label() {
        // Arrange
        let expected = [
            (
                names::WORKER_STREAM_CREDIT_STALLED,
                MetricKind::Gauge,
                &["queue_class"][..],
            ),
            (
                names::WORKER_STREAM_CREDIT_STALL_SECONDS,
                MetricKind::Histogram,
                &["queue_class"][..],
            ),
        ];

        // Act
        let registered = expected.map(|(name, kind, labels)| {
            MetricCatalog::get(name)
                .is_some_and(|descriptor| descriptor.kind == kind && descriptor.labels == labels)
        });

        // Assert
        assert!(registered.into_iter().all(|is_registered| is_registered));
    }

    #[test]
    fn kafka_metrics_use_only_the_fixed_provider_label() {
        // Arrange
        let kafka_metrics = [
            names::KAFKA_QUEUE_LAG,
            names::KAFKA_OUTBOX_PENDING,
            names::KAFKA_OUTBOX_OLDEST_AGE_SECONDS,
            names::KAFKA_IN_FLIGHT,
            names::KAFKA_BROKER_HEALTH,
            names::KAFKA_RELAY_PUBLISHED_TOTAL,
            names::KAFKA_RELAY_FAILURES_TOTAL,
            names::KAFKA_INGRESS_ACCEPTED_TOTAL,
            names::KAFKA_INGRESS_DUPLICATE_TOTAL,
            names::KAFKA_INGRESS_LAG,
        ];

        // Act
        let bounded = kafka_metrics.into_iter().all(|name| {
            MetricCatalog::get(name).is_some_and(|descriptor| descriptor.labels == ["provider"])
        });

        // Assert
        assert!(bounded);
    }

    #[test]
    fn kafka_ingress_quarantine_metric_uses_a_bounded_code_label() {
        // Arrange
        let descriptor = MetricCatalog::get(names::KAFKA_INGRESS_QUARANTINED_TOTAL)
            .expect("Kafka ingress quarantine metric");

        // Act
        let labels = descriptor.labels;

        // Assert
        assert_eq!(labels, ["provider", "code"]);
    }

    #[test]
    fn data_plane_cdc_lag_metrics_are_cataloged_without_dynamic_labels() {
        // Arrange
        let expected = [
            (names::DATA_PLANE_CDC_LAG_SECONDS, "seconds"),
            (names::DATA_PLANE_CDC_LAG_BYTES, "bytes"),
        ];

        // Act
        let valid = expected.into_iter().all(|(name, unit)| {
            MetricCatalog::get(name).is_some_and(|descriptor| {
                descriptor.kind == MetricKind::Histogram
                    && descriptor.unit == unit
                    && descriptor.labels.is_empty()
                    && descriptor.alert_candidate
            })
        });

        // Assert
        assert!(valid);
    }

    #[test]
    fn s3_metrics_expose_only_bounded_operation_outcome_and_pending_depth() {
        // Arrange
        let operations = MetricCatalog::get(names::S3_OBJECT_OPERATIONS_TOTAL)
            .expect("S3 object operation metric");
        let pending = MetricCatalog::get(names::S3_UPLOAD_OBLIGATIONS_PENDING)
            .expect("S3 pending upload metric");

        // Act
        let labels_are_bounded =
            operations.labels == ["operation", "outcome"] && pending.labels.is_empty();

        // Assert
        assert!(labels_are_bounded);
    }

    #[test]
    fn github_signature_rejections_have_a_bounded_reason_label() {
        // Arrange
        let descriptor = MetricCatalog::get(names::HTTP_INGRESS_GITHUB_SIGNATURE_REJECTIONS_TOTAL)
            .expect("GitHub signature rejection metric");

        // Act
        let labels = descriptor.labels;

        // Assert
        assert_eq!(descriptor.kind, MetricKind::Counter);
        assert_eq!(labels, ["reason"]);
    }

    #[test]
    fn metric_and_span_contracts_match_the_observability_snapshot() {
        // Arrange
        let expected_snapshot = ObservabilitySnapshot::expected();
        let path = ObservabilitySnapshot::path();

        // Act
        let actual = ObservabilitySnapshot::render();
        let updated = ObservabilitySnapshot::write_if_requested(&actual);

        // Assert
        assert!(path.exists());
        assert!(ObservabilitySnapshot::matches(
            if updated { &actual } else { &expected_snapshot },
            &actual
        ));
    }

    #[test]
    fn renamed_metric_fails_the_snapshot_comparison() {
        // Arrange
        let expected_snapshot = ObservabilitySnapshot::expected();
        let mut renamed_snapshot = ObservabilitySnapshot::render();
        renamed_snapshot["metrics"][0]["name"] = json!("flektor_renamed_metric");

        // Act
        let matches = ObservabilitySnapshot::matches(&expected_snapshot, &renamed_snapshot);

        // Assert
        assert!(!matches);
    }

    #[test]
    fn alert_rules_and_runbooks_only_cite_cataloged_metrics() {
        fn metric_references(document: &str) -> Vec<&str> {
            let non_metric_resources = ["flektor_blob_upload_outbox", "flektor_blob_refs"];
            document
                .split(|character: char| !character.is_ascii_alphanumeric() && character != '_')
                .filter(|token| token.starts_with("flektor_"))
                .filter(|token| !non_metric_resources.contains(token))
                .collect()
        }

        fn catalog_name(name: &str) -> &str {
            name.strip_suffix("_count")
                .or_else(|| name.strip_suffix("_sum"))
                .or_else(|| name.strip_suffix("_bucket"))
                .unwrap_or(name)
        }

        // Arrange
        let alert_references = metric_references(ALERTS_SOURCE);
        let runbook_references = metric_references(RUNBOOKS_SOURCE);

        // Act
        let cataloged_alerts = alert_references.iter().all(|name| {
            MetricCatalog::get(catalog_name(name)).is_some_and(|descriptor| {
                descriptor.alert_candidate
                    && (catalog_name(name) == *name || descriptor.kind == MetricKind::Histogram)
            })
        });
        let uncataloged_runbooks = runbook_references
            .iter()
            .filter(|name| MetricCatalog::get(catalog_name(name)).is_none())
            .collect::<Vec<_>>();

        // Assert
        assert!(!alert_references.is_empty() || !runbook_references.is_empty());
        assert!(
            cataloged_alerts,
            "alert rules contain an unregistered or non-alert metric reference"
        );
        assert!(
            uncataloged_runbooks.is_empty(),
            "runbooks contain unregistered metric references: {uncataloged_runbooks:?}"
        );
    }
}
