use serde::{Deserialize, Serialize};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HostDiagnosticCode {
    AdmissionPaused,
    BacklogWarning,
    Maintenance,
    MissingPort,
    UnboundProfile,
    UnboundQueue,
    UnsatisfiablePlacement,
    UnknownOperation,
    MissingExecutionStore,
    MissingJobQueue,
    MissingJobConsumer,
    MissingEngineMembership,
    MembershipLost,
    AuthorityUnreachable,
    MissingStateStore,
    InsufficientPersistenceCapability,
    ProfileCapabilityMissing,
    ProfileVersionIncompatible,
    UnhealthyResource,
    MissingService,
    PackageDescriptorConflict,
    MetricsBudgetExceeded,
    MetricsOpenValuesDenied,
    MetricsSourceForbidden,
    MetricsNodeLabelInvalid,
    MetricsDescriptorConflict,
    PermissionDenied,
    PanicStrategyAbort,
}

impl HostDiagnosticCode {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::AdmissionPaused => "admission_paused",
            Self::BacklogWarning => "backlog_warning",
            Self::Maintenance => "maintenance",
            Self::MissingPort => "missing_port",
            Self::UnboundProfile => "unbound_profile",
            Self::UnboundQueue => "unbound_queue",
            Self::UnsatisfiablePlacement => "unsatisfiable_placement",
            Self::UnknownOperation => "unknown_operation",
            Self::MissingExecutionStore => "missing_execution_store",
            Self::MissingJobQueue => "missing_job_queue",
            Self::MissingJobConsumer => "missing_job_consumer",
            Self::MissingEngineMembership => "missing_engine_membership",
            Self::MembershipLost => "membership_lost",
            Self::AuthorityUnreachable => "authority_unreachable",
            Self::MissingStateStore => "missing_state_store",
            Self::InsufficientPersistenceCapability => "insufficient_persistence_capability",
            Self::ProfileCapabilityMissing => "profile_capability_missing",
            Self::ProfileVersionIncompatible => "profile_version_incompatible",
            Self::UnhealthyResource => "unhealthy_resource",
            Self::MissingService => "missing_service",
            Self::PackageDescriptorConflict => "package_descriptor_conflict",
            Self::MetricsBudgetExceeded => "METRICS_BUDGET_EXCEEDED",
            Self::MetricsOpenValuesDenied => "METRICS_OPEN_VALUES_DENIED",
            Self::MetricsSourceForbidden => "METRICS_SOURCE_FORBIDDEN",
            Self::MetricsNodeLabelInvalid => "METRICS_NODE_LABEL_INVALID",
            Self::MetricsDescriptorConflict => "METRICS_DESCRIPTOR_CONFLICT",
            Self::PermissionDenied => "permission_denied",
            Self::PanicStrategyAbort => "panic_strategy_abort",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct HostDiagnostic {
    pub code: HostDiagnosticCode,
    pub selector: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub binding: Option<String>,
    pub message: String,
}

impl HostDiagnostic {
    pub fn new(
        code: HostDiagnosticCode,
        selector: impl Into<String>,
        binding: Option<String>,
        message: impl Into<String>,
    ) -> Self {
        Self {
            code,
            selector: selector.into(),
            binding,
            message: message.into(),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DiagnosticSeverity {
    Info,
    Warning,
    Error,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ReadinessDiagnostic {
    pub severity: DiagnosticSeverity,
    pub code: HostDiagnosticCode,
    pub component: String,
    pub selector: String,
    pub message: String,
    pub remediation: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub package_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operator_kind: Option<String>,
}

impl ReadinessDiagnostic {
    pub fn error(
        code: HostDiagnosticCode,
        component: impl Into<String>,
        selector: impl Into<String>,
        message: impl Into<String>,
        remediation: impl Into<String>,
    ) -> Self {
        Self {
            severity: DiagnosticSeverity::Error,
            code,
            component: component.into(),
            selector: selector.into(),
            message: message.into(),
            remediation: remediation.into(),
            package_id: None,
            operator_kind: None,
        }
    }

    pub fn warning(
        code: HostDiagnosticCode,
        component: impl Into<String>,
        selector: impl Into<String>,
        message: impl Into<String>,
        remediation: impl Into<String>,
    ) -> Self {
        Self {
            severity: DiagnosticSeverity::Warning,
            code,
            component: component.into(),
            selector: selector.into(),
            message: message.into(),
            remediation: remediation.into(),
            package_id: None,
            operator_kind: None,
        }
    }
}

impl From<HostDiagnostic> for ReadinessDiagnostic {
    fn from(diagnostic: HostDiagnostic) -> Self {
        let remediation = match diagnostic.code {
            HostDiagnosticCode::MissingPort => "bind the required runtime port",
            HostDiagnosticCode::UnboundProfile => "bind the selected runtime profile",
            HostDiagnosticCode::UnboundQueue => "bind a lane for the selected queue",
            HostDiagnosticCode::UnsatisfiablePlacement => "add a compatible worker binding",
            HostDiagnosticCode::UnknownOperation => "install or bind the operation package",
            _ => "review the host configuration",
        };
        Self::error(
            diagnostic.code,
            "workflow-admission",
            diagnostic.selector,
            diagnostic.message,
            remediation,
        )
    }
}
