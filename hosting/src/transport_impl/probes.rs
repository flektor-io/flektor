//! Lifecycle-based liveness and readiness projections for Host protocols.

use crate::contracts::host::{
    HostLifecycleState, HostReadiness, HostReadinessHandle, ListenerConnectionBudget,
    ReadinessReason,
};
use crate::transport_impl::EngineHealth;

#[derive(Clone, Debug, PartialEq, Eq)]
/// The result of evaluating one Host probe.
pub enum ProbeStatus {
    Ok,
    NotReady(Vec<ReadinessReason>),
    Shutdown,
}

impl ProbeStatus {
    /// Returns only the fixed reason codes associated with a not-ready result.
    pub fn reason_codes(&self) -> Vec<&'static str> {
        match self {
            Self::NotReady(reasons) => reasons.iter().map(|reason| reason.code()).collect(),
            Self::Ok | Self::Shutdown => Vec::new(),
        }
    }
}

#[derive(Clone)]
/// Shares one Host readiness snapshot across HTTP and engine health adapters.
pub struct HostProbes {
    readiness: HostReadinessHandle,
}

impl HostProbes {
    /// Creates a probe adapter backed by the Host lifecycle handle.
    #[must_use]
    pub fn new(readiness: HostReadinessHandle) -> Self {
        Self { readiness }
    }

    #[must_use]
    pub fn with_listener_budgets(mut self, budgets: Vec<ListenerConnectionBudget>) -> Self {
        self.readiness = self.readiness.with_listener_budgets(budgets);
        self
    }

    pub fn readiness_handle(&self) -> &HostReadinessHandle {
        &self.readiness
    }

    /// Returns whether the Host process should remain alive.
    pub async fn live(&self) -> ProbeStatus {
        if self.readiness.lifecycle_state() == HostLifecycleState::Shutdown {
            ProbeStatus::Shutdown
        } else {
            ProbeStatus::Ok
        }
    }

    /// Returns readiness from lifecycle, admission diagnostics, and resource health.
    pub async fn ready(&self) -> ProbeStatus {
        let readiness = self.readiness.readiness().await;
        ProbeStatus::from(&readiness)
    }

    /// Maps the shared readiness snapshot to the engine health contract.
    pub async fn engine_health(&self, version: impl Into<String>) -> EngineHealth {
        let readiness = self.readiness.readiness().await;
        let reasons = readiness.reasons();
        let message = (!reasons.is_empty()).then(|| {
            reasons
                .iter()
                .map(|reason| reason.code())
                .collect::<Vec<_>>()
                .join(",")
        });
        EngineHealth {
            status: if readiness.ready {
                "healthy".into()
            } else {
                "not_ready".into()
            },
            version: version.into(),
            message,
        }
    }
}

impl From<&HostReadiness> for ProbeStatus {
    fn from(readiness: &HostReadiness) -> Self {
        if readiness.lifecycle == HostLifecycleState::Shutdown {
            Self::Shutdown
        } else if readiness.ready {
            Self::Ok
        } else {
            Self::NotReady(readiness.reasons())
        }
    }
}
