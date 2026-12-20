use super::EmbeddedControlHost;
use crate::domain::error::CoreError;
use crate::domain::error::ErrorPhase;
use crate::domain::workflow::WorkflowDocument;
use crate::engine_core::host::{HostDiagnostic, HostDiagnosticCode};
use crate::engine_core::internal::FlektorRuntime;
use crate::protocol_impl::control::ControlError;

impl EmbeddedControlHost {
    pub(super) fn check_graph_admission(
        &self,
        runtime: &FlektorRuntime,
        document: &WorkflowDocument,
    ) -> Result<(), ControlError> {
        if !self.require_graph_admission {
            return Ok(());
        }
        if let Some(diagnostic) = runtime.host().admission(document).into_iter().next() {
            return Err(admission_error(diagnostic));
        }
        Ok(())
    }
}

fn admission_error(diagnostic: HostDiagnostic) -> ControlError {
    let error = match diagnostic.code {
        HostDiagnosticCode::UnknownOperation => CoreError::OperatorUnavailable {
            kind: diagnostic.selector,
        },
        HostDiagnosticCode::MissingPort => CoreError::AdapterNotConfigured {
            adapter: diagnostic.selector,
        },
        HostDiagnosticCode::PermissionDenied => CoreError::AuthorizationDenied {
            permission: diagnostic.selector,
            decision_id: "connector-admission".into(),
        },
        _ => CoreError::PolicyRejected {
            reason: diagnostic.message,
        },
    };
    ControlError::from_core(&error, ErrorPhase::Planning)
}

#[cfg(test)]
#[path = "graph_admission_tests.rs"]
mod tests;
