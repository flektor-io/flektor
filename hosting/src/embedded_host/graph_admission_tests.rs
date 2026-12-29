use super::admission_error;
use crate::domain::error::ErrorPhase;
use crate::engine_core::host::{HostDiagnostic, HostDiagnosticCode};

#[test]
fn connector_profile_admission_preserves_operator_port_permission_and_policy_errors() {
    for (diagnostic, expected) in [
        (HostDiagnosticCode::UnknownOperation, "OPERATOR_UNAVAILABLE"),
        (HostDiagnosticCode::MissingPort, "ADAPTER_NOT_CONFIGURED"),
        (HostDiagnosticCode::PermissionDenied, "AUTHORIZATION_DENIED"),
        (HostDiagnosticCode::UnboundProfile, "POLICY_REJECTED"),
    ] {
        let error = admission_error(HostDiagnostic::new(
            diagnostic,
            "selected-resource",
            None,
            "resource is unavailable",
        ));
        assert_eq!(error.envelope.code.as_str(), expected);
        assert_eq!(error.envelope.phase, ErrorPhase::Planning);
    }
}
