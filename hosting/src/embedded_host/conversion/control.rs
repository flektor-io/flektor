use super::core_error;
use crate::engine_core::internal::ControlScope;
use crate::protocol_impl::control::ControlError;
use crate::protocol_impl::embedded_host::{CoreExecutionRef, pb};

pub fn control_scope(scope: Option<pb::Scope>) -> Result<ControlScope, ControlError> {
    let scope = scope.ok_or_else(|| ControlError::invalid("scope is required"))?;
    Ok(ControlScope {
        organization: scope.organization,
        namespace: scope.project,
        environment: scope.environment,
    })
}

pub fn execution_ref(
    execution: Option<pb::ExecutionRef>,
) -> Result<CoreExecutionRef, ControlError> {
    let execution = execution.ok_or_else(|| ControlError::invalid("execution is required"))?;
    CoreExecutionRef::new(execution.execution_id, execution.run_id).map_err(core_error)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::protocol_impl::control::ControlErrorCode;

    #[test]
    fn missing_scope_keeps_the_control_boundary_error() {
        let error = control_scope(None).expect_err("scope is required");

        assert_eq!(error.code, ControlErrorCode::InvalidArgument);
        assert_eq!(error.message, "scope is required");
    }

    #[test]
    fn scope_conversion_preserves_organization_project_and_environment() {
        let scope = control_scope(Some(pb::Scope {
            organization: "acme".into(),
            project: "payments".into(),
            environment: "production".into(),
        }))
        .expect("scope conversion");

        assert_eq!(scope.organization, "acme");
        assert_eq!(scope.namespace, "payments");
        assert_eq!(scope.environment, "production");
    }

    #[test]
    fn missing_execution_keeps_the_control_boundary_error() {
        let error = execution_ref(None).expect_err("execution is required");

        assert_eq!(error.code, ControlErrorCode::InvalidArgument);
        assert_eq!(error.message, "execution is required");
    }

    #[test]
    fn execution_conversion_preserves_both_identifiers() {
        let execution = execution_ref(Some(pb::ExecutionRef {
            execution_id: "execution-1".into(),
            run_id: "run-1".into(),
        }))
        .expect("execution conversion");

        assert_eq!(execution.execution_id.as_ref(), "execution-1");
        assert_eq!(execution.run_id.as_ref(), "run-1");
    }
}
