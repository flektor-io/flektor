use flektor_host::host::{
    ExecutionHandle, FlektorRuntime, HostBuilder, HostConfig, HostDiagnostic, HostError,
    HostLifecycleState, HostMode, OperationKind, RuntimeConfig, RuntimeProfile, WorkflowSource,
};

#[test]
fn prelude_exposes_the_public_facade_surface() {
    let _builder = HostBuilder::new();
    let _runtime = RuntimeConfig::test();
    let _workflow: Option<WorkflowSource> = None;
    let _execution: Option<ExecutionHandle> = None;
    let _diagnostic: Option<HostDiagnostic> = None;
    let _config: HostConfig = HostConfig::default();
    let _profile = RuntimeProfile::Test;
    let _lifecycle = HostLifecycleState::Built;
    let _mode = HostMode::Production;
    let _operation = OperationKind::Endpoint(String::new());
    let _error: Option<HostError> = None;
    let _runtime_handle: Option<FlektorRuntime> = None;
}
