#[cfg(any(
    feature = "testing",
    feature = "plugin-host",
    feature = "plugins",
    feature = "plugin-manager",
    feature = "protocol"
))]
use std::any::type_name as AnyTypeName;
#[cfg(feature = "protocol")]
use std::collections::BTreeSet;

#[cfg(feature = "plugin-host")]
use flektor_host::plugin_host::HostCapabilityProvider;
#[cfg(feature = "plugin-manager")]
use flektor_host::plugin_manager::PluginIndex;
#[cfg(feature = "plugins")]
use flektor_sdk::plugins::api::JsonObject;
#[cfg(feature = "testing")]
use flektor_sdk::testing::{Handler, TestClock, TestSession};
#[cfg(feature = "protocol")]
use flektor_sdk::{
    Activations, ControlAction, Diagnostics, Events, ExecutionHandle, Executions, Flektor, Plugins,
    ScopedFlektor, StartOptions, WorkflowTarget, Workflows,
};
use flektor_sdk::{Condition, NodeBuilder, Workflow, all, any};
#[cfg(feature = "protocol")]
use serde_json::Value;

#[test]
fn everyday_authoring_uses_the_crate_root() {
    let mut workflow = Workflow::create("public-surface");
    let _node: NodeBuilder<'_> = workflow.node("core.mapping");
    let _condition: Condition = all(vec![any(vec![])]);
    let _built = workflow.build();
    let _parsed = Workflow::parse(
        br#"{"apiVersion":"1.0.0","workflow":{"id":"public-surface","entry":[]},"nodes":[]}"#,
    );
}

#[test]
#[cfg(feature = "testing")]
fn testing_helpers_remain_available_by_named_module() {
    let _clock_type = AnyTypeName::<TestClock>();
    let _handler_type = AnyTypeName::<Handler>();
    let _session_type = AnyTypeName::<TestSession>();
}

#[test]
#[cfg(feature = "plugin-host")]
fn plugin_host_feature_exposes_its_named_module_alone() {
    let _host_type = AnyTypeName::<dyn HostCapabilityProvider>();
}

#[test]
#[cfg(feature = "plugins")]
fn plugin_api_feature_exposes_its_named_module_alone() {
    let _api_type = AnyTypeName::<JsonObject>();
}

#[test]
#[cfg(feature = "plugin-manager")]
fn plugin_manager_feature_exposes_its_named_module_alone() {
    let _manager_type = AnyTypeName::<PluginIndex>();
}

#[test]
#[cfg(feature = "protocol")]
fn protocol_feature_exposes_the_session_facade() {
    let _session_type = AnyTypeName::<Flektor>();
    let _scoped_session_type = AnyTypeName::<ScopedFlektor<'_>>();
    let _workflows_type = AnyTypeName::<Workflows<'_>>();
    let _executions_type = AnyTypeName::<Executions<'_>>();
    let _events_type = AnyTypeName::<Events<'_>>();
    let _activations_type = AnyTypeName::<Activations<'_>>();
    let _plugins_type = AnyTypeName::<Plugins<'_>>();
    let _diagnostics_type = AnyTypeName::<Diagnostics<'_>>();
    let _options_type = AnyTypeName::<StartOptions>();
    let _target_type = AnyTypeName::<WorkflowTarget>();
    let _execution_type = AnyTypeName::<ExecutionHandle>();
    let _control_action_type = AnyTypeName::<ControlAction>();
}

#[test]
#[cfg(feature = "protocol")]
fn evolving_public_options_and_errors_support_external_construction_and_matching() {
    use flektor_sdk::{FlektorError, HostOptions, Report, SecurityOptions};

    let _options = HostOptions::builder()
        .security(SecurityOptions::default().with_token("consumer-token"))
        .build()
        .expect("public grouped Host options");

    fn accept_future_error_variants(error: &FlektorError) {
        if let FlektorError::Host(_) = error {}
    }

    let _ = accept_future_error_variants;
    let _ = AnyTypeName::<Report>();
}

#[test]
#[cfg(feature = "protocol")]
fn rfc020_12b_session_inventory_covers_archive_and_worker_operations() {
    // Arrange
    let inventory: Value = serde_json::from_str(include_str!(
        "../../../sdk/metadata/inventory/session-inventory.json"
    ))
    .expect("session inventory parses");
    let expected = [
        "core.register",
        "core.start",
        "core.startWithOptions",
        "diagnostics.health",
        "diagnostics.capabilities",
        "diagnostics.negotiate",
        "diagnostics.info",
        "diagnostics.effectiveConfig",
        "executions.list",
        "executions.get",
        "executions.humanTasks",
        "executions.pendingStatus",
        "executions.holdPendingGate",
        "executions.releasePendingGate",
        "executions.timeline",
        "executions.trace",
        "executions.control",
        "executions.controlReceipt",
        "events.publish",
        "diagnostics.startNodeTest",
        "diagnostics.startNodeTestHandle",
        "executions.exportReplay",
        "executions.previewRestart",
        "executions.restartAsNew",
        "executions.previewReset",
        "executions.resetToPoint",
        "diagnostics.evaluatePolicyBatch",
        "core.session.archive",
        "core.scoped.archive",
        "archive.export",
        "archive.purge",
        "archive.purgeBlockers",
        "archive.setHold",
        "archive.policy",
        "archive.setPolicy",
        "archive.query",
        "archive.get",
        "archive.restore",
    ];

    // Act
    let routes: BTreeSet<&str> = inventory["rows"]
        .as_array()
        .expect("inventory rows")
        .iter()
        .filter(|row| row[1] == "rust" && row[2] == "method")
        .filter_map(|row| row[6].as_str())
        .filter(|route| !route.is_empty())
        .collect();

    // Assert
    for route in expected {
        assert!(routes.contains(route), "missing session route {route}");
    }
}
