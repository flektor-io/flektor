use std::collections::BTreeSet;
use std::net::SocketAddr;

use flektor_plugin_sdk::ExecutionMode as ExtensionExecutionMode;

use super::{
    PROTOCOL_NAME, PluginConfig, SupervisorError, looks_sensitive, valid_environment_name,
    valid_plugin_id,
};
use crate::plugin_host::protocol::MAX_PAYLOAD_BYTES;

pub(super) fn validate_plugin_identity(
    plugin: &PluginConfig,
    ids: &mut BTreeSet<String>,
) -> Result<(), SupervisorError> {
    if !valid_plugin_id(&plugin.id) || !ids.insert(plugin.package_identity_key()) {
        return Err(SupervisorError::InvalidConfig(
            "plugin ids must be non-empty and package instances must be unique".into(),
        ));
    }
    if plugin.protocol != PROTOCOL_NAME {
        return Err(SupervisorError::ProtocolMismatch {
            expected: PROTOCOL_NAME.into(),
            actual: plugin.protocol.clone(),
        });
    }
    if plugin.execution_mode != ExtensionExecutionMode::Grpc {
        return Err(SupervisorError::InvalidConfig(
            "gRPC plugin entries must explicitly select gRPC execution".into(),
        ));
    }
    if plugin.executable.as_os_str().is_empty() {
        return Err(SupervisorError::InvalidConfig(
            "plugin executable is required".into(),
        ));
    }
    Ok(())
}

pub(super) fn validate_plugin_limits(plugin: &PluginConfig) -> Result<(), SupervisorError> {
    if plugin.limits.max_payload_bytes == 0
        || plugin.limits.max_payload_bytes > MAX_PAYLOAD_BYTES
        || plugin.limits.max_memory_mb == 0
        || plugin.limits.max_cpu_percent == 0
        || plugin.limits.max_cpu_percent > 1000
    {
        return Err(SupervisorError::InvalidConfig(
            "plugin limits are outside the host bounds".into(),
        ));
    }
    Ok(())
}

pub(super) fn validate_plugin_environment(plugin: &PluginConfig) -> Result<(), SupervisorError> {
    for (name, value) in &plugin.environment {
        if !valid_environment_name(name) || value.contains('\0') {
            return Err(SupervisorError::InvalidConfig(
                "plugin environment contains an invalid variable name or value".into(),
            ));
        }
        if looks_sensitive(name) {
            return Err(SupervisorError::InvalidConfig(
                "secret material must be resolved by handle, never placed in sidecar environment"
                    .into(),
            ));
        }
    }
    Ok(())
}

pub(super) fn validate_plugin_working_directory(
    plugin: &PluginConfig,
) -> Result<(), SupervisorError> {
    if let Some(directory) = &plugin.working_directory
        && directory.as_os_str().is_empty()
    {
        return Err(SupervisorError::InvalidConfig(
            "plugin working directory must not be empty".into(),
        ));
    }
    Ok(())
}

pub(super) fn validate_plugin_endpoint(plugin: &PluginConfig) -> Result<(), SupervisorError> {
    if let Some(endpoint) = &plugin.endpoint {
        let address = endpoint.parse::<SocketAddr>().map_err(|_| {
            SupervisorError::InvalidConfig(
                "plugin endpoint must be a loopback socket address".into(),
            )
        })?;
        if !address.ip().is_loopback() {
            return Err(SupervisorError::InvalidConfig(
                "plugin endpoint must be a loopback socket address".into(),
            ));
        }
    }
    Ok(())
}
