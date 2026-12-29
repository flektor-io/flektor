//! Invocation-scoped callback authorization and egress classification for sidecars.

use crate::plugin_host::grpc::{
    CapabilityInvocation, CapabilityResult, PluginHostResolveSecretRequest,
};
use crate::plugin_host::host::{HostCapabilityProvider, HostSecretResolver};
use crate::plugin_host::supervisor::PluginProcessSupervisor;
use async_trait::async_trait;
use flektor_plugin_sdk::ConstantTimeToken;

pub(super) fn capability_uses_egress(
    provider: Option<&dyn HostCapabilityProvider>,
    capability: &str,
) -> bool {
    match provider.and_then(|provider| provider.capability_descriptor(capability)) {
        Some(descriptor) if descriptor.name == capability => descriptor.egress,
        // Missing or inconsistent metadata for a declared operation must fail closed.
        Some(_) => true,
        None => true,
    }
}

pub(super) fn is_schema_digest(value: &str) -> bool {
    value.len() == "sha256:".len() + 64
        && value.starts_with("sha256:")
        && value["sha256:".len()..]
            .bytes()
            .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
}

pub(super) fn authorize_secret_request(
    request: &PluginHostResolveSecretRequest,
    authorized_token: Option<&ConstantTimeToken>,
    invocation_has_handle: bool,
    permission_granted: bool,
) -> Result<(), tonic::Status> {
    if !authorized_token.is_some_and(|token| token.matches(&request.auth_token))
        || !invocation_has_handle
        || !permission_granted
    {
        return Err(tonic::Status::permission_denied("secret access denied"));
    }
    Ok(())
}

pub(super) struct HostResolver {
    pub(super) supervisor: PluginProcessSupervisor,
    pub(super) plugin_id: String,
}

#[async_trait]
impl HostSecretResolver for HostResolver {
    async fn resolve_secret(
        &self,
        mut request: PluginHostResolveSecretRequest,
    ) -> Result<Vec<u8>, tonic::Status> {
        request.plugin_id = self.plugin_id.clone();
        self.supervisor.resolve_host_secret(request).await
    }

    async fn invoke_capability(
        &self,
        request: CapabilityInvocation,
    ) -> Result<CapabilityResult, tonic::Status> {
        let mut request = request;
        request.plugin_id = self.plugin_id.clone();
        self.supervisor.invoke_host_capability(request).await
    }
}
