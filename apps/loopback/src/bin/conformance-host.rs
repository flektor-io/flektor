use async_trait::async_trait;
use flektor_contracts::domain::error::FlektorError;
use flektor_contracts::ports::{
    AdminRole, AuthorizationDecision, AuthorizationPort, AuthorizationRequest, ScopeGrant,
};
use flektor_host::embedded_host::ScopedControlCredential;
use flektor_host::protocol_impl::SystemEgressResolver;
use flektor_host::protocol_impl::{EmbeddedControlHost, WorkerActivationBroker};
use flektor_host_loopback::{HOST_THREAD_STACK_BYTES, conformance};
#[cfg(feature = "graph-code")]
use flektor_sdk::code::host;
#[cfg(feature = "graph-code")]
use flektor_sdk::code::host::CodeWorkerRegistry;
use flektor_sdk::host::native::{HostServer, HostServerOptions};
use flektor_sdk::runtime::RuntimeBuilder;
use flektor_sdk::runtime::RuntimeConfig;
use flektor_sdk::{EgressPolicy, OriginRule, PolicyEgressAuthorizer};
use std::collections::BTreeSet;
use std::env::var as EnvVar;
use std::error::Error as ErrorError;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::runtime::Builder as TokioRuntimeBuilder;

fn main() -> Result<(), Box<dyn ErrorError>> {
    // Match the native Host stack for debug builds with large execution futures.
    TokioRuntimeBuilder::new_multi_thread()
        .enable_all()
        .worker_threads(4)
        .thread_stack_size(HOST_THREAD_STACK_BYTES)
        .build()?
        .block_on(run())
}

async fn run() -> Result<(), Box<dyn ErrorError>> {
    let token = EnvVar("FLEKTOR_CONFORMANCE_TOKEN").unwrap_or_else(|_| {
        "flektor-conformance-token-000000000000000000000000000000000000000000000".into()
    });
    let grpc_bind: SocketAddr = EnvVar("FLEKTOR_CONFORMANCE_GRPC_BIND")
        .unwrap_or_else(|_| "127.0.0.1:50051".into())
        .parse()?;
    let http_bind: SocketAddr = EnvVar("FLEKTOR_CONFORMANCE_HTTP_BIND")
        .unwrap_or_else(|_| "127.0.0.1:3000".into())
        .parse()?;
    let allow_private_networks = EnvVar("FLEKTOR_CONFORMANCE_ALLOW_PRIVATE_NETWORKS")
        .ok()
        .is_some_and(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes"
            )
        });
    let allowed_origins = EnvVar("FLEKTOR_CONFORMANCE_EGRESS_ORIGINS")
        .unwrap_or_default()
        .split(',')
        .map(str::trim)
        .filter(|origin| !origin.is_empty())
        .map(parse_origin)
        .collect::<Result<BTreeSet<_>, _>>()?;
    let egress_policy = EgressPolicy {
        allowed_origins,
        allow_private_networks,
        ..Default::default()
    };
    let worker_broker = Arc::new(WorkerActivationBroker::volatile());
    let builder = RuntimeBuilder::new()
        .with_config(RuntimeConfig::conformance(Default::default()))
        .with_authorization(Arc::new(ConformanceAuthorization));
    let runtime = conformance::install(builder)?
        .worker_activation_port(worker_broker.clone())
        .egress_authorizer(Arc::new(PolicyEgressAuthorizer::new(
            egress_policy,
            SystemEgressResolver,
        )))
        .build()
        .await?;
    #[cfg(feature = "graph-code")]
    let runtime = {
        let mut runtime = runtime;
        runtime.mount_workflow_extension(host::workflow_extension(Arc::new(
            CodeWorkerRegistry::default(),
        ))?)?;
        runtime
    };
    let control =
        EmbeddedControlHost::from_runtime_with_broker(token.clone(), runtime, Some(worker_broker))?;
    control.configure_scope_credentials(vec![ScopedControlCredential::static_token(
        &token,
        vec![ScopeGrant {
            organization: "test-org".into(),
            project: Some("test-project".into()),
            environment: Some("test".into()),
            role: AdminRole::WorkflowUser,
        }],
    )?])?;
    control.retain_in_memory_execution_history();
    let mut server_options = HostServerOptions::default();
    server_options.grpc_bind = grpc_bind;
    server_options.http_bind = http_bind;
    server_options.allow_non_loopback = true;
    server_options.probe_endpoints = None;
    let server = HostServer::from_embedded_control(control, token)?.with_options(server_options);
    let started = server.start().await?;
    eprintln!(
        "flektor conformance host listening on {} (connect {})",
        started.grpc_endpoint(),
        started.connect_endpoint()
    );
    started.wait().await?;
    Ok(())
}

struct ConformanceAuthorization;

#[async_trait]
impl AuthorizationPort for ConformanceAuthorization {
    async fn authorize(
        &self,
        request: AuthorizationRequest,
    ) -> Result<AuthorizationDecision, FlektorError> {
        Ok(AuthorizationDecision::Allow {
            decision_id: "conformance".into(),
            policy_revision: "fixture".into(),
            granting_permission: request.permission,
        })
    }
}

fn parse_origin(value: &str) -> Result<OriginRule, String> {
    let (scheme, rest) = value
        .split_once("://")
        .ok_or_else(|| format!("egress origin must include a scheme: {value}"))?;
    let rest = rest.trim_end_matches('/');
    let (host, port) = match rest.rsplit_once(':') {
        Some((host, port))
            if !host.is_empty() && port.chars().all(|character| character.is_ascii_digit()) =>
        {
            (
                host,
                Some(port.parse::<u16>().map_err(|_| {
                    format!("invalid egress origin: {value}", value = "<redacted>")
                })?),
            )
        }
        _ => (rest, None),
    };
    if host.is_empty() || host.contains('/') {
        return Err(format!(
            "egress origin must be scheme://host[:port]: {value}",
            value = "<redacted>"
        ));
    }
    Ok(OriginRule::new(scheme, host, port))
}
