use flektor_contracts::ports::SecretRef;
use flektor_host::protocol_impl::{EmbeddedControlHost, WorkerActivationBroker};
use flektor_host_loopback::conformance;
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use flektor_runtime::internal::PromiseLimitsConfig;
use flektor_sdk::host::HostDurabilityOptions;
use flektor_sdk::host::HostStorage;
use flektor_sdk::host::native::{HostServer, HostServerOptions, configured_durability_adapters};
use flektor_sdk::runtime::{RuntimeBuilder, RuntimeConfig};
use std::env::var as EnvVar;
use std::error::Error as ErrorError;
use std::io;
use std::net::SocketAddr;
use std::sync::Arc;

const DATABASE_HANDLE: &str = "postgres/migration-conformance";

struct MigrationDatabaseSecret(String);

impl SecretHandleResolver for MigrationDatabaseSecret {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        if handle != DATABASE_HANDLE {
            return Err(OperatorError::new(
                "SECRET_UNAVAILABLE",
                "migration conformance secret is unavailable",
            ));
        }
        Ok(self.0.as_bytes().to_vec())
    }
}

#[tokio::main(flavor = "multi_thread")]
async fn main() -> Result<(), Box<dyn ErrorError>> {
    let token = EnvVar("FLEKTOR_MIGRATION_CONFORMANCE_TOKEN").unwrap_or_else(|_| {
        "local-conformance-token-0000000000000000000000000000000000000000".into()
    });
    let database_url = EnvVar("FLEKTOR_MIGRATION_CONFORMANCE_DATABASE_URL")?;
    let schema = EnvVar("FLEKTOR_MIGRATION_CONFORMANCE_SCHEMA")
        .unwrap_or_else(|_| "flektor_migration_conformance".into());
    let grpc_bind = bind_address("FLEKTOR_MIGRATION_CONFORMANCE_GRPC_BIND", "127.0.0.1:0")?;
    let http_bind = bind_address("FLEKTOR_MIGRATION_CONFORMANCE_HTTP_BIND", "127.0.0.1:0")?;
    let resolver = MigrationDatabaseSecret(database_url);
    let durability = HostDurabilityOptions::Postgres {
        connection: SecretRef::new(DATABASE_HANDLE),
        schema: Some(schema),
        base: None,
        modules: Vec::new(),
        promise_escrow_key: None,
        visibility: None,
    };

    HostStorage::migrate(&durability, Some(&resolver)).await?;
    let adapters = configured_durability_adapters(
        &durability,
        &PromiseLimitsConfig::default(),
        Some(&resolver),
    )
    .await?
    .ok_or_else(|| io::Error::other("PostgreSQL adapters were not configured"))?;
    let worker_broker = Arc::new(WorkerActivationBroker::new());
    let builder = RuntimeBuilder::new().with_config(RuntimeConfig::conformance(Default::default()));
    let runtime = conformance::install(builder)?
        .with_in_process_adapters(adapters)
        .worker_activation_port(worker_broker.clone())
        .build()
        .await?;
    let control =
        EmbeddedControlHost::from_runtime_with_broker(token.clone(), runtime, Some(worker_broker))
            .map_err(io::Error::other)?;
    let mut server_options = HostServerOptions::default();
    server_options.grpc_bind = grpc_bind;
    server_options.http_bind = http_bind;
    server_options.allow_non_loopback = false;
    server_options.probe_endpoints = None;
    let server = HostServer::from_embedded_control(control, token)?.with_options(server_options);
    let started = server.start().await?;
    eprintln!(
        "PostgreSQL migration conformance Host listening on {} (connect {})",
        started.grpc_endpoint(),
        started.connect_endpoint()
    );
    started.wait().await?;
    Ok(())
}

fn bind_address(name: &str, default: &str) -> Result<SocketAddr, Box<dyn ErrorError>> {
    Ok(EnvVar(name).unwrap_or_else(|_| default.into()).parse()?)
}
