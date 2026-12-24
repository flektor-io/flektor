#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use std::env;
use std::ffi::OsStr;
use std::ffi::OsString;
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use std::sync::Arc;

use crate::host::HostDurabilityOptions;
#[cfg(feature = "postgres")]
use crate::host::secret_resolution::{DefaultHostSecretResolver, HostSecretResolutionError};
use crate::plugins::api::SecretHandleResolver;
use flektor_contracts::domain::error::CoreError;
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use flektor_contracts::ports::{
    DURABLE_ACTIVATION_PORT_NAME, DurableActivationPort, SchedulerAdapter, TimerPort,
};
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use flektor_contracts::ports::{EngineMembershipConfig, EngineMembershipPort};
use flektor_host::host::AdapterBundle;
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use flektor_host::host::{PersistenceBundle, QueueBundle};
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use flektor_host::storage_postgres_implementation::{
    PostgresDurableActivationStore, PostgresJobQueue, PostgresMembership, PostgresModule,
    PostgresOptions, PostgresScheduleDispatcher, PostgresScheduler, PostgresStateStore,
    PostgresStorage, PostgresStorageError, PostgresTimer,
};

/// Builds the storage and scheduling adapters selected by Host durability options.
pub async fn configured_durability_adapters(
    durability: &HostDurabilityOptions,
    secrets: Option<&dyn SecretHandleResolver>,
) -> Result<Option<AdapterBundle>, CoreError> {
    let secrets_directory = if secrets.is_none() {
        secrets_directory_from_environment()
    } else {
        None
    };
    configured_durability_adapters_with_secrets_directory(
        durability,
        secrets,
        secrets_directory.as_deref(),
    )
    .await
}

pub(crate) async fn configured_durability_adapters_with_secrets_directory(
    durability: &HostDurabilityOptions,
    secrets: Option<&dyn SecretHandleResolver>,
    secrets_directory: Option<&OsStr>,
) -> Result<Option<AdapterBundle>, CoreError> {
    match durability {
        HostDurabilityOptions::Stateless => Ok(None),
        HostDurabilityOptions::Postgres {
            connection,
            schema,
            base,
            modules,
        } => {
            #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
            {
                let default_secrets = if secrets.is_none() {
                    Some(
                        DefaultHostSecretResolver::from_reference(
                            &connection.reference,
                            secrets_directory,
                        )
                        .await
                        .map_err(|error| DurabilityComposer::secret_resolution_error(&error))?,
                    )
                } else {
                    None
                };
                let handle = default_secrets
                    .as_ref()
                    .map_or(connection.reference.as_str(), |resolver| resolver.handle());
                let modules = base
                    .unwrap_or_default()
                    .schema_modules(modules)
                    .map_err(DurabilityComposer::storage_error)?;
                let mut options = PostgresOptions::new(handle.to_owned()).with_modules(modules);
                if let Some(schema) = schema {
                    options = options
                        .with_schema(schema.clone())
                        .map_err(DurabilityComposer::storage_error)?;
                }
                let storage = match (secrets, default_secrets.as_ref()) {
                    (Some(resolver), _) => PostgresStorage::connect(options, resolver).await,
                    (None, Some(resolver)) => PostgresStorage::connect(options, resolver).await,
                    (None, None) => {
                        return Err(DurabilityComposer::unavailable(
                            "PostgreSQL secret resolver",
                        ));
                    }
                };
                let storage = storage.map_err(DurabilityComposer::storage_error)?;
                storage
                    .verify_ready()
                    .await
                    .map_err(DurabilityComposer::storage_error)?;
                drop(default_secrets);
                let job_queue = Arc::new(PostgresJobQueue::new(storage.clone()));
                let durable_scheduler = PostgresScheduler::new(storage.clone());
                let schedule_dispatcher =
                    Arc::new(PostgresScheduleDispatcher::new(durable_scheduler.clone()));
                let scheduler: Arc<dyn SchedulerAdapter> = Arc::new(durable_scheduler);
                let timer: Arc<dyn TimerPort> = Arc::new(PostgresTimer::new(storage.clone()));
                let mut adapters = AdapterBundle::new()
                    .persistence(
                        PersistenceBundle::new(Arc::new(storage.clone()))
                            .with_state_store(Arc::new(PostgresStateStore::new(storage.clone()))),
                    )
                    .queue(QueueBundle::new(job_queue.clone(), job_queue))
                    .port("scheduler", scheduler)
                    .port("timer", timer)
                    .resource(Arc::new(storage.readiness_resource()))
                    .resource(schedule_dispatcher);
                if modules.contains(PostgresModule::Cluster) {
                    let membership: Arc<dyn EngineMembershipPort> = Arc::new(
                        PostgresMembership::new(storage.clone(), EngineMembershipConfig::default())
                            .map_err(|_| DurabilityComposer::unavailable("engine membership"))?,
                    );
                    let activation: Arc<dyn DurableActivationPort> = Arc::new(
                        PostgresDurableActivationStore::new(storage)
                            .map_err(DurabilityComposer::storage_error)?,
                    );
                    adapters = adapters
                        .port("engine_membership", membership)
                        .port(DURABLE_ACTIVATION_PORT_NAME, activation);
                }
                Ok(Some(adapters))
            }
            #[cfg(not(all(feature = "postgres", not(target_arch = "wasm32"))))]
            {
                let _ = (
                    connection,
                    schema,
                    base,
                    modules,
                    secrets,
                    secrets_directory,
                );
                Err(DurabilityComposer::unavailable("PostgreSQL durability"))
            }
        }
    }
}

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
#[expect(
    clippy::disallowed_methods,
    reason = "The adapter composition root captures the optional file-secret directory."
)]
fn secrets_directory_from_environment() -> Option<OsString> {
    env::var_os("FLEKTOR_SECRETS_DIR")
}

#[cfg(not(all(feature = "postgres", not(target_arch = "wasm32"))))]
fn secrets_directory_from_environment() -> Option<OsString> {
    None
}

struct DurabilityComposer;

impl DurabilityComposer {
    fn unavailable(capability: &str) -> CoreError {
        CoreError::CapabilityUnavailable {
            capability: capability.into(),
        }
    }

    #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
    fn storage_error(error: PostgresStorageError) -> CoreError {
        match error {
            PostgresStorageError::MissingModule { .. }
            | PostgresStorageError::UnknownModule
            | PostgresStorageError::SchemaPredatesRelease => error.into(),
            _ => CoreError::Store {
                reason: "durable storage initialization failed".into(),
            },
        }
    }

    #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
    fn secret_resolution_error(error: &HostSecretResolutionError) -> CoreError {
        match error {
            HostSecretResolutionError::CapabilityUnavailable { capability } => {
                Self::unavailable(capability)
            }
            #[cfg(all(feature = "secret-file", not(target_arch = "wasm32")))]
            HostSecretResolutionError::SecretUnavailable => CoreError::Store {
                reason: "PostgreSQL connection secret is unavailable".into(),
            },
        }
    }
}
