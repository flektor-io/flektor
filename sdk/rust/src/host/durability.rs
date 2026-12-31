#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use std::env;
use std::ffi::OsStr;
use std::ffi::OsString;
use std::sync::Arc;

use crate::host::HostDurabilityOptions;
#[cfg(feature = "postgres")]
use crate::host::secret_resolution::{DefaultHostSecretResolver, HostSecretResolutionError};
use crate::plugins::api::SecretHandleResolver;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::CircuitBreakerDecisionStore;
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use flektor_contracts::ports::{
    DURABLE_ACTIVATION_PORT_NAME, DurableActivationPort, SCHEDULE_STORE_PORT_NAME,
    ScheduleStorePort, SchedulerAdapter, SecretRef, TimerPort,
};
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use flektor_contracts::ports::{
    EngineMembershipConfig, EngineMembershipError, EngineMembershipPort,
    FLOW_CONTROL_BACKEND_MISMATCH,
};
use flektor_host::host::AdapterBundle;
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use flektor_host::host::{PersistenceBundle, QueueBundle};
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use flektor_host::storage_postgres_implementation::{
    PostgresDurableActivationStore, PostgresJobQueue, PostgresMembership, PostgresModule,
    PostgresOptions, PostgresScheduleControlStore, PostgresScheduleDispatcher, PostgresScheduler,
    PostgresStateStore, PostgresStorage, PostgresStorageError, PostgresTimer, PromiseEscrowKey,
};
use flektor_runtime::internal::PromiseLimitsConfig;

/// Builds the storage and scheduling adapters selected by Host durability options.
///
/// `promises` has the promise limits of the runtime that receives the adapters.
pub async fn configured_durability_adapters(
    durability: &HostDurabilityOptions,
    promises: &PromiseLimitsConfig,
    secrets: Option<&dyn SecretHandleResolver>,
) -> Result<Option<AdapterBundle>, CoreError> {
    let secrets_directory = if secrets.is_none() {
        secrets_directory_from_environment()
    } else {
        None
    };
    configured_durability_adapters_with_secrets_directory(
        durability,
        promises,
        secrets,
        secrets_directory.as_deref(),
    )
    .await
}

pub(crate) async fn configured_durability_adapters_with_secrets_directory(
    durability: &HostDurabilityOptions,
    promises: &PromiseLimitsConfig,
    secrets: Option<&dyn SecretHandleResolver>,
    secrets_directory: Option<&OsStr>,
) -> Result<Option<AdapterBundle>, CoreError> {
    let durability =
        DurabilityComposer::compose(durability, promises, secrets, secrets_directory, None);
    Ok(durability.await?.map(|durability| durability.adapters))
}

/// The storage adapters and the storage services that adapter sections build on.
pub(crate) struct ComposedDurability {
    pub(crate) adapters: AdapterBundle,
    /// The durable record of circuit-breaker decisions.
    pub(crate) decisions: Option<Arc<dyn CircuitBreakerDecisionStore>>,
}

#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
#[expect(
    clippy::disallowed_methods,
    reason = "The adapter composition root captures the optional file-secret directory."
)]
pub(crate) fn secrets_directory_from_environment() -> Option<OsString> {
    env::var_os("FLEKTOR_SECRETS_DIR")
}

#[cfg(not(all(feature = "postgres", not(target_arch = "wasm32"))))]
pub(crate) fn secrets_directory_from_environment() -> Option<OsString> {
    None
}

pub(crate) struct DurabilityComposer;

impl DurabilityComposer {
    /// `flow_control_backend` names the section that replaces the state-backed flow-control store, so
    /// that Hosts of one database cannot count quota in different places.
    pub(crate) async fn compose(
        durability: &HostDurabilityOptions,
        promises: &PromiseLimitsConfig,
        secrets: Option<&dyn SecretHandleResolver>,
        secrets_directory: Option<&OsStr>,
        flow_control_backend: Option<&str>,
    ) -> Result<Option<ComposedDurability>, CoreError> {
        match durability {
            HostDurabilityOptions::Stateless => Ok(None),
            HostDurabilityOptions::Postgres {
                connection,
                schema,
                base,
                modules,
                promise_escrow_key,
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
                            PersistenceBundle::new(Arc::new(storage.clone())).with_state_store(
                                Arc::new(PostgresStateStore::new(storage.clone())),
                            ),
                        )
                        .queue(QueueBundle::new(job_queue.clone(), job_queue))
                        .port("scheduler", scheduler)
                        .port("timer", timer)
                        .resource(Arc::new(storage.readiness_resource()))
                        .resource(schedule_dispatcher);
                    let decisions: Arc<dyn CircuitBreakerDecisionStore> = Arc::new(storage.clone());
                    if modules.contains(PostgresModule::Cluster) {
                        let mut membership = PostgresMembership::new(
                            storage.clone(),
                            EngineMembershipConfig::default(),
                        )
                        .map_err(|_| DurabilityComposer::unavailable("engine membership"))?;
                        if let Some(backend) = flow_control_backend {
                            membership = membership.with_flow_control_backend(backend);
                        }
                        membership
                            .require_compatible_flow_control()
                            .await
                            .map_err(|error| DurabilityComposer::membership_error(&error))?;
                        let membership: Arc<dyn EngineMembershipPort> = Arc::new(membership);
                        let activation: Arc<dyn DurableActivationPort> = Arc::new(
                            PostgresDurableActivationStore::new(storage.clone())
                                .map_err(DurabilityComposer::storage_error)?,
                        );
                        adapters = adapters
                            .port("engine_membership", membership)
                            .port(DURABLE_ACTIVATION_PORT_NAME, activation);
                    }
                    if modules.contains(PostgresModule::Promises) {
                        let key = DurabilityComposer::promise_escrow_key(
                            promise_escrow_key.as_ref(),
                            secrets,
                            secrets_directory,
                        )
                        .await?;
                        adapters = adapters.postgres_promises(storage.clone(), key, promises)?;
                    }
                    if modules.contains(PostgresModule::Schedules) {
                        let schedules: Arc<dyn ScheduleStorePort> = Arc::new(
                            PostgresScheduleControlStore::new(storage)
                                .map_err(DurabilityComposer::storage_error)?,
                        );
                        adapters = adapters.port(SCHEDULE_STORE_PORT_NAME, schedules);
                    }
                    Ok(Some(ComposedDurability {
                        adapters,
                        decisions: Some(decisions),
                    }))
                }
                #[cfg(not(all(feature = "postgres", not(target_arch = "wasm32"))))]
                {
                    let _ = (
                        connection,
                        schema,
                        base,
                        modules,
                        promise_escrow_key,
                        promises,
                        secrets,
                        secrets_directory,
                        flow_control_backend,
                    );
                    Err(DurabilityComposer::unavailable("PostgreSQL durability"))
                }
            }
        }
    }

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
    fn membership_error(error: &EngineMembershipError) -> CoreError {
        let detail = match error {
            // The only conflict of this check, and it tells the operator what to do.
            EngineMembershipError::Conflict(_) => FLOW_CONTROL_BACKEND_MISMATCH,
            _ => "the membership authority is unavailable",
        };
        CoreError::Store {
            reason: format!("engine membership: {detail}"),
        }
    }

    #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
    async fn promise_escrow_key(
        key: Option<&SecretRef>,
        secrets: Option<&dyn SecretHandleResolver>,
        secrets_directory: Option<&OsStr>,
    ) -> Result<PromiseEscrowKey, CoreError> {
        let reference = &key
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "the promises module requires durability.promiseEscrowKey".into(),
            })?
            .reference;
        let encoded = match secrets {
            Some(resolver) => resolver.resolve(reference),
            None => {
                let resolver =
                    DefaultHostSecretResolver::from_reference(reference, secrets_directory)
                        .await
                        .map_err(|error| Self::secret_resolution_error(&error))?;
                resolver.resolve(resolver.handle())
            }
        }
        .map_err(|_| CoreError::Store {
            reason: "promise escrow key secret is unavailable".into(),
        })?;
        PromiseEscrowKey::from_hex(encoded)
    }

    #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
    fn secret_resolution_error(error: &HostSecretResolutionError) -> CoreError {
        match error {
            HostSecretResolutionError::CapabilityUnavailable { capability } => {
                Self::unavailable(capability)
            }
            #[cfg(all(feature = "secret-file", not(target_arch = "wasm32")))]
            HostSecretResolutionError::SecretUnavailable => CoreError::Store {
                reason: "durable storage secret is unavailable".into(),
            },
        }
    }
}
