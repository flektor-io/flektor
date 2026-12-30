//! Composes the adapters and the secret resolver that the Host options select.

use std::ffi::OsStr;
use std::sync::Arc;

use flektor_contracts::domain::error::CoreError;
use flektor_host::host::AdapterBundle;
use flektor_host::secrets::composite::{CompositeSecretResolver, SecretScheme};
#[cfg(feature = "secret-env")]
use flektor_host::secrets::env::EnvSecretHandles;
#[cfg(all(feature = "secret-file", not(target_arch = "wasm32")))]
use flektor_host::secrets::file::FileSecretProvider;
use serde_json::Value;

use crate::host::durability::{configured_durability_adapters, secrets_directory_from_environment};
use crate::host::{HostDurabilityOptions, NormalizedHostConfig};
use crate::plugins::api::SecretHandleResolver;

/// Builds the storage adapters and the adapters of every selected section.
///
/// `secrets` is the only resolver that the adapters receive. Use
/// [`configured_secret_resolver`] to create it from the same configuration.
///
/// Returns `None` for a stateless Host, which has no adapter sections.
pub async fn configured_host_adapters(
    config: &NormalizedHostConfig,
    secrets: &dyn SecretHandleResolver,
) -> Result<Option<AdapterBundle>, CoreError> {
    configured_durability_adapters(
        &config.durability,
        &config.engine_runtime.promises,
        Some(secrets),
    )
    .await?
    .map(|adapters| config.sections.compose(adapters))
    .transpose()
}

/// Creates the resolver of every secret reference of the Host, with `file:` secrets in the
/// directory that `FLEKTOR_SECRETS_DIR` names.
pub async fn configured_secret_resolver(
    config: &NormalizedHostConfig,
) -> Result<Arc<CompositeSecretResolver>, CoreError> {
    configured_secret_resolver_with_directory(
        config,
        secrets_directory_from_environment().as_deref(),
    )
    .await
}

pub(crate) async fn configured_secret_resolver_with_directory(
    config: &NormalizedHostConfig,
    secrets_directory: Option<&OsStr>,
) -> Result<Arc<CompositeSecretResolver>, CoreError> {
    let sources = SecretSources::of(config);
    let mut resolver = CompositeSecretResolver::new();
    #[cfg(feature = "secret-env")]
    {
        resolver = resolver.with_environment(Arc::new(EnvSecretHandles::default()));
    }
    #[cfg(all(feature = "secret-file", not(target_arch = "wasm32")))]
    if let Some(directory) = secrets_directory {
        resolver = resolver.with_provider(
            SecretScheme::File,
            Arc::new(FileSecretProvider::new(directory)),
        );
    }
    #[cfg(not(all(feature = "secret-file", not(target_arch = "wasm32"))))]
    let _ = secrets_directory;
    if let Some(secrets) = &config.sections.secrets {
        // The bootstrap credentials of the provider are environment and file references.
        resolver = resolver.with_provider(SecretScheme::Vault, secrets.provider()?);
    }
    sources.require_served_by(&resolver)?;
    resolver
        .prepare(sources.references.iter().map(String::as_str))
        .await
        .map_err(|_| CoreError::Store {
            reason: "a Host secret is unavailable".into(),
        })?;
    Ok(Arc::new(resolver))
}

/// The references that the Host reads before it serves, and the storage ones among them.
struct SecretSources {
    storage: Vec<String>,
    references: Vec<String>,
}

impl SecretSources {
    fn of(config: &NormalizedHostConfig) -> Self {
        let mut storage = Vec::new();
        if let HostDurabilityOptions::Postgres {
            connection,
            promise_escrow_key,
            ..
        } = &config.durability
        {
            storage.push(connection.reference.clone());
            storage.extend(promise_escrow_key.iter().map(|key| key.reference.clone()));
        }
        let mut references = storage.clone();
        if let Some(otlp) = &config.otlp {
            references.extend(otlp.headers.values().map(|secret| secret.reference.clone()));
        }
        if let Some(profile) = &config.connector_profile
            && let Ok(profile) = serde_json::to_value(profile)
        {
            Self::collect(&profile, &mut references);
        }
        Self {
            storage,
            references,
        }
    }

    fn collect(value: &Value, references: &mut Vec<String>) {
        match value {
            Value::Object(fields) => {
                if fields.get("type").and_then(Value::as_str) == Some("secret_ref")
                    && let Some(reference) = fields.get("ref").and_then(Value::as_str)
                {
                    references.push(reference.to_owned());
                }
                fields
                    .values()
                    .for_each(|field| Self::collect(field, references));
            }
            Value::Array(items) => items
                .iter()
                .for_each(|item| Self::collect(item, references)),
            _ => {}
        }
    }

    /// Storage references name their scheme, and every reference needs a source.
    fn require_served_by(&self, resolver: &CompositeSecretResolver) -> Result<(), CoreError> {
        let unnamed = self.storage.iter().any(|reference| {
            !reference.starts_with("env:") && SecretScheme::split(reference).is_none()
        });
        if unnamed {
            return Err(CoreError::CapabilityUnavailable {
                capability: "PostgreSQL secret resolver".into(),
            });
        }
        let Some(reference) = self
            .references
            .iter()
            .find(|reference| !resolver.serves(reference))
        else {
            return Ok(());
        };
        let capability = match SecretScheme::split(reference) {
            Some((SecretScheme::File, _)) if cfg!(feature = "secret-file") => {
                "FLEKTOR_SECRETS_DIR for file secrets"
            }
            Some((SecretScheme::File, _)) => "file secret resolver",
            Some((SecretScheme::Vault, _)) => "vault secrets",
            _ => "environment secret resolver",
        };
        Err(CoreError::CapabilityUnavailable {
            capability: capability.into(),
        })
    }
}
