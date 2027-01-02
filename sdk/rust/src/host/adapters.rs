//! Composes the adapters and the secret resolver that the Host options select.

use std::ffi::OsStr;
use std::sync::Arc;

use flektor_contracts::domain::error::CoreError;
use flektor_contracts::ports::RequestIdentityVerifier;
use flektor_host::embedded_host::ScopedControlCredential;
use flektor_host::host::AdapterBundle;
use flektor_host::secrets::composite::{CompositeSecretResolver, SecretScheme};
#[cfg(feature = "secret-env")]
use flektor_host::secrets::env::EnvSecretHandles;
#[cfg(all(feature = "secret-file", not(target_arch = "wasm32")))]
use flektor_host::secrets::file::FileSecretProvider;
use serde_json::Value;

#[cfg(all(any(feature = "kafka", feature = "redis"), not(target_arch = "wasm32")))]
use crate::host::HostProfile;
use crate::host::durability::{DurabilityComposer, secrets_directory_from_environment};
use crate::host::sections::SectionContext;
use crate::host::{HostDurabilityOptions, HostJobQueueOptions, NormalizedHostConfig};
use crate::plugins::api::SecretHandleResolver;

/// The verifier and the scope grants of the `identity` section.
#[non_exhaustive]
pub struct CallerIdentity {
    /// Verifies the tokens of the identity provider.
    pub verifier: Arc<dyn RequestIdentityVerifier>,
    /// The grants of the callers that the section names.
    pub credentials: Vec<ScopedControlCredential>,
}

impl NormalizedHostConfig {
    /// Creates the caller identity that the `identity` section selects, and reads the provider keys so
    /// that a Host does not listen before it can verify its callers.
    ///
    /// Returns `None` without the section. A binary without the provider returns
    /// [`CoreError::CapabilityUnavailable`].
    pub async fn configured_caller_identity(&self) -> Result<Option<CallerIdentity>, CoreError> {
        let Some(identity) = &self.sections.identity else {
            return Ok(None);
        };
        #[cfg(all(feature = "identity-oidc", not(target_arch = "wasm32")))]
        {
            let verifier = identity.verifier()?;
            verifier.warm_up().await.map_err(|_| CoreError::Store {
                reason: "the identity provider keys are unavailable".into(),
            })?;
            let credentials = identity
                .callers
                .iter()
                .map(|caller| {
                    ScopedControlCredential::verified_identity(
                        identity.issuer.clone(),
                        caller.subject.clone(),
                        caller.grants.clone(),
                    )
                    .map_err(|_| CoreError::InvalidCommand {
                        reason: "an identity caller has an invalid subject or grant".into(),
                    })
                })
                .collect::<Result<_, _>>()?;
            Ok(Some(CallerIdentity {
                verifier: Arc::new(verifier),
                credentials,
            }))
        }
        #[cfg(not(all(feature = "identity-oidc", not(target_arch = "wasm32"))))]
        {
            let _ = identity;
            Err(CoreError::CapabilityUnavailable {
                capability: "oidc identity".into(),
            })
        }
    }

    /// Builds the storage adapters and the adapters of every selected section.
    ///
    /// `secrets` is the only resolver that the adapters receive. Use
    /// [`NormalizedHostConfig::configured_secret_resolver`] to create it.
    ///
    /// Returns `None` for a stateless Host, which has no adapter sections.
    pub async fn configured_host_adapters(
        &self,
        secrets: Arc<dyn SecretHandleResolver>,
    ) -> Result<Option<AdapterBundle>, CoreError> {
        let flow_control_backend = self
            .sections
            .coordination
            .as_ref()
            .filter(|coordination| coordination.holds_flow_control())
            .map(|_| "redis");
        let Some(durability) = DurabilityComposer::compose(
            &self.durability,
            self.sections.visibility.as_ref(),
            &self.engine_runtime.promises,
            Some(secrets.as_ref()),
            None,
            flow_control_backend,
        )
        .await?
        else {
            return Ok(None);
        };
        let context = SectionContext {
            secrets,
            #[cfg(all(any(feature = "kafka", feature = "redis"), not(target_arch = "wasm32")))]
            production: self
                .host_profile
                .is_some_and(|selection| selection.id == HostProfile::DurableProduction),
            #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
            storage: Some(durability.storage),
            #[cfg(all(feature = "kafka", not(target_arch = "wasm32")))]
            quarantine: durability.quarantine,
            #[cfg(all(feature = "redis", not(target_arch = "wasm32")))]
            decisions: durability.decisions,
            jobs_topic: self
                .sections
                .job_queue
                .as_ref()
                .map(HostJobQueueOptions::topic),
            #[cfg(all(feature = "s3", feature = "audit", not(target_arch = "wasm32")))]
            retention: self.runtime.host.retention.clone().unwrap_or_default(),
        };
        let adapters = match &self.sections.secrets {
            Some(section) => {
                let directory = secrets_directory_from_environment();
                let bootstrap = Arc::new(SecretSources::local_resolver(directory.as_deref()));
                section.compose(durability.adapters, bootstrap)?
            }
            None => durability.adapters,
        };
        let adapters = self.sections.compose(adapters, &context).await?;
        self.require_archive_when_enabled(&adapters)?;
        self.grant_audit_readers(&adapters);
        Ok(Some(adapters))
    }

    /// A Host that is told to archive does not start without the parts that the archive needs.
    fn require_archive_when_enabled(&self, adapters: &AdapterBundle) -> Result<(), CoreError> {
        let enabled = self
            .runtime
            .host
            .retention
            .as_ref()
            .is_some_and(|retention| retention.archive.enabled);
        #[cfg(all(feature = "s3", not(target_arch = "wasm32")))]
        let composed = adapters.configured_archive().is_some();
        #[cfg(not(all(feature = "s3", not(target_arch = "wasm32"))))]
        let composed = {
            let _ = adapters;
            false
        };
        if enabled && !composed {
            return Err(CoreError::CapabilityUnavailable {
                capability: "execution archive, which needs the retention and artifacts modules, \
                             S3 artifacts, and business audit"
                    .into(),
            });
        }
        Ok(())
    }

    /// The identities of the Host options can read the audit with the grants that they have.
    fn grant_audit_readers(&self, adapters: &AdapterBundle) {
        #[cfg(all(feature = "audit", not(target_arch = "wasm32")))]
        if let Some(audit) = adapters.configured_business_audit() {
            for credential in &self.security.credentials {
                if let Some(identity) = &credential.identity {
                    audit.authorization().grant(
                        &identity.issuer,
                        &identity.subject,
                        &credential.grants,
                    );
                }
            }
        }
        #[cfg(not(all(feature = "audit", not(target_arch = "wasm32"))))]
        let _ = adapters;
    }

    /// Creates the resolver of every secret reference of the Host, with `file:` secrets in the
    /// directory that `FLEKTOR_SECRETS_DIR` names.
    pub async fn configured_secret_resolver(
        &self,
    ) -> Result<Arc<CompositeSecretResolver>, CoreError> {
        self.configured_secret_resolver_with_directory(
            secrets_directory_from_environment().as_deref(),
        )
        .await
    }

    pub(crate) async fn configured_secret_resolver_with_directory(
        &self,
        secrets_directory: Option<&OsStr>,
    ) -> Result<Arc<CompositeSecretResolver>, CoreError> {
        let sources = SecretSources::of(self);
        let mut resolver = SecretSources::local_resolver(secrets_directory);
        if let Some(secrets) = &self.sections.secrets {
            // The bootstrap credentials of the provider are environment and file references.
            let bootstrap = Arc::new(SecretSources::local_resolver(secrets_directory));
            resolver =
                resolver.with_provider(SecretScheme::Vault, secrets.connect(bootstrap).await?);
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
}

/// The references that the Host reads before it serves, and the storage ones among them.
struct SecretSources {
    storage: Vec<String>,
    references: Vec<String>,
}

impl SecretSources {
    /// Creates the resolver of the sources that need no other service: `env:` and `file:`.
    fn local_resolver(secrets_directory: Option<&OsStr>) -> CompositeSecretResolver {
        let resolver = CompositeSecretResolver::new();
        #[cfg(feature = "secret-env")]
        let resolver = resolver.with_environment(Arc::new(EnvSecretHandles::default()));
        #[cfg(all(feature = "secret-file", not(target_arch = "wasm32")))]
        let resolver = match secrets_directory {
            Some(directory) => resolver.with_provider(
                SecretScheme::File,
                Arc::new(FileSecretProvider::new(directory)),
            ),
            None => resolver,
        };
        #[cfg(not(all(feature = "secret-file", not(target_arch = "wasm32"))))]
        let _ = secrets_directory;
        resolver
    }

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
        if let Some(visibility) = &config.sections.visibility {
            storage.push(visibility.cursor_key.reference.clone());
            storage.extend(
                visibility
                    .previous_cursor_key
                    .iter()
                    .map(|key| key.reference.clone()),
            );
        }
        let mut references = storage.clone();
        if let Some(otlp) = &config.otlp {
            references.extend(otlp.headers.values().map(|secret| secret.reference.clone()));
        }
        if let Ok(sections) = serde_json::to_value(&config.sections) {
            Self::collect(&sections, &mut references);
        }
        if let Some(profile) = &config.connector_profile
            && let Ok(profile) = serde_json::to_value(profile)
        {
            Self::collect(&profile, &mut references);
        }
        if let Some(object_storage) = &config.sections.object_storage
            && let Ok(object_storage) = serde_json::to_value(object_storage)
        {
            Self::collect(&object_storage, &mut references);
        }
        if let Some(http_ingress) = &config.sections.http_ingress {
            references.extend(http_ingress.secret_references().map(str::to_owned));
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
