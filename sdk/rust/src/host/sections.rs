//! The Host adapter sections of the Host options.
//!
//! Each section selects a shipped provider by its `backend`. A section holds secret references,
//! never values. A Host that cannot serve a section does not start, and the error names the missing
//! capability.

mod business_audit;
mod coordination;
mod event_sources;
mod http_ingress;
mod identity;
mod job_queue;
mod kafka;
mod object_storage;
mod secrets;

pub use business_audit::{
    HostAuditProducerOptions, HostAuditQueryOptions, HostBusinessAuditOptions,
};
pub use coordination::{HostCoordinationComponent, HostCoordinationOptions};
pub use event_sources::{HostEventSourceOptions, HostEventSourceScope};
pub use http_ingress::{
    HostGitHubEvent, HostGitHubIdentity, HostGitHubInstallation, HostHttpIngressLimits,
    HostHttpIngressOptions, HostHttpIngressProfile, HostHttpIngressRoute,
    HostHttpIngressRouteBuilder, HostHttpIngressScope, HostHttpIngressSecret,
    HostHttpIngressSecrets,
};
pub use identity::{HostCallerOptions, HostIdentityOptions};
pub use job_queue::HostJobQueueOptions;
pub use kafka::{
    HostKafkaFlowControl, HostKafkaSaslMechanism, HostKafkaSecurity, HostKafkaTopology,
};
pub use object_storage::{
    HostObjectStorageComponent, HostObjectStorageOptions, HostS3Addressing, HostS3Encryption,
    HostS3ObjectStorageOptions,
};
pub use secrets::{HostSecretsOptions, HostVaultAuthentication};

use std::collections::BTreeSet;
use std::sync::Arc;

use crate::host::HostVisibilityOptions;
use flektor_contracts::domain::error::CoreError;
#[cfg(all(feature = "s3", feature = "audit", not(target_arch = "wasm32")))]
use flektor_contracts::domain::state::RetentionPolicy;
#[cfg(all(feature = "redis", not(target_arch = "wasm32")))]
use flektor_contracts::ports::CircuitBreakerDecisionStore;
use flektor_host::host::AdapterBundle;
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use flektor_host::storage_postgres_implementation::PostgresStorage;
use serde::{Deserialize, Serialize};

use crate::plugins::api::SecretHandleResolver;

/// What the composition of a section reads from the rest of the Host.
#[cfg_attr(
    not(any(feature = "kafka", feature = "s3", feature = "redis")),
    allow(dead_code)
)]
pub(crate) struct SectionContext<'a> {
    /// The only resolver that adapters receive.
    pub(crate) secrets: Arc<dyn SecretHandleResolver>,
    /// Whether the options select the `durable-production` profile.
    #[cfg(all(any(feature = "kafka", feature = "redis"), not(target_arch = "wasm32")))]
    pub(crate) production: bool,
    /// The durable storage of the Host.
    #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
    pub(crate) storage: Option<PostgresStorage>,
    /// Whether the storage has the `quarantine` module.
    #[cfg(all(feature = "kafka", not(target_arch = "wasm32")))]
    pub(crate) quarantine: bool,
    /// The durable record of circuit-breaker decisions.
    #[cfg(all(feature = "redis", not(target_arch = "wasm32")))]
    pub(crate) decisions: Option<Arc<dyn CircuitBreakerDecisionStore>>,
    /// The topic of the Kafka job queue, when the options select it.
    #[cfg_attr(
        not(all(feature = "kafka", not(target_arch = "wasm32"))),
        allow(dead_code)
    )]
    pub(crate) jobs_topic: Option<&'a str>,
    /// The retention windows of the Host, with the settings of its execution archive.
    #[cfg(all(feature = "s3", feature = "audit", not(target_arch = "wasm32")))]
    pub(crate) retention: RetentionPolicy,
}

#[cfg(all(feature = "kafka", not(target_arch = "wasm32")))]
impl SectionContext<'_> {
    pub(crate) fn storage(&self) -> Result<&PostgresStorage, CoreError> {
        self.storage
            .as_ref()
            .ok_or_else(|| CoreError::CapabilityUnavailable {
                capability: "PostgreSQL durability".into(),
            })
    }
}

/// The optional adapter sections. They have the same names in every SDK and in `flektor-server`.
#[derive(Clone, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(default, rename_all = "camelCase")]
#[non_exhaustive]
pub struct HostAdapterSections {
    /// The source of `vault:` secret references.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub secrets: Option<HostSecretsOptions>,
    /// Flow control, cache, and circuit breakers that Hosts share.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub coordination: Option<HostCoordinationOptions>,
    /// The job queue that replaces the queue of the storage.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub job_queue: Option<HostJobQueueOptions>,
    /// Brokers whose messages start or resume workflows.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub event_sources: Vec<HostEventSourceOptions>,
    /// Storage of blobs, artifacts, catalogs, and archives.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub object_storage: Option<HostObjectStorageOptions>,
    /// The HTTP listener that receives events.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub http_ingress: Option<HostHttpIngressOptions>,
    /// The append-only business audit.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub business_audit: Option<HostBusinessAuditOptions>,
    /// Execution search. It requires the `visibility` module of PostgreSQL durability; without
    /// this section the module creates its tables and indexes nothing.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub visibility: Option<HostVisibilityOptions>,
    /// The identity provider whose tokens authenticate callers. It adds no port and needs no
    /// durable storage.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub identity: Option<HostIdentityOptions>,
}

impl HostAdapterSections {
    /// Replaces the secret-reference provider.
    #[must_use]
    pub fn with_secrets(mut self, secrets: HostSecretsOptions) -> Self {
        self.secrets = Some(secrets);
        self
    }

    /// Replaces the shared coordination provider.
    #[must_use]
    pub fn with_coordination(mut self, coordination: HostCoordinationOptions) -> Self {
        self.coordination = Some(coordination);
        self
    }

    /// Replaces the durable job queue provider.
    #[must_use]
    pub fn with_job_queue(mut self, job_queue: HostJobQueueOptions) -> Self {
        self.job_queue = Some(job_queue);
        self
    }

    /// Replaces the complete set of event sources.
    #[must_use]
    pub fn with_event_sources(mut self, event_sources: Vec<HostEventSourceOptions>) -> Self {
        self.event_sources = event_sources;
        self
    }

    /// Replaces the object-storage provider.
    #[must_use]
    pub fn with_object_storage(mut self, object_storage: HostObjectStorageOptions) -> Self {
        self.object_storage = Some(object_storage);
        self
    }

    /// Replaces the HTTP ingress listener.
    #[must_use]
    pub fn with_http_ingress(mut self, http_ingress: HostHttpIngressOptions) -> Self {
        self.http_ingress = Some(http_ingress);
        self
    }

    /// Replaces the business-audit provider.
    #[must_use]
    pub fn with_business_audit(mut self, business_audit: HostBusinessAuditOptions) -> Self {
        self.business_audit = Some(business_audit);
        self
    }

    /// Replaces the execution-visibility configuration.
    #[must_use]
    pub fn with_visibility(mut self, visibility: HostVisibilityOptions) -> Self {
        self.visibility = Some(visibility);
        self
    }

    /// Replaces the identity provider.
    #[must_use]
    pub fn with_identity(mut self, identity: HostIdentityOptions) -> Self {
        self.identity = Some(identity);
        self
    }

    /// Returns the name of the first selected section that needs durable storage.
    pub(crate) fn first_section_that_needs_storage(&self) -> Option<&'static str> {
        [
            (self.coordination.is_some(), "coordination"),
            (self.job_queue.is_some(), "jobQueue"),
            (!self.event_sources.is_empty(), "eventSources"),
            (self.object_storage.is_some(), "objectStorage"),
            (self.http_ingress.is_some(), "httpIngress"),
            (self.business_audit.is_some(), "businessAudit"),
            (self.visibility.is_some(), "visibility"),
        ]
        .into_iter()
        .find_map(|(selected, name)| selected.then_some(name))
    }

    /// Adds the adapters of the selected sections to the storage adapters.
    ///
    /// Sections that other components write to come first. Ingress listeners and event sources come
    /// last, so that shutdown, which uses the reverse order, stops the intake before them.
    pub(crate) async fn compose(
        &self,
        mut adapters: AdapterBundle,
        context: &SectionContext<'_>,
    ) -> Result<AdapterBundle, CoreError> {
        if let Some(coordination) = &self.coordination {
            adapters = coordination.compose(adapters, context).await?;
        }
        if let Some(job_queue) = &self.job_queue {
            adapters = job_queue.compose(adapters, context).await?;
        }
        if let Some(business_audit) = &self.business_audit {
            adapters = business_audit.compose(adapters, context.secrets.as_ref())?;
        }
        if let Some(object_storage) = &self.object_storage {
            adapters = object_storage.compose(adapters, context).await?;
        }
        HostObjectStorageOptions::require_stored_references_are_readable(
            self.object_storage.as_ref(),
            context,
        )
        .await?;
        if let Some(http_ingress) = &self.http_ingress {
            adapters = http_ingress.compose(adapters, context.secrets.as_ref())?;
        }
        let mut names = BTreeSet::new();
        for event_source in &self.event_sources {
            if !names.insert(event_source.name()) {
                return Err(CoreError::InvalidCommand {
                    reason: "eventSources names must be unique".into(),
                });
            }
            adapters = event_source.compose(adapters, context).await?;
        }
        Ok(adapters)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::HostAdapterSections;

    /// Every section has a provider when all features are on, so this needs a build without Redis.
    #[cfg(not(feature = "redis"))]
    mod without_redis {
        use std::sync::Arc;

        use flektor_contracts::domain::error::CoreError;
        use flektor_host::host::AdapterBundle;
        use serde_json::json;

        use super::super::{HostAdapterSections, SectionContext};
        use crate::plugins::api::{OperatorError, SecretHandleResolver};

        struct NoSecrets;

        impl SecretHandleResolver for NoSecrets {
            fn resolve(&self, _handle: &str) -> Result<Vec<u8>, OperatorError> {
                Err(OperatorError::capability_unauthorized("secret handle"))
            }
        }

        #[tokio::test]
        async fn a_section_that_the_binary_cannot_serve_names_its_capability() {
            // Arrange
            let sections: HostAdapterSections = serde_json::from_value(json!({ "coordination": {
                "backend": "redis",
                "endpoint": "redis://127.0.0.1:6379",
                "namespace": "flektor"
            } }))
            .expect("sections");
            let context = SectionContext {
                secrets: Arc::new(NoSecrets),
                #[cfg(all(
                    any(feature = "kafka", feature = "redis"),
                    not(target_arch = "wasm32")
                ))]
                production: false,
                #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
                storage: None,
                #[cfg(all(feature = "kafka", not(target_arch = "wasm32")))]
                quarantine: false,
                jobs_topic: None,
                #[cfg(all(feature = "redis", not(target_arch = "wasm32")))]
                decisions: None,
                #[cfg(all(feature = "s3", feature = "audit", not(target_arch = "wasm32")))]
                retention: Default::default(),
            };

            // Act
            let result = sections.compose(AdapterBundle::new(), &context).await;

            // Assert
            assert!(matches!(
                result,
                Err(CoreError::CapabilityUnavailable { capability })
                    if capability == "redis coordination"
            ));
        }
    }

    #[test]
    fn a_section_rejects_unknown_fields_and_backends() {
        // Arrange
        let unknown_field = json!({ "jobQueue": {
            "backend": "kafka", "bootstrapServers": "localhost:9092", "topic": "jobs",
            "groupId": "workers", "password": "value"
        } });
        let unknown_backend = json!({ "jobQueue": { "backend": "sqs" } });

        // Act
        let field = serde_json::from_value::<HostAdapterSections>(unknown_field);
        let backend = serde_json::from_value::<HostAdapterSections>(unknown_backend);

        // Assert
        assert!(field.is_err());
        assert!(backend.is_err());
    }

    #[test]
    fn no_section_adds_nothing_to_the_serialized_options() {
        // Arrange
        let sections = HostAdapterSections::default();

        // Act
        let encoded = serde_json::to_value(&sections).expect("serialize");

        // Assert
        assert_eq!(encoded, json!({}));
        assert_eq!(sections.first_section_that_needs_storage(), None);
    }
}
