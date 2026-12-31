//! The Host adapter sections of the Host options.
//!
//! Each section selects a shipped provider by its `backend`. A section holds secret references,
//! never values. A Host that cannot serve a section does not start, and the error names the missing
//! capability.

mod business_audit;
mod coordination;
mod event_sources;
mod http_ingress;
mod job_queue;
mod object_storage;
mod secrets;

pub use business_audit::HostBusinessAuditOptions;
pub use coordination::HostCoordinationOptions;
pub use event_sources::HostEventSourceOptions;
pub use http_ingress::HostHttpIngressOptions;
pub use job_queue::HostJobQueueOptions;
pub use object_storage::{
    HostObjectStorageComponent, HostObjectStorageOptions, HostS3Addressing, HostS3Encryption,
    HostS3ObjectStorageOptions,
};
pub use secrets::HostSecretsOptions;

use std::sync::Arc;

use flektor_contracts::domain::error::CoreError;
use flektor_host::host::AdapterBundle;
#[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
use flektor_host::storage_postgres_implementation::PostgresStorage;
use serde::{Deserialize, Serialize};

use crate::plugins::api::SecretHandleResolver;

/// What the Host gives to the providers of the sections.
#[cfg_attr(
    not(feature = "s3"),
    expect(dead_code, reason = "Only providers read it.")
)]
pub(crate) struct SectionContext {
    /// The only resolver that a provider reads secrets with.
    pub(crate) secrets: Arc<dyn SecretHandleResolver>,
    /// The durable storage that the sections extend.
    #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
    pub(crate) storage: Option<PostgresStorage>,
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
}

impl HostAdapterSections {
    /// Returns the name of the first selected section that needs durable storage.
    pub(crate) fn first_section_that_needs_storage(&self) -> Option<&'static str> {
        [
            (self.coordination.is_some(), "coordination"),
            (self.job_queue.is_some(), "jobQueue"),
            (!self.event_sources.is_empty(), "eventSources"),
            (self.object_storage.is_some(), "objectStorage"),
            (self.http_ingress.is_some(), "httpIngress"),
            (self.business_audit.is_some(), "businessAudit"),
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
        context: &SectionContext,
    ) -> Result<AdapterBundle, CoreError> {
        if let Some(coordination) = &self.coordination {
            adapters = coordination.compose(adapters)?;
        }
        if let Some(job_queue) = &self.job_queue {
            adapters = job_queue.compose(adapters)?;
        }
        if let Some(object_storage) = &self.object_storage {
            adapters = object_storage.compose(adapters, context).await?;
        }
        HostObjectStorageOptions::require_stored_references_are_readable(
            self.object_storage.as_ref(),
            context,
        )
        .await?;
        if let Some(business_audit) = &self.business_audit {
            adapters = business_audit.compose(adapters)?;
        }
        if let Some(http_ingress) = &self.http_ingress {
            adapters = http_ingress.compose(adapters)?;
        }
        for event_source in &self.event_sources {
            adapters = event_source.compose(adapters)?;
        }
        Ok(adapters)
    }
}

#[cfg(test)]
mod tests {
    use flektor_contracts::domain::error::CoreError;
    use flektor_host::host::AdapterBundle;
    use serde_json::json;

    use std::sync::Arc;

    use super::{HostAdapterSections, SectionContext};
    use crate::plugins::api::{OperatorError, SecretHandleResolver};

    struct NoSecrets;

    impl SecretHandleResolver for NoSecrets {
        fn resolve(&self, _handle: &str) -> Result<Vec<u8>, OperatorError> {
            Err(OperatorError::capability_unauthorized("secret handle"))
        }
    }

    fn context() -> SectionContext {
        SectionContext {
            secrets: Arc::new(NoSecrets),
            #[cfg(all(feature = "postgres", not(target_arch = "wasm32")))]
            storage: None,
        }
    }

    #[tokio::test]
    async fn a_section_that_the_binary_cannot_serve_names_its_capability() {
        // Arrange
        let sections: HostAdapterSections =
            serde_json::from_value(json!({ "coordination": { "backend": "redis" } }))
                .expect("sections");

        // Act
        let result = sections.compose(AdapterBundle::new(), &context()).await;

        // Assert
        assert!(matches!(
            result,
            Err(CoreError::CapabilityUnavailable { capability })
                if capability == "redis coordination"
        ));
    }

    #[test]
    fn a_section_rejects_unknown_fields_and_backends() {
        // Arrange
        let unknown_field = json!({ "jobQueue": { "backend": "kafka", "password": "value" } });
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
