use flektor_contracts::domain::error::CoreError;
use flektor_host::host::AdapterBundle;
use serde::{Deserialize, Serialize};

use crate::host::sections::SectionContext;
use crate::host::sections::kafka::{HostKafkaSecurity, HostKafkaTopology};

/// The product scope that owns the source binding of an event source.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct HostEventSourceScope {
    /// The organization.
    pub organization: String,
    /// The project.
    pub project: String,
    /// The environment.
    pub environment: String,
}

/// One broker whose messages start or resume workflows.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "backend", rename_all = "lowercase", deny_unknown_fields)]
#[non_exhaustive]
pub enum HostEventSourceOptions {
    /// The `kafka` provider.
    #[non_exhaustive]
    #[serde(rename_all = "camelCase")]
    Kafka {
        /// The name of the source, unique in the Host.
        name: String,
        /// Comma-separated `host:port` pairs.
        bootstrap_servers: String,
        /// The topic to consume.
        topic: String,
        /// The consumer group of the Hosts.
        group_id: String,
        /// The scope of the source binding that receives the events.
        scope: HostEventSourceScope,
        /// The identifier of the source binding. The default is `name`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        binding_id: Option<String>,
        /// The topology of a topic that the Host owns. Without it, the topic must exist.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        topology: Option<HostKafkaTopology>,
        /// Transport security. The default is plaintext, for loopback only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        security: Option<HostKafkaSecurity>,
        /// Largest record. A larger one is quarantined.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_message_bytes: Option<usize>,
    },
}

impl HostEventSourceOptions {
    /// Returns the name of the source.
    pub(crate) fn name(&self) -> &str {
        match self {
            Self::Kafka { name, .. } => name,
        }
    }

    /// Adds the provider to the adapters of the Host.
    #[cfg(all(feature = "kafka", not(target_arch = "wasm32")))]
    pub(crate) async fn compose(
        &self,
        adapters: AdapterBundle,
        context: &SectionContext<'_>,
    ) -> Result<AdapterBundle, CoreError> {
        kafka_source::KafkaSourceSection::compose(self, adapters, context).await
    }

    /// Fails because this build has no Kafka provider.
    #[cfg(not(all(feature = "kafka", not(target_arch = "wasm32"))))]
    pub(crate) async fn compose(
        &self,
        _adapters: AdapterBundle,
        _context: &SectionContext<'_>,
    ) -> Result<AdapterBundle, CoreError> {
        Err(CoreError::CapabilityUnavailable {
            capability: "kafka event source".into(),
        })
    }
}

#[cfg(all(feature = "kafka", not(target_arch = "wasm32")))]
mod kafka_source {
    use std::sync::Arc;

    use flektor_contracts::domain::context::ProductScope;
    use flektor_contracts::domain::error::CoreError;
    use flektor_contracts::domain::workflow::SourceBindingRef;
    use flektor_host::host::AdapterBundle;
    use flektor_host::queue_kafka::KafkaEventIngress;

    use super::HostEventSourceOptions;
    use crate::host::sections::SectionContext;
    use crate::host::sections::kafka::HostKafkaFlowControl;
    use crate::host::sections::kafka::provider::TopicSettings;

    pub(super) struct KafkaSourceSection;

    impl KafkaSourceSection {
        pub(super) async fn compose(
            options: &HostEventSourceOptions,
            adapters: AdapterBundle,
            context: &SectionContext<'_>,
        ) -> Result<AdapterBundle, CoreError> {
            let HostEventSourceOptions::Kafka {
                name,
                bootstrap_servers,
                topic,
                group_id,
                scope,
                binding_id,
                topology,
                security,
                max_message_bytes,
            } = options;
            if !context.quarantine {
                return Err(CoreError::CapabilityUnavailable {
                    capability: "quarantine module for eventSources".into(),
                });
            }
            let mut kafka = TopicSettings {
                section: "eventSources",
                bootstrap_servers,
                topic,
                group_id,
                security: security.as_ref(),
                topology: *topology,
                flow_control: HostKafkaFlowControl {
                    max_message_bytes: *max_message_bytes,
                    ..HostKafkaFlowControl::default()
                },
            }
            .options(context.production)?;
            if topology.is_none() {
                kafka = kafka.with_existing_topic();
            }
            let binding = SourceBindingRef {
                scope: ProductScope::new(
                    scope.organization.clone(),
                    scope.project.clone(),
                    scope.environment.clone(),
                )?,
                binding_id: binding_id.as_ref().unwrap_or(name).clone(),
                revision: 1,
            };
            let ingress = KafkaEventIngress::connect(
                name,
                kafka,
                context.jobs_topic,
                binding,
                context.secrets.as_ref(),
            )
            .await?;
            Ok(adapters.event_consumer(Arc::new(ingress)))
        }
    }
}
