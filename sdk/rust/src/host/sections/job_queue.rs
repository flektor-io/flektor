use flektor_contracts::domain::error::CoreError;
use flektor_host::host::AdapterBundle;
use serde::{Deserialize, Serialize};

use crate::host::sections::SectionContext;
use crate::host::sections::kafka::{HostKafkaSecurity, HostKafkaTopology};

/// The job queue backend.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "backend", rename_all = "lowercase", deny_unknown_fields)]
#[non_exhaustive]
pub enum HostJobQueueOptions {
    /// The `kafka` provider.
    #[non_exhaustive]
    #[serde(rename_all = "camelCase")]
    Kafka {
        /// Comma-separated `host:port` pairs.
        bootstrap_servers: String,
        /// The topic of the internal jobs.
        topic: String,
        /// The consumer group of the Hosts.
        group_id: String,
        /// The topology of the topic. The default is one partition and one replica.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        topology: Option<HostKafkaTopology>,
        /// Transport security. The default is plaintext, for loopback only.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        security: Option<HostKafkaSecurity>,
        /// Largest record.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_message_bytes: Option<usize>,
        /// Largest number of jobs in flight.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_in_flight: Option<usize>,
        /// Largest total size of the jobs in flight.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_in_flight_bytes: Option<usize>,
    },
}

impl HostJobQueueOptions {
    /// Returns the topic of the internal jobs, which no event source may use.
    #[cfg_attr(not(feature = "kafka"), allow(dead_code))]
    pub(crate) fn topic(&self) -> &str {
        match self {
            Self::Kafka { topic, .. } => topic,
        }
    }

    /// Adds the provider to the adapters of the Host.
    #[cfg(all(feature = "kafka", not(target_arch = "wasm32")))]
    pub(crate) async fn compose(
        &self,
        adapters: AdapterBundle,
        context: &SectionContext<'_>,
    ) -> Result<AdapterBundle, CoreError> {
        kafka_queue::KafkaQueueSection::compose(self, adapters, context).await
    }

    /// Fails because this build has no Kafka provider.
    #[cfg(not(all(feature = "kafka", not(target_arch = "wasm32"))))]
    pub(crate) async fn compose(
        &self,
        _adapters: AdapterBundle,
        _context: &SectionContext<'_>,
    ) -> Result<AdapterBundle, CoreError> {
        Err(CoreError::CapabilityUnavailable {
            capability: "kafka job queue".into(),
        })
    }
}

#[cfg(all(feature = "kafka", not(target_arch = "wasm32")))]
mod kafka_queue {
    use std::sync::Arc;

    use flektor_contracts::domain::error::CoreError;
    use flektor_contracts::ports::QueueObservationPort;
    use flektor_host::host::{AdapterBundle, QueueBundle};
    use flektor_host::queue_kafka::KafkaQueueBundle;
    use flektor_host::storage_postgres_implementation::PostgresJobOutbox;
    use uuid::Uuid;

    use super::HostJobQueueOptions;
    use crate::host::sections::SectionContext;
    use crate::host::sections::kafka::HostKafkaFlowControl;
    use crate::host::sections::kafka::provider::TopicSettings;

    pub(super) struct KafkaQueueSection;

    impl KafkaQueueSection {
        pub(super) async fn compose(
            options: &HostJobQueueOptions,
            adapters: AdapterBundle,
            context: &SectionContext<'_>,
        ) -> Result<AdapterBundle, CoreError> {
            let HostJobQueueOptions::Kafka {
                bootstrap_servers,
                topic,
                group_id,
                topology,
                security,
                max_message_bytes,
                max_in_flight,
                max_in_flight_bytes,
            } = options;
            let kafka = TopicSettings {
                section: "jobQueue",
                bootstrap_servers,
                topic,
                group_id,
                security: security.as_ref(),
                topology: *topology,
                flow_control: HostKafkaFlowControl {
                    max_message_bytes: *max_message_bytes,
                    max_in_flight: *max_in_flight,
                    max_in_flight_bytes: *max_in_flight_bytes,
                },
            }
            .options(context.production)?;
            let outbox = PostgresJobOutbox::new(context.storage()?.clone());
            // The relay leases outbox rows under a name that is unique to this engine instance.
            let owner = format!("kafka-relay-{}", Uuid::new_v4());
            let bundle =
                KafkaQueueBundle::connect(kafka, outbox, context.secrets.as_ref(), owner).await?;
            let observation: Arc<dyn QueueObservationPort> = bundle.observation;
            Ok(adapters
                .queue(QueueBundle::new(bundle.job_queue, bundle.job_consumer))
                .port("queue_observation", observation))
        }
    }
}
