use flektor_contracts::domain::error::CoreError;
use flektor_host::host::AdapterBundle;
use serde::{Deserialize, Serialize};

use crate::host::HostConfigError;
use crate::host::sections::SectionContext;
#[cfg(all(feature = "kafka", not(target_arch = "wasm32")))]
use crate::host::sections::kafka::HostKafkaFlowControl;
#[cfg(all(feature = "kafka", not(target_arch = "wasm32")))]
use crate::host::sections::kafka::provider::TopicSettings;
use crate::host::sections::kafka::{
    HostKafkaSecurity, HostKafkaTopology, is_loopback_bootstrap_servers,
    is_valid_kafka_bootstrap_servers, is_valid_kafka_group_id, is_valid_kafka_topic,
};

// Keep the public configuration bounds available when the optional Kafka provider is disabled.
const MAX_KAFKA_MESSAGE_BYTES: usize = 16 * 1024 * 1024;
const MAX_KAFKA_IN_FLIGHT: usize = 4_096;
const MAX_KAFKA_IN_FLIGHT_BYTES: usize = 64 * 1024 * 1024;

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
    /// Selects a Kafka job queue with the default topology and flow-control limits.
    pub fn kafka(
        bootstrap_servers: impl Into<String>,
        topic: impl Into<String>,
        group_id: impl Into<String>,
    ) -> Result<Self, HostConfigError> {
        let value = Self::Kafka {
            bootstrap_servers: bootstrap_servers.into(),
            topic: topic.into(),
            group_id: group_id.into(),
            topology: None,
            security: None,
            max_message_bytes: None,
            max_in_flight: None,
            max_in_flight_bytes: None,
        };
        value.validate_basic()?;
        Ok(value)
    }

    /// Sets the Kafka topic topology.
    #[must_use]
    pub fn with_topology(mut self, topology: HostKafkaTopology) -> Self {
        let Self::Kafka {
            topology: current, ..
        } = &mut self;
        *current = Some(topology);
        self
    }

    /// Sets Kafka transport security.
    #[must_use]
    pub fn with_security(mut self, security: HostKafkaSecurity) -> Self {
        let Self::Kafka {
            security: current, ..
        } = &mut self;
        *current = Some(security);
        self
    }

    /// Sets the largest Kafka job record in bytes.
    #[must_use]
    pub fn with_max_message_bytes(mut self, max_message_bytes: usize) -> Self {
        let Self::Kafka {
            max_message_bytes: current,
            ..
        } = &mut self;
        *current = Some(max_message_bytes);
        self
    }

    /// Sets the largest number of jobs in flight.
    #[must_use]
    pub fn with_max_in_flight(mut self, max_in_flight: usize) -> Self {
        let Self::Kafka {
            max_in_flight: current,
            ..
        } = &mut self;
        *current = Some(max_in_flight);
        self
    }

    /// Sets the largest total size of jobs in flight in bytes.
    #[must_use]
    pub fn with_max_in_flight_bytes(mut self, max_in_flight_bytes: usize) -> Self {
        let Self::Kafka {
            max_in_flight_bytes: current,
            ..
        } = &mut self;
        *current = Some(max_in_flight_bytes);
        self
    }

    pub(crate) fn validate(&self, durable_production: bool) -> Result<(), HostConfigError> {
        self.validate_basic()?;
        let Self::Kafka {
            bootstrap_servers,
            security,
            ..
        } = self;
        let valid_transport = if durable_production {
            security
                .as_ref()
                .is_some_and(HostKafkaSecurity::is_sasl_tls)
        } else {
            security.as_ref().is_some_and(|value| !value.is_plaintext())
                || is_loopback_bootstrap_servers(bootstrap_servers)
        };
        if !valid_transport {
            return Err(HostConfigError::invalid("hostConfig.jobQueue.security"));
        }
        #[cfg(all(feature = "kafka", not(target_arch = "wasm32")))]
        {
            let Self::Kafka {
                bootstrap_servers,
                topic,
                group_id,
                topology,
                security,
                max_message_bytes,
                max_in_flight,
                max_in_flight_bytes,
            } = self;
            TopicSettings {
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
            .options(durable_production)
            .map_err(|_| HostConfigError::invalid("hostConfig.jobQueue"))?;
        }
        Ok(())
    }

    fn validate_basic(&self) -> Result<(), HostConfigError> {
        let Self::Kafka {
            bootstrap_servers,
            topic,
            group_id,
            topology,
            security,
            max_message_bytes,
            max_in_flight,
            max_in_flight_bytes,
        } = self;
        if !is_valid_kafka_bootstrap_servers(bootstrap_servers)
            || !is_valid_kafka_topic(topic)
            || !is_valid_kafka_group_id(group_id)
        {
            return Err(HostConfigError::invalid("hostConfig.jobQueue"));
        }
        if let Some(topology) = topology {
            topology.validate()?;
        }
        if let Some(security) = security {
            security.validate("hostConfig.jobQueue.security")?;
        }
        let max_message_bytes = max_message_bytes.unwrap_or(MAX_KAFKA_MESSAGE_BYTES);
        let max_in_flight = max_in_flight.unwrap_or(128);
        let max_in_flight_bytes = max_in_flight_bytes.unwrap_or(MAX_KAFKA_IN_FLIGHT_BYTES);
        if max_message_bytes == 0
            || max_message_bytes > MAX_KAFKA_MESSAGE_BYTES
            || max_in_flight == 0
            || max_in_flight > MAX_KAFKA_IN_FLIGHT
            || max_in_flight_bytes < max_message_bytes
            || max_in_flight_bytes > MAX_KAFKA_IN_FLIGHT_BYTES
        {
            return Err(HostConfigError::invalid("hostConfig.jobQueue"));
        }
        Ok(())
    }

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
