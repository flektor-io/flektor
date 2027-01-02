use flektor_contracts::domain::context::ProductScope;
use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::utils::Component;
use flektor_host::host::AdapterBundle;
use serde::{Deserialize, Serialize};

use crate::host::HostConfigError;
use crate::host::sections::SectionContext;
#[cfg(all(feature = "kafka", not(target_arch = "wasm32")))]
use crate::host::sections::kafka::{HostKafkaFlowControl, provider::TopicSettings};
use crate::host::sections::kafka::{
    HostKafkaSecurity, HostKafkaTopology, is_loopback_bootstrap_servers,
    is_valid_kafka_bootstrap_servers, is_valid_kafka_group_id, is_valid_kafka_topic,
};

// Keep the public configuration bounds available when the optional Kafka provider is disabled.
const MAX_KAFKA_MESSAGE_BYTES: usize = 16 * 1024 * 1024;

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

impl HostEventSourceScope {
    /// Creates a product scope after validating each identifier.
    pub fn new(
        organization: impl Into<String>,
        project: impl Into<String>,
        environment: impl Into<String>,
    ) -> Result<Self, HostConfigError> {
        let organization = organization.into();
        let project = project.into();
        let environment = environment.into();
        ProductScope::new(&organization, &project, &environment)
            .map_err(|_| HostConfigError::invalid("hostConfig.eventSources.scope"))?;
        Ok(Self {
            organization,
            project,
            environment,
        })
    }

    pub(crate) fn validate(&self) -> Result<(), HostConfigError> {
        ProductScope::new(&self.organization, &self.project, &self.environment)
            .map(|_| ())
            .map_err(|_| HostConfigError::invalid("hostConfig.eventSources.scope"))
    }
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
    /// Selects a Kafka event source with an existing topic and default security limits.
    pub fn kafka(
        name: impl Into<String>,
        bootstrap_servers: impl Into<String>,
        topic: impl Into<String>,
        group_id: impl Into<String>,
        scope: HostEventSourceScope,
    ) -> Result<Self, HostConfigError> {
        let value = Self::Kafka {
            name: name.into(),
            bootstrap_servers: bootstrap_servers.into(),
            topic: topic.into(),
            group_id: group_id.into(),
            scope,
            binding_id: None,
            topology: None,
            security: None,
            max_message_bytes: None,
        };
        value.validate_basic()?;
        Ok(value)
    }

    /// Sets the source binding identifier. The default is the source name.
    #[must_use]
    pub fn with_binding_id(mut self, binding_id: impl Into<String>) -> Self {
        let Self::Kafka {
            binding_id: current,
            ..
        } = &mut self;
        *current = Some(binding_id.into());
        self
    }

    /// Sets the topology of a Kafka topic that the Host owns.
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

    /// Sets the largest Kafka event record in bytes.
    #[must_use]
    pub fn with_max_message_bytes(mut self, max_message_bytes: usize) -> Self {
        let Self::Kafka {
            max_message_bytes: current,
            ..
        } = &mut self;
        *current = Some(max_message_bytes);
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
            return Err(HostConfigError::invalid("hostConfig.eventSources.security"));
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
                ..
            } = self;
            TopicSettings {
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
            .options(durable_production)
            .map_err(|_| HostConfigError::invalid("hostConfig.eventSources"))?;
        }
        Ok(())
    }

    fn validate_basic(&self) -> Result<(), HostConfigError> {
        let Self::Kafka {
            name,
            bootstrap_servers,
            topic,
            group_id,
            scope,
            binding_id,
            topology,
            security,
            max_message_bytes,
        } = self;
        if Component::validate(name, "name").is_err()
            || !is_valid_kafka_bootstrap_servers(bootstrap_servers)
            || !is_valid_kafka_topic(topic)
            || !is_valid_kafka_group_id(group_id)
            || Component::validate(binding_id.as_deref().unwrap_or(name), "binding_id").is_err()
        {
            return Err(HostConfigError::invalid("hostConfig.eventSources"));
        }
        scope.validate()?;
        if let Some(topology) = topology {
            topology.validate()?;
        }
        if let Some(security) = security {
            security.validate("hostConfig.eventSources.security")?;
        }
        if max_message_bytes.is_some_and(|value| value == 0 || value > MAX_KAFKA_MESSAGE_BYTES) {
            return Err(HostConfigError::invalid(
                "hostConfig.eventSources.maxMessageBytes",
            ));
        }
        Ok(())
    }

    /// Returns the name of the source.
    pub(crate) fn name(&self) -> &str {
        match self {
            Self::Kafka { name, .. } => name,
        }
    }

    pub(crate) fn topic(&self) -> &str {
        match self {
            Self::Kafka { topic, .. } => topic,
        }
    }

    pub(crate) fn binding_key(&self) -> (&str, &str, &str, &str) {
        match self {
            Self::Kafka {
                name,
                scope,
                binding_id,
                ..
            } => (
                &scope.organization,
                &scope.project,
                &scope.environment,
                binding_id.as_deref().unwrap_or(name),
            ),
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
