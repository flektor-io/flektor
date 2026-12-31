use std::{
    net::{Ipv4Addr, Ipv6Addr},
    time::Duration,
};

use thiserror::Error;

use crate::storage_postgres_implementation::MAX_POSTGRES_JOB_OUTBOX_LEASE;

pub const MAX_KAFKA_MESSAGE_BYTES: usize = 16 * 1024 * 1024;
pub const MAX_KAFKA_IN_FLIGHT: usize = 4_096;
pub const MAX_KAFKA_IN_FLIGHT_BYTES: usize = 64 * 1024 * 1024;
const MAX_TOPIC_BYTES: usize = 249;
const MAX_BROKERS_BYTES: usize = 1_024;
const MAX_GROUP_BYTES: usize = 128;
const MAX_RETENTION_MS: u64 = 365 * 24 * 60 * 60 * 1_000;

#[derive(Clone)]
pub struct KafkaOptions {
    bootstrap_servers: String,
    topic: String,
    group_id: String,
    topology: KafkaTopology,
    security: KafkaSecurity,
    production: bool,
    existing_topic: bool,
    max_message_bytes: usize,
    max_in_flight: usize,
    max_in_flight_bytes: usize,
    lease: Duration,
    producer_timeout: Duration,
    receive_timeout: Duration,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KafkaTopology {
    pub partitions: i32,
    pub replication_factor: i32,
    pub retention_ms: u64,
}

impl Default for KafkaTopology {
    fn default() -> Self {
        Self {
            partitions: 1,
            replication_factor: 1,
            retention_ms: 7 * 24 * 60 * 60 * 1_000,
        }
    }
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum KafkaSaslMechanism {
    #[default]
    Plain,
    ScramSha256,
    ScramSha512,
}

impl KafkaSaslMechanism {
    pub(crate) const fn as_config(self) -> &'static str {
        match self {
            Self::Plain => "PLAIN",
            Self::ScramSha256 => "SCRAM-SHA-256",
            Self::ScramSha512 => "SCRAM-SHA-512",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KafkaSecurity {
    Plaintext,
    Tls {
        ca_handle: Option<String>,
    },
    SaslTls {
        mechanism: KafkaSaslMechanism,
        secrets: KafkaSecretHandles,
        ca_handle: Option<String>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KafkaSecretHandles {
    pub username: String,
    pub password: String,
}

#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub enum KafkaValidationError {
    #[error("Kafka bootstrap server configuration is invalid")]
    BootstrapServers,
    #[error("Kafka topic or group identifier is invalid")]
    Identifier,
    #[error("Kafka topic topology is invalid")]
    Topology,
    #[error("Kafka flow-control limits are invalid")]
    FlowControl,
    #[error("Kafka lease or timeout is invalid")]
    Timeout,
    #[error("production Kafka requires authenticated TLS")]
    ProductionSecurity,
    #[error("Kafka secret handle configuration is invalid")]
    SecretHandle,
}

impl KafkaOptions {
    #[must_use]
    pub fn new(
        bootstrap_servers: impl Into<String>,
        topic: impl Into<String>,
        group_id: impl Into<String>,
    ) -> Self {
        Self {
            bootstrap_servers: bootstrap_servers.into(),
            topic: topic.into(),
            group_id: group_id.into(),
            topology: KafkaTopology::default(),
            security: KafkaSecurity::Plaintext,
            production: false,
            existing_topic: false,
            max_message_bytes: MAX_KAFKA_MESSAGE_BYTES,
            max_in_flight: 128,
            max_in_flight_bytes: MAX_KAFKA_IN_FLIGHT_BYTES,
            lease: Duration::from_secs(10),
            producer_timeout: Duration::from_secs(10),
            receive_timeout: Duration::from_millis(100),
        }
    }

    #[must_use]
    pub fn with_topology(mut self, topology: KafkaTopology) -> Self {
        self.topology = topology;
        self
    }

    #[must_use]
    pub fn with_security(mut self, security: KafkaSecurity) -> Self {
        self.security = security;
        self
    }

    /// Uses a topic that someone else owns: it must exist, and its topology is not checked.
    #[must_use]
    pub fn with_existing_topic(mut self) -> Self {
        self.existing_topic = true;
        self
    }

    #[must_use]
    pub fn for_production(mut self) -> Self {
        self.production = true;
        self
    }

    #[must_use]
    pub fn with_flow_control(
        mut self,
        max_message_bytes: usize,
        max_in_flight: usize,
        max_in_flight_bytes: usize,
    ) -> Self {
        self.max_message_bytes = max_message_bytes;
        self.max_in_flight = max_in_flight;
        self.max_in_flight_bytes = max_in_flight_bytes;
        self
    }

    #[must_use]
    pub fn with_timeouts(
        mut self,
        lease: Duration,
        producer_timeout: Duration,
        receive_timeout: Duration,
    ) -> Self {
        self.lease = lease;
        self.producer_timeout = producer_timeout;
        self.receive_timeout = receive_timeout;
        self
    }

    pub fn validate(&self) -> Result<(), KafkaValidationError> {
        if !Self::valid_bootstrap_servers(&self.bootstrap_servers) {
            return Err(KafkaValidationError::BootstrapServers);
        }
        if !Self::valid_identifier(&self.topic, MAX_TOPIC_BYTES)
            || !Self::valid_identifier(&self.group_id, MAX_GROUP_BYTES)
        {
            return Err(KafkaValidationError::Identifier);
        }
        if self.topology.partitions <= 0
            || self.topology.partitions > 1_024
            || self.topology.replication_factor <= 0
            || self.topology.replication_factor > 10
            || self.topology.retention_ms == 0
            || self.topology.retention_ms > MAX_RETENTION_MS
        {
            return Err(KafkaValidationError::Topology);
        }
        if self.max_message_bytes == 0
            || self.max_message_bytes > MAX_KAFKA_MESSAGE_BYTES
            || self.max_in_flight == 0
            || self.max_in_flight > MAX_KAFKA_IN_FLIGHT
            || self.max_in_flight_bytes < self.max_message_bytes
            || self.max_in_flight_bytes > MAX_KAFKA_IN_FLIGHT_BYTES
        {
            return Err(KafkaValidationError::FlowControl);
        }
        if self.lease.is_zero()
            || self.lease > MAX_POSTGRES_JOB_OUTBOX_LEASE
            || self.producer_timeout.is_zero()
            || self.producer_timeout > Duration::from_secs(60)
            || self.receive_timeout.is_zero()
            || self.receive_timeout > Duration::from_secs(5)
        {
            return Err(KafkaValidationError::Timeout);
        }
        if self.production && !matches!(self.security, KafkaSecurity::SaslTls { .. }) {
            return Err(KafkaValidationError::ProductionSecurity);
        }
        if let KafkaSecurity::SaslTls {
            secrets, ca_handle, ..
        } = &self.security
            && (secrets.username.trim().is_empty()
                || secrets.password.trim().is_empty()
                || secrets.username.len() > 128
                || secrets.password.len() > 128
                || ca_handle
                    .as_ref()
                    .is_some_and(|handle| handle.trim().is_empty() || handle.len() > 128))
        {
            return Err(KafkaValidationError::SecretHandle);
        }
        if let KafkaSecurity::Tls { ca_handle } = &self.security
            && ca_handle
                .as_ref()
                .is_some_and(|handle| handle.trim().is_empty() || handle.len() > 128)
        {
            return Err(KafkaValidationError::SecretHandle);
        }
        Ok(())
    }

    pub(crate) fn bootstrap_servers(&self) -> &str {
        &self.bootstrap_servers
    }

    pub(crate) fn topic(&self) -> &str {
        &self.topic
    }

    pub(crate) fn group_id(&self) -> &str {
        &self.group_id
    }

    pub(crate) const fn existing_topic(&self) -> bool {
        self.existing_topic
    }

    pub(crate) const fn topology(&self) -> KafkaTopology {
        self.topology
    }

    pub(crate) fn security(&self) -> &KafkaSecurity {
        &self.security
    }

    pub(crate) const fn max_message_bytes(&self) -> usize {
        self.max_message_bytes
    }

    pub(crate) const fn max_in_flight(&self) -> usize {
        self.max_in_flight
    }

    pub(crate) const fn max_in_flight_bytes(&self) -> usize {
        self.max_in_flight_bytes
    }

    pub(crate) const fn lease(&self) -> Duration {
        self.lease
    }

    pub(crate) const fn producer_timeout(&self) -> Duration {
        self.producer_timeout
    }

    pub(crate) const fn receive_timeout(&self) -> Duration {
        self.receive_timeout
    }

    fn valid_identifier(value: &str, max_bytes: usize) -> bool {
        !value.is_empty()
            && value.len() <= max_bytes
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
            && !matches!(value, "." | "..")
    }

    fn valid_bootstrap_servers(value: &str) -> bool {
        !value.is_empty()
            && value.len() <= MAX_BROKERS_BYTES
            && value.split(',').all(Self::valid_bootstrap_server)
    }

    fn valid_bootstrap_server(value: &str) -> bool {
        if value.is_empty() || value.trim() != value {
            return false;
        }
        let (host, port, ipv6) = if let Some(bracketed) = value.strip_prefix('[') {
            let Some((host, suffix)) = bracketed.split_once(']') else {
                return false;
            };
            let Some(port) = suffix.strip_prefix(':') else {
                return false;
            };
            if host.parse::<Ipv6Addr>().is_err() {
                return false;
            }
            (host, port, true)
        } else {
            let Some((host, port)) = value.rsplit_once(':') else {
                return false;
            };
            if host.contains(':') {
                return false;
            }
            (host, port, false)
        };
        if !port.parse::<u16>().is_ok_and(|port| port != 0) {
            return false;
        }
        if ipv6 {
            return true;
        }
        if host.parse::<Ipv4Addr>().is_ok() {
            return true;
        }
        let hostname = host.strip_suffix('.').unwrap_or(host);
        !hostname.is_empty()
            && hostname.len() <= 253
            && hostname.split('.').all(|label| {
                !label.is_empty()
                    && label.len() <= 63
                    && label.as_bytes()[0].is_ascii_alphanumeric()
                    && label.as_bytes()[label.len() - 1].is_ascii_alphanumeric()
                    && label
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
            })
    }
}

#[cfg(test)]
mod tests {
    use super::{
        KafkaOptions, KafkaSaslMechanism, KafkaSecretHandles, KafkaSecurity, KafkaTopology,
        KafkaValidationError,
    };

    #[test]
    fn production_requires_sasl_over_tls_and_secret_handles() {
        // Arrange
        let plaintext = KafkaOptions::new("localhost:9092", "jobs", "workers").for_production();
        let authenticated = KafkaOptions::new("broker:9093", "jobs", "workers")
            .with_security(KafkaSecurity::SaslTls {
                mechanism: KafkaSaslMechanism::ScramSha256,
                secrets: KafkaSecretHandles {
                    username: "secret/kafka-user".into(),
                    password: "secret/kafka-password".into(),
                },
                ca_handle: Some("secret/kafka-ca".into()),
            })
            .for_production();

        // Act
        let insecure_result = plaintext.validate();
        let secure_result = authenticated.validate();

        // Assert
        assert_eq!(
            insecure_result,
            Err(KafkaValidationError::ProductionSecurity)
        );
        assert!(secure_result.is_ok());
    }

    #[test]
    fn topic_topology_and_flow_control_are_bounded() {
        // Arrange
        let invalid_identifier = KafkaOptions::new("localhost:9092", "user/topic", "workers");
        let invalid_topology = KafkaOptions::new("localhost:9092", "jobs", "workers")
            .with_topology(KafkaTopology {
                partitions: 0,
                replication_factor: 0,
                retention_ms: 0,
            });
        let invalid_flow =
            KafkaOptions::new("localhost:9092", "jobs", "workers").with_flow_control(8, 1, 4);

        // Act
        let identifier_result = invalid_identifier.validate();
        let topology_result = invalid_topology.validate();
        let flow_result = invalid_flow.validate();

        // Assert
        assert_eq!(identifier_result, Err(KafkaValidationError::Identifier));
        assert_eq!(topology_result, Err(KafkaValidationError::Topology));
        assert_eq!(flow_result, Err(KafkaValidationError::FlowControl));
    }

    #[test]
    fn bootstrap_servers_require_valid_hosts_and_ports() {
        // Arrange
        let valid = KafkaOptions::new(
            "localhost:9092,[::1]:9093,broker.internal.:9094",
            "jobs",
            "workers",
        );
        let invalid =
            KafkaOptions::new("localhost:0, bad host:9092,broker:65536", "jobs", "workers");

        // Act
        let valid_result = valid.validate();
        let invalid_result = invalid.validate();

        // Assert
        assert!(valid_result.is_ok());
        assert_eq!(invalid_result, Err(KafkaValidationError::BootstrapServers));
    }
}
