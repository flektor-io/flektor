//! Settings that the Kafka job queue and the Kafka event sources share.

use std::net::{IpAddr, Ipv6Addr};

use flektor_contracts::ports::SecretRef;
use serde::{Deserialize, Serialize};

use crate::host::HostConfigError;

/// The transport security of a Kafka cluster.
#[derive(Clone, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(tag = "protocol", rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
pub enum HostKafkaSecurity {
    /// Accepted only for brokers on the same machine, outside `durable-production`.
    #[non_exhaustive]
    Plaintext {},
    /// TLS without client authentication.
    #[non_exhaustive]
    Tls {
        /// The reference of the PEM certificate authority.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ca: Option<SecretRef>,
    },
    /// TLS with SASL authentication.
    #[non_exhaustive]
    #[serde(rename_all = "camelCase")]
    SaslTls {
        /// The SASL mechanism.
        mechanism: HostKafkaSaslMechanism,
        /// The reference of the user name.
        username: SecretRef,
        /// The reference of the password.
        password: SecretRef,
        /// The reference of the PEM certificate authority.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        ca: Option<SecretRef>,
    },
}

impl HostKafkaSecurity {
    /// Selects unauthenticated Kafka transport.
    #[must_use]
    pub fn plaintext() -> Self {
        Self::Plaintext {}
    }

    pub(crate) fn is_plaintext(&self) -> bool {
        matches!(self, Self::Plaintext {})
    }

    pub(crate) fn is_sasl_tls(&self) -> bool {
        matches!(self, Self::SaslTls { .. })
    }

    /// Selects TLS transport with an optional certificate-authority reference.
    pub fn tls(ca: Option<SecretRef>) -> Result<Self, HostConfigError> {
        if ca
            .as_ref()
            .is_some_and(|reference| !Self::valid_secret_reference(reference))
        {
            return Err(HostConfigError::invalid("hostConfig.kafka.security.ca"));
        }
        Ok(Self::Tls { ca })
    }

    /// Selects SASL over TLS with optional custom certificate authority.
    pub fn sasl_tls(
        mechanism: HostKafkaSaslMechanism,
        username: SecretRef,
        password: SecretRef,
        ca: Option<SecretRef>,
    ) -> Result<Self, HostConfigError> {
        if !Self::valid_secret_reference(&username)
            || !Self::valid_secret_reference(&password)
            || ca
                .as_ref()
                .is_some_and(|reference| !Self::valid_secret_reference(reference))
        {
            return Err(HostConfigError::invalid("hostConfig.kafka.security"));
        }
        Ok(Self::SaslTls {
            mechanism,
            username,
            password,
            ca,
        })
    }

    pub(crate) fn validate(&self, field: &str) -> Result<(), HostConfigError> {
        match self {
            Self::Plaintext {} => Ok(()),
            Self::Tls { ca } => {
                if ca
                    .as_ref()
                    .is_some_and(|reference| !Self::valid_secret_reference(reference))
                {
                    return Err(HostConfigError::invalid(format!("{field}.ca")));
                }
                Ok(())
            }
            Self::SaslTls {
                username,
                password,
                ca,
                ..
            } => {
                if !Self::valid_secret_reference(username)
                    || !Self::valid_secret_reference(password)
                    || ca
                        .as_ref()
                        .is_some_and(|reference| !Self::valid_secret_reference(reference))
                {
                    return Err(HostConfigError::invalid(field));
                }
                Ok(())
            }
        }
    }

    fn valid_secret_reference(reference: &SecretRef) -> bool {
        reference.r#type == "secret_ref"
            && !reference.reference.trim().is_empty()
            && reference.reference.len() <= 128
            && !reference
                .reference
                .bytes()
                .any(|byte| byte.is_ascii_control())
    }
}

pub(crate) fn is_loopback_bootstrap_servers(bootstrap_servers: &str) -> bool {
    is_valid_kafka_bootstrap_servers(bootstrap_servers)
        && bootstrap_servers.split(',').all(|server| {
            parse_bootstrap_host(server).is_some_and(|host| {
                host == "localhost"
                    || host
                        .parse::<IpAddr>()
                        .is_ok_and(|address| address.is_loopback())
            })
        })
}

const MAX_KAFKA_BROKERS_BYTES: usize = 1_024;
const MAX_KAFKA_TOPIC_BYTES: usize = 249;
const MAX_KAFKA_GROUP_BYTES: usize = 128;

pub(crate) fn is_valid_kafka_bootstrap_servers(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= MAX_KAFKA_BROKERS_BYTES
        && value.split(',').all(|server| {
            parse_bootstrap_host(server)
                .is_some_and(|host| host.parse::<IpAddr>().is_ok() || is_valid_kafka_hostname(host))
        })
}

pub(crate) fn is_valid_kafka_topic(value: &str) -> bool {
    is_valid_kafka_identifier(value, MAX_KAFKA_TOPIC_BYTES)
}

pub(crate) fn is_valid_kafka_group_id(value: &str) -> bool {
    is_valid_kafka_identifier(value, MAX_KAFKA_GROUP_BYTES)
}

fn is_valid_kafka_identifier(value: &str, maximum_bytes: usize) -> bool {
    !value.is_empty()
        && value.len() <= maximum_bytes
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
        && !matches!(value, "." | "..")
}

fn parse_bootstrap_host(server: &str) -> Option<&str> {
    if server.is_empty() || server.trim() != server {
        return None;
    }
    let (host, port) = if let Some(bracketed) = server.strip_prefix('[') {
        let (host, suffix) = bracketed.split_once(']')?;
        let port = suffix.strip_prefix(':')?;
        if host.parse::<Ipv6Addr>().is_err() {
            return None;
        }
        (host, port)
    } else {
        let (host, port) = server.rsplit_once(':')?;
        if host.contains(':') {
            return None;
        }
        (host, port)
    };
    if !port.parse::<u16>().is_ok_and(|port| port != 0) {
        return None;
    }
    Some(host)
}

fn is_valid_kafka_hostname(host: &str) -> bool {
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

/// A supported SASL mechanism.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[non_exhaustive]
pub enum HostKafkaSaslMechanism {
    /// `PLAIN`.
    #[serde(rename = "PLAIN")]
    Plain,
    /// `SCRAM-SHA-256`.
    #[serde(rename = "SCRAM-SHA-256")]
    ScramSha256,
    /// `SCRAM-SHA-512`.
    #[serde(rename = "SCRAM-SHA-512")]
    ScramSha512,
}

/// The topology of a topic that the Host creates or verifies.
#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[non_exhaustive]
pub struct HostKafkaTopology {
    /// Number of partitions.
    pub partitions: i32,
    /// Number of replicas of each partition.
    pub replication_factor: i32,
    /// How long the broker keeps a record.
    pub retention_ms: u64,
}

impl HostKafkaTopology {
    /// Creates a topic topology after validating its positive limits.
    pub fn new(
        partitions: i32,
        replication_factor: i32,
        retention_ms: u64,
    ) -> Result<Self, HostConfigError> {
        let value = Self {
            partitions,
            replication_factor,
            retention_ms,
        };
        value.validate()?;
        Ok(value)
    }

    pub(crate) fn validate(&self) -> Result<(), HostConfigError> {
        if self.partitions <= 0
            || self.partitions > 1_024
            || self.replication_factor <= 0
            || self.replication_factor > 10
            || self.retention_ms == 0
            || self.retention_ms > 365 * 24 * 60 * 60 * 1_000
        {
            return Err(HostConfigError::invalid("hostConfig.kafka.topology"));
        }
        Ok(())
    }
}

/// Bounds of the records that the Host holds.
#[derive(Clone, Copy, Debug, Default, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
#[non_exhaustive]
pub struct HostKafkaFlowControl {
    /// Largest record.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_message_bytes: Option<usize>,
    /// Largest number of records in flight.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_in_flight: Option<usize>,
    /// Largest total size of the records in flight.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_in_flight_bytes: Option<usize>,
}

impl HostKafkaFlowControl {
    /// Sets the largest Kafka record.
    #[must_use]
    pub fn with_max_message_bytes(mut self, max_message_bytes: usize) -> Self {
        self.max_message_bytes = Some(max_message_bytes);
        self
    }

    /// Sets the largest number of Kafka records in flight.
    #[must_use]
    pub fn with_max_in_flight(mut self, max_in_flight: usize) -> Self {
        self.max_in_flight = Some(max_in_flight);
        self
    }

    /// Sets the largest total size of Kafka records in flight.
    #[must_use]
    pub fn with_max_in_flight_bytes(mut self, max_in_flight_bytes: usize) -> Self {
        self.max_in_flight_bytes = Some(max_in_flight_bytes);
        self
    }
}

#[cfg(all(feature = "kafka", not(target_arch = "wasm32")))]
pub(super) mod provider {
    use std::net::IpAddr;

    use flektor_contracts::domain::error::CoreError;
    use flektor_host::queue_kafka::{
        KafkaOptions, KafkaSaslMechanism, KafkaSecretHandles, KafkaSecurity, KafkaTopology,
        MAX_KAFKA_IN_FLIGHT_BYTES, MAX_KAFKA_MESSAGE_BYTES,
    };

    use super::{
        HostKafkaFlowControl, HostKafkaSaslMechanism, HostKafkaSecurity, HostKafkaTopology,
    };

    const DEFAULT_MAX_IN_FLIGHT: usize = 128;

    /// The settings of one topic, as a section declares them.
    pub(in crate::host::sections) struct TopicSettings<'a> {
        /// The path of the section, for errors.
        pub(in crate::host::sections) section: &'a str,
        pub(in crate::host::sections) bootstrap_servers: &'a str,
        pub(in crate::host::sections) topic: &'a str,
        pub(in crate::host::sections) group_id: &'a str,
        pub(in crate::host::sections) security: Option<&'a HostKafkaSecurity>,
        pub(in crate::host::sections) topology: Option<HostKafkaTopology>,
        pub(in crate::host::sections) flow_control: HostKafkaFlowControl,
    }

    impl TopicSettings<'_> {
        /// Validates the settings without connecting.
        pub(in crate::host::sections) fn options(
            &self,
            production: bool,
        ) -> Result<KafkaOptions, CoreError> {
            let security = self
                .security
                .map_or(KafkaSecurity::Plaintext, Self::security);
            if security == KafkaSecurity::Plaintext && !Self::is_loopback(self.bootstrap_servers) {
                return Err(self.invalid("brokers outside loopback require TLS"));
            }
            let mut options = KafkaOptions::new(self.bootstrap_servers, self.topic, self.group_id)
                .with_security(security)
                .with_flow_control(
                    self.flow_control
                        .max_message_bytes
                        .unwrap_or(MAX_KAFKA_MESSAGE_BYTES),
                    self.flow_control
                        .max_in_flight
                        .unwrap_or(DEFAULT_MAX_IN_FLIGHT),
                    self.flow_control
                        .max_in_flight_bytes
                        .unwrap_or(MAX_KAFKA_IN_FLIGHT_BYTES),
                );
            if let Some(topology) = self.topology {
                options = options.with_topology(KafkaTopology {
                    partitions: topology.partitions,
                    replication_factor: topology.replication_factor,
                    retention_ms: topology.retention_ms,
                });
            }
            if production {
                options = options.for_production();
            }
            options
                .validate()
                .map_err(|error| self.invalid(&error.to_string()))?;
            Ok(options)
        }

        fn security(security: &HostKafkaSecurity) -> KafkaSecurity {
            match security {
                HostKafkaSecurity::Plaintext {} => KafkaSecurity::Plaintext,
                HostKafkaSecurity::Tls { ca } => KafkaSecurity::Tls {
                    ca_handle: ca.as_ref().map(|secret| secret.reference.clone()),
                },
                HostKafkaSecurity::SaslTls {
                    mechanism,
                    username,
                    password,
                    ca,
                } => KafkaSecurity::SaslTls {
                    mechanism: match mechanism {
                        HostKafkaSaslMechanism::Plain => KafkaSaslMechanism::Plain,
                        HostKafkaSaslMechanism::ScramSha256 => KafkaSaslMechanism::ScramSha256,
                        HostKafkaSaslMechanism::ScramSha512 => KafkaSaslMechanism::ScramSha512,
                    },
                    secrets: KafkaSecretHandles {
                        username: username.reference.clone(),
                        password: password.reference.clone(),
                    },
                    ca_handle: ca.as_ref().map(|secret| secret.reference.clone()),
                },
            }
        }

        fn is_loopback(bootstrap_servers: &str) -> bool {
            bootstrap_servers.split(',').all(|server| {
                server.rsplit_once(':').is_some_and(|(host, _)| {
                    let host = host.trim_start_matches('[').trim_end_matches(']');
                    host == "localhost" || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
                })
            })
        }

        fn invalid(&self, reason: &str) -> CoreError {
            CoreError::InvalidCommand {
                reason: format!("{}: {reason}", self.section),
            }
        }
    }

    #[cfg(test)]
    mod tests {
        use super::{HostKafkaFlowControl, TopicSettings};

        #[test]
        fn plaintext_is_accepted_only_for_loopback_outside_production() {
            // Arrange
            let settings = |bootstrap_servers| TopicSettings {
                section: "jobQueue",
                bootstrap_servers,
                topic: "jobs",
                group_id: "workers",
                security: None,
                topology: None,
                flow_control: HostKafkaFlowControl::default(),
            };

            // Act
            let results = [
                settings("localhost:9092,[::1]:9093").options(false),
                settings("127.0.0.1:9092").options(true),
                settings("localhost:9092,broker:9092").options(false),
            ];

            // Assert
            assert_eq!(results.map(|result| result.is_ok()), [true, false, false]);
        }
    }
}
