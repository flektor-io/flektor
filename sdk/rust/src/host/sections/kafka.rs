//! Settings that the Kafka job queue and the Kafka event sources share.

use flektor_contracts::ports::SecretRef;
use serde::{Deserialize, Serialize};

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
