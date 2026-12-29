//! Optional Kafka adapter for the Host's PostgreSQL-backed internal job queue.

mod options;

#[cfg(feature = "kafka")]
mod adapter;
#[cfg(feature = "kafka")]
mod ingress;
#[cfg(feature = "kafka")]
mod offsets;

pub use options::{
    KafkaOptions, KafkaSaslMechanism, KafkaSecretHandles, KafkaSecurity, KafkaTopology,
    KafkaValidationError, MAX_KAFKA_IN_FLIGHT, MAX_KAFKA_MESSAGE_BYTES,
};

#[cfg(feature = "kafka")]
pub use adapter::{
    KafkaJobConsumer, KafkaJobQueue, KafkaObservation, KafkaQueueBundle, OutboxRelay,
};
#[cfg(feature = "kafka")]
pub use ingress::{IngestOutcome, KafkaEventSource};
