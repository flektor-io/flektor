//! Kafka providers of the Host: the PostgreSQL-backed internal job queue and the event ingress.

mod options;

mod adapter;
mod ingress;
mod offsets;

pub use options::{
    KafkaOptions, KafkaSaslMechanism, KafkaSecretHandles, KafkaSecurity, KafkaTopology,
    KafkaValidationError, MAX_KAFKA_IN_FLIGHT, MAX_KAFKA_IN_FLIGHT_BYTES, MAX_KAFKA_MESSAGE_BYTES,
};

pub use adapter::{
    KafkaJobConsumer, KafkaJobQueue, KafkaObservation, KafkaQueueBundle, OutboxRelay,
};
pub use ingress::{IngestOutcome, KafkaEventIngress, KafkaEventSource};
