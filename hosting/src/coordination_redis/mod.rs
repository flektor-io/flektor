//! Redis-backed coordination that several Hosts share: flow control, cache, and circuit breakers.

mod cache_store;
mod circuit_breaker;
mod flow_control;
mod options;
mod plane;
mod workflow_circuit_breaker;

pub use options::{
    DEFAULT_REDIS_COMMAND_TIMEOUT, DEFAULT_REDIS_CONNECT_TIMEOUT, DEFAULT_REDIS_POOL_SIZE,
    MAX_REDIS_COMMAND_TIMEOUT, MAX_REDIS_CONNECT_TIMEOUT, MAX_REDIS_POOL_SIZE, MIN_REDIS_TIMEOUT,
    RedisOptions, RedisOptionsError,
};

pub use cache_store::{MAX_REDIS_CACHE_VALUE_BYTES, RedisCacheControl, RedisCacheProvider};
pub use circuit_breaker::RedisCircuitBreakerStore;
pub use flow_control::RedisFlowControlStore;
pub use plane::{MIN_SUPPORTED_REDIS_VERSION, RedisControlError, RedisControlPlane};
pub use workflow_circuit_breaker::RedisWorkflowCircuitBreaker;
