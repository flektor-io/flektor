//! Redis-backed distributed control adapters for the Host.

#[cfg(feature = "redis")]
mod cache_store;
#[cfg(feature = "redis")]
mod circuit_breaker;
#[cfg(feature = "redis")]
mod flow_control;
mod options;
#[cfg(feature = "redis")]
mod plane;
#[cfg(feature = "redis")]
mod workflow_circuit_breaker;

pub use options::{
    DEFAULT_REDIS_COMMAND_TIMEOUT, DEFAULT_REDIS_CONNECT_TIMEOUT, DEFAULT_REDIS_POOL_SIZE,
    MAX_REDIS_COMMAND_TIMEOUT, MAX_REDIS_CONNECT_TIMEOUT, MAX_REDIS_POOL_SIZE, MIN_REDIS_TIMEOUT,
    RedisOptions, RedisOptionsError,
};

#[cfg(feature = "redis")]
pub use cache_store::{MAX_REDIS_CACHE_VALUE_BYTES, RedisCacheControl, RedisCacheProvider};
#[cfg(feature = "redis")]
pub use circuit_breaker::RedisCircuitBreakerStore;
#[cfg(feature = "redis")]
pub use flow_control::RedisFlowControlStore;
#[cfg(feature = "redis")]
pub use plane::{MIN_SUPPORTED_REDIS_VERSION, RedisControlError, RedisControlPlane};
#[cfg(feature = "redis")]
pub use workflow_circuit_breaker::RedisWorkflowCircuitBreaker;
