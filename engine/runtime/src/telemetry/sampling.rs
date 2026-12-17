use std::array::from_fn as ArrayFromFn;
use std::collections::hash_map::DefaultHasher as CollectionsHashMapDefaultHasher;
use std::collections::{HashMap, VecDeque};
use std::hash::{Hash, Hasher};
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU64, Ordering};
use std::sync::{Mutex, PoisonError};

use crate::domain::context::{ExecutionRef, NodeContext};
use sha2::{Digest, Sha256};

use crate::config::MAX_TRACE_SAMPLE_RATE_BASIS_POINTS;

const CACHE_CAPACITY: usize = 4096;
const CACHE_SHARDS: usize = 32;
const SHARD_CAPACITY: usize = CACHE_CAPACITY / CACHE_SHARDS;

#[derive(Clone, Debug, Eq, Hash, PartialEq)]
struct SamplingCacheKey {
    execution: ExecutionRef,
    trace_id: String,
    rate_basis_points: u16,
    config_generation: u64,
}

struct SamplingCacheShard {
    entries: HashMap<SamplingCacheKey, bool>,
    order: VecDeque<SamplingCacheKey>,
}

impl SamplingCacheShard {
    fn new() -> Self {
        Self {
            entries: HashMap::with_capacity(SHARD_CAPACITY),
            order: VecDeque::with_capacity(SHARD_CAPACITY),
        }
    }

    fn get(&mut self, key: &SamplingCacheKey) -> Option<bool> {
        let sampled = self.entries.get(key).copied()?;
        self.order.retain(|entry| entry != key);
        self.order.push_back(key.clone());
        Some(sampled)
    }

    fn insert(&mut self, key: SamplingCacheKey, sampled: bool) {
        if self.entries.contains_key(&key) {
            self.order.retain(|entry| entry != &key);
        }
        self.entries.insert(key.clone(), sampled);
        self.order.push_back(key);
        while self.entries.len() > SHARD_CAPACITY {
            if let Some(oldest) = self.order.pop_front() {
                self.entries.remove(&oldest);
            }
        }
    }
}

pub(crate) struct SamplingDecisionCache {
    shards: [Mutex<SamplingCacheShard>; CACHE_SHARDS],
}

impl SamplingDecisionCache {
    fn new() -> Self {
        Self {
            shards: ArrayFromFn(|_| Mutex::new(SamplingCacheShard::new())),
        }
    }

    fn shard_index(key: &SamplingCacheKey) -> usize {
        let mut hasher = CollectionsHashMapDefaultHasher::new();
        key.hash(&mut hasher);
        (hasher.finish() as usize) % CACHE_SHARDS
    }

    fn get(&self, key: &SamplingCacheKey) -> Option<bool> {
        self.shards[Self::shard_index(key)]
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(key)
    }

    fn insert(&self, key: SamplingCacheKey, sampled: bool) {
        self.shards[Self::shard_index(&key)]
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .insert(key, sampled);
    }

    #[cfg(test)]
    fn len(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| {
                shard
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .entries
                    .len()
            })
            .sum()
    }

    #[cfg(test)]
    fn shard_len(&self, index: usize) -> usize {
        self.shards[index]
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entries
            .len()
    }

    #[cfg(test)]
    fn contains(&self, key: &SamplingCacheKey) -> bool {
        self.shards[Self::shard_index(key)]
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .entries
            .contains_key(key)
    }
}

pub(crate) struct SamplingState {
    cache: SamplingDecisionCache,
    updating: AtomicBool,
    enabled: AtomicBool,
    rate_basis_points: AtomicU16,
    config_generation: AtomicU64,
}

impl SamplingState {
    pub(crate) fn new(enabled: bool, rate_basis_points: u16) -> Self {
        Self {
            cache: SamplingDecisionCache::new(),
            updating: AtomicBool::new(false),
            enabled: AtomicBool::new(enabled),
            rate_basis_points: AtomicU16::new(rate_basis_points),
            config_generation: AtomicU64::new(0),
        }
    }

    pub(crate) fn apply(&self, enabled: bool, rate_basis_points: u16) {
        self.updating.store(true, Ordering::Release);
        self.enabled.store(enabled, Ordering::Release);
        self.rate_basis_points
            .store(rate_basis_points, Ordering::Release);
        self.config_generation.fetch_add(1, Ordering::AcqRel);
        self.updating.store(false, Ordering::Release);
    }

    #[cfg(test)]
    pub(crate) fn config_generation(&self) -> u64 {
        self.config_generation.load(Ordering::Acquire)
    }

    fn configuration(&self) -> (bool, u16, u64) {
        loop {
            if self.updating.load(Ordering::Acquire) {
                continue;
            }
            let generation = self.config_generation.load(Ordering::Acquire);
            let enabled = self.enabled.load(Ordering::Acquire);
            let rate_basis_points = self.rate_basis_points.load(Ordering::Acquire);
            if !self.updating.load(Ordering::Acquire)
                && generation == self.config_generation.load(Ordering::Acquire)
            {
                return (enabled, rate_basis_points, generation);
            }
        }
    }

    pub(crate) fn should_sample(&self, context: &NodeContext) -> bool {
        let (enabled, rate_basis_points, config_generation) = self.configuration();
        if !enabled {
            return false;
        }
        if rate_basis_points == 0 {
            return false;
        }
        if rate_basis_points >= MAX_TRACE_SAMPLE_RATE_BASIS_POINTS {
            return true;
        }

        let trace_id = context.execution.trace_context().traceparent.trace_id();
        let key = SamplingCacheKey {
            execution: context.execution.execution.clone(),
            trace_id: trace_id.to_owned(),
            rate_basis_points,
            config_generation,
        };
        if let Some(sampled) = self.cache.get(&key) {
            return sampled;
        }
        let digest = Sha256::digest(trace_id.as_bytes());
        let bucket =
            u16::from_be_bytes([digest[0], digest[1]]) % MAX_TRACE_SAMPLE_RATE_BASIS_POINTS;
        let sampled = bucket < rate_basis_points;
        self.cache.insert(key, sampled);
        sampled
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::thread;

    use super::{SHARD_CAPACITY, SamplingCacheKey};
    use crate::domain::context::{ExecutionContext, ExecutionRef, NodeContext};
    use crate::telemetry::sampling::{SamplingDecisionCache, SamplingState};

    fn context(execution_id: &str, trace_id: &str) -> NodeContext {
        NodeContext {
            execution: ExecutionContext {
                execution: ExecutionRef::new(execution_id, "run-1").expect("execution"),
                trace_id: trace_id.into(),
                ..ExecutionContext::default()
            },
            ..NodeContext::default()
        }
    }

    #[test]
    fn cache_keeps_sampling_decisions_deterministic_per_execution_trace_rate_and_generation() {
        // Arrange
        let state = SamplingState::new(true, 5_000);
        let first = context("execution-1", "trace-1");
        let second = context("execution-2", "trace-1");

        // Act
        let first_decision = state.should_sample(&first);
        let repeated_decision = state.should_sample(&first);
        let second_decision = state.should_sample(&second);

        // Assert
        assert_eq!(first_decision, repeated_decision);
        assert_eq!(state.config_generation(), 0);
        assert!(state.cache.len() >= 2);
        assert_eq!(first_decision, second_decision);
    }

    #[test]
    fn reload_increments_generation_and_uses_a_new_cache_key() {
        // Arrange
        let state = SamplingState::new(true, 5_000);
        let context = context("execution-1", "trace-1");
        let _ = state.should_sample(&context);

        // Act
        state.apply(true, 5_000);
        let _ = state.should_sample(&context);

        // Assert
        assert_eq!(state.config_generation(), 1);
        assert_eq!(state.cache.len(), 2);
    }

    #[test]
    fn cache_evicts_oldest_entries_within_a_shard() {
        // Arrange
        let cache = SamplingDecisionCache::new();
        let mut keys = Vec::with_capacity(SHARD_CAPACITY + 1);
        let mut index = 0;
        while keys.len() <= SHARD_CAPACITY {
            let key = SamplingCacheKey {
                execution: ExecutionRef::new(format!("execution-{index}"), "run-1")
                    .expect("execution"),
                trace_id: format!("trace-{index}"),
                rate_basis_points: 5_000,
                config_generation: 0,
            };
            if SamplingDecisionCache::shard_index(&key) == 0 {
                keys.push(key);
            }
            index += 1;
        }
        let oldest = keys.first().cloned().expect("oldest key");
        let newest = keys.last().cloned().expect("newest key");

        // Act
        for key in keys {
            cache.insert(key, true);
        }

        // Assert
        assert_eq!(cache.shard_len(0), SHARD_CAPACITY);
        assert!(!cache.contains(&oldest));
        assert!(cache.contains(&newest));
    }

    #[test]
    fn poisoned_sampling_cache_shard_remains_usable() {
        // Arrange
        let cache = Arc::new(SamplingDecisionCache::new());
        let poisoned_shard = Arc::clone(&cache);
        let panic = thread::spawn(move || {
            let _guard = poisoned_shard.shards[0].lock().expect("cache shard");
            panic!("sampling calculation failed");
        })
        .join();
        let key = SamplingCacheKey {
            execution: ExecutionRef::new("execution-1", "run-1").expect("execution"),
            trace_id: "trace-1".into(),
            rate_basis_points: 5_000,
            config_generation: 0,
        };

        // Act
        cache.insert(key.clone(), true);
        let sampled = cache.get(&key);

        // Assert
        assert!(panic.is_err());
        assert_eq!(sampled, Some(true));
    }
}
