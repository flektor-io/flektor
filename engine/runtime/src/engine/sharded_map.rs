use crate::sync::Mutex;
use std::collections::{HashMap, hash_map::DefaultHasher};
use std::hash::{Hash, Hasher};

pub(super) const COORDINATION_SHARDS: usize = 32;

pub(super) struct ShardedMap<K, V> {
    pub(super) shards: Vec<Mutex<HashMap<K, V>>>,
}

impl<K, V> ShardedMap<K, V>
where
    K: Eq + Hash,
{
    pub(super) fn new() -> Self {
        Self::with_shard_count(COORDINATION_SHARDS)
    }

    fn with_shard_count(shard_count: usize) -> Self {
        assert!(shard_count > 0);
        Self {
            shards: (0..shard_count)
                .map(|_| Mutex::new(HashMap::new()))
                .collect(),
        }
    }

    #[cfg(loom)]
    fn with_shards(shard_count: usize) -> Self {
        Self::with_shard_count(shard_count)
    }

    fn shard_index(&self, key: &K) -> usize {
        self.shard_index_for(key)
    }

    fn shard_index_for<Q>(&self, key: &Q) -> usize
    where
        Q: ?Sized + Hash,
    {
        let mut hasher = DefaultHasher::new();
        key.hash(&mut hasher);
        (hasher.finish() as usize) % self.shards.len()
    }

    pub(super) fn with<R>(
        &self,
        key: &K,
        operation: impl FnOnce(&mut HashMap<K, V>) -> R,
    ) -> Result<R, ()> {
        self.shards[self.shard_index(key)]
            .lock()
            .map(|mut shard| operation(&mut shard))
            .map_err(|_| ())
    }

    pub(super) fn drain_all(&self) -> Result<Vec<(K, V)>, ()> {
        let mut entries = Vec::new();
        for shard in &self.shards {
            let mut shard = shard.lock().map_err(|_| ())?;
            entries.extend(shard.drain());
        }
        Ok(entries)
    }

    pub(super) fn len(&self) -> Result<usize, ()> {
        self.shards.iter().try_fold(0usize, |length, shard| {
            shard
                .lock()
                .map(|shard| length + shard.len())
                .map_err(|_| ())
        })
    }
}

impl<V> ShardedMap<String, V> {
    pub(super) fn with_str<R>(
        &self,
        key: &str,
        operation: impl FnOnce(&mut HashMap<String, V>) -> R,
    ) -> Result<R, ()> {
        self.shards[self.shard_index_for(key)]
            .lock()
            .map(|mut shard| operation(&mut shard))
            .map_err(|_| ())
    }
}

#[cfg(all(test, loom))]
mod loom_tests {
    use super::ShardedMap;
    use crate::sync::Arc;
    use loom::thread;

    #[test]
    fn loom_sharded_map_serializes_access_to_one_key() {
        loom::model(|| {
            // Arrange
            let map = Arc::new(ShardedMap::with_shards(2));
            let key = 7_u8;
            let first_map = Arc::clone(&map);
            let second_map = Arc::clone(&map);

            // Act
            let first = thread::spawn(move || {
                first_map
                    .with(&key, |entries| *entries.entry(key).or_default() += 1)
                    .expect("first access");
            });
            let second = thread::spawn(move || {
                second_map
                    .with(&key, |entries| *entries.entry(key).or_default() += 1)
                    .expect("second access");
            });
            first.join().expect("first thread");
            second.join().expect("second thread");

            // Assert
            let value = map
                .with(&key, |entries| entries.get(&key).copied())
                .expect("read access");
            assert_eq!(value, Some(2));
        });
    }

    #[test]
    fn loom_sharded_map_concurrent_insert_remove_do_not_deadlock() {
        loom::model(|| {
            // Arrange
            let map = Arc::new(ShardedMap::with_shards(2));
            let first_key = 0_u8;
            let first_shard = map.shard_index(&first_key);
            let second_key = (1_u8..=u8::MAX)
                .find(|key| map.shard_index(key) != first_shard)
                .expect("key in the other shard");
            let first_map = Arc::clone(&map);
            let second_map = Arc::clone(&map);

            // Act
            let first = thread::spawn(move || {
                first_map.with(&first_key, |entries| {
                    entries.insert(first_key, first_key);
                    entries.remove(&first_key);
                })
            });
            let second = thread::spawn(move || {
                second_map.with(&second_key, |entries| {
                    entries.insert(second_key, second_key);
                    entries.remove(&second_key);
                })
            });
            first.join().expect("first thread").expect("first shard");
            second.join().expect("second thread").expect("second shard");

            // Assert
            assert_eq!(map.len().expect("map length"), 0);
        });
    }

    #[test]
    fn loom_claim_has_a_single_winner() {
        loom::model(|| {
            // Arrange
            let claims = Arc::new(ShardedMap::with_shards(2));
            let key = String::from("execution/invocation");
            let first_claims = Arc::clone(&claims);
            let second_claims = Arc::clone(&claims);
            let first_key = key.clone();
            let second_key = key.clone();

            // Act
            let first = thread::spawn(move || {
                first_claims
                    .with(&first_key, |entries| {
                        if entries.contains_key(&first_key) {
                            false
                        } else {
                            entries.insert(first_key.clone(), "first");
                            true
                        }
                    })
                    .expect("first claim")
            });
            let second = thread::spawn(move || {
                second_claims
                    .with(&second_key, |entries| {
                        if entries.contains_key(&second_key) {
                            false
                        } else {
                            entries.insert(second_key.clone(), "second");
                            true
                        }
                    })
                    .expect("second claim")
            });
            let first_won = first.join().expect("first thread");
            let second_won = second.join().expect("second thread");
            let winners = (if first_won { 1 } else { 0 }) + (if second_won { 1 } else { 0 });
            let released = claims
                .with(&key, |entries| entries.remove(&key))
                .expect("release claim");
            let first_retry_claims = Arc::clone(&claims);
            let second_retry_claims = Arc::clone(&claims);
            let first_retry_key = key.clone();
            let second_retry_key = key.clone();
            let first_retry = thread::spawn(move || {
                first_retry_claims
                    .with(&first_retry_key, |entries| {
                        if entries.contains_key(&first_retry_key) {
                            false
                        } else {
                            entries.insert(first_retry_key.clone(), "retry-first");
                            true
                        }
                    })
                    .expect("first retry claim")
            });
            let second_retry = thread::spawn(move || {
                second_retry_claims
                    .with(&second_retry_key, |entries| {
                        if entries.contains_key(&second_retry_key) {
                            false
                        } else {
                            entries.insert(second_retry_key.clone(), "retry-second");
                            true
                        }
                    })
                    .expect("second retry claim")
            });
            let first_retry_won = first_retry.join().expect("first retry thread");
            let second_retry_won = second_retry.join().expect("second retry thread");
            let retry_winners =
                (if first_retry_won { 1 } else { 0 }) + (if second_retry_won { 1 } else { 0 });
            let claim_count = claims.len().expect("claim count");

            // Assert
            assert_eq!(winners, 1);
            assert!(released.is_some());
            assert_eq!(retry_winners, 1);
            assert_eq!(claim_count, 1);
        });
    }
}
