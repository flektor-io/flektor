use sha2::{Digest, Sha256};

use crate::domain::context::ExecutionRef;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DurableRng {
    state: u64,
}

impl DurableRng {
    pub const fn new(seed: u64) -> Self {
        Self { state: seed }
    }

    pub fn next_u64(&mut self) -> u64 {
        self.state = DurableRng::splitmix64(self.state);
        self.state
    }

    pub fn range_u64(&mut self, min: u64, max_exclusive: u64) -> u64 {
        if min >= max_exclusive {
            return min;
        }
        min + self.next_u64() % (max_exclusive - min)
    }

    pub fn range_usize(&mut self, max_exclusive: usize) -> usize {
        self.range_u64(0, max_exclusive as u64) as usize
    }
}

impl DurableRng {
    pub fn derive_execution_seed(execution: &ExecutionRef) -> u64 {
        let mut digest = Sha256::new();
        digest.update(execution.execution_id.as_bytes());
        digest.update([0]);
        digest.update(execution.run_id.as_bytes());
        DurableRng::digest_u64(digest)
    }

    pub fn derive_node_seed(seed: u64, invocation_id: &str, attempt: i32) -> u64 {
        let mut digest = Sha256::new();
        digest.update(seed.to_be_bytes());
        digest.update([0]);
        digest.update(invocation_id.as_bytes());
        digest.update([0]);
        digest.update(attempt.to_be_bytes());
        DurableRng::digest_u64(digest)
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: SHA-256 has eight prefix bytes."
    )]
    fn digest_u64(digest: Sha256) -> u64 {
        let bytes = digest.finalize();
        u64::from_be_bytes(
            bytes[..8]
                .try_into()
                .expect("SHA-256 has eight prefix bytes"),
        )
    }

    fn splitmix64(mut value: u64) -> u64 {
        value = value.wrapping_add(0x9e3779b97f4a7c15);
        let mut result = value;
        result = (result ^ (result >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
        result = (result ^ (result >> 27)).wrapping_mul(0x94d049bb133111eb);
        result ^ (result >> 31)
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::{DurableRng, ExecutionRef};

    #[test]
    fn execution_seed_has_a_frozen_wire_vector() {
        // Arrange
        let execution = ExecutionRef::new("exec-1", "run-0").expect("valid identity");

        // Act
        let seed = DurableRng::derive_execution_seed(&execution);

        // Assert
        assert_eq!(seed, 6_130_346_059_225_524_513);
    }

    #[test]
    fn node_seed_changes_with_attempt_but_not_replay() {
        // Arrange
        let node = "exec-1:0:pick";

        // Act
        let first = DurableRng::derive_node_seed(42, node, 1);
        let replayed = DurableRng::derive_node_seed(42, node, 1);
        let retried = DurableRng::derive_node_seed(42, node, 2);

        // Assert
        assert_eq!(first, replayed);
        assert_ne!(first, retried);
    }

    #[test]
    fn sequence_and_ranges_are_reproducible_and_bounded() {
        // Arrange
        let mut left = DurableRng::new(42);
        let mut right = DurableRng::new(42);

        // Act
        for _ in 0..32 {
            assert_eq!(left.next_u64(), right.next_u64());
            let left_range = left.range_u64(10, 20);
            let right_range = right.range_u64(10, 20);
            assert_eq!(left_range, right_range);
            assert!((10..20).contains(&left_range));
            assert!(left.range_usize(7) < 7);
            assert!(right.range_usize(7) < 7);
        }

        // Assert
        assert_eq!(left.range_u64(4, 4), 4);
        assert_eq!(left.range_usize(0), 0);
    }

    #[test]
    fn node_seed_scopes_randomness_by_attempt() {
        // Arrange
        let first = DurableRng::derive_node_seed(123, "exec-1:0:pick", 1);
        let replay = DurableRng::derive_node_seed(123, "exec-1:0:pick", 1);

        // Act
        let second = DurableRng::derive_node_seed(123, "exec-1:0:pick", 2);

        // Assert
        assert_eq!(first, replay);
        assert_ne!(first, second);
    }
}
