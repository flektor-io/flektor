use crate::domain::utils::{ENGINE_SEMANTICS_VERSION, Version};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Semantics {
    pub version: Version,
    pub default_timeout_ms: u64,
    pub circuit_breaker_threshold: u32,
    pub circuit_breaker_open_for_ms: u64,
}

impl Semantics {
    pub fn for_version(version: Version) -> Self {
        Self {
            version,
            default_timeout_ms: 30_000,
            circuit_breaker_threshold: 5,
            circuit_breaker_open_for_ms: 30_000,
        }
    }

    pub fn current() -> Self {
        Self::for_version(ENGINE_SEMANTICS_VERSION)
    }
}

impl Default for Semantics {
    fn default() -> Self {
        Self::current()
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::workflow::{Semantics, Version};

    #[test]
    fn semantics_defaults_and_versioned_values_are_stable() {
        // Arrange
        let version = Version::new(2, 1, 0);

        // Act
        let semantics = Semantics::for_version(version);
        let current = Semantics::current();

        // Assert
        assert_eq!(semantics.version, version);
        assert_eq!(semantics.default_timeout_ms, 30_000);
        assert_eq!(semantics.circuit_breaker_threshold, 5);
        assert_eq!(semantics.circuit_breaker_open_for_ms, 30_000);
        assert_eq!(Semantics::default(), current);
    }
}
