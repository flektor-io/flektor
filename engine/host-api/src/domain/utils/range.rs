use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter, Result as FmtResult};

use crate::domain::utils::{Version, VersionRejection};

/// Inclusive-minimum, exclusive-maximum range used by DSL compatibility checks.
///
/// The wire representation is unchanged by the contextual [`DslVersionRange`]
/// alias. Keep the upper bound exclusive: this is the compatibility convention
/// used by the supported DSL range.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct VersionRange {
    pub min: Version,
    pub max_exclusive: Version,
}

/// Contextual name for the workflow DSL compatibility range.
///
/// This is an alias rather than a newtype so existing serialized values and
/// Rust call sites using [`VersionRange`] remain compatible.
pub type DslVersionRange = VersionRange;

impl Default for VersionRange {
    fn default() -> Self {
        Self {
            min: Version::init(),
            max_exclusive: Version::new(1, 1, 0),
        }
    }
}

impl VersionRange {
    pub const fn new(min: Version, max_exclusive: Version) -> Self {
        Self { min, max_exclusive }
    }

    pub fn contains(&self, version: Version) -> bool {
        version >= self.min && version < self.max_exclusive
    }

    pub fn rejection(&self, version: Version) -> Option<VersionRejection> {
        if self.contains(version) {
            return None;
        }
        if version < self.min {
            Some(VersionRejection::TooOld)
        } else {
            Some(VersionRejection::TooNew)
        }
    }

    pub fn explain(&self, version: Version) -> Option<String> {
        match self.rejection(version)? {
            VersionRejection::TooNew => Some(format!(
                "version {version} is newer than this engine supports (up to {}, exclusive). Upgrade the engine, or target a supported version.",
                self.max_exclusive
            )),
            VersionRejection::TooOld => Some(format!(
                "version {version} is no longer supported (minimum is {}). Migrate the document to a supported version.",
                self.min
            )),
        }
    }
}

impl Display for VersionRange {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        write!(formatter, ">={}, <{}", self.min, self.max_exclusive)
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::utils::Version;
    use crate::domain::utils::{VersionRange, VersionRejection};

    #[test]
    fn range_contains_and_explains_boundaries() {
        // Arrange
        let range = VersionRange::new(Version::new(1, 0, 0), Version::new(1, 0, 1));
        let default = VersionRange::default();

        // Act
        let min_included = range.contains(Version::new(1, 0, 0));
        let max_excluded = range.contains(Version::new(1, 0, 1));
        let in_range = range.rejection(Version::new(1, 0, 0));
        let too_old = range.rejection(Version::new(0, 9, 0));
        let too_new = range.rejection(Version::new(2, 0, 0));
        let old_explain = range.explain(Version::new(0, 9, 0)).unwrap();
        let new_explain = range.explain(Version::new(2, 0, 0)).unwrap();
        let rendered = range.to_string();

        // Assert
        assert!(min_included);
        assert!(!max_excluded);
        assert_eq!(in_range, None);
        assert_eq!(too_old, Some(VersionRejection::TooOld));
        assert_eq!(too_new, Some(VersionRejection::TooNew));
        assert!(old_explain.contains("minimum"));
        assert!(new_explain.contains("Upgrade"));
        assert_eq!(rendered, ">=1.0.0, <1.0.1");
        assert!(default.contains(Version::init()));
        assert!(!default.contains(Version::new(1, 1, 0)));
    }
}
