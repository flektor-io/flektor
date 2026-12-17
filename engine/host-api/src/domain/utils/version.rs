use serde::de::Error as DeError;
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::fmt::{Display, Formatter, Result as FmtResult};
use std::str::FromStr;

use crate::domain::utils::SUPPORTED_DSL_RANGE;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
/// Semantic version of a workflow DSL document.
pub struct Version {
    /// Major component of the version.
    pub major: u64,
    /// Minor component of the version.
    pub minor: u64,
    /// Patch component of the version.
    pub patch: u64,
}

impl Version {
    /// Constructs a version from its numeric components.
    pub const fn new(major: u64, minor: u64, patch: u64) -> Self {
        Self {
            major,
            minor,
            patch,
        }
    }

    /// Returns the initial supported DSL version.
    pub const fn init() -> Self {
        Self::new(1, 0, 0)
    }

    /// Parses a semantic version string or supported version object representation.
    pub fn parse(raw: &str) -> Result<Self, VersionError> {
        raw.parse()
    }

    /// Returns the next major version, or `None` on integer overflow.
    pub const fn next_major(self) -> Option<Self> {
        match self.major.checked_add(1) {
            Some(major) => Some(Self::new(major, 0, 0)),
            None => None,
        }
    }

    /// Returns the previous major version with minor and patch reset to zero.
    pub const fn prev_major(self) -> Option<Self> {
        match self.major.checked_sub(1) {
            Some(major) => Some(Self::new(major, 0, 0)),
            None => None,
        }
    }

    /// Returns the next minor version with patch reset to zero.
    pub const fn next_minor(self) -> Option<Self> {
        match self.minor.checked_add(1) {
            Some(minor) => Some(Self::new(self.major, minor, 0)),
            None => None,
        }
    }

    /// Returns the previous minor version with patch reset to zero.
    pub const fn prev_minor(self) -> Option<Self> {
        match self.minor.checked_sub(1) {
            Some(minor) => Some(Self::new(self.major, minor, 0)),
            None => None,
        }
    }

    /// Returns the next patch version, or `None` on integer overflow.
    pub const fn next_patch(self) -> Option<Self> {
        match self.patch.checked_add(1) {
            Some(patch) => Some(Self::new(self.major, self.minor, patch)),
            None => None,
        }
    }

    /// Returns the previous patch version, or `None` when it would underflow.
    pub const fn prev_patch(self) -> Option<Self> {
        match self.patch.checked_sub(1) {
            Some(patch) => Some(Self::new(self.major, self.minor, patch)),
            None => None,
        }
    }

    /// Reports whether this DSL version falls within the supported range.
    pub fn is_supported(self) -> bool {
        SUPPORTED_DSL_RANGE.contains(self)
    }

    /// Explains why this version is outside the supported range, if applicable.
    pub fn rejection_reason(self) -> Option<String> {
        SUPPORTED_DSL_RANGE.explain(self)
    }
}

impl Default for Version {
    fn default() -> Self {
        Self::init()
    }
}

impl FromStr for Version {
    type Err = VersionError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        Version::parse_semver(raw)
    }
}

impl Ord for Version {
    fn cmp(&self, other: &Self) -> Ordering {
        (self.major, self.minor, self.patch).cmp(&(other.major, other.minor, other.patch))
    }
}

impl PartialOrd for Version {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Display for Version {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        write!(formatter, "{}.{}.{}", self.major, self.minor, self.patch)
    }
}

impl Serialize for Version {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.to_string())
    }
}

impl<'de> Deserialize<'de> for Version {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        match VersionWire::deserialize(deserializer)? {
            VersionWire::Text(raw) => Self::parse(&raw).map_err(DeError::custom),
            VersionWire::Object {
                major,
                minor,
                patch,
            } => Ok(Self::new(major, minor, patch)),
        }
    }
}

#[derive(Deserialize)]
#[serde(untagged)]
enum VersionWire {
    Text(String),
    Object { major: u64, minor: u64, patch: u64 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VersionRejection {
    TooOld,
    TooNew,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum VersionError {
    #[error("invalid version '<redacted>': expected a semantic version such as '1.0.0'")]
    Invalid(String),
}

impl Version {
    fn parse_semver(raw: &str) -> Result<Version, VersionError> {
        let parts: Vec<&str> = raw.split('.').collect();
        if parts.len() != 3 {
            return Err(VersionError::Invalid(raw.to_owned()));
        }
        Ok(Version::new(
            Version::parse_semver_part(parts[0], raw)?,
            Version::parse_semver_part(parts[1], raw)?,
            Version::parse_semver_part(parts[2], raw)?,
        ))
    }

    fn parse_semver_part(part: &str, raw: &str) -> Result<u64, VersionError> {
        if part.is_empty() || !part.bytes().all(|byte| byte.is_ascii_digit()) {
            return Err(VersionError::Invalid(raw.to_owned()));
        }
        match part.parse::<u64>() {
            Ok(value) => Ok(value),
            Err(_) => Err(VersionError::Invalid(raw.to_owned())),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::utils::{Ordering, Version};

    #[test]
    fn parsing_accepts_only_three_numeric_components() {
        // Arrange
        let invalid = [
            "v1.0.0",
            "1.0",
            "1",
            "1.0.0-rc1",
            "1.0.0+build",
            "",
            "a.b.c",
            "1.0.0 ",
        ];

        let overflowing = [
            "18446744073709551616.0.0",
            "1.18446744073709551616.0",
            "1.0.18446744073709551616",
        ];

        // Act
        let simple = Version::parse("1.0.0").expect("version");
        let wide = Version::parse("10.2.30").expect("version");
        let rejected = invalid.map(|raw| Version::parse(raw).is_err());
        let overflows = overflowing.map(|raw| Version::parse(raw).expect_err(raw).to_string());

        // Assert
        assert_eq!(simple, Version::new(1, 0, 0));
        assert_eq!(wide, Version::new(10, 2, 30));
        assert_eq!(rejected, [true; 8], "{invalid:?}");
        assert!(
            overflows
                .iter()
                .all(|error| error.contains("invalid version")),
            "{overflows:?}"
        );
    }

    #[test]
    fn ordering_is_by_component() {
        // Arrange
        let v100 = Version::new(1, 0, 0);
        let v101 = Version::new(1, 0, 1);
        let v110 = Version::new(1, 1, 0);
        let v200 = Version::new(2, 0, 0);

        // Act
        let ascending = [
            v100 < v101,
            v101 < v110,
            Version::new(1, 9, 9) < v200,
            Version::new(9, 0, 0) < Version::new(10, 0, 0),
        ];
        let equal = v100.partial_cmp(&v100);

        // Assert
        assert_eq!(ascending, [true; 4]);
        assert_eq!(equal, Some(Ordering::Equal));
    }

    #[test]
    fn serde_round_trips_through_a_string() {
        // Arrange
        let version = Version::new(1, 2, 3);

        // Act
        let encoded = serde_json::to_string(&version).unwrap();
        let decoded = serde_json::from_str::<Version>(&encoded).unwrap();
        let invalid = serde_json::from_str::<Version>("\"v1.2.3\"");

        // Assert
        assert_eq!(encoded, "\"1.2.3\"");
        assert_eq!(decoded, version);
        assert!(invalid.is_err());
    }

    #[test]
    fn the_published_dsl_version_is_supported() {
        // Arrange
        let published = Version::init();
        let unsupported = Version::new(1, 1, 0);

        // Act
        let published_ok = published.is_supported();
        let unsupported_ok = unsupported.is_supported();
        let reason = unsupported.rejection_reason();

        // Assert
        assert!(published_ok);
        assert!(!unsupported_ok);
        assert!(reason.is_some());
    }

    #[test]
    fn versions_outside_the_major_line_are_rejected_with_a_reason() {
        // Arrange
        let future = Version::new(2, 0, 0);
        let retired = Version::new(0, 9, 0);

        // Act
        let future_reason = future.rejection_reason().expect("motivo");
        let retired_reason = retired.rejection_reason().expect("motivo");

        // Assert
        assert!(
            future_reason.contains("Upgrade the engine"),
            "a future version requests an engine upgrade; received: {future_reason}"
        );
        assert!(
            retired_reason.contains("Migrate the document"),
            "a retired version requests document migration; received: {retired_reason}"
        );
    }

    #[test]
    fn serde_rejects_non_semver_text() {
        // Arrange
        let invalid = ["\"workflow\"", "\"v1.0\"", "\"1.0\"", "\"1\""];

        // Act
        let rejected = invalid.map(|raw| serde_json::from_str::<Version>(raw).is_err());

        // Assert
        assert_eq!(rejected, [true; 4], "{invalid:?}");
    }

    #[test]
    fn adjacent_versions_and_object_wire_form() {
        // Arrange
        let version = Version::new(1, 2, 3);

        // Act
        let object = serde_json::from_value::<Version>(serde_json::json!({
            "major": 2,
            "minor": 1,
            "patch": 0
        }))
        .unwrap();

        // Assert
        assert_eq!(version.next_major(), Some(Version::new(2, 0, 0)));
        assert_eq!(version.prev_major(), Some(Version::new(0, 0, 0)));
        assert_eq!(version.next_minor(), Some(Version::new(1, 3, 0)));
        assert_eq!(version.prev_minor(), Some(Version::new(1, 1, 0)));
        assert_eq!(version.next_patch(), Some(Version::new(1, 2, 4)));
        assert_eq!(version.prev_patch(), Some(Version::new(1, 2, 2)));
        assert_eq!(Version::new(u64::MAX, 0, 0).next_major(), None);
        assert_eq!(Version::new(0, 0, 0).prev_major(), None);
        assert_eq!(Version::new(1, u64::MAX, 0).next_minor(), None);
        assert_eq!(Version::new(1, 0, 0).prev_minor(), None);
        assert_eq!(Version::new(1, 0, u64::MAX).next_patch(), None);
        assert_eq!(Version::new(1, 0, 0).prev_patch(), None);
        assert_eq!(Version::default(), Version::init());
        assert_eq!(version.to_string(), "1.2.3");
        assert_eq!(object, Version::new(2, 1, 0));
        assert!(Version::parse("1.0.0.1").is_err());
        assert!(Version::parse("1..0").is_err());
    }
}
