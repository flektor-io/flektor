use serde::{Deserialize, Deserializer, Serialize, Serializer, de::Error as _};
use std::collections::BTreeSet;

use crate::domain::error::CoreError;

pub const ARTIFACT_PROFILE_ID: &str = "flektor.capability.artifact.v1";

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RuntimeCapability {
    Events,
    Secrets,
    Artifact,
    External,
    Bounded,
    Parameterized,
    Wasm,
    Testing,
    Extension(String),
}

impl RuntimeCapability {
    pub fn parse(value: &str) -> Result<Self, CoreError> {
        let value = value.trim();
        if value.is_empty() {
            return Err(CoreError::Message {
                message: "runtime capability must not be empty".into(),
            });
        }
        Ok(match value {
            ARTIFACT_PROFILE_ID => Self::Artifact,
            "events" => Self::Events,
            "secrets" => Self::Secrets,
            "external" => Self::External,
            "bounded" => Self::Bounded,
            "parameterized" => Self::Parameterized,
            "wasm" => Self::Wasm,
            "testing" => Self::Testing,
            extension => Self::Extension(extension.to_owned()),
        })
    }

    pub fn as_str(&self) -> &str {
        match self {
            Self::Artifact => ARTIFACT_PROFILE_ID,
            Self::Events => "events",
            Self::Secrets => "secrets",
            Self::External => "external",
            Self::Bounded => "bounded",
            Self::Parameterized => "parameterized",
            Self::Wasm => "wasm",
            Self::Testing => "testing",
            Self::Extension(extension) => extension.as_str(),
        }
    }
}

impl Serialize for RuntimeCapability {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for RuntimeCapability {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: Deserializer<'de>,
    {
        let value = String::deserialize(deserializer)?;
        Self::parse(&value).map_err(D::Error::custom)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeCapabilitySet(BTreeSet<RuntimeCapability>);

impl RuntimeCapabilitySet {
    pub fn parse(values: &[String]) -> Result<Self, CoreError> {
        values
            .iter()
            .map(|value| RuntimeCapability::parse(value))
            .collect::<Result<BTreeSet<_>, _>>()
            .map(Self)
    }

    pub fn contains(&self, capability: &RuntimeCapability) -> bool {
        self.0.contains(capability)
    }

    pub fn iter(&self) -> impl Iterator<Item = &RuntimeCapability> {
        self.0.iter()
    }

    pub fn contains_name(&self, value: &str) -> bool {
        RuntimeCapability::parse(value).is_ok_and(|capability| self.contains(&capability))
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn difference<'a>(
        &'a self,
        other: &'a Self,
    ) -> impl Iterator<Item = &'a RuntimeCapability> {
        self.0.difference(&other.0)
    }

    pub fn is_subset(&self, other: &Self) -> bool {
        self.0.is_subset(&other.0)
    }

    pub fn insert(&mut self, capability: RuntimeCapability) -> bool {
        self.0.insert(capability)
    }
}

impl FromIterator<RuntimeCapability> for RuntimeCapabilitySet {
    fn from_iter<I: IntoIterator<Item = RuntimeCapability>>(iter: I) -> Self {
        Self(iter.into_iter().collect())
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::{ARTIFACT_PROFILE_ID, RuntimeCapability, RuntimeCapabilitySet};
    use serde_json::json;

    #[test]
    fn every_well_known_name_parses_to_its_variant_and_back() {
        // Arrange
        let cases = [
            (
                "flektor.capability.sql.v1",
                RuntimeCapability::Extension("flektor.capability.sql.v1".into()),
            ),
            (
                "flektor.http.request.v1",
                RuntimeCapability::Extension("flektor.http.request.v1".into()),
            ),
            ("http", RuntimeCapability::Extension("http".into())),
            ("sql", RuntimeCapability::Extension("sql".into())),
            ("cache", RuntimeCapability::Extension("cache".into())),
            ("python", RuntimeCapability::Extension("python".into())),
            (
                "dataframe",
                RuntimeCapability::Extension("dataframe".into()),
            ),
            ("events", RuntimeCapability::Events),
            ("secrets", RuntimeCapability::Secrets),
            ("external", RuntimeCapability::External),
            ("bounded", RuntimeCapability::Bounded),
            ("parameterized", RuntimeCapability::Parameterized),
            ("wasm", RuntimeCapability::Wasm),
            ("testing", RuntimeCapability::Testing),
            (ARTIFACT_PROFILE_ID, RuntimeCapability::Artifact),
        ];

        // Act
        let parsed: Vec<RuntimeCapability> = cases
            .iter()
            .map(|(raw, _)| RuntimeCapability::parse(raw).expect("known capability"))
            .collect();

        // Assert
        for ((_, expected), actual) in cases.iter().zip(parsed) {
            assert_eq!(&actual, expected);
            assert!(!actual.as_str().is_empty());
        }
    }

    #[test]
    fn an_unknown_name_becomes_an_extension_that_keeps_its_text() {
        // Arrange
        let raw = "  vendor.thing  ";

        // Act
        let capability = RuntimeCapability::parse(raw).expect("extension capability");

        // Assert
        assert_eq!(
            capability,
            RuntimeCapability::Extension("vendor.thing".into())
        );
        assert_eq!(capability.as_str(), "vendor.thing");
    }

    #[test]
    fn an_empty_name_is_rejected() {
        // Arrange
        let raw = "   ";

        // Act
        let result = RuntimeCapability::parse(raw);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn as_str_round_trips_through_parse_for_the_canonical_identifiers() {
        // Arrange
        let capabilities = [
            RuntimeCapability::Events,
            RuntimeCapability::Secrets,
            RuntimeCapability::Artifact,
            RuntimeCapability::External,
            RuntimeCapability::Bounded,
            RuntimeCapability::Parameterized,
            RuntimeCapability::Wasm,
            RuntimeCapability::Testing,
            RuntimeCapability::Extension("x".into()),
        ];

        // Act
        let reparsed: Vec<RuntimeCapability> = capabilities
            .iter()
            .map(|capability| RuntimeCapability::parse(capability.as_str()).expect("round trip"))
            .collect();

        // Assert
        assert_eq!(reparsed, capabilities.to_vec());
    }

    #[test]
    fn a_capability_round_trips_through_json_in_snake_case() {
        // Arrange
        let capability = RuntimeCapability::Extension("dataframe".into());

        // Act
        let encoded = serde_json::to_value(&capability).expect("serialize");
        let decoded: RuntimeCapability = serde_json::from_value(encoded.clone()).expect("decode");

        // Assert
        assert_eq!(encoded, json!("dataframe"));
        assert_eq!(decoded, capability);
    }

    #[test]
    fn the_set_parses_names_and_answers_membership_questions() {
        // Arrange
        let names = ["http".to_string(), "sql".to_string()];

        // Act
        let set = RuntimeCapabilitySet::parse(&names).expect("valid names");

        // Assert
        assert_eq!(set.len(), 2);
        assert!(!set.is_empty());
        assert!(set.contains_name("http"));
        assert!(set.contains_name("sql"));
        assert!(!set.contains_name("cache"));
        assert_eq!(set.iter().count(), 2);
    }

    #[test]
    fn the_set_rejects_an_invalid_name() {
        // Arrange
        let names = ["http".to_string(), "  ".to_string()];

        // Act
        let result = RuntimeCapabilitySet::parse(&names);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn difference_and_subset_compare_two_sets() {
        // Arrange
        let small: RuntimeCapabilitySet = [RuntimeCapability::Extension("http".into())]
            .into_iter()
            .collect();
        let large: RuntimeCapabilitySet = [
            RuntimeCapability::Extension("http".into()),
            RuntimeCapability::Extension("sql".into()),
        ]
        .into_iter()
        .collect();

        // Act
        let missing: Vec<&RuntimeCapability> = large.difference(&small).collect();
        let is_subset = small.is_subset(&large);

        // Assert
        assert_eq!(missing, vec![&RuntimeCapability::Extension("sql".into())]);
        assert!(is_subset);
        assert!(!large.is_subset(&small));
    }

    #[test]
    fn insert_reports_whether_the_capability_was_new() {
        // Arrange
        let mut set = RuntimeCapabilitySet::default();

        // Act
        let first = set.insert(RuntimeCapability::Extension("http".into()));
        let second = set.insert(RuntimeCapability::Extension("http".into()));

        // Assert
        assert!(first);
        assert!(!second);
        assert_eq!(set.len(), 1);
    }

    #[test]
    fn the_default_set_is_empty_and_round_trips_through_json() {
        // Arrange
        let set = RuntimeCapabilitySet::default();

        // Act
        let encoded = serde_json::to_value(&set).expect("serialize");
        let decoded: RuntimeCapabilitySet =
            serde_json::from_value(encoded.clone()).expect("decode");

        // Assert
        assert!(set.is_empty());
        assert_eq!(encoded, json!([]));
        assert_eq!(decoded, set);
    }
}
