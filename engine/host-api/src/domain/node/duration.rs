use serde::{Deserialize, Deserializer, Serializer};
use std::time::Duration;

pub mod duration_millis {
    use std::time::Duration;

    use serde::{Deserializer, Serializer};

    use super::DurationMillis;

    pub fn serialize<S>(duration: &Duration, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        DurationMillis::serialize_millis(duration, serializer)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Duration, D::Error>
    where
        D: Deserializer<'de>,
    {
        DurationMillis::deserialize_millis(deserializer)
    }
}

pub mod duration_millis_option {
    use std::time::Duration;

    use serde::{Deserializer, Serializer};

    use super::DurationMillis;

    pub fn serialize<S>(duration: &Option<Duration>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        DurationMillis::serialize_millis_option(duration, serializer)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Option<Duration>, D::Error>
    where
        D: Deserializer<'de>,
    {
        DurationMillis::deserialize_millis_option(deserializer)
    }
}

struct DurationMillis;

impl DurationMillis {
    fn serialize_millis<S>(duration: &Duration, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        serializer.serialize_u64(duration.as_millis() as u64)
    }

    fn deserialize_millis<'de, D>(deserializer: D) -> Result<Duration, D::Error>
    where
        D: Deserializer<'de>,
    {
        let millis = u64::deserialize(deserializer)?;
        Ok(Duration::from_millis(millis))
    }

    fn serialize_millis_option<S>(
        duration: &Option<Duration>,
        serializer: S,
    ) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        match duration {
            Some(duration) => serializer.serialize_some(&(duration.as_millis() as u64)),
            None => serializer.serialize_none(),
        }
    }

    fn deserialize_millis_option<'de, D>(deserializer: D) -> Result<Option<Duration>, D::Error>
    where
        D: Deserializer<'de>,
    {
        let millis = Option::<u64>::deserialize(deserializer)?;
        Ok(millis.map(Duration::from_millis))
    }
}

#[cfg(test)]
mod tests {
    use super::Duration;
    use crate::domain::node::{duration_millis, duration_millis_option};
    use serde::{Deserialize, Serialize};
    use serde_json::json;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Timeout {
        #[serde(with = "duration_millis")]
        required: Duration,
        #[serde(default, with = "duration_millis_option")]
        optional: Option<Duration>,
    }

    #[test]
    fn a_duration_round_trips_through_its_millisecond_form() {
        // Arrange
        let value = Timeout {
            required: Duration::from_millis(1_500),
            optional: Some(Duration::from_millis(250)),
        };

        // Act
        let encoded = serde_json::to_value(&value).expect("serialize");
        let decoded: Timeout = serde_json::from_value(encoded.clone()).expect("deserialize");

        // Assert
        assert_eq!(encoded, json!({"required": 1500, "optional": 250}));
        assert_eq!(decoded, value);
    }

    #[test]
    fn an_absent_optional_duration_serializes_as_null_and_decodes_back_to_none() {
        // Arrange
        let value = Timeout {
            required: Duration::from_millis(0),
            optional: None,
        };

        // Act
        let encoded = serde_json::to_value(&value).expect("serialize");
        let decoded: Timeout = serde_json::from_value(encoded.clone()).expect("deserialize");

        // Assert
        assert_eq!(encoded, json!({"required": 0, "optional": null}));
        assert_eq!(decoded, value);
    }

    #[test]
    fn a_missing_optional_field_defaults_to_none() {
        // Arrange
        let wire = json!({"required": 10});

        // Act
        let decoded: Timeout = serde_json::from_value(wire).expect("deserialize");

        // Assert
        assert_eq!(decoded.required, Duration::from_millis(10));
        assert_eq!(decoded.optional, None);
    }

    #[test]
    fn a_non_numeric_duration_is_rejected() {
        // Arrange
        let wire = json!({"required": "10"});

        // Act
        let result = serde_json::from_value::<Timeout>(wire);

        // Assert
        assert!(result.is_err());
    }
}
