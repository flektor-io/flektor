use flektor_plugin_sdk::{CAPABILITY_INVALID, ConnectorErrorKind, OperatorError};
use serde::Deserialize;
use serde_json::Value;

/// Host settings for the `flektor-http` package in a connector profile.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct HttpProviderSettings {
    #[serde(default)]
    pub(super) destination: Option<HttpDestinationSettings>,
    pub(super) token_cache_max_entries: Option<usize>,
}

/// Per-origin limits; omitted fields keep the provider defaults.
#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub(super) struct HttpDestinationSettings {
    pub(super) max_concurrent: Option<usize>,
    pub(super) requests_per_second: Option<u32>,
}

impl HttpProviderSettings {
    pub(super) const MAX_TOKEN_CACHE_MAX_ENTRIES: usize = 65_536;
    pub(super) const MAX_CONCURRENT: usize = 256;
    pub(super) const MAX_REQUESTS_PER_SECOND: u32 = 100_000;

    pub(super) fn parse(settings: &Value) -> Result<Self, OperatorError> {
        if !settings.is_object() {
            return Err(Self::invalid("flektor-http settings must be an object"));
        }
        let parsed = Self::deserialize(settings).map_err(|_| {
            Self::invalid("flektor-http settings must match the HTTP provider settings schema")
        })?;
        if let Some(destination) = parsed.destination {
            if destination
                .max_concurrent
                .is_some_and(|value| value == 0 || value > Self::MAX_CONCURRENT)
            {
                return Err(Self::invalid(
                    "flektor-http destination.maxConcurrent must be between 1 and 256",
                ));
            }
            if destination
                .requests_per_second
                .is_some_and(|value| value > Self::MAX_REQUESTS_PER_SECOND)
            {
                return Err(Self::invalid(
                    "flektor-http destination.requestsPerSecond must be between 0 and 100000",
                ));
            }
        }
        if parsed
            .token_cache_max_entries
            .is_some_and(|value| value == 0 || value > Self::MAX_TOKEN_CACHE_MAX_ENTRIES)
        {
            return Err(Self::invalid(
                "flektor-http tokenCacheMaxEntries must be between 1 and 65536",
            ));
        }
        Ok(parsed)
    }

    fn invalid(message: &str) -> OperatorError {
        OperatorError::new(CAPABILITY_INVALID, message).with_kind(ConnectorErrorKind::Configuration)
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::{HttpDestinationSettings, HttpProviderSettings};

    #[test]
    fn parses_destination_limits_and_rejects_out_of_range_or_unknown_fields() {
        // Arrange
        let valid = json!({"destination": {"maxConcurrent": 64, "requestsPerSecond": 0}, "tokenCacheMaxEntries": 2048});
        let invalid = [
            json!({"destination": {"maxConcurrent": 0}}),
            json!({"destination": {"maxConcurrent": 257}}),
            json!({"destination": {"requestsPerSecond": 100001}}),
            json!({"destination": {"requestsPerSecond": -1}}),
            json!({"tokenCacheMaxEntries": 0}),
            json!({"tokenCacheMaxEntries": 65537}),
            json!({"destination": {"burst": 4}}),
            json!({"retries": 2}),
            json!([]),
        ];

        // Act
        let parsed = HttpProviderSettings::parse(&valid);
        let empty = HttpProviderSettings::parse(&json!({}));
        let rejected = invalid
            .iter()
            .map(|settings| HttpProviderSettings::parse(settings).is_err())
            .collect::<Vec<_>>();

        // Assert
        assert_eq!(
            parsed.ok(),
            Some(HttpProviderSettings {
                destination: Some(HttpDestinationSettings {
                    max_concurrent: Some(64),
                    requests_per_second: Some(0),
                }),
                token_cache_max_entries: Some(2048),
            })
        );
        assert_eq!(empty.ok(), Some(HttpProviderSettings::default()));
        assert_eq!(rejected, vec![true; 9]);
    }
}
