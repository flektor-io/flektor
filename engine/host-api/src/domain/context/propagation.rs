use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};

use crate::domain::error::CoreError;

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PrincipalKind {
    #[default]
    System,
    User,
    Service,
    Delegated,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Principal {
    pub subject: String,
    pub kind: PrincipalKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_behalf_of: Option<String>,
}

impl Principal {
    pub fn anonymous() -> Self {
        Self {
            subject: "anonymous".into(),
            kind: PrincipalKind::System,
            on_behalf_of: None,
        }
    }
}

impl Default for Principal {
    fn default() -> Self {
        Self::anonymous()
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Baggage(pub(crate) BTreeMap<String, String>);

impl Baggage {
    pub const MAX_ENTRIES: usize = 32;
    pub const MAX_BYTES: usize = 8 * 1024;

    pub fn bounded<I, K, V>(entries: I) -> (Self, Vec<String>)
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        let entries = entries
            .into_iter()
            .map(|(key, value)| (key.into(), value.into()))
            .collect::<BTreeMap<_, _>>();
        let mut kept = BTreeMap::new();
        let mut dropped = Vec::new();
        let mut bytes = 0usize;
        for (key, value) in entries {
            let item_bytes = key.len().saturating_add(value.len()).saturating_add(1);
            if kept.len() < Self::MAX_ENTRIES && bytes.saturating_add(item_bytes) <= Self::MAX_BYTES
            {
                bytes = bytes.saturating_add(item_bytes);
                kept.insert(key, value);
            } else {
                dropped.push(key);
            }
        }
        (Self(kept), dropped)
    }

    pub fn validate(&self) -> Result<(), CoreError> {
        if self.0.len() > Self::MAX_ENTRIES {
            return Err(CoreError::PayloadTooLarge {
                limit: "context.baggageEntries".into(),
                measured: self.0.len(),
                max: Self::MAX_ENTRIES,
                offloadable: false,
            });
        }
        let bytes = self.encoded_bytes();
        if bytes > Self::MAX_BYTES {
            return Err(CoreError::PayloadTooLarge {
                limit: "context.baggageBytes".into(),
                measured: bytes,
                max: Self::MAX_BYTES,
                offloadable: false,
            });
        }
        Ok(())
    }

    pub fn encoded_bytes(&self) -> usize {
        self.0
            .iter()
            .map(|(key, value)| key.len().saturating_add(value.len()).saturating_add(1))
            .sum()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(String::as_str)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&String, &String)> {
        self.0.iter()
    }

    pub fn to_header(&self) -> String {
        self.0
            .iter()
            .map(|(key, value)| format!("{key}={value}"))
            .collect::<Vec<_>>()
            .join(",")
    }

    pub fn from_header(header: &str) -> (Self, Vec<String>) {
        let entries = header.split(',').filter_map(|item| {
            let (key, value) = item.trim().split_once('=')?;
            let key = key.trim();
            if key.is_empty()
                || key.len() > 256
                || !key.bytes().all(|byte| {
                    byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-' | b'*' | b'/')
                })
                || value.len() > 256
                || value
                    .bytes()
                    .any(|byte| byte.is_ascii_control() || matches!(byte, b',' | b'='))
            {
                return None;
            }
            Some((key.to_string(), value.trim().to_string()))
        });
        Self::bounded(entries)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct HeaderAllowlist {
    names: BTreeSet<String>,
}

impl HeaderAllowlist {
    pub fn new<I, S>(names: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: AsRef<str>,
    {
        Self {
            names: names
                .into_iter()
                .map(|name| name.as_ref().trim().to_ascii_lowercase())
                .filter(|name| !name.is_empty())
                .collect(),
        }
    }

    pub fn allows(&self, name: &str) -> bool {
        self.names.contains(&name.trim().to_ascii_lowercase())
    }

    pub fn filter<I, K, V>(&self, headers: I) -> (BTreeMap<String, String>, usize)
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<str>,
        V: AsRef<str>,
    {
        let mut allowed = BTreeMap::new();
        let mut dropped = 0;
        for (name, value) in headers {
            let name = name.as_ref();
            if self.allows(name) {
                allowed.insert(name.to_string(), value.as_ref().to_string());
            } else {
                dropped += 1;
            }
        }
        (allowed, dropped)
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::PrincipalKind;
    use crate::domain::context::{BTreeMap, Baggage, CoreError, HeaderAllowlist, Principal};
    use serde_json::json;

    #[test]
    fn the_default_principal_is_the_anonymous_system_principal() {
        // Arrange
        let principal = Principal::default();

        // Act
        let anonymous = Principal::anonymous();

        // Assert
        assert_eq!(principal, anonymous);
        assert_eq!(principal.subject, "anonymous");
        assert_eq!(principal.kind, PrincipalKind::System);
        assert_eq!(principal.on_behalf_of, None);
    }

    #[test]
    fn a_principal_round_trips_through_camel_case_json_and_omits_an_absent_delegate() {
        // Arrange
        let delegated = Principal {
            subject: "svc".into(),
            kind: PrincipalKind::Delegated,
            on_behalf_of: Some("user".into()),
        };

        // Act
        let encoded = serde_json::to_value(&delegated).expect("serialize");
        let decoded: Principal = serde_json::from_value(encoded.clone()).expect("decode");
        let plain = serde_json::to_value(Principal::anonymous()).expect("serialize");

        // Assert
        assert_eq!(encoded["onBehalfOf"], json!("user"));
        assert_eq!(decoded, delegated);
        assert!(plain.get("onBehalfOf").is_none());
    }

    #[test]
    fn every_principal_kind_round_trips_through_json() {
        // Arrange
        let kinds = [
            (PrincipalKind::User, "user"),
            (PrincipalKind::Service, "service"),
            (PrincipalKind::System, "system"),
            (PrincipalKind::Delegated, "delegated"),
        ];

        // Act
        let encoded: Vec<serde_json::Value> = kinds
            .iter()
            .map(|(kind, _)| serde_json::to_value(kind).expect("serialize"))
            .collect();

        // Assert
        for ((_, text), value) in kinds.iter().zip(encoded) {
            assert_eq!(value, json!(text));
        }
        assert_eq!(PrincipalKind::default(), PrincipalKind::System);
    }

    #[test]
    fn bounded_baggage_keeps_what_fits_and_reports_what_it_dropped() {
        // Arrange
        let entries: Vec<(String, String)> = (0..Baggage::MAX_ENTRIES + 2)
            .map(|index| (format!("k{index:02}"), "v".to_string()))
            .collect();

        // Act
        let (baggage, dropped) = Baggage::bounded(entries);

        // Assert
        assert_eq!(baggage.len(), Baggage::MAX_ENTRIES);
        assert_eq!(dropped.len(), 2);
        assert!(baggage.validate().is_ok());
    }

    #[test]
    fn bounded_baggage_stops_at_the_byte_budget() {
        // Arrange
        let entries = vec![
            ("a".to_string(), "x".repeat(Baggage::MAX_BYTES)),
            ("b".to_string(), "y".to_string()),
        ];

        // Act
        let (baggage, dropped) = Baggage::bounded(entries);

        // Assert
        assert_eq!(baggage.len(), 1);
        assert_eq!(baggage.get("b"), Some("y"));
        assert_eq!(dropped, vec!["a".to_string()]);
    }

    #[test]
    fn baggage_reports_its_size_entries_and_lookups() {
        // Arrange
        let (baggage, _) = Baggage::bounded([("tenant", "acme"), ("region", "eu")]);

        // Act
        let bytes = baggage.encoded_bytes();
        let found = baggage.get("tenant").map(str::to_owned);
        let missing = baggage.get("nope");
        let keys: Vec<&String> = baggage.iter().map(|(key, _)| key).collect();

        // Assert
        assert_eq!(baggage.len(), 2);
        assert!(!baggage.is_empty());
        assert_eq!(
            bytes,
            "tenant".len() + "acme".len() + 1 + "region".len() + "eu".len() + 1
        );
        assert_eq!(found.as_deref(), Some("acme"));
        assert!(missing.is_none());
        assert_eq!(keys, vec!["region", "tenant"]);
        assert!(Baggage::default().is_empty());
    }

    #[test]
    fn baggage_rejects_too_many_entries_or_too_many_bytes() {
        // Arrange
        let many = Baggage(
            (0..Baggage::MAX_ENTRIES + 1)
                .map(|index| (format!("k{index}"), "v".to_string()))
                .collect(),
        );
        let large = Baggage(BTreeMap::from([(
            "k".to_string(),
            "x".repeat(Baggage::MAX_BYTES),
        )]));

        // Act
        let many_result = many.validate();
        let large_result = large.validate();

        // Assert
        assert!(matches!(
            many_result,
            Err(CoreError::PayloadTooLarge { ref limit, .. }) if limit == "context.baggageEntries"
        ));
        assert!(matches!(
            large_result,
            Err(CoreError::PayloadTooLarge { ref limit, .. }) if limit == "context.baggageBytes"
        ));
    }

    #[test]
    fn baggage_round_trips_through_its_header_form() {
        // Arrange
        let (baggage, _) = Baggage::bounded([("tenant", "acme"), ("region", "eu")]);

        // Act
        let header = baggage.to_header();
        let (parsed, dropped) = Baggage::from_header(&header);

        // Assert
        assert_eq!(header, "region=eu,tenant=acme");
        assert_eq!(parsed, baggage);
        assert!(dropped.is_empty());
    }

    #[test]
    fn a_malformed_header_entry_is_skipped() {
        // Arrange
        let header = " tenant = acme , nokeyvalue , =empty ,region=eu ";

        // Act
        let (parsed, dropped) = Baggage::from_header(header);

        // Assert
        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed.get("tenant"), Some("acme"));
        assert_eq!(parsed.get("region"), Some("eu"));
        assert!(dropped.is_empty());
    }

    #[test]
    fn baggage_round_trips_through_its_transparent_json_form() {
        // Arrange
        let (baggage, _) = Baggage::bounded([("tenant", "acme")]);

        // Act
        let encoded = serde_json::to_value(&baggage).expect("serialize");
        let decoded: Baggage = serde_json::from_value(encoded.clone()).expect("decode");

        // Assert
        assert_eq!(encoded, json!({"tenant": "acme"}));
        assert_eq!(decoded, baggage);
    }

    #[test]
    fn the_allowlist_normalizes_its_names_and_ignores_blank_ones() {
        // Arrange
        let allowlist = HeaderAllowlist::new([" X-Trace ", "", "  ", "X-TENANT"]);

        // Act
        let allows_trace = allowlist.allows("x-trace");
        let allows_mixed_case = allowlist.allows("  X-Tenant ");
        let allows_other = allowlist.allows("x-other");

        // Assert
        assert!(allows_trace);
        assert!(allows_mixed_case);
        assert!(!allows_other);
        assert!(!HeaderAllowlist::default().allows("x-trace"));
    }

    #[test]
    fn the_allowlist_keeps_the_headers_it_allows_and_counts_the_rest() {
        // Arrange
        let allowlist = HeaderAllowlist::new(["x-trace"]);
        let headers = [("X-Trace", "1"), ("x-other", "2"), ("x-more", "3")];

        // Act
        let (allowed, dropped) = allowlist.filter(headers);

        // Assert
        assert_eq!(allowed.len(), 1);
        assert_eq!(allowed.get("X-Trace").map(String::as_str), Some("1"));
        assert_eq!(dropped, 2);
    }
}
