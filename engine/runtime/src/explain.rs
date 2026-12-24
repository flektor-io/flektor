use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

pub const EXPLANATION_SCHEMA_VERSION: u64 = 1;
pub const DEFAULT_DETAILS_MAX_BYTES: usize = 4096;
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Contribution {
    pub node: String,
    pub kind: String,
    pub summary: String,
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub details: Map<String, Value>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Explanation {
    pub schema_version: u64,
    pub contributions: Vec<Contribution>,
}

impl Explanation {
    pub fn new(contributions: Vec<Contribution>) -> Self {
        Self {
            schema_version: EXPLANATION_SCHEMA_VERSION,
            contributions,
        }
    }
}

pub fn normalize(
    mut contribution: Contribution,
    node_id: &str,
    node_kind: &str,
    max_details_bytes: usize,
) -> Contribution {
    if contribution.node.is_empty() {
        contribution.node = node_id.to_string();
    }
    if contribution.kind.is_empty() {
        contribution.kind = node_kind.to_string();
    }
    truncate(contribution, max_details_bytes)
}

pub fn truncate(mut contribution: Contribution, max_details_bytes: usize) -> Contribution {
    let limit = if max_details_bytes == 0 {
        DEFAULT_DETAILS_MAX_BYTES
    } else {
        max_details_bytes
    };
    if contribution.details.is_empty() {
        return contribution;
    }
    let Ok(raw) = serde_json::to_string(&contribution.details) else {
        return contribution;
    };
    if raw.len() <= limit {
        return contribution;
    }
    let preview: String = truncate_utf8(&raw, limit);
    let mut details = Map::new();
    details.insert("truncated".into(), Value::Bool(true));
    details.insert("preview".into(), Value::String(preview));
    contribution.details = details;
    contribution
}

fn truncate_utf8(raw: &str, limit: usize) -> String {
    if raw.len() <= limit {
        return raw.to_string();
    }
    let mut end = limit;
    while end > 0 && !raw.is_char_boundary(end) {
        end -= 1;
    }
    raw[..end].to_string()
}

#[cfg(test)]
mod tests {
    use crate::explain::{
        Contribution, EXPLANATION_SCHEMA_VERSION, Explanation, Map, Value, normalize, truncate,
    };
    use serde_json::json;

    fn details(value: Value) -> Map<String, Value> {
        match value {
            Value::Object(value) => value,
            _ => Map::new(),
        }
    }

    #[test]
    fn normalize_fills_node_and_kind() {
        let contribution = Contribution {
            node: String::new(),
            kind: String::new(),
            summary: "score above threshold".into(),
            details: Map::new(),
        };
        let normalized = normalize(contribution, "Score", "custom_rules", 0);
        assert_eq!(normalized.node, "Score");
        assert_eq!(normalized.kind, "custom_rules");
    }

    #[test]
    fn truncate_replaces_oversized_details_with_preview() {
        let big = "x".repeat(10_000);
        let contribution = Contribution {
            node: "A".into(),
            kind: "MAPPING".into(),
            summary: "s".into(),
            details: details(json!({"payload": big})),
        };
        let truncated = truncate(contribution, 100);
        assert_eq!(truncated.details["truncated"], json!(true));
        assert!(truncated.details["preview"].as_str().unwrap().len() <= 100);
    }

    #[test]
    fn small_details_pass_through_unchanged() {
        let original = details(json!({"rule": "r1"}));
        let contribution = Contribution {
            node: "A".into(),
            kind: "MAPPING".into(),
            summary: "s".into(),
            details: original.clone(),
        };
        assert_eq!(truncate(contribution, 4096).details, original);
    }

    #[test]
    fn explanation_serializes_with_schema_version() {
        let explanation = Explanation::new(vec![Contribution {
            node: "Score".into(),
            kind: "MAPPING".into(),
            summary: "computed".into(),
            details: Map::new(),
        }]);
        let value = serde_json::to_value(&explanation).unwrap();
        assert_eq!(value["schemaVersion"], json!(1));
        assert_eq!(value["contributions"][0]["node"], json!("Score"));
        assert!(value["contributions"][0].get("details").is_none());
    }

    #[test]
    fn go_fixture_contributions_parse() {
        let fixture = serde_json::json!({
            "schemaVersion": EXPLANATION_SCHEMA_VERSION,
            "contributions": [{
                "node": "Score",
                "kind": "MAPPING",
                "summary": "computed",
                "details": {"rule": "r1"}
            }]
        });
        let explanation: Explanation =
            serde_json::from_value(fixture).expect("parses as Explanation");
        assert_eq!(explanation.schema_version, EXPLANATION_SCHEMA_VERSION);
        assert!(!explanation.contributions.is_empty());
    }
}
