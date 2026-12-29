use serde_json::{Map, Value};

use flektor_contracts::ports::RuntimeEvent;

const PART_INDEX: &str = "record_part_index";
const PART_COUNT: &str = "record_part_count";
const PART_ENCODING: &str = "record_part_encoding";

pub(crate) fn encoded_event_parts(
    event: &RuntimeEvent,
    max_bytes: usize,
    encode: impl Fn(&RuntimeEvent, &Map<String, Value>) -> Value,
) -> Vec<Value> {
    let attributes = event.attributes.clone();
    let whole = encode(event, &attributes);
    if encoded_len(&whole) <= max_bytes {
        return vec![whole];
    }

    let (fragment_key, retained, value) = if let Some(summary) = attributes.get("summary") {
        (
            "summary_json_part",
            without(&attributes, "summary"),
            summary.clone(),
        )
    } else if let Some(history) = attributes.get("attempt_history") {
        (
            "attempt_history_json_part",
            without(&attributes, "attempt_history"),
            history.clone(),
        )
    } else {
        (
            "attributes_json_part",
            Map::new(),
            Value::Object(attributes),
        )
    };
    if let Some(parts) = split_parts(event, max_bytes, &encode, fragment_key, &retained, &value) {
        return parts;
    }
    // Other attributes may themselves be too large to retain on every part.
    split_parts(
        event,
        max_bytes,
        &encode,
        "attributes_json_part",
        &Map::new(),
        &Value::Object(event.attributes.clone()),
    )
    .unwrap_or_else(|| vec![whole])
}

fn split_parts(
    event: &RuntimeEvent,
    max_bytes: usize,
    encode: &impl Fn(&RuntimeEvent, &Map<String, Value>) -> Value,
    fragment_key: &str,
    retained: &Map<String, Value>,
    value: &Value,
) -> Option<Vec<Value>> {
    let serialized = value.to_string();
    let mut fragments = Vec::new();
    let mut start = 0;
    while start < serialized.len() {
        let end = max_fragment_end(
            &serialized,
            start,
            max_bytes,
            retained,
            fragment_key,
            event,
            encode,
        );
        if end <= start {
            return None;
        }
        fragments.push(serialized[start..end].to_owned());
        start = end;
    }
    let count = fragments.len();
    Some(
        fragments
            .into_iter()
            .enumerate()
            .map(|(index, fragment)| {
                let mut part = retained.clone();
                part.insert(fragment_key.into(), Value::String(fragment));
                part.insert(PART_INDEX.into(), Value::from(index));
                part.insert(PART_COUNT.into(), Value::from(count));
                part.insert(PART_ENCODING.into(), Value::String("json-fragment".into()));
                encode(event, &part)
            })
            .collect(),
    )
}

fn without(attributes: &Map<String, Value>, key: &str) -> Map<String, Value> {
    attributes
        .iter()
        .filter(|(name, _)| name.as_str() != key)
        .map(|(name, value)| (name.clone(), value.clone()))
        .collect()
}

fn max_fragment_end(
    value: &str,
    start: usize,
    max_bytes: usize,
    retained: &Map<String, Value>,
    fragment_key: &str,
    event: &RuntimeEvent,
    encode: &impl Fn(&RuntimeEvent, &Map<String, Value>) -> Value,
) -> usize {
    let mut low = 1;
    let mut high = value.len() - start;
    let mut best = start;
    while low <= high {
        let midpoint = low + (high - low) / 2;
        let mut end = (start + midpoint).min(value.len());
        while end < value.len() && !value.is_char_boundary(end) {
            end += 1;
        }
        let mut attributes = retained.clone();
        attributes.insert(
            fragment_key.into(),
            Value::String(value[start..end].to_owned()),
        );
        attributes.insert(PART_INDEX.into(), Value::from(u64::MAX));
        attributes.insert(PART_COUNT.into(), Value::from(u64::MAX));
        attributes.insert(PART_ENCODING.into(), Value::String("json-fragment".into()));
        if encoded_len(&encode(event, &attributes)) <= max_bytes {
            best = end;
            low = end - start + 1;
        } else if end == start {
            break;
        } else {
            high = midpoint.saturating_sub(1);
        }
    }
    best
}

fn encoded_len(value: &Value) -> usize {
    serde_json::to_vec(value).map_or(usize::MAX, |bytes| bytes.len())
}

#[cfg(test)]
mod tests {
    use serde_json::{Map, Value, json};

    use super::{PART_COUNT, PART_INDEX, encoded_event_parts, encoded_len};
    use flektor_contracts::domain::workflow::EventKind;
    use flektor_contracts::ports::RuntimeEvent;

    #[test]
    fn oversized_attempt_history_is_split_into_numbered_json_fragments_without_loss() {
        // Arrange
        let attempts = (1..=10)
            .map(|attempt| {
                json!({
                    "attempt": attempt,
                    "status": if attempt == 10 { "succeeded" } else { "retrying" },
                    "at": format!("2026-12-15T00:00:{attempt:02}Z"),
                    "started_at": format!("2026-12-15T00:00:{attempt:02}Z"),
                    "duration_ms": 12.5,
                    "error": if attempt == 10 { "".into() } else { format!("retry failure {attempt}: {}", "é".repeat(40)) },
                })
            })
            .collect::<Vec<_>>();
        let event = RuntimeEvent {
            event_type: EventKind::NodeFinished,
            attributes: Map::from_iter([
                ("status".into(), json!("succeeded")),
                ("attempts".into(), json!(10)),
                ("attempt_history".into(), Value::Array(attempts.clone())),
            ]),
            trace_id: "4bf92f3577b34da6a3ce929d0e0e4736".into(),
            span_id: "00f067aa0ba902b7".into(),
            ..RuntimeEvent::default()
        };

        // Act
        let parts = encoded_event_parts(&event, 512, |event, attributes| {
            json!({
                "event": event.event_type.as_str(),
                "traceId": event.trace_id,
                "spanId": event.span_id,
                "attributes": attributes,
            })
        });

        // Assert
        assert!(parts.len() > 1);
        assert!(parts.iter().all(|part| encoded_len(part) <= 512));
        assert!(
            parts.iter().all(|part| {
                part["traceId"] == event.trace_id && part["spanId"] == event.span_id
            })
        );
        let count = parts[0]["attributes"][PART_COUNT]
            .as_u64()
            .expect("part count");
        assert_eq!(count as usize, parts.len());
        let fragments = parts
            .iter()
            .enumerate()
            .map(|(index, part)| {
                assert_eq!(part["attributes"][PART_INDEX], json!(index));
                part["attributes"]["attempt_history_json_part"]
                    .as_str()
                    .expect("retry fragment")
            })
            .collect::<Vec<_>>();
        let reconstructed: Value =
            serde_json::from_str(&fragments.join("")).expect("complete retry array JSON");
        assert_eq!(reconstructed, json!(attempts));
    }

    #[test]
    fn oversized_unicode_event_attributes_are_split_on_utf8_boundaries() {
        // Arrange
        let event = RuntimeEvent {
            event_type: EventKind::ErrorRaised,
            attributes: Map::from_iter([("detail".into(), json!("é".repeat(2_000)))]),
            ..RuntimeEvent::default()
        };

        // Act
        let parts = encoded_event_parts(
            &event,
            512,
            |_event, attributes| json!({"attributes": attributes}),
        );

        // Assert
        assert!(parts.len() > 1);
        assert!(parts.iter().all(|part| encoded_len(part) <= 512));
        let reconstructed: Value = serde_json::from_str(
            &parts
                .iter()
                .map(|part| part["attributes"]["attributes_json_part"].as_str().unwrap())
                .collect::<String>(),
        )
        .expect("complete event attributes JSON");
        assert_eq!(reconstructed, Value::Object(event.attributes));
    }

    #[test]
    fn oversized_summary_and_retained_attributes_are_reassembled_without_loss() {
        let summary = (0..160)
            .map(|index| json!({"node_index": index, "status": "succeeded", "attempts": 1}))
            .collect::<Vec<_>>();
        let mut event = RuntimeEvent {
            event_type: EventKind::WorkflowFinished,
            attributes: Map::from_iter([("summary".into(), json!(summary))]),
            ..RuntimeEvent::default()
        };
        let encode = |_event: &RuntimeEvent, attributes: &Map<String, Value>| json!({"attributes": attributes});
        let parts = encoded_event_parts(&event, 512, encode);
        assert!(parts.len() > 1 && parts.iter().all(|part| encoded_len(part) <= 512));
        let joined = parts
            .iter()
            .map(|part| part["attributes"]["summary_json_part"].as_str().unwrap())
            .collect::<String>();
        assert_eq!(
            serde_json::from_str::<Value>(&joined).unwrap(),
            json!(summary)
        );

        event
            .attributes
            .insert("detail".into(), json!("x".repeat(2_000)));
        let parts = encoded_event_parts(&event, 512, encode);
        assert!(parts.iter().all(|part| encoded_len(part) <= 512));
        let joined = parts
            .iter()
            .map(|part| part["attributes"]["attributes_json_part"].as_str().unwrap())
            .collect::<String>();
        assert_eq!(
            serde_json::from_str::<Value>(&joined).unwrap(),
            Value::Object(event.attributes)
        );
    }
}
