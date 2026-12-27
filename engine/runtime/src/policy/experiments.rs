use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use crate::domain::expressions::{Env, Environment, ExpressionResolver};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Arm {
    pub id: String,
    pub weight: f64,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Assignment {
    pub member_key: String,
    pub arm: String,
    pub bucket: u32,
    pub assignment_id: String,
}

pub fn assign(member_key: &str, routing_seed: &str, arms: &[Arm]) -> Option<Assignment> {
    if arms.is_empty() || member_key.trim().is_empty() {
        return None;
    }
    let digest = digest(member_key, routing_seed);
    let bucket = u32::from_be_bytes([digest[0], digest[1], digest[2], digest[3]]) % 10_000;
    let total: f64 = arms.iter().map(|arm| arm.weight.max(0.0)).sum();
    if total <= 0.0 {
        return None;
    }
    let target = (bucket as f64 / 10_000.0) * total;
    let mut cumulative = 0.0;
    let selected = arms.iter().find(|arm| {
        cumulative += arm.weight.max(0.0);
        target < cumulative
    })?;
    Some(Assignment {
        member_key: member_key.into(),
        arm: selected.id.clone(),
        bucket,
        assignment_id: hex::encode(&digest[..12]),
    })
}

pub fn matches(value: &Value, predicate: &Value) -> bool {
    match predicate {
        Value::Object(object) if object.keys().any(|key| key.starts_with('$')) => object
            .iter()
            .all(|(operator, argument)| match operator.as_str() {
                "$and" => argument
                    .as_array()
                    .is_some_and(|items| items.iter().all(|item| matches(value, item))),
                "$or" => argument
                    .as_array()
                    .is_some_and(|items| items.iter().any(|item| matches(value, item))),
                "$not" => !matches(value, argument),
                "$eq" => value == argument,
                "$in" => argument
                    .as_array()
                    .is_some_and(|items| items.iter().any(|item| item == value)),
                "$contains" => value
                    .as_str()
                    .is_some_and(|text| argument.as_str().is_some_and(|part| text.contains(part))),
                "$prefix" => value.as_str().is_some_and(|text| {
                    argument.as_str().is_some_and(|part| text.starts_with(part))
                }),
                "$gt" => compare(value, argument, |a, b| a > b),
                "$gte" => compare(value, argument, |a, b| a >= b),
                "$lt" => compare(value, argument, |a, b| a < b),
                "$lte" => compare(value, argument, |a, b| a <= b),
                _ => false,
            }),
        Value::Object(expected) => value.as_object().is_some_and(|actual| {
            expected.iter().all(|(key, expected_value)| {
                actual
                    .get(key)
                    .is_some_and(|actual_value| matches(actual_value, expected_value))
            })
        }),
        other => value == other,
    }
}

fn compare(value: &Value, argument: &Value, predicate: impl Fn(f64, f64) -> bool) -> bool {
    value
        .as_f64()
        .zip(argument.as_f64())
        .is_some_and(|(left, right)| predicate(left, right))
}

fn digest(member_key: &str, routing_seed: &str) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(routing_seed.as_bytes());
    hasher.update([0]);
    hasher.update(member_key.as_bytes());
    hasher.finalize().into()
}

pub const MODE_REPLAY: &str = "replay";
pub const MODE_SHADOW: &str = "shadow";
pub const MODE_ROUTE: &str = "route";
pub const ARM_CONTROL: &str = "control";
pub const ARM_CANDIDATE: &str = "candidate";
pub const DEFAULT_MEMBER_KEY_PATH: &str = "@event.customerId";

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Segment {
    #[serde(rename = "match", default)]
    pub matcher: Option<Map<String, Value>>,
    #[serde(default)]
    pub cohort_id: String,
    #[serde(default)]
    pub member_key_path: String,
    #[serde(default)]
    pub combinator: String,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SegmentExperiment {
    pub id: String,
    pub mode: String,
    pub control_version: String,
    pub candidate_version: String,
    #[serde(default)]
    pub route_percent_of_segment: f64,
    #[serde(default)]
    pub sticky_context_key: String,
    #[serde(default)]
    pub segment: Segment,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GoAssignment {
    pub experiment_id: String,
    pub assignment_id: String,
    pub arm: String,
    pub mode: String,
    pub cohort_id: String,
    pub selected_version: String,
    pub candidate_version: String,
    pub shadow_candidate: bool,
    pub member_key: String,
}

pub fn assign_experiment(
    experiment: &SegmentExperiment,
    event: &Map<String, Value>,
    context: &Map<String, Value>,
    member_key: &str,
    routing_seed: &str,
) -> GoAssignment {
    let sticky = sticky_value(experiment, event, context, member_key, routing_seed);
    let mut assignment = GoAssignment {
        experiment_id: experiment.id.clone(),
        assignment_id: format!("{}:{}", experiment.id, sticky_hash(&sticky)),
        arm: ARM_CONTROL.into(),
        mode: experiment.mode.clone(),
        cohort_id: experiment.segment.cohort_id.clone(),
        selected_version: experiment.control_version.clone(),
        candidate_version: experiment.candidate_version.clone(),
        shadow_candidate: false,
        member_key: member_key.to_string(),
    };
    match experiment.mode.as_str() {
        MODE_SHADOW => {
            assignment.shadow_candidate = true;
        }
        MODE_ROUTE => {
            let percent = experiment.route_percent_of_segment.clamp(0.0, 100.0);
            let bucket = sticky_bucket(&sticky, 100);
            if (bucket as f64) < percent {
                assignment.arm = ARM_CANDIDATE.into();
                assignment
                    .selected_version
                    .clone_from(&experiment.candidate_version);
            }
        }
        _ => {}
    }
    assignment
}

fn sticky_value(
    experiment: &SegmentExperiment,
    event: &Map<String, Value>,
    context: &Map<String, Value>,
    member_key: &str,
    routing_seed: &str,
) -> String {
    if !member_key.is_empty() {
        return member_key.to_string();
    }
    let environment = Environment {
        event: Value::Object(event.clone()),
        context: Value::Object(context.clone()),
        ..Environment::default()
    };
    let borrowed = environment.as_env();
    if let Some(text) = sticky_context_value(experiment, context, &borrowed) {
        return text;
    }
    let path = member_key_path(experiment.segment.member_key_path.trim());
    if let Ok(value) =
        ExpressionResolver::resolve_owned(&Value::String(path.to_string()), &borrowed)
    {
        let text = json_display(&value);
        if !text.is_empty() {
            return text;
        }
    }
    if !routing_seed.is_empty() {
        return routing_seed.to_string();
    }
    experiment.id.clone()
}

fn sticky_context_value(
    experiment: &SegmentExperiment,
    context: &Map<String, Value>,
    borrowed: &Env<'_>,
) -> Option<String> {
    let key = experiment.sticky_context_key.trim();
    if key.is_empty() {
        return None;
    }
    if key.starts_with('@')
        && let Ok(value) =
            ExpressionResolver::resolve_owned(&Value::String(key.to_string()), borrowed)
    {
        let text = json_display(&value);
        if !text.is_empty() {
            return Some(text);
        }
    }
    if let Some(value) = context.get(key) {
        let text = json_display(value);
        if !text.is_empty() {
            return Some(text);
        }
    }
    None
}

fn member_key_path(raw: &str) -> &str {
    if raw.is_empty() {
        DEFAULT_MEMBER_KEY_PATH
    } else {
        raw
    }
}

pub fn resolve_member_key(
    segment: &Segment,
    event: &Map<String, Value>,
    context: &Map<String, Value>,
) -> String {
    let path = member_key_path(segment.member_key_path.trim());
    let environment = Environment {
        event: Value::Object(event.clone()),
        context: Value::Object(context.clone()),
        ..Environment::default()
    };
    let borrowed = environment.as_env();
    ExpressionResolver::resolve_owned(&Value::String(path.to_string()), &borrowed)
        .map(|value| json_display(&value))
        .unwrap_or_default()
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum SegmentError {
    #[error("segment requires match or cohortId")]
    MatchOrCohortRequired,
    #[error("segment match evaluation failed: <redacted>")]
    MatchEvaluation(String),
}

pub fn segment_matches(
    segment: &Segment,
    event: &Map<String, Value>,
    context: &Map<String, Value>,
    cohort_member: Option<bool>,
) -> Result<bool, SegmentError> {
    let has_match = segment.matcher.as_ref().is_some_and(|m| !m.is_empty());
    let mut match_ok = true;
    if has_match {
        let environment = Environment {
            event: Value::Object(event.clone()),
            context: Value::Object(context.clone()),
            ..Environment::default()
        };
        let borrowed = environment.as_env();
        let matcher = Value::Object(segment.matcher.clone().unwrap_or_default());
        match_ok = ExpressionResolver::evaluate(&matcher, &borrowed)
            .map_err(|error| SegmentError::MatchEvaluation(error.to_string()))?;
    }

    let cohort_id = segment.cohort_id.trim();
    let has_cohort = !cohort_id.is_empty();
    let cohort_ok = if has_cohort {
        let member_key = resolve_member_key(segment, event, context);
        if member_key.is_empty() {
            false
        } else {
            cohort_member.unwrap_or(false)
        }
    } else {
        true
    };

    let combinator = {
        let raw = segment.combinator.trim().to_ascii_lowercase();
        if raw.is_empty() {
            "all".to_string()
        } else {
            raw
        }
    };
    match (has_match, has_cohort) {
        (true, true) if combinator == "any" => Ok(match_ok || cohort_ok),
        (true, true) => Ok(match_ok && cohort_ok),
        (true, false) => Ok(match_ok),
        (false, true) => Ok(cohort_ok),
        (false, false) => Err(SegmentError::MatchOrCohortRequired),
    }
}

fn sticky_hash(value: &str) -> String {
    hex::encode(fnv1a64(value.as_bytes()).to_le_bytes())
}

fn sticky_bucket(value: &str, modulo: u64) -> u64 {
    if modulo == 0 {
        return 0;
    }
    fnv1a64(value.as_bytes()) % modulo
}

fn fnv1a64(data: &[u8]) -> u64 {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    let mut hash = OFFSET;
    for byte in data {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(PRIME);
    }
    hash
}

fn json_display(value: &Value) -> String {
    match value {
        Value::String(text) => text.trim().to_string(),
        Value::Null => String::new(),
        other => other.to_string().trim().to_string(),
    }
}

#[cfg(test)]
mod tests {
    use crate::policy::experiments::{
        ARM_CANDIDATE, ARM_CONTROL, Arm, MODE_ROUTE, MODE_SHADOW, Map, Segment, SegmentError,
        SegmentExperiment, Value, assign, assign_experiment, json_display, matches,
        resolve_member_key, segment_matches, sticky_bucket, sticky_hash,
    };
    use serde_json::json;

    fn map(value: Value) -> Map<String, Value> {
        match value {
            Value::Object(value) => value,
            _ => Map::new(),
        }
    }

    fn route_experiment(percent: f64) -> SegmentExperiment {
        SegmentExperiment {
            id: "exp-1".into(),
            mode: MODE_ROUTE.into(),
            control_version: "1.0.0".into(),
            candidate_version: "2.0.0".into(),
            route_percent_of_segment: percent,
            ..SegmentExperiment::default()
        }
    }

    #[test]
    fn shadow_mode_selects_control_with_shadow_candidate() {
        let mut experiment = route_experiment(50.0);
        experiment.mode = MODE_SHADOW.into();
        let assignment = assign_experiment(
            &experiment,
            &map(json!({"customerId": "c-1"})),
            &Map::new(),
            "",
            "seed",
        );
        assert_eq!(assignment.arm, ARM_CONTROL);
        assert_eq!(assignment.selected_version, "1.0.0");
        assert!(assignment.shadow_candidate);
    }

    #[test]
    fn route_mode_is_sticky_and_respects_percent_bounds() {
        let event = map(json!({"customerId": "customer-42"}));
        let zero = assign_experiment(&route_experiment(0.0), &event, &Map::new(), "", "s");
        assert_eq!(zero.arm, ARM_CONTROL);
        let full = assign_experiment(&route_experiment(100.0), &event, &Map::new(), "", "s");
        assert_eq!(full.arm, ARM_CANDIDATE);
        let clamped = assign_experiment(&route_experiment(150.0), &event, &Map::new(), "", "s");
        assert_eq!(clamped.arm, ARM_CANDIDATE);
        let a = assign_experiment(&route_experiment(50.0), &event, &Map::new(), "", "s1");
        let b = assign_experiment(&route_experiment(50.0), &event, &Map::new(), "", "s2");
        assert_eq!(a.arm, b.arm);
        assert_eq!(a.assignment_id, b.assignment_id);
    }

    #[test]
    fn sticky_precedence_member_key_then_context_then_path() {
        let mut experiment = route_experiment(50.0);
        experiment.sticky_context_key = "sessionId".into();
        let event = map(json!({"customerId": "from-event"}));
        let context = map(json!({"sessionId": "from-context"}));

        let explicit = assign_experiment(&experiment, &event, &context, "explicit", "seed");
        let same = assign_experiment(&experiment, &event, &context, "explicit", "other-seed");
        assert_eq!(explicit.assignment_id, same.assignment_id);

        let ctx = assign_experiment(&experiment, &event, &context, "", "seed");
        assert_ne!(ctx.assignment_id, explicit.assignment_id);

        experiment.sticky_context_key = String::new();
        let path = assign_experiment(&experiment, &event, &Map::new(), "", "seed");
        let path_repeat = assign_experiment(&experiment, &event, &Map::new(), "", "zzz");
        assert_eq!(path.assignment_id, path_repeat.assignment_id);
    }

    #[test]
    fn segment_matching_combinators() {
        let event = map(json!({"country": "AR", "customerId": "c-9"}));
        let matcher = map(json!({"$eq": ["@event.country", "AR"]}));

        let match_only = Segment {
            matcher: Some(matcher.clone()),
            ..Segment::default()
        };
        assert_eq!(
            segment_matches(&match_only, &event, &Map::new(), None),
            Ok(true)
        );

        let cohort_only = Segment {
            cohort_id: "vip".into(),
            ..Segment::default()
        };
        assert_eq!(
            segment_matches(&cohort_only, &event, &Map::new(), Some(true)),
            Ok(true)
        );
        assert_eq!(
            segment_matches(&cohort_only, &event, &Map::new(), Some(false)),
            Ok(false)
        );
        assert_eq!(
            segment_matches(&cohort_only, &event, &Map::new(), None),
            Ok(false)
        );

        let both_all = Segment {
            matcher: Some(matcher.clone()),
            cohort_id: "vip".into(),
            ..Segment::default()
        };
        assert_eq!(
            segment_matches(&both_all, &event, &Map::new(), Some(false)),
            Ok(false)
        );
        let both_any = Segment {
            matcher: Some(matcher),
            cohort_id: "vip".into(),
            combinator: "any".into(),
            ..Segment::default()
        };
        assert_eq!(
            segment_matches(&both_any, &event, &Map::new(), Some(false)),
            Ok(true)
        );

        assert_eq!(
            segment_matches(&Segment::default(), &event, &Map::new(), None),
            Err(SegmentError::MatchOrCohortRequired)
        );
    }

    #[test]
    fn go_fixture_segment_experiment_draft_parses() {
        let document = serde_json::json!({
            "segment": {
                "match": {"customer": {"tier": "vip"}},
                "cohortId": "vip"
            }
        });
        let segment: Segment =
            serde_json::from_value(document["segment"].clone()).expect("segment parses");
        assert!(segment.matcher.is_some() || !segment.cohort_id.is_empty());
    }

    #[test]
    fn matcher_operators_cover_scalars_arrays_strings_and_invalid_arguments() {
        assert!(
            !assign(
                " ",
                "seed",
                &[Arm {
                    id: "a".into(),
                    weight: 1.0
                }]
            )
            .is_some()
        );
        assert!(assign("member", "seed", &[]).is_none());
        assert!(
            assign(
                "member",
                "seed",
                &[Arm {
                    id: "a".into(),
                    weight: -1.0
                }]
            )
            .is_none()
        );
        let value = json!("hello-world");
        assert!(matches(&value, &json!({"$eq": "hello-world"})));
        assert!(matches(&value, &json!({"$in": ["x", "hello-world"]})));
        assert!(matches(&value, &json!({"$contains": "world"})));
        assert!(matches(&value, &json!({"$prefix": "hello"})));
        assert!(!matches(&value, &json!({"$prefix": 1})));
        assert!(matches(&json!(3), &json!({"$gt": 2})));
        assert!(matches(&json!(3), &json!({"$gte": 3})));
        assert!(matches(&json!(2), &json!({"$lt": 3})));
        assert!(matches(&json!(2), &json!({"$lte": 2})));
        assert!(!matches(&json!("x"), &json!({"$gt": 2})));
        assert!(matches(&json!({"a": {"b": 1}}), &json!({"a": {"b": 1}})));
        assert!(!matches(&json!({"a": 1}), &json!({"a": {"b": 1}})));
        assert!(matches(&json!(true), &json!({"$not": {"$eq": false}})));
        assert!(matches(
            &json!(true),
            &json!({"$and": [{"$eq": true}, {"$not": false}]})
        ));
        assert!(!matches(&json!(true), &json!({"$or": []})));
        assert!(!matches(&json!(true), &json!({"$unknown": true})));
        assert!(!matches(&json!(true), &json!({"$and": true})));
    }

    #[test]
    fn weighted_assignment_selects_a_nonzero_arm_and_keeps_its_digest() {
        let assignment = assign(
            "member",
            "seed",
            &[
                Arm {
                    id: "control".into(),
                    weight: 0.0,
                },
                Arm {
                    id: "candidate".into(),
                    weight: 1.0,
                },
            ],
        )
        .expect("positive weight selects an arm");
        assert_eq!(assignment.arm, "candidate");
        assert_eq!(assignment.member_key, "member");
        assert_eq!(assignment.assignment_id.len(), 24);
        assert!(assignment.bucket < 10_000);
    }

    #[test]
    fn member_key_and_segment_errors_cover_all_fallbacks() {
        let event = map(json!({"customerId": "event-member"}));
        let context = map(json!({"sticky": "context-member"}));
        let mut experiment = route_experiment(50.0);
        experiment.sticky_context_key = "@context.sticky".into();
        assert_eq!(
            resolve_member_key(&Segment::default(), &event, &Map::new()),
            "event-member"
        );
        assert_eq!(
            resolve_member_key(
                &Segment {
                    member_key_path: "@context.missing".into(),
                    ..Default::default()
                },
                &event,
                &context,
            ),
            ""
        );
        let assignment = assign_experiment(&experiment, &event, &context, "", "");
        assert!(assignment.assignment_id.starts_with("exp-1:"));
        assert!(sticky_bucket("value", 0) == 0);
        assert_eq!(json_display(&Value::Null), "");
        assert_eq!(json_display(&json!(42)), "42");
        let invalid = Segment {
            matcher: Some(map(json!({"$gt": [1]}))),
            ..Default::default()
        };
        assert!(matches!(
            segment_matches(&invalid, &event, &context, None),
            Err(SegmentError::MatchEvaluation(_))
        ));
        let mut experiment = route_experiment(50.0);
        experiment.mode = "replay".into();
        let assignment = assign_experiment(&experiment, &event, &context, "member", "seed");
        assert_eq!(assignment.arm, ARM_CONTROL);
    }

    #[test]
    fn experiment_sticky_resolution_uses_seed_and_id_fallbacks() {
        let mut experiment = route_experiment(50.0);
        experiment.sticky_context_key = "@context.missing".into();
        experiment.segment.member_key_path = "@event.missing".into();
        let empty = Map::new();

        let seeded = assign_experiment(&experiment, &empty, &empty, "", "routing-seed");
        assert_eq!(seeded.member_key, "");
        assert!(seeded.assignment_id.starts_with("exp-1:"));

        let identity = assign_experiment(&experiment, &empty, &empty, "", "");
        assert_eq!(
            identity.assignment_id,
            format!("exp-1:{}", sticky_hash("exp-1"))
        );
        let cohort = Segment {
            cohort_id: "vip".into(),
            ..Segment::default()
        };
        assert_eq!(
            segment_matches(&cohort, &empty, &empty, Some(true)),
            Ok(false)
        );

        experiment.sticky_context_key = "session".into();
        let context = map(json!({"session": " "}));
        let fallback = assign_experiment(&experiment, &empty, &context, "", "seed");
        assert!(fallback.assignment_id.starts_with("exp-1:"));
    }
}
