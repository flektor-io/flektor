use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, btree_map::Entry};
use std::mem::replace as MemReplace;

use crate::domain::node::ReadinessFormula;
use crate::domain::utils::JsonMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
/// Node completion state that can select a workflow edge.
pub enum EdgeOutcome {
    /// The node produced a successful output.
    Succeeded,
    /// The node completed with an error.
    Failed,
    /// The node was skipped by workflow control flow.
    Skipped,
    #[serde(rename = "timed_out")]
    /// The node exceeded its configured execution deadline.
    TimedOut,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
/// Error properties that can select a node edge after failure.
pub struct EdgeErrorFilter {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// HTTP statuses that match the edge.
    pub http_statuses: Option<Vec<u16>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Stable error codes that match the edge.
    pub error_codes: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Transport failure kinds that match the edge.
    pub transport_kinds: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Domain error codes that match the edge.
    pub domain_codes: Option<Vec<String>>,
}

impl EdgeErrorFilter {
    /// Returns whether no error properties are configured.
    pub fn is_empty(&self) -> bool {
        self.http_statuses.as_ref().is_none_or(Vec::is_empty)
            && self.error_codes.as_ref().is_none_or(Vec::is_empty)
            && self.transport_kinds.as_ref().is_none_or(Vec::is_empty)
            && self.domain_codes.as_ref().is_none_or(Vec::is_empty)
    }

    /// Reports whether an error matches any configured property.
    pub fn matches(&self, error: &Value) -> bool {
        let details = error.get("details").unwrap_or(&Value::Null);
        self.http_statuses
            .as_deref()
            .unwrap_or_default()
            .iter()
            .any(|status| {
                error_field(error, details, &["httpStatus", "statusCode"]).and_then(Value::as_u64)
                    == Some(u64::from(*status))
            })
            || self
                .error_codes
                .as_deref()
                .unwrap_or_default()
                .iter()
                .any(|code| {
                    [
                        error_field(error, details, &["code"]),
                        details.get("applicationCode"),
                        details.get("operatorCode"),
                    ]
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .any(|actual| actual.eq_ignore_ascii_case(code))
                })
            || self
                .transport_kinds
                .as_deref()
                .unwrap_or_default()
                .iter()
                .any(|kind| {
                    error_field(error, details, &["transportKind"])
                        .and_then(Value::as_str)
                        .is_some_and(|actual| actual.eq_ignore_ascii_case(kind))
                })
            || self
                .domain_codes
                .as_deref()
                .unwrap_or_default()
                .iter()
                .any(|code| {
                    error_field(error, details, &["domainCode"])
                        .and_then(Value::as_str)
                        .is_some_and(|actual| actual.eq_ignore_ascii_case(code))
                })
    }
}

fn error_field<'a>(error: &'a Value, details: &'a Value, names: &[&str]) -> Option<&'a Value> {
    names
        .iter()
        .find_map(|name| error.get(*name).or_else(|| details.get(*name)))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
/// Selection policy when multiple workflow edges are eligible.
pub enum EdgeSelection {
    /// Selects the first eligible edge according to workflow order.
    Exclusive,
    /// Selects among eligible edges using their configured weights.
    Weighted,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
/// Reference to a node and the conditions under which its edge is selected.
pub struct NodeRef {
    /// Identifier of the target node.
    pub node: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional completion state required for this edge.
    pub on: Option<EdgeOutcome>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Optional expression that must match for the edge to be eligible.
    pub when: Option<JsonMap>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Relative weight used when selection is weighted.
    pub weight: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
/// Endpoint configuration requiring all listed nodes to be ready.
pub struct AllEndpoints {
    /// Node endpoints that must all satisfy their conditions.
    pub all: Vec<Endpoint>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
/// Endpoint configuration requiring one eligible node from the list.
pub struct AnyEndpoints {
    /// Alternative endpoints considered for readiness.
    pub any: Vec<Endpoint>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    /// Selection policy applied when multiple alternatives are eligible.
    pub select: Option<EdgeSelection>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
/// Workflow endpoint expressed as a node or a readiness group.
pub enum Endpoint {
    /// Identifier of a node endpoint.
    Node(String),
    /// Node reference with completion, expression, or weight conditions.
    Reference(NodeRef),
    /// Group whose members must all be ready.
    All(AllEndpoints),
    /// Group with one or more eligible alternatives.
    Any(AnyEndpoints),
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Edge {
    pub from: Endpoint,
    pub to: Endpoint,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on: Option<EdgeOutcome>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub when: Option<JsonMap>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<EdgeErrorFilter>,
}

type TargetLeaf = (
    String,
    Option<EdgeOutcome>,
    Option<JsonMap>,
    String,
    Option<u64>,
);

#[derive(Clone)]
struct ErrorRoute {
    edge_index: usize,
    error: Option<EdgeErrorFilter>,
}

impl Endpoint {
    pub fn node(name: impl Into<String>) -> Self {
        Self::Node(name.into())
    }

    pub fn reference(name: impl Into<String>) -> Self {
        Self::Reference(NodeRef {
            node: name.into(),
            on: None,
            when: None,
            weight: None,
        })
    }

    pub fn all(endpoints: Vec<Self>) -> Self {
        Self::All(AllEndpoints { all: endpoints })
    }

    pub fn any(endpoints: Vec<Self>) -> Self {
        Self::Any(AnyEndpoints {
            any: endpoints,
            select: None,
        })
    }

    pub fn node_name(&self) -> Option<&str> {
        match self {
            Self::Node(name) => Some(name),
            Self::Reference(reference) => Some(reference.node.as_str()),
            Self::All(_) | Self::Any(_) => None,
        }
    }

    pub fn leaf_count(&self) -> usize {
        match self {
            Self::Node(_) | Self::Reference(_) => 1,
            Self::All(group) => group.all.iter().map(Self::leaf_count).sum(),
            Self::Any(group) => group.any.iter().map(Self::leaf_count).sum(),
        }
    }

    fn collect_node_names<'a>(&'a self, output: &mut Vec<&'a str>) {
        match self {
            Self::Node(name) => output.push(name),
            Self::Reference(reference) => output.push(&reference.node),
            Self::All(group) => group
                .all
                .iter()
                .for_each(|endpoint| endpoint.collect_node_names(output)),
            Self::Any(group) => group
                .any
                .iter()
                .for_each(|endpoint| endpoint.collect_node_names(output)),
        }
    }

    pub fn leaves<'a>(&'a self, output: &mut Vec<&'a NodeRef>) {
        match self {
            Self::Node(_) => {}
            Self::Reference(reference) => output.push(reference),
            Self::All(group) => group
                .all
                .iter()
                .for_each(|endpoint| endpoint.leaves(output)),
            Self::Any(group) => group
                .any
                .iter()
                .for_each(|endpoint| endpoint.leaves(output)),
        }
    }
}

impl From<String> for Endpoint {
    fn from(value: String) -> Self {
        Self::Node(value)
    }
}

impl From<&str> for Endpoint {
    fn from(value: &str) -> Self {
        Self::Node(value.to_string())
    }
}

impl Edge {
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: an authored edge is serializable; a canonical edge is serializable."
    )]
    pub fn digest(&self) -> String {
        let value =
            canonical_json(serde_json::to_value(self).expect("an authored edge is serializable"));
        format!(
            "sha256:{}",
            hex::encode(Sha256::digest(
                serde_json::to_vec(&value).expect("a canonical edge is serializable"),
            ))
        )
    }

    pub fn leaves_to<'a>(&'a self, output: &mut Vec<&'a NodeRef>) {
        self.to.leaves(output);
    }

    /// Reports whether the edge continues from the node when it succeeds.
    pub fn follows_success_of(&self, node: &str) -> bool {
        let mut sources = Vec::new();
        collect_sources(
            &self.from,
            self.on.unwrap_or(EdgeOutcome::Succeeded),
            &mut sources,
        );
        sources
            .iter()
            .any(|(source, outcome)| source == node && *outcome == EdgeOutcome::Succeeded)
    }

    /// Reports whether the edge continues from the node on every success, without a condition.
    pub fn always_follows_success_of(&self, node: &str) -> bool {
        self.when.is_none() && self.follows_success_of(node) && {
            let mut targets = Vec::new();
            self.leaves_to(&mut targets);
            targets.iter().all(|target| target.when.is_none())
        }
    }

    /// Returns every node that the edge can start.
    pub fn target_nodes(&self) -> Vec<&str> {
        let mut names = Vec::new();
        self.to.collect_node_names(&mut names);
        names
    }

    pub fn when_value(when: &Option<JsonMap>) -> Option<Value> {
        when.as_ref().map(|value| Value::Object(value.clone()))
    }
}

pub fn desugar(edges: &[Edge]) -> BTreeMap<String, ReadinessFormula> {
    let mut readiness: BTreeMap<String, ReadinessFormula> = BTreeMap::new();
    let mut failure_routes: BTreeMap<String, Vec<ErrorRoute>> = BTreeMap::new();
    for (edge_index, edge) in edges.iter().enumerate() {
        let mut sources = Vec::new();
        collect_sources(
            &edge.from,
            edge.on.unwrap_or(EdgeOutcome::Succeeded),
            &mut sources,
        );
        for (source, outcome) in sources {
            if outcome == EdgeOutcome::Failed {
                failure_routes.entry(source).or_default().push(ErrorRoute {
                    edge_index,
                    error: edge.error.clone(),
                });
            }
        }
    }
    for (edge_index, edge) in edges.iter().enumerate() {
        let mut targets = Vec::new();
        collect_targets(&edge.to, "to", &mut targets);
        let weighted = weighted_arms(&edge.to);
        let digest = weighted.as_ref().map(|_| edge.digest());
        for target in targets {
            let default_on = target.1.or(edge.on).unwrap_or(EdgeOutcome::Succeeded);
            let mut expression = endpoint_expression(
                &edge.from,
                default_on,
                edge.when.as_ref(),
                edge_index,
                "from",
                &target.3,
            );
            if let Some(when) = &target.2 {
                expression = add_match(expression, when);
            }
            expression = attach_error_route_marker(expression, edge_index, &failure_routes);
            if target.4.is_some()
                && let (Some(arms), Some(digest)) = (weighted.as_deref(), digest.as_deref())
            {
                expression =
                    attach_weighted_marker(expression, &target.0, arms, edge_index, digest);
            }
            match readiness.entry(target.0) {
                Entry::Vacant(entry) => {
                    entry.insert(expression);
                }
                Entry::Occupied(mut entry) => append_or_expression(entry.get_mut(), expression),
            }
        }
    }
    readiness
}

fn collect_sources(
    endpoint: &Endpoint,
    default_on: EdgeOutcome,
    output: &mut Vec<(String, EdgeOutcome)>,
) {
    match endpoint {
        Endpoint::Node(name) => output.push((name.clone(), default_on)),
        Endpoint::Reference(reference) => {
            output.push((reference.node.clone(), reference.on.unwrap_or(default_on)));
        }
        Endpoint::All(group) => group
            .all
            .iter()
            .for_each(|child| collect_sources(child, default_on, output)),
        Endpoint::Any(group) => group
            .any
            .iter()
            .for_each(|child| collect_sources(child, default_on, output)),
    }
}

fn attach_error_route_marker(
    expression: ReadinessFormula,
    current_edge: usize,
    routes_by_source: &BTreeMap<String, Vec<ErrorRoute>>,
) -> ReadinessFormula {
    match expression {
        ReadinessFormula::Event { id, event, r#match } => {
            let Some(source) = event
                .strip_prefix("node.")
                .and_then(|name| name.strip_suffix(".failed"))
            else {
                return ReadinessFormula::Event { id, event, r#match };
            };
            let Some(routes) = routes_by_source
                .get(source)
                .filter(|routes| routes.iter().any(|route| route.error.is_some()))
            else {
                return ReadinessFormula::Event { id, event, r#match };
            };
            if !routes.iter().any(|route| route.edge_index == current_edge) {
                return ReadinessFormula::Event { id, event, r#match };
            }
            let route_values = routes
                .iter()
                .map(|route| {
                    let mut value =
                        JsonMap::from_iter([("edgeIndex".into(), Value::from(route.edge_index))]);
                    if let Some(error) = &route.error {
                        value.insert("error".into(), error_filter_value(error));
                    }
                    Value::Object(value)
                })
                .collect();
            let mut marker = JsonMap::from_iter([
                ("source".into(), Value::String(source.to_owned())),
                ("edgeIndex".into(), Value::from(current_edge)),
                ("routes".into(), Value::Array(route_values)),
            ]);
            if let Some(predicate) = r#match {
                marker.insert("predicate".into(), Value::Object(predicate));
            }
            ReadinessFormula::Event {
                id,
                event,
                r#match: Some(JsonMap::from_iter([(
                    "$flektorErrorRoute".into(),
                    Value::Object(marker),
                )])),
            }
        }
        ReadinessFormula::All(children) => ReadinessFormula::All(
            children
                .into_iter()
                .map(|child| attach_error_route_marker(child, current_edge, routes_by_source))
                .collect(),
        ),
        ReadinessFormula::Any(children) => ReadinessFormula::Any(
            children
                .into_iter()
                .map(|child| attach_error_route_marker(child, current_edge, routes_by_source))
                .collect(),
        ),
    }
}

fn error_filter_value(filter: &EdgeErrorFilter) -> Value {
    let mut value = JsonMap::new();
    if let Some(items) = &filter.http_statuses {
        value.insert(
            "httpStatuses".into(),
            Value::Array(items.iter().copied().map(Value::from).collect()),
        );
    }
    if let Some(items) = &filter.error_codes {
        value.insert(
            "errorCodes".into(),
            Value::Array(items.iter().cloned().map(Value::String).collect()),
        );
    }
    if let Some(items) = &filter.transport_kinds {
        value.insert(
            "transportKinds".into(),
            Value::Array(items.iter().cloned().map(Value::String).collect()),
        );
    }
    if let Some(items) = &filter.domain_codes {
        value.insert(
            "domainCodes".into(),
            Value::Array(items.iter().cloned().map(Value::String).collect()),
        );
    }
    Value::Object(value)
}

fn collect_targets(endpoint: &Endpoint, path: &str, output: &mut Vec<TargetLeaf>) {
    match endpoint {
        Endpoint::Node(name) => output.push((name.clone(), None, None, path.into(), None)),
        Endpoint::Reference(reference) => output.push((
            reference.node.clone(),
            reference.on,
            reference.when.clone(),
            path.into(),
            reference.weight,
        )),
        Endpoint::All(group) => group.all.iter().enumerate().for_each(|(index, endpoint)| {
            collect_targets(endpoint, &format!("{path}.all[{index}]"), output)
        }),
        Endpoint::Any(group) => group.any.iter().enumerate().for_each(|(index, endpoint)| {
            collect_targets(endpoint, &format!("{path}.any[{index}]"), output)
        }),
    }
}

fn weighted_arms(endpoint: &Endpoint) -> Option<Vec<(String, u64)>> {
    let Endpoint::Any(group) = endpoint else {
        return None;
    };
    let inferred = group.select.is_none()
        && !group.any.is_empty()
        && group.any.iter().all(
            |child| matches!(child, Endpoint::Reference(reference) if reference.weight.is_some()),
        );
    if group.select != Some(EdgeSelection::Weighted) && !inferred {
        return None;
    }
    Some(
        group
            .any
            .iter()
            .filter_map(|child| match child {
                Endpoint::Reference(reference) => reference
                    .weight
                    .map(|weight| (reference.node.clone(), weight)),
                Endpoint::Node(_) | Endpoint::All(_) | Endpoint::Any(_) => None,
            })
            .collect(),
    )
}

fn attach_weighted_marker(
    expression: ReadinessFormula,
    arm: &str,
    arms: &[(String, u64)],
    edge_index: usize,
    edge_digest: &str,
) -> ReadinessFormula {
    let ReadinessFormula::Event { id, event, r#match } = expression else {
        return match expression {
            ReadinessFormula::All(children) => ReadinessFormula::All(
                children
                    .into_iter()
                    .map(|child| attach_weighted_marker(child, arm, arms, edge_index, edge_digest))
                    .collect(),
            ),
            ReadinessFormula::Any(children) => ReadinessFormula::Any(
                children
                    .into_iter()
                    .map(|child| attach_weighted_marker(child, arm, arms, edge_index, edge_digest))
                    .collect(),
            ),
            other => other,
        };
    };
    let mut marker = JsonMap::new();
    marker.insert("arm".into(), Value::String(arm.to_string()));
    marker.insert(
        "menu".into(),
        Value::String(format!("edge:{edge_index}:{edge_digest}")),
    );
    marker.insert("edgeIndex".into(), Value::from(edge_index));
    marker.insert("edgeDigest".into(), Value::String(edge_digest.to_string()));
    marker.insert(
        "arms".into(),
        Value::Array(
            arms.iter()
                .map(|(node, weight)| {
                    Value::Object(JsonMap::from_iter([
                        ("node".into(), Value::String(node.clone())),
                        ("weight".into(), Value::from(*weight)),
                    ]))
                })
                .collect(),
        ),
    );
    if let Some(predicate) = r#match {
        marker.insert("predicate".into(), Value::Object(predicate));
    }
    ReadinessFormula::Event {
        id,
        event,
        r#match: Some(JsonMap::from_iter([(
            "$flektorWeighted".into(),
            Value::Object(marker),
        )])),
    }
}

fn canonical_json(value: Value) -> Value {
    match value {
        Value::Object(object) => Value::Object(
            object
                .into_iter()
                .map(|(key, value)| (key, canonical_json(value)))
                .collect::<BTreeMap<_, _>>()
                .into_iter()
                .collect(),
        ),
        Value::Array(values) => Value::Array(values.into_iter().map(canonical_json).collect()),
        primitive => primitive,
    }
}

fn endpoint_expression(
    endpoint: &Endpoint,
    default_on: EdgeOutcome,
    edge_when: Option<&JsonMap>,
    edge_index: usize,
    path: &str,
    target_path: &str,
) -> ReadinessFormula {
    match endpoint {
        Endpoint::Node(name) => event_expression(
            name,
            default_on,
            edge_when,
            trigger_id(edge_index, path, target_path),
        ),
        Endpoint::Reference(reference) => {
            let outcome = reference.on.unwrap_or(default_on);
            let predicate = merge_predicates(edge_when, reference.when.as_ref());
            event_expression(
                reference.node.as_str(),
                outcome,
                predicate.as_ref(),
                trigger_id(edge_index, path, target_path),
            )
        }
        Endpoint::All(group) => ReadinessFormula::All(
            group
                .all
                .iter()
                .enumerate()
                .map(|(index, endpoint)| {
                    endpoint_expression(
                        endpoint,
                        default_on,
                        edge_when,
                        edge_index,
                        &format!("{path}.all[{index}]"),
                        target_path,
                    )
                })
                .collect(),
        ),
        Endpoint::Any(group) => ReadinessFormula::Any(
            group
                .any
                .iter()
                .enumerate()
                .map(|(index, endpoint)| {
                    endpoint_expression(
                        endpoint,
                        default_on,
                        edge_when,
                        edge_index,
                        &format!("{path}.any[{index}]"),
                        target_path,
                    )
                })
                .collect(),
        ),
    }
}

fn event_expression(
    node: &str,
    outcome: EdgeOutcome,
    when: Option<&JsonMap>,
    id: String,
) -> ReadinessFormula {
    let status = match outcome {
        EdgeOutcome::Succeeded => "succeeded",
        EdgeOutcome::Failed => "failed",
        EdgeOutcome::Skipped => "skipped",
        EdgeOutcome::TimedOut => "timed_out",
    };
    ReadinessFormula::event_with_id(id, format!("node.{node}.{status}"))
        .with_match_if_present(when.cloned())
}

fn trigger_id(edge_index: usize, source_path: &str, target_path: &str) -> String {
    format!("trigger:edge:{edge_index}:{source_path}:{target_path}")
}

fn add_match(expression: ReadinessFormula, predicate: &JsonMap) -> ReadinessFormula {
    match expression {
        ReadinessFormula::Event { id, event, r#match } => ReadinessFormula::Event {
            id,
            event,
            r#match: merge_predicate_values(r#match.as_ref(), Some(predicate)),
        },
        ReadinessFormula::All(children) => ReadinessFormula::All(
            children
                .into_iter()
                .map(|child| add_match(child, predicate))
                .collect(),
        ),
        ReadinessFormula::Any(children) => ReadinessFormula::Any(
            children
                .into_iter()
                .map(|child| add_match(child, predicate))
                .collect(),
        ),
    }
}

fn merge_predicates(left: Option<&JsonMap>, right: Option<&JsonMap>) -> Option<JsonMap> {
    merge_predicate_values(left, right)
}

fn merge_predicate_values(left: Option<&JsonMap>, right: Option<&JsonMap>) -> Option<JsonMap> {
    match (left, right) {
        (None, None) => None,
        (Some(value), None) | (None, Some(value)) => Some(value.clone()),
        (Some(left), Some(right)) => Some(JsonMap::from_iter([(
            "$and".into(),
            Value::Array(vec![
                Value::Object(left.clone()),
                Value::Object(right.clone()),
            ]),
        )])),
    }
}

fn append_or_expression(existing: &mut ReadinessFormula, right: ReadinessFormula) {
    match existing {
        ReadinessFormula::Any(children) => children.push(right),
        _ => {
            let left = MemReplace(existing, ReadinessFormula::Any(Vec::new()));
            *existing = ReadinessFormula::Any(vec![left, right]);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::AnyEndpoints;
    use crate::domain::node::ReadinessFormula;
    use crate::domain::workflow::{
        Edge, EdgeErrorFilter, EdgeOutcome, EdgeSelection, Endpoint, NodeRef, desugar,
    };
    use serde_json::Value;
    use serde_json::json;

    const WEIGHTED_64_TARGET_00_GOLDEN: &str = include_str!("weighted_64_target_00.json");

    fn reference(node: &str) -> Endpoint {
        Endpoint::Reference(NodeRef {
            node: node.into(),
            on: None,
            when: None,
            weight: None,
        })
    }

    #[test]
    fn linear_edges_desugar_to_the_internal_pull_view() {
        let readiness = desugar(&[Edge {
            from: reference("A"),
            to: reference("B"),
            on: Some(EdgeOutcome::Succeeded),
            when: None,
            error: None,
        }]);

        assert_eq!(readiness["B"].events(), vec!["node.A.succeeded"]);
    }

    #[test]
    fn error_filters_match_contract_fields_at_the_root_or_in_details() {
        let filter = EdgeErrorFilter {
            http_statuses: Some(vec![409]),
            error_codes: Some(vec!["NODE_TIMEOUT".into()]),
            transport_kinds: Some(vec!["timeout".into()]),
            domain_codes: Some(vec!["CARD_DECLINED".into()]),
        };

        assert!(filter.matches(&json!({
            "code": "node_timeout",
            "details": {"httpStatus": 503, "transportKind": "network"}
        })));
        assert!(filter.matches(&json!({
            "code": "INTERNAL",
            "details": {"httpStatus": 409}
        })));
        assert!(filter.matches(&json!({
            "code": "INTERNAL",
            "details": {"domainCode": "card_declined"}
        })));
        assert!(!filter.matches(&json!({"code": "INTERNAL", "details": {}})));
        assert!(
            EdgeErrorFilter {
                http_statuses: None,
                error_codes: None,
                transport_kinds: None,
                domain_codes: None,
            }
            .is_empty()
        );
    }

    #[test]
    fn failure_route_marker_keeps_filtered_edges_in_authoring_order() {
        let filter = EdgeErrorFilter {
            http_statuses: None,
            error_codes: Some(vec!["NODE_TIMEOUT".into()]),
            transport_kinds: None,
            domain_codes: None,
        };
        let readiness = desugar(&[
            Edge {
                from: reference("charge"),
                to: Endpoint::node("retry"),
                on: Some(EdgeOutcome::Failed),
                when: None,
                error: Some(filter),
            },
            Edge {
                from: reference("charge"),
                to: Endpoint::node("reject"),
                on: Some(EdgeOutcome::Failed),
                when: None,
                error: None,
            },
        ]);

        let retry = serde_json::to_value(&readiness["retry"]).expect("retry trigger");
        let reject = serde_json::to_value(&readiness["reject"]).expect("reject trigger");
        let routes = &retry["match"]["$flektorErrorRoute"]["routes"];

        assert_eq!(routes[0]["edgeIndex"], json!(0));
        assert_eq!(routes[0]["error"]["errorCodes"][0], "NODE_TIMEOUT");
        assert_eq!(routes[1]["edgeIndex"], json!(1));
        assert!(routes[1].get("error").is_none());
        assert_eq!(reject["match"]["$flektorErrorRoute"]["edgeIndex"], json!(1));
    }

    #[test]
    fn target_conditions_are_preserved_as_event_matches() {
        let readiness = desugar(&[Edge {
            from: reference("A"),
            to: Endpoint::Reference(NodeRef {
                node: "B".into(),
                on: None,
                when: Some(
                    serde_json::from_value(json!({
                        "$eq": ["@node.A.output.statusCode", 200]
                    }))
                    .expect("map"),
                ),
                weight: None,
            }),
            on: None,
            when: None,
            error: None,
        }]);

        let serialized = serde_json::to_value(&readiness["B"]).expect("serialized trigger");
        assert_eq!(serialized["match"]["$eq"][1], 200);
    }

    #[test]
    fn nested_from_all_and_to_all_expand_to_each_destination() {
        let readiness = desugar(&[Edge {
            from: Endpoint::all(vec![reference("A"), reference("B")]),
            to: Endpoint::all(vec![reference("C"), reference("D")]),
            on: None,
            when: None,
            error: None,
        }]);

        assert!(readiness.contains_key("C"));
        assert!(readiness.contains_key("D"));
        assert!(matches!(readiness["C"], ReadinessFormula::All(_)));
    }

    #[test]
    fn multiple_edges_and_from_any_are_preserved_as_or() {
        let readiness = desugar(&[
            Edge {
                from: reference("A"),
                to: reference("D"),
                on: None,
                when: None,
                error: None,
            },
            Edge {
                from: Endpoint::any(vec![reference("B"), reference("C")]),
                to: reference("D"),
                on: Some(EdgeOutcome::Failed),
                when: None,
                error: None,
            },
        ]);

        assert!(matches!(readiness["D"], ReadinessFormula::Any(_)));
        assert_eq!(
            readiness["D"].events(),
            vec!["node.A.succeeded", "node.B.failed", "node.C.failed"]
        );
    }

    #[test]
    fn many_edges_to_one_target_preserve_authored_order_without_nested_or() {
        let edges = (0..256)
            .map(|index| Edge {
                from: Endpoint::node(format!("source-{index}")),
                to: Endpoint::node("sink"),
                on: None,
                when: None,
                error: None,
            })
            .collect::<Vec<_>>();

        let readiness = desugar(&edges);
        let ReadinessFormula::Any(children) = &readiness["sink"] else {
            panic!("fan-in must produce an OR formula");
        };
        assert_eq!(children.len(), 256);
        assert_eq!(children[0].events(), vec!["node.source-0.succeeded"]);
        assert_eq!(children[255].events(), vec!["node.source-255.succeeded"]);
    }

    #[test]
    fn desugaring_is_bit_stable_for_the_same_authored_edges() {
        let edges = [Edge {
            from: Endpoint::all(vec![reference("A"), reference("B")]),
            to: Endpoint::any(vec![
                Endpoint::Reference(NodeRef {
                    node: "C".into(),
                    on: None,
                    when: Some(
                        serde_json::from_value(json!({
                            "$eq": ["@node.A.output.statusCode", 200]
                        }))
                        .expect("predicate"),
                    ),
                    weight: None,
                }),
                reference("D"),
            ]),
            on: Some(EdgeOutcome::Succeeded),
            when: None,
            error: None,
        }];

        assert_eq!(desugar(&edges), desugar(&edges));
    }

    #[test]
    fn weighted_any_keeps_the_menu_marker_on_each_derived_arm() {
        let readiness = desugar(&[Edge {
            from: reference("classify"),
            to: Endpoint::Any(AnyEndpoints {
                any: vec![
                    Endpoint::Reference(NodeRef {
                        node: "canary".into(),
                        on: None,
                        when: None,
                        weight: Some(10),
                    }),
                    Endpoint::Reference(NodeRef {
                        node: "standard".into(),
                        on: None,
                        when: None,
                        weight: Some(90),
                    }),
                ],
                select: Some(EdgeSelection::Weighted),
            }),
            on: None,
            when: None,
            error: None,
        }]);

        let canary = serde_json::to_value(&readiness["canary"]).expect("trigger");
        assert_eq!(canary["match"]["$flektorWeighted"]["arm"], "canary");
        assert_eq!(canary["match"]["$flektorWeighted"]["arms"][0]["weight"], 10);
        assert_eq!(
            canary["match"]["$flektorWeighted"]["edgeIndex"],
            serde_json::json!(0)
        );
        assert!(
            canary["match"]["$flektorWeighted"]["edgeDigest"]
                .as_str()
                .is_some_and(|digest| digest.starts_with("sha256:"))
        );
    }

    #[test]
    fn weighted_any_with_64_arms_matches_the_recorded_marker() {
        let arms = (0..64)
            .map(|index| {
                Endpoint::Reference(NodeRef {
                    node: format!("target-{index:02}"),
                    on: None,
                    when: None,
                    weight: Some(u64::try_from(index + 1).expect("weight")),
                })
            })
            .collect();
        let readiness = desugar(&[Edge {
            from: Endpoint::node("source"),
            to: Endpoint::Any(AnyEndpoints {
                any: arms,
                select: Some(EdgeSelection::Weighted),
            }),
            on: None,
            when: None,
            error: None,
        }]);
        let expected: Value =
            serde_json::from_str(WEIGHTED_64_TARGET_00_GOLDEN).expect("recorded golden JSON");

        assert_eq!(readiness.len(), 64);
        for index in 0..64 {
            let target = format!("target-{index:02}");
            let actual = serde_json::to_value(readiness.get(&target).expect("weighted target"))
                .expect("serialized weighted target");
            let marker = &actual["match"]["$flektorWeighted"];
            assert_eq!(marker["arm"], Value::String(target));
            assert_eq!(
                marker["arms"],
                expected["match"]["$flektorWeighted"]["arms"]
            );
            assert_eq!(
                marker["edgeDigest"],
                expected["match"]["$flektorWeighted"]["edgeDigest"]
            );
            if index == 0 {
                assert_eq!(actual, expected);
            }
        }
    }

    #[test]
    fn timed_out_edge_outcome_uses_the_wire_spelling() {
        let encoded = serde_json::to_value(EdgeOutcome::TimedOut).expect("edge outcome");
        assert_eq!(encoded, serde_json::json!("timed_out"));
        assert_eq!(
            serde_json::from_value::<EdgeOutcome>(encoded).expect("decoded outcome"),
            EdgeOutcome::TimedOut
        );
    }
}
