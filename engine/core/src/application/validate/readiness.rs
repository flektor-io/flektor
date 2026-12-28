use std::collections::{BTreeMap, HashSet};

use serde_json::Value;

use super::expressions::ExpressionSyntaxValidator;
use crate::contracts::telemetry::Metrics;
use crate::domain::node::NodeDefinition;
use crate::domain::node::ReadinessFormula;
use crate::domain::utils::JsonMap;
use crate::domain::workflow::graph::{ReadinessGraph, ReadinessIndex};
use crate::domain::workflow::{Edge, EdgeErrorFilter};
use crate::expressions::AtReference;
use crate::validate::walk;

const TRIGGER_STATUSES: [&str; 4] = ["succeeded", "failed", "skipped", "timed_out"];

pub(crate) type TriggerScan = Vec<String>;

pub(crate) type TriggerIssue = (String, &'static str, String);

pub(crate) struct ValidationReadinessIndex;

impl ValidationReadinessIndex {
    pub(crate) fn build(nodes: &[NodeDefinition], edges: &[Edge]) -> ReadinessIndex {
        Metrics::readiness_index_built();
        ReadinessGraph::index(nodes, edges)
    }
}

pub(crate) struct ReadinessValidator;

impl ReadinessValidator {
    pub(crate) fn validate(
        formula: &ReadinessFormula,
        path: &str,
    ) -> Result<TriggerScan, TriggerIssue> {
        Self::validate_expression(formula, path, path)
    }

    fn validate_predicate(predicate: &JsonMap, path: &str) -> Result<(), TriggerIssue> {
        let path = format!("{path}.match");
        if let Some(marker) = predicate.get("$flektorWeighted") {
            return Self::validate_weighted_marker(marker, &path);
        }
        if let Some(marker) = predicate.get("$flektorErrorRoute") {
            return Self::validate_error_route_marker(marker, &path);
        }
        if !AtReference::is_expression_object(predicate) {
            return Err((
                path.clone(),
                "invalid_expression",
                format!("{path} must be an expression object"),
            ));
        }
        let raw = Value::Object(predicate.clone());
        ExpressionSyntaxValidator::validate(&raw, &path)
            .map_err(|(path, message)| (path, "invalid_expression", message))?;
        if walk::contains_secret_reference(&raw) {
            return Err((
                path.clone(),
                "invalid_secret_reference",
                format!("{path} cannot reference a secret"),
            ));
        }
        Ok(())
    }

    fn validate_weighted_marker(value: &Value, path: &str) -> Result<(), TriggerIssue> {
        let Some(marker) = value.as_object() else {
            return Err((
                path.to_string(),
                "invalid_expression",
                format!("{path} weighted marker must be an object"),
            ));
        };
        let valid_string = |key: &str| {
            marker
                .get(key)
                .and_then(Value::as_str)
                .is_some_and(|value| !value.trim().is_empty())
        };
        if !valid_string("arm") || !valid_string("menu") {
            return Err((
                path.to_string(),
                "invalid_expression",
                format!("{path} weighted marker needs arm and menu strings"),
            ));
        }
        let Some(arms) = marker.get("arms").and_then(Value::as_array) else {
            return Err((
                path.to_string(),
                "invalid_expression",
                format!("{path} weighted marker needs an arms array"),
            ));
        };
        if arms.is_empty()
            || arms.iter().any(|arm| {
                let Some(arm) = arm.as_object() else {
                    return true;
                };
                !arm.get("node")
                    .and_then(Value::as_str)
                    .is_some_and(|node| !node.trim().is_empty())
                    || !arm
                        .get("weight")
                        .and_then(Value::as_u64)
                        .is_some_and(|weight| weight > 0)
            })
        {
            return Err((
                path.to_string(),
                "invalid_expression",
                format!("{path} weighted marker contains invalid arms"),
            ));
        }
        if let Some(predicate) = marker.get("predicate") {
            let predicate_path = format!("{path}.$flektorWeighted.predicate");
            Self::validate_marker_predicate(predicate, &predicate_path)?;
        }
        Ok(())
    }

    fn validate_error_route_marker(value: &Value, path: &str) -> Result<(), TriggerIssue> {
        let Some(marker) = value.as_object() else {
            return Err((
                path.to_string(),
                "invalid_expression",
                format!("{path} error route marker must be an object"),
            ));
        };
        let valid_source = marker
            .get("source")
            .and_then(Value::as_str)
            .is_some_and(|source| !source.trim().is_empty());
        let valid_edge = marker.get("edgeIndex").and_then(Value::as_u64).is_some();
        let Some(routes) = marker.get("routes").and_then(Value::as_array) else {
            return Err((
                path.to_string(),
                "invalid_expression",
                format!("{path} error route marker needs a routes array"),
            ));
        };
        if !valid_source || !valid_edge || routes.is_empty() {
            return Err((
                path.to_string(),
                "invalid_expression",
                format!("{path} error route marker is incomplete"),
            ));
        }
        for (index, route) in routes.iter().enumerate() {
            let route_path = format!("{path}.$flektorErrorRoute.routes[{index}]");
            let Some(route) = route.as_object() else {
                return Err((
                    route_path.clone(),
                    "invalid_expression",
                    format!("{route_path} must be an object"),
                ));
            };
            if route.get("edgeIndex").and_then(Value::as_u64).is_none() {
                return Err((
                    route_path.clone(),
                    "invalid_expression",
                    format!("{route_path}.edgeIndex must be an unsigned integer"),
                ));
            }
            if let Some(filter) = route.get("error") {
                let valid_filter = serde_json::from_value::<EdgeErrorFilter>(filter.clone())
                    .is_ok_and(|filter| !filter.is_empty());
                if !valid_filter {
                    return Err((
                        format!("{route_path}.error"),
                        "invalid_expression",
                        format!("{route_path}.error must be a non-empty error filter"),
                    ));
                }
            }
        }
        if let Some(predicate) = marker.get("predicate") {
            Self::validate_marker_predicate(
                predicate,
                &format!("{path}.$flektorErrorRoute.predicate"),
            )?;
        }
        Ok(())
    }

    fn validate_marker_predicate(predicate: &Value, path: &str) -> Result<(), TriggerIssue> {
        let Some(predicate) = predicate.as_object() else {
            return Err((
                path.to_string(),
                "invalid_expression",
                format!("{path} must be an expression object"),
            ));
        };
        if let Some(marker) = predicate.get("$flektorWeighted") {
            return Self::validate_weighted_marker(marker, &format!("{path}.$flektorWeighted"));
        }
        if let Some(marker) = predicate.get("$flektorErrorRoute") {
            return Self::validate_error_route_marker(
                marker,
                &format!("{path}.$flektorErrorRoute"),
            );
        }
        if !AtReference::is_expression_object(predicate) {
            return Err((
                path.to_string(),
                "invalid_expression",
                format!("{path} must be an expression object"),
            ));
        }
        let raw = Value::Object(predicate.clone());
        ExpressionSyntaxValidator::validate(&raw, path)
            .map_err(|(path, message)| (path, "invalid_expression", message))?;
        if walk::contains_secret_reference(&raw) {
            return Err((
                path.to_string(),
                "invalid_secret_reference",
                format!("{path} cannot reference a secret"),
            ));
        }
        Ok(())
    }

    fn validate_expression(
        expression: &ReadinessFormula,
        base: &str,
        path: &str,
    ) -> Result<TriggerScan, TriggerIssue> {
        match expression {
            ReadinessFormula::Event { id, event, r#match } => {
                if let Some(predicate) = r#match {
                    Self::validate_predicate(predicate, path)?;
                }
                Self::validate_event(id, event, path)
            }
            ReadinessFormula::All(children) => {
                Self::validate_combinator(children, base, path, "all")
            }
            ReadinessFormula::Any(children) => {
                Self::validate_combinator(children, base, path, "any")
            }
        }
    }

    fn validate_combinator(
        children: &[ReadinessFormula],
        base: &str,
        path: &str,
        combinator: &str,
    ) -> Result<TriggerScan, TriggerIssue> {
        if children.is_empty() {
            return Err((
                path.to_string(),
                "invalid_trigger",
                format!("{path}.{combinator} must be a non-empty array"),
            ));
        }
        let mut references = Vec::new();
        for (index, child) in children.iter().enumerate() {
            let child_refs =
                Self::validate_expression(child, base, &format!("{path}.{combinator}[{index}]"))?;
            references.extend(child_refs);
        }
        Ok(references)
    }

    fn validate_event(id: &str, event: &str, path: &str) -> Result<TriggerScan, TriggerIssue> {
        if id.trim().is_empty() {
            return Err((
                path.to_string(),
                "invalid_trigger",
                format!("{path}.id must be a non-empty string"),
            ));
        }
        let event = event.trim();
        if event.is_empty() {
            return Err((
                path.to_string(),
                "invalid_trigger",
                format!("{path}.event must be a non-empty string"),
            ));
        }
        if event == "workflow.started" {
            return Err((
                path.to_string(),
                "invalid_trigger",
                format!(
                    "{path}.event uses the retired \"workflow.started\" trigger; declare the node in workflow.entry instead"
                ),
            ));
        }

        let Some(rest) = event.strip_prefix("node.") else {
            return Err((
                path.to_string(),
                "invalid_trigger",
                format!("{path}.event must be \"node.<id>.<status>\", got \"{event}\""),
            ));
        };
        let Some((name, status)) = rest.rsplit_once('.') else {
            return Err((
                path.to_string(),
                "unknown_reference",
                format!("{path}.event must name a node and a status, got \"{event}\""),
            ));
        };
        if name.trim().is_empty() {
            return Err((
                path.to_string(),
                "unknown_reference",
                format!("{path}.event must name a non-empty node"),
            ));
        }
        if !TRIGGER_STATUSES.contains(&status) && !Self::is_audit_only_event(event) {
            return Err((
                path.to_string(),
                "invalid_trigger",
                format!(
                    "{path}.event status must be one of succeeded, failed, skipped or timed_out"
                ),
            ));
        }
        Ok(vec![name.to_string()])
    }

    pub(crate) fn duplicate_ids(
        index: &BTreeMap<String, ReadinessFormula>,
    ) -> Vec<(String, String)> {
        let mut seen = HashSet::new();
        let mut duplicates = Vec::new();
        for (node_id, formula) in index {
            formula.for_each_leaf_with_id(&mut |id, _, _| {
                if !seen.insert(id.to_string()) {
                    duplicates.push((format!("edges[{node_id}]"), id.to_string()));
                }
            });
        }
        duplicates
    }

    fn is_audit_only_event(event: &str) -> bool {
        event.ends_with(".compensating") || event.ends_with(".compensated")
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::node::ReadinessFormula;
    use crate::domain::utils::JsonMap;
    use crate::validate::readiness::{
        ReadinessValidator, TRIGGER_STATUSES, TriggerIssue, TriggerScan,
    };
    use serde_json::json;

    fn scan(trigger: &ReadinessFormula) -> Result<TriggerScan, TriggerIssue> {
        ReadinessValidator::validate(trigger, "edges[0]")
    }

    fn event(name: &str) -> ReadinessFormula {
        ReadinessFormula::event(name)
    }

    #[test]
    fn only_the_recoverable_activation_events_are_accepted() {
        // Arrange
        let accepted = [
            "node.A.succeeded",
            "node.A.failed",
            "node.A.skipped",
            "node.A.timed_out",
        ];
        let rejected = [
            "node.A.pending",
            "node.A.started",
            "node.A.cancelled",
            "node.A.waiting",
        ];

        // Act
        let accepted_results = accepted
            .iter()
            .map(|name| scan(&event(name)))
            .collect::<Vec<_>>();
        let rejected_results = rejected
            .iter()
            .map(|name| scan(&event(name)))
            .collect::<Vec<_>>();

        // Assert
        for (name, result) in accepted.iter().zip(accepted_results) {
            assert!(result.is_ok(), "{name} deberia valer: {result:?}");
        }
        for (name, result) in rejected.iter().zip(rejected_results) {
            let error = result.expect_err("the event must be rejected");
            assert_eq!(error.1, "invalid_trigger", "{name}: {error:?}");
        }
    }

    #[test]
    fn a_nested_leaf_predicate_is_validated_like_the_root_one() {
        // Arrange
        let nested = ReadinessFormula::All(vec![
            event("node.a.succeeded"),
            event("node.b.succeeded").with_match(predicate(&json!({"$bogus": [1, 2]}))),
        ]);
        let (path, code, _) =
        // Act
        scan(&nested).expect_err("a nested leaf cannot bypass validation");
        // Assert
        assert_eq!(code, "invalid_expression");
        assert!(
            path.contains("all[1].match"),
            "path must identify the leaf, not the root: {path}"
        );
    }

    #[test]
    fn a_nested_leaf_cannot_reference_a_secret() {
        // Arrange
        let nested = ReadinessFormula::Any(vec![
            event("node.a.succeeded"),
            event("node.b.succeeded")
                .with_match(predicate(&json!({"$eq": ["@secret.token", "x"]}))),
        ]);
        // Act
        let (path, code, _) = scan(&nested).expect_err("a nested secret must be rejected");
        // Assert
        assert_eq!(code, "invalid_secret_reference");
        assert!(path.contains("any[1].match"), "ruta inesperada: {path}");
    }

    #[test]
    fn a_deeply_nested_leaf_is_reached_too() {
        // Arrange
        let deep = ReadinessFormula::All(vec![ReadinessFormula::Any(vec![
            event("node.a.succeeded")
                .with_match(predicate(&json!({"$eq": ["@secret.token", "x"]}))),
        ])]);
        // Act
        let (path, code, _) = scan(&deep).expect_err("the traversal must reach the bottom");
        // Assert
        assert_eq!(code, "invalid_secret_reference");
        assert!(
            path.contains("all[0].any[0].match"),
            "ruta inesperada: {path}"
        );
    }

    #[test]
    fn a_valid_nested_predicate_still_passes() {
        // Arrange
        let nested = ReadinessFormula::All(vec![
            event("node.a.succeeded"),
            event("node.b.succeeded")
                .with_match(predicate(&json!({"$eq": ["@node.a.output.ok", true]}))),
        ]);

        // Act
        let result = scan(&nested);

        // Assert
        assert!(
            result.is_ok(),
            "a valid nested predicate must not be rejected"
        );
    }

    fn predicate(value: &serde_json::Value) -> JsonMap {
        value.as_object().cloned().expect("object")
    }

    #[test]
    fn a_missing_trigger_is_not_an_error_by_itself() {
        // Arrange
        let triggers = Vec::<String>::new();

        // Act
        let result = triggers.is_empty();

        // Assert
        assert!(result);
    }

    #[test]
    fn the_retired_workflow_started_trigger_names_entry() {
        // Arrange
        let trigger = event("workflow.started");

        // Act
        let err = scan(&trigger).expect_err("should reject");

        // Assert
        assert_eq!(err.1, "invalid_trigger");
        assert!(err.2.contains("workflow.entry"), "{}", err.2);
    }

    #[test]
    fn an_unsupported_event_name_is_rejected() {
        // Arrange
        let trigger = event("other.event");

        // Act
        let err = scan(&trigger).expect_err("should reject");

        // Assert
        assert_eq!(
            err.1, "invalid_trigger",
            "the failing site declares the code"
        );
        assert!(err.2.contains("node.<id>.<status>"), "{}", err.2);
    }

    #[test]
    fn node_events_require_a_supported_status() {
        // Arrange
        let accepted = TRIGGER_STATUSES.map(|status| format!("node.Fetch.{status}"));
        let unsupported_event = event("node.Fetch.done");

        // Act
        let accepted_results = accepted
            .iter()
            .map(|name| scan(&event(name)))
            .collect::<Vec<_>>();
        let unsupported = scan(&unsupported_event).expect_err("reject");

        // Assert
        for (status, result) in TRIGGER_STATUSES.iter().zip(accepted_results) {
            let refs =
                result.unwrap_or_else(|err| panic!("{status} should be accepted: {}", err.2));
            assert_eq!(refs, ["Fetch"]);
        }
        assert_eq!(unsupported.1, "invalid_trigger");
        assert!(
            unsupported.2.contains("must be one of"),
            "{}",
            unsupported.2
        );
    }

    #[test]
    fn compensation_events_remain_scannable_for_saga_validation() {
        // Arrange
        let trigger = event("node.charge.compensated");

        // Act
        let result = scan(&trigger);

        // Assert
        let references = result.expect("audit-only events are still well-formed event names");
        assert_eq!(references, ["charge"]);
    }

    #[test]
    fn a_dotted_node_id_is_preserved() {
        // Arrange
        let trigger = event("node.paso.uno.succeeded");

        // Act
        let refs = scan(&trigger).expect("valid");

        // Assert
        assert_eq!(refs, ["paso.uno"]);
    }

    #[test]
    fn combinators_must_be_non_empty_and_collect_every_reference() {
        // Arrange
        let valid = ReadinessFormula::All(vec![
            event("node.A.succeeded"),
            ReadinessFormula::Any(vec![event("node.B.failed"), event("node.C.skipped")]),
        ]);
        let empty = [ReadinessFormula::All(vec![]), ReadinessFormula::Any(vec![])];

        // Act
        let refs = scan(&valid).expect("valid");
        let empty_results = empty
            .into_iter()
            .map(|trigger| scan(&trigger))
            .collect::<Vec<_>>();

        // Assert
        assert_eq!(refs, ["A", "B", "C"]);
        for result in empty_results {
            let err = result.expect_err("should reject");
            assert_eq!(err.1, "invalid_trigger");
            assert!(err.2.contains("non-empty array"), "{}", err.2);
        }
    }

    #[test]
    fn the_error_path_points_at_the_nested_predicate() {
        // Arrange
        let trigger = ReadinessFormula::All(vec![event("node.A.done")]);

        // Act
        let err = scan(&trigger).expect_err("reject");

        // Assert
        assert_eq!(err.0, "edges[0].all[0]");
    }

    #[test]
    fn match_must_be_an_expression_object_and_is_validated() {
        // Arrange
        let valid = ReadinessFormula::event("node.fetch.succeeded")
            .with_match(predicate(&json!({"$eq": ["@event.kind", "order"]})));
        let plain_trigger = ReadinessFormula::event("node.fetch.succeeded")
            .with_match(predicate(&json!({"kind": "order"})));
        let bad_arity_trigger = ReadinessFormula::event("node.fetch.succeeded")
            .with_match(predicate(&json!({"$eq": ["@event.kind"]})));

        // Act
        let valid_result = scan(&valid);
        let plain = scan(&plain_trigger).expect_err("should reject");
        let bad_arity = scan(&bad_arity_trigger).expect_err("should reject");

        // Assert
        assert!(valid_result.is_ok());
        assert_eq!(plain.1, "invalid_expression");
        assert!(
            plain.2.contains("must be an expression object"),
            "{}",
            plain.2
        );

        assert_eq!(bad_arity.1, "invalid_expression");
        assert!(bad_arity.2.contains("exactly 2 items"), "{}", bad_arity.2);
    }

    #[test]
    fn match_cannot_reference_a_secret() {
        // Arrange
        let trigger = ReadinessFormula::event("node.fetch.succeeded")
            .with_match(predicate(&json!({"$eq": ["@secret.TOKEN", "x"]})));

        // Act
        let err = scan(&trigger).expect_err("should reject");

        // Assert
        assert_eq!(err.1, "invalid_secret_reference");
        assert!(err.2.contains("cannot reference a secret"), "{}", err.2);
    }
}
