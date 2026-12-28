use std::collections::HashMap;

use crate::domain::error::ValidationIssue;
use crate::domain::node::NodeDefinition;
use crate::domain::utils::{JsonMap, MAX_CONST_ENTRIES, MAX_CONST_NAME_LEN};
use crate::domain::workflow::{ConstEntry, ResolvedConsts};
use crate::domain::workflow::{DepthError, Edge, LimitMode, LimitSet, WorkflowDocument};
use crate::expressions::{Env, ExpressionResolver, PathError, PathSegments};
use serde_json::{Map, Value};
use thiserror::Error;

#[derive(Debug, Error)]
enum ConstantExpansionError {
    #[error("invalid constant reference \"<redacted>\"")]
    InvalidReference,
    #[error("path key \"<redacted>\" not found")]
    PathKeyNotFound,
    #[error("path index {index} not found")]
    PathIndexNotFound { index: usize },
    #[error("empty path segment")]
    EmptyPathSegment,
    #[error("invalid path segment")]
    InvalidPathSegment,
    #[error("invalid array index \"<redacted>\"")]
    InvalidArrayIndex,
}

impl From<PathError<'_>> for ConstantExpansionError {
    fn from(error: PathError<'_>) -> Self {
        match error {
            PathError::KeyNotFound(_) => Self::PathKeyNotFound,
            PathError::IndexNotFound(index) => Self::PathIndexNotFound { index },
            PathError::InvalidSegment(message) if message == "empty path segment" => {
                Self::EmptyPathSegment
            }
            PathError::InvalidSegment(message)
                if message == "invalid array index \"<redacted>\"" =>
            {
                Self::InvalidArrayIndex
            }
            PathError::InvalidSegment(_) => Self::InvalidPathSegment,
        }
    }
}

pub trait WorkflowConstResolution {
    fn resolve_consts(&self, limits: &LimitSet) -> Result<ResolvedConsts, Vec<ValidationIssue>>;
    fn validate_const_references(&self, resolved: &ResolvedConsts) -> Vec<ValidationIssue>;
}

impl WorkflowConstResolution for WorkflowDocument {
    fn resolve_consts(&self, limits: &LimitSet) -> Result<ResolvedConsts, Vec<ValidationIssue>> {
        ConstResolver::resolve_consts(&self.consts, limits)
    }

    fn validate_const_references(&self, resolved: &ResolvedConsts) -> Vec<ValidationIssue> {
        ConstResolver::collect_document_reference_issues(self, resolved)
    }
}

struct ConstResolver;

impl ConstResolver {
    pub(crate) fn resolve_consts(
        entries: &[ConstEntry],
        limits: &LimitSet,
    ) -> Result<ResolvedConsts, Vec<ValidationIssue>> {
        let mut issues = Vec::new();
        if entries.len() > MAX_CONST_ENTRIES {
            issues.push(ValidationIssue::error(
                "consts",
                "too_many_constants",
                format!(
                    "document declares {} constants, over the {MAX_CONST_ENTRIES} limit",
                    entries.len()
                ),
            ));
        }

        let mut positions = HashMap::<&str, usize>::with_capacity(entries.len());
        for (index, entry) in entries.iter().enumerate() {
            if let Ok((name, _)) = entry.single() {
                positions.entry(name).or_insert(index);
            }
        }

        let mut resolved = JsonMap::with_capacity(entries.len());
        for (index, entry) in entries.iter().enumerate() {
            match ConstResolver::resolve_constant_entry(entry, index, &positions, &mut resolved) {
                Ok((name, value)) => {
                    resolved.insert(name, value);
                }
                Err(entry_issues) => issues.extend(entry_issues),
            }
        }

        if limits.mode == LimitMode::Enforce {
            ConstResolver::enforce_resolved_const_size(&resolved, limits, &mut issues);
        }

        if issues.iter().any(ValidationIssue::is_error) {
            Err(issues)
        } else {
            Ok(ResolvedConsts::from_map(resolved))
        }
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: constant references are validated before they are expanded."
    )]
    fn resolve_constant_entry(
        entry: &ConstEntry,
        index: usize,
        positions: &HashMap<&str, usize>,
        resolved: &mut JsonMap,
    ) -> Result<(String, Value), Vec<ValidationIssue>> {
        let path = format!("consts[{index}]");

        let (name, value) = match entry.single() {
            Ok(pair) => pair,
            Err(err) => {
                return Err(vec![ValidationIssue::error(
                    path,
                    "invalid_constant_entry",
                    err.to_string(),
                )]);
            }
        };

        let field_path = format!("{path}.{name}");

        if name.trim().is_empty() {
            return Err(vec![ValidationIssue::error(
                field_path,
                "invalid_constant_name",
                "constant name must not be empty",
            )]);
        }

        if name.chars().count() > MAX_CONST_NAME_LEN {
            return Err(vec![ValidationIssue::error(
                field_path,
                "invalid_constant_name",
                format!("constant name must be at most {MAX_CONST_NAME_LEN} characters"),
            )]);
        }

        if let Some(&first) = positions.get(name)
            && first != index
        {
            return Err(vec![ValidationIssue::error(
                field_path,
                "duplicate_constant",
                format!("constant \"{name}\" is already declared at consts[{first}]"),
            )]);
        }

        let mut entry_issues = Vec::new();
        ConstResolver::collect_constant_reference_issues(
            value,
            &field_path,
            index,
            positions,
            resolved,
            &mut entry_issues,
        );
        if !entry_issues.is_empty() {
            return Err(entry_issues);
        }

        let expanded = ConstResolver::expand_constant_references(value, resolved)
            .expect("constant references are validated before they are expanded");

        match ExpressionResolver::resolve_owned(&expanded, &Env::empty()) {
            Ok(value) => Ok((name.to_string(), value)),
            Err(error) => Err(vec![ValidationIssue::error(
                field_path,
                "invalid_constant_expression",
                format!("cannot resolve constant \"{name}\": {error}"),
            )]),
        }
    }

    fn enforce_resolved_const_size(
        resolved: &JsonMap,
        limits: &LimitSet,
        issues: &mut Vec<ValidationIssue>,
    ) {
        let resolved_value = Value::Object(resolved.clone());
        let bytes_len = serde_json::to_vec(&resolved_value).map_or(0, |b| b.len());

        if bytes_len > limits.document_bytes {
            issues.push(ValidationIssue::error(
                "consts",
                "payload_too_large",
                format!(
                    "resolved constants exceed documentBytes: {bytes_len} bytes > {} bytes",
                    limits.document_bytes
                ),
            ));
        }

        if let Err(error) = DepthError::guard_depth_with(&resolved_value, limits.max_depth) {
            issues.push(ValidationIssue::error(
                "consts",
                "payload_too_deep",
                format!("resolved constants exceed maxDepth: {error}"),
            ));
        }
    }

    pub(crate) fn collect_document_reference_issues(
        document: &WorkflowDocument,
        resolved: &ResolvedConsts,
    ) -> Vec<ValidationIssue> {
        let mut issues = Vec::new();
        if let Some(mapping) = document.workflow.event_mapping.as_ref() {
            ConstResolver::walk_const_references(
                &Value::Object(mapping.clone()),
                "workflow.event_mapping",
                resolved,
                &mut issues,
            );
        }
        for (index, node) in document.nodes.iter().enumerate() {
            ConstResolver::walk_node_const_references(
                node,
                &format!("nodes[{index}]"),
                resolved,
                &mut issues,
            );
        }
        for (moment, hook) in document.hooks.iter() {
            ConstResolver::walk_node_const_references(
                hook,
                &format!("hooks.{moment:?}").to_ascii_lowercase(),
                resolved,
                &mut issues,
            );
        }
        for (index, edge) in document.edges.iter().enumerate() {
            ConstResolver::walk_edge_const_references(
                edge,
                &format!("edges[{index}]"),
                resolved,
                &mut issues,
            );
        }
        issues
    }

    fn walk_node_const_references(
        node: &NodeDefinition,
        path: &str,
        resolved: &ResolvedConsts,
        issues: &mut Vec<ValidationIssue>,
    ) {
        ConstResolver::walk_const_references(
            &Value::Object(node.input.clone()),
            &format!("{path}.input"),
            resolved,
            issues,
        );
        for (index, precondition) in node.preconditions.iter().enumerate() {
            ConstResolver::walk_const_references(
                &Value::Object(precondition.condition.clone()),
                &format!("{path}.preconditions[{index}].condition"),
                resolved,
                issues,
            );
        }
        if let Some(repeat) = node.policies.repeat.as_ref() {
            ConstResolver::walk_const_references(
                &Value::Object(repeat.condition.clone()),
                &format!("{path}.policies.repeat.condition"),
                resolved,
                issues,
            );
        }
        if let Some(cache) = node.policies.cache.as_ref() {
            ConstResolver::walk_const_references(
                &cache.key,
                &format!("{path}.policies.cache.key"),
                resolved,
                issues,
            );
            if let Some(condition) = cache.condition.as_ref() {
                ConstResolver::walk_const_references(
                    condition,
                    &format!("{path}.policies.cache.condition"),
                    resolved,
                    issues,
                );
            }
            for (field, expression) in [
                ("storeWhen", cache.store_when.as_ref()),
                ("lookupWhen", cache.lookup_when.as_ref()),
                ("expiresAt", cache.expires_at.as_ref()),
            ] {
                if let Some(expression) = expression {
                    ConstResolver::walk_const_references(
                        expression,
                        &format!("{path}.policies.cache.{field}"),
                        resolved,
                        issues,
                    );
                }
            }
        }
        if let Some(cache) = node.cache.as_ref() {
            for (field, value) in [
                ("identity", cache.identity.as_ref()),
                ("prefix", cache.prefix.as_ref()),
                ("hashFrom", cache.hash_from.as_ref()),
            ] {
                if let Some(value) = value {
                    ConstResolver::walk_const_references(
                        value,
                        &format!("{path}.cache.{field}"),
                        resolved,
                        issues,
                    );
                }
            }
        }
    }

    fn walk_edge_const_references(
        edge: &Edge,
        path: &str,
        resolved: &ResolvedConsts,
        issues: &mut Vec<ValidationIssue>,
    ) {
        if let Some(when) = edge.when.as_ref() {
            ConstResolver::walk_const_references(
                &Value::Object(when.clone()),
                &format!("{path}.when"),
                resolved,
                issues,
            );
        }
        let mut leaves = Vec::new();
        edge.to.leaves(&mut leaves);
        for (index, leaf) in leaves.into_iter().enumerate() {
            if let Some(when) = leaf.when.as_ref() {
                ConstResolver::walk_const_references(
                    &Value::Object(when.clone()),
                    &format!("{path}.to[{index}].when"),
                    resolved,
                    issues,
                );
            }
        }
    }

    fn collect_constant_reference_issues(
        value: &Value,
        path: &str,
        current: usize,
        positions: &HashMap<&str, usize>,
        resolved: &JsonMap,
        issues: &mut Vec<ValidationIssue>,
    ) {
        match value {
            Value::String(text) if text.trim().starts_with('@') => {
                let body = text.trim().trim_start_matches('@');
                let Some(suffix) = body.strip_prefix("consts") else {
                    issues.push(ValidationIssue::error(
                        path,
                        "invalid_constant_reference",
                        format!("constant cannot reference runtime value \"{text}\""),
                    ));
                    return;
                };
                let suffix = suffix.strip_prefix('.');
                let Some(suffix) = suffix else {
                    if body == "consts" {
                        return;
                    }
                    issues.push(ValidationIssue::error(
                        path,
                        "invalid_constant_reference",
                        format!("invalid constant reference \"{text}\""),
                    ));
                    return;
                };
                let name = suffix.split(['.', '[']).next().unwrap_or_default();
                match positions.get(name).copied() {
                    Some(declared_at) if declared_at >= current => {
                        issues.push(ValidationIssue::error(
                            path,
                            "forward_constant_reference",
                            format!(
                                "{path} references \"{text}\", declared later at consts[{declared_at}]"
                            ),
                        ));
                    }
                    Some(_) if !resolved.contains_key(name) => {
                        issues.push(ValidationIssue::error(
                            path,
                            "cyclic_constant_reference",
                            format!(
                                "{path} participates in a constant dependency cycle via \"{name}\""
                            ),
                        ));
                    }
                    None => {
                        issues.push(ValidationIssue::error(
                            path,
                            "unknown_constant_reference",
                            format!("constant \"{name}\" is not declared"),
                        ));
                    }
                    Some(_) if !ConstResolver::constant_path_exists(resolved, suffix) => {
                        issues.push(ValidationIssue::error(
                            path,
                            "unknown_constant_reference",
                            format!("constant path \"{suffix}\" is not declared"),
                        ));
                    }
                    Some(_) => {}
                }
            }
            Value::Array(items) => {
                for (index, item) in items.iter().enumerate() {
                    ConstResolver::collect_constant_reference_issues(
                        item,
                        &format!("{path}[{index}]"),
                        current,
                        positions,
                        resolved,
                        issues,
                    );
                }
            }
            Value::Object(map) => {
                for (key, item) in map {
                    ConstResolver::collect_constant_reference_issues(
                        item,
                        &format!("{path}.{key}"),
                        current,
                        positions,
                        resolved,
                        issues,
                    );
                }
            }
            _ => {}
        }
    }

    fn walk_const_references(
        value: &Value,
        path: &str,
        resolved: &ResolvedConsts,
        issues: &mut Vec<ValidationIssue>,
    ) {
        match value {
            Value::String(text) if text.trim().starts_with("@consts") => {
                let body = text.trim().trim_start_matches('@');
                let valid = body == "consts"
                    || body.strip_prefix("consts.").is_some_and(|suffix| {
                        !suffix.is_empty()
                            && ConstResolver::constant_path_exists(resolved.as_map(), suffix)
                    });
                if !valid {
                    issues.push(ValidationIssue::error(
                        path,
                        "unknown_constant_reference",
                        format!("constant reference \"{text}\" does not resolve"),
                    ));
                }
            }
            Value::Array(items) => {
                for (index, item) in items.iter().enumerate() {
                    ConstResolver::walk_const_references(
                        item,
                        &format!("{path}[{index}]"),
                        resolved,
                        issues,
                    );
                }
            }
            Value::Object(map) => {
                for (key, item) in map {
                    ConstResolver::walk_const_references(
                        item,
                        &format!("{path}.{key}"),
                        resolved,
                        issues,
                    );
                }
            }
            _ => {}
        }
    }

    fn constant_path_exists(map: &JsonMap, path: &str) -> bool {
        PathSegments::lookup_map_path(map, path).is_ok()
    }

    fn expand_constant_references(
        value: &Value,
        resolved: &JsonMap,
    ) -> Result<Value, ConstantExpansionError> {
        match value {
            Value::String(text) if text.trim().starts_with("@consts") => {
                let body = text.trim().trim_start_matches('@');
                let referenced = if body == "consts" {
                    Value::Object(resolved.clone())
                } else if let Some(path) = body.strip_prefix("consts.") {
                    let root = Value::Object(resolved.clone());
                    PathSegments::lookup_path(&root, path)
                        .map_err(ConstantExpansionError::from)?
                        .clone()
                } else {
                    return Err(ConstantExpansionError::InvalidReference);
                };
                ConstResolver::expand_constant_references(&referenced, resolved)
            }
            Value::Array(items) => items
                .iter()
                .map(|item| ConstResolver::expand_constant_references(item, resolved))
                .collect::<Result<Vec<_>, _>>()
                .map(Value::Array),
            Value::Object(map) => map
                .iter()
                .map(|(key, item)| {
                    ConstResolver::expand_constant_references(item, resolved)
                        .map(|item| (key.clone(), item))
                })
                .collect::<Result<Map<_, _>, ConstantExpansionError>>()
                .map(Value::Object),
            _ => Ok(value.clone()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{ConstResolver, WorkflowConstResolution};
    use crate::domain::utils::{JsonMap, MAX_CONST_ENTRIES, MAX_CONST_NAME_LEN};
    use crate::domain::workflow::{ConstEntry, LimitMode, LimitSet, WorkflowDocument};
    use serde_json::json;
    use serde_json::{Map, Value};

    fn entry(name: &str, value: Value) -> ConstEntry {
        ConstEntry(Map::from_iter([(name.to_string(), value)]))
    }

    #[test]
    fn an_unusable_constant_reference_stops_the_expansion() {
        // Arrange
        let resolved = JsonMap::new();
        let malformed = json!("@constsX");
        let missing = json!({"nested": ["@consts.absent"]});

        // Act
        let malformed_result = ConstResolver::expand_constant_references(&malformed, &resolved);
        let missing_result = ConstResolver::expand_constant_references(&missing, &resolved);

        // Assert
        assert!(malformed_result.is_err());
        assert!(missing_result.is_err());
    }

    #[test]
    fn lifecycle_hook_references_are_walked_too() {
        // Arrange
        let document = WorkflowDocument::from_test_value(&json!({
            "workflow": {"id": "orders", "entry": ["start"]},
            "hooks": {
                "init": {
                    "id": "hook",
                    "operation": "mapping",
                    "input": {"value": "@consts.missing"}
                }
            },
            "nodes": [{"id": "start", "operation": "mapping"}]
        }));
        let resolved = ConstResolver::resolve_consts(&[], &LimitSet::default()).expect("empty");

        // Act
        let issues = document.validate_const_references(&resolved);

        // Assert
        assert!(issues.iter().any(|issue| issue.path.starts_with("hooks.")));
    }

    #[test]
    fn a_cyclic_constant_reference_is_reported() {
        // Arrange
        let entries = vec![
            entry("a", json!("@consts.a")),
            entry("b", json!("@consts.a")),
        ];

        // Act
        let issues =
            ConstResolver::resolve_consts(&entries, &LimitSet::default()).expect_err("cyclic");

        // Assert
        assert!(!issues.is_empty());
    }

    #[test]
    fn a_constant_entry_with_more_than_one_key_is_reported_by_its_index() {
        // Arrange
        let entries = vec![ConstEntry(Map::from_iter([
            ("a".to_string(), json!(1)),
            ("b".to_string(), json!(2)),
        ]))];

        // Act
        let issues =
            ConstResolver::resolve_consts(&entries, &LimitSet::default()).expect_err("invalid");

        // Assert
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "invalid_constant_entry" && issue.path == "consts[0]")
        );
    }

    #[test]
    fn a_constant_whose_expression_cannot_be_expanded_is_reported() {
        // Arrange
        let entries = vec![
            entry("base", json!({"a": 1})),
            entry("bad", json!("@consts.base[0]")),
        ];

        // Act
        let issues =
            ConstResolver::resolve_consts(&entries, &LimitSet::default()).expect_err("invalid");

        // Assert
        assert!(!issues.is_empty());
    }

    #[test]
    fn a_constant_whose_expression_cannot_be_resolved_is_reported() {
        // Arrange
        let entries = vec![entry("bad", json!({"$nope": [1]}))];

        // Act
        let issues =
            ConstResolver::resolve_consts(&entries, &LimitSet::default()).expect_err("invalid");

        // Assert
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "invalid_constant_expression")
        );
    }

    #[test]
    fn constants_resolve_references_and_preserve_the_shared_map() {
        // Arrange
        let entries = vec![
            entry("base", json!(7)),
            entry("label", json!("@consts.base")),
        ];

        // Act
        let resolved = ConstResolver::resolve_consts(&entries, &LimitSet::default()).unwrap();

        // Assert
        assert_eq!(resolved.get("base"), Some(&json!(7)));
        assert_eq!(resolved.get("label"), Some(&json!(7)));
        assert_eq!(resolved.as_map(), resolved.shared_map().as_ref());
    }

    #[test]
    fn constants_report_duplicate_invalid_and_missing_references() {
        // Arrange
        let entries = vec![
            entry("same", json!(1)),
            entry("same", json!(2)),
            entry("", json!(3)),
            entry("missing", json!("@consts.unknown")),
        ];

        // Act
        let issues = ConstResolver::resolve_consts(&entries, &LimitSet::default()).unwrap_err();

        // Assert
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "duplicate_constant")
        );
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "invalid_constant_name")
        );
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "unknown_constant_reference")
        );
    }

    #[test]
    fn a_constant_entry_requires_exactly_one_key() {
        // Arrange
        let single = entry("a", json!(1));
        let empty = ConstEntry(Map::new());
        let two = ConstEntry(Map::from_iter([
            ("a".to_string(), json!(1)),
            ("b".to_string(), json!(2)),
        ]));

        // Act
        let single_result = single.single();
        let empty_result = empty.single();
        let two_result = two.single();

        // Assert
        assert_eq!(single_result.map(|(name, _)| name), Ok("a"));
        assert!(empty_result.is_err());
        assert!(two_result.is_err());
        assert_eq!(ConstEntry::MAX_ENTRIES, MAX_CONST_ENTRIES);
        assert_eq!(ConstEntry::MAX_NAME_LEN, MAX_CONST_NAME_LEN);
    }

    #[test]
    fn too_many_constants_are_rejected() {
        // Arrange
        let entries: Vec<ConstEntry> = (0..=MAX_CONST_ENTRIES)
            .map(|index| entry(&format!("c{index}"), json!(index)))
            .collect();

        // Act
        let issues = ConstResolver::resolve_consts(&entries, &LimitSet::default())
            .expect_err("over the limit");

        // Assert
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "too_many_constants")
        );
    }

    #[test]
    fn a_constant_name_over_the_length_limit_is_rejected() {
        // Arrange
        let entries = vec![entry(&"x".repeat(MAX_CONST_NAME_LEN + 1), json!(1))];

        // Act
        let issues =
            ConstResolver::resolve_consts(&entries, &LimitSet::default()).expect_err("too long");

        // Assert
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "invalid_constant_name")
        );
    }

    #[test]
    fn a_forward_reference_between_constants_is_rejected() {
        // Arrange
        let entries = vec![
            entry("first", json!("@consts.second")),
            entry("second", json!(1)),
        ];

        // Act
        let issues =
            ConstResolver::resolve_consts(&entries, &LimitSet::default()).expect_err("forward");

        // Assert
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "forward_constant_reference")
        );
    }

    #[test]
    fn a_constant_that_references_a_runtime_value_is_rejected() {
        // Arrange
        let entries = vec![entry("bad", json!("@event.body"))];

        // Act
        let issues =
            ConstResolver::resolve_consts(&entries, &LimitSet::default()).expect_err("runtime");

        // Assert
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "invalid_constant_reference")
        );
    }

    #[test]
    fn a_bare_consts_reference_expands_to_the_whole_map() {
        // Arrange
        let entries = vec![entry("base", json!(1)), entry("all", json!("@consts"))];

        // Act
        let resolved =
            ConstResolver::resolve_consts(&entries, &LimitSet::default()).expect("resolves");

        // Assert
        assert_eq!(resolved.get("all"), Some(&json!({"base": 1})));
    }

    #[test]
    fn a_malformed_consts_reference_is_rejected() {
        // Arrange
        let entries = vec![entry("bad", json!("@constsx"))];

        // Act
        let issues =
            ConstResolver::resolve_consts(&entries, &LimitSet::default()).expect_err("malformed");

        // Assert
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "invalid_constant_reference")
        );
    }

    #[test]
    fn a_reference_to_a_path_that_does_not_exist_is_rejected() {
        // Arrange
        let entries = vec![
            entry("base", json!({"a": 1})),
            entry("bad", json!("@consts.base.missing")),
        ];

        // Act
        let issues =
            ConstResolver::resolve_consts(&entries, &LimitSet::default()).expect_err("bad path");

        // Assert
        assert!(
            issues
                .iter()
                .any(|issue| issue.code == "unknown_constant_reference")
        );
    }

    #[test]
    fn references_inside_arrays_and_objects_are_expanded() {
        // Arrange
        let entries = vec![
            entry("base", json!(2)),
            entry(
                "nested",
                json!({"list": ["@consts.base"], "value": "@consts.base"}),
            ),
        ];

        // Act
        let resolved =
            ConstResolver::resolve_consts(&entries, &LimitSet::default()).expect("resolves");

        // Assert
        assert_eq!(
            resolved.get("nested"),
            Some(&json!({"list": [2], "value": 2}))
        );
    }

    #[test]
    fn resolved_constants_over_the_document_limit_are_rejected() {
        // Arrange
        let entries = vec![entry("big", json!("x".repeat(64)))];
        let limits = LimitSet {
            document_bytes: 8,
            mode: LimitMode::Enforce,
            ..LimitSet::default()
        };

        // Act
        let issues = ConstResolver::resolve_consts(&entries, &limits).expect_err("too large");

        // Assert
        assert!(issues.iter().any(|issue| issue.code == "payload_too_large"));
    }

    #[test]
    fn resolved_constants_deeper_than_the_limit_are_rejected() {
        // Arrange
        let entries = vec![entry("deep", json!({"a": {"b": {"c": 1}}}))];
        let limits = LimitSet {
            max_depth: 1,
            mode: LimitMode::Enforce,
            ..LimitSet::default()
        };

        // Act
        let issues = ConstResolver::resolve_consts(&entries, &limits).expect_err("too deep");

        // Assert
        assert!(issues.iter().any(|issue| issue.code == "payload_too_deep"));
    }

    #[test]
    fn an_observing_limit_set_does_not_enforce_the_size_of_the_constants() {
        // Arrange
        let entries = vec![entry("big", json!("x".repeat(64)))];
        let limits = LimitSet {
            document_bytes: 8,
            mode: LimitMode::Observe,
            ..LimitSet::default()
        };

        // Act
        let resolved = ConstResolver::resolve_consts(&entries, &limits);

        // Assert
        assert!(resolved.is_ok());
    }

    #[test]
    fn a_document_reports_references_that_do_not_resolve() {
        // Arrange
        let document = WorkflowDocument::from_test_value(&json!({
            "workflow": {
                "id": "orders",
                "entry": ["start"],
                "event_mapping": {"value": "@consts.missing"}
            },
            "nodes": [
                {
                    "id": "start",
                    "operation": "mapping",
                    "input": {"value": "@consts.missing"},
                    "preconditions": [{"condition": {"$eq": ["@consts.missing", 1]}}]
                }
            ]
        }));
        let resolved = ConstResolver::resolve_consts(&[], &LimitSet::default()).expect("empty");

        // Act
        let issues = document.validate_const_references(&resolved);

        // Assert
        assert!(issues.len() >= 3);
        assert!(
            issues
                .iter()
                .all(|issue| issue.code == "unknown_constant_reference")
        );
    }

    #[test]
    fn a_document_whose_references_resolve_reports_no_issues() {
        // Arrange
        let document = WorkflowDocument::from_test_value(&json!({
            "workflow": {"id": "orders", "entry": ["start"]},
            "nodes": [
                {
                    "id": "start",
                    "operation": "mapping",
                    "input": {"value": "@consts.base"}
                }
            ]
        }));
        let resolved =
            ConstResolver::resolve_consts(&[entry("base", json!(1))], &LimitSet::default())
                .expect("resolves");

        // Act
        let issues = document.validate_const_references(&resolved);

        // Assert
        assert!(issues.is_empty());
    }

    #[test]
    fn the_document_helper_resolves_its_own_constants() {
        // Arrange
        let mut document = WorkflowDocument::from_test_value(&json!({
            "workflow": {"id": "orders", "entry": ["start"]},
            "nodes": [{"id": "start", "operation": "mapping"}]
        }));
        document.consts = vec![entry("base", json!(5))];

        // Act
        let resolved = document
            .resolve_consts(&LimitSet::default())
            .expect("resolves");

        // Assert
        assert_eq!(resolved.get("base"), Some(&json!(5)));
    }

    #[test]
    fn cache_trigger_and_repeat_references_are_walked() {
        // Arrange
        let document = WorkflowDocument::from_test_value(&json!({
            "workflow": {"id": "orders", "entry": ["start"]},
            "nodes": [
                {
                    "id": "start",
                    "operation": "mapping",
                    "policies": {
                        "cache": {"key": "@consts.missing", "condition": "@consts.missing"},
                        "repeat": {
                            "mode": "while",
                            "condition": {"$eq": ["@consts.missing", 1]},
                            "interval_ms": 100,
                            "limit": 3
                        }
                    },
                    "cache": {"identity": "@consts.missing"}
                }
            ],
            "edges": [{
                "from": "start",
                "to": "start",
                "when": {"value": "@consts.missing"}
            }]
        }));
        let resolved = ConstResolver::resolve_consts(&[], &LimitSet::default()).expect("empty");

        // Act
        let issues = document.validate_const_references(&resolved);

        // Assert
        let paths: Vec<&str> = issues.iter().map(|issue| issue.path.as_str()).collect();
        assert!(paths.iter().any(|path| path.contains("policies.cache.key")));
        assert!(
            paths
                .iter()
                .any(|path| path.contains("policies.cache.condition"))
        );
        assert!(
            paths
                .iter()
                .any(|path| path.contains("policies.repeat.condition"))
        );
        assert!(
            paths
                .iter()
                .any(|path| path.contains("edges[0].when.value"))
        );
        assert!(paths.iter().any(|path| path.contains("cache.identity")));
    }

    #[test]
    fn a_bare_consts_reference_in_a_document_always_resolves() {
        // Arrange
        let document = WorkflowDocument::from_test_value(&json!({
            "workflow": {"id": "orders", "entry": ["start"]},
            "nodes": [
                {"id": "start", "operation": "mapping", "input": {"all": "@consts"}}
            ]
        }));
        let resolved = ConstResolver::resolve_consts(&[], &LimitSet::default()).expect("empty");

        // Act
        let issues = document.validate_const_references(&resolved);

        // Assert
        assert!(issues.is_empty());
    }

    #[test]
    fn references_inside_arrays_of_a_document_are_reported_with_their_index() {
        // Arrange
        let document = WorkflowDocument::from_test_value(&json!({
            "workflow": {"id": "orders", "entry": ["start"]},
            "nodes": [
                {
                    "id": "start",
                    "operation": "mapping",
                    "input": {"list": ["@consts.missing"]}
                }
            ]
        }));
        let resolved = ConstResolver::resolve_consts(&[], &LimitSet::default()).expect("empty");

        // Act
        let issues = document.validate_const_references(&resolved);

        // Assert
        assert_eq!(issues.len(), 1);
        assert_eq!(issues[0].path, "nodes[0].input.list[0]");
    }

    #[test]
    fn a_constant_entry_round_trips_through_its_transparent_json_form() {
        // Arrange
        let entry = entry("base", json!(1));

        // Act
        let encoded = serde_json::to_value(&entry).expect("serialize");
        let decoded: ConstEntry = serde_json::from_value(encoded.clone()).expect("decode");

        // Assert
        assert_eq!(encoded, json!({"base": 1}));
        assert_eq!(decoded, entry);
    }
}
