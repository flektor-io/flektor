use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::mem::take as MemTake;

use crate::domain::error::CoreError;
use crate::domain::utils::MAX_DOCUMENT_BYTES;
use serde_json::{Map, Value, json};

use crate::domain::node::{HookMoment, LifecycleHooks, NodeDefinition, NodeTemplate};
use crate::domain::workflow::DocumentHash;
use crate::domain::workflow::graph::{ROOT_NODE, ReadinessGraph};
use crate::domain::workflow::{ConstEntry, EdgeOutcome, Endpoint, WorkflowDocument};

use super::{ChangeDetails, REDACTED_VALUE};
use crate::domain::workflow::graph::{
    COMPATIBILITY_BREAKING, COMPATIBILITY_COMPATIBLE, COMPATIBILITY_RISKY, ComparisonOptions,
    DefinitionDiff, DefinitionDiffError, DiffChange, DiffEdge,
};

type EdgeSource = (String, String, Option<Map<String, Value>>, String);
type EdgeTarget = (String, Option<Map<String, Value>>, String);

struct NodeOutputReferenceCollector;

impl NodeOutputReferenceCollector {
    fn collect(value: &Value) -> BTreeSet<String> {
        let mut references = BTreeSet::new();
        Self::walk(value, &mut references);
        references
    }

    fn walk(value: &Value, refs: &mut BTreeSet<String>) {
        match value {
            Value::String(text) => {
                let Some(reference) = text.trim().strip_prefix("@node.") else {
                    return;
                };
                let node = [".output.", ".error."]
                    .into_iter()
                    .find_map(|marker| {
                        reference
                            .split_once(marker)
                            .filter(|(node, path)| !node.trim().is_empty() && !path.is_empty())
                            .map(|(node, _)| node.trim())
                    })
                    .or_else(|| {
                        [".status", ".output", ".error"]
                            .into_iter()
                            .find_map(|suffix| reference.strip_suffix(suffix))
                            .map(str::trim)
                            .filter(|node| !node.is_empty())
                    });
                if let Some(node) = node {
                    refs.insert(node.to_owned());
                }
            }
            Value::Array(items) => items.iter().for_each(|item| Self::walk(item, refs)),
            Value::Object(object) => object.values().for_each(|item| Self::walk(item, refs)),
            _ => {}
        }
    }
}

impl DefinitionDiff {
    pub fn compare(
        base: &WorkflowDocument,
        target: &WorkflowDocument,
    ) -> Result<Self, DefinitionDiffError> {
        Self::compare_with_options(base, target, &ComparisonOptions::default())
    }

    pub fn compare_with_options(
        base: &WorkflowDocument,
        target: &WorkflowDocument,
        options: &ComparisonOptions,
    ) -> Result<Self, DefinitionDiffError> {
        Self::validate_document(base, "base")?;
        Self::validate_document(target, "target")?;
        if base.workflow.id != target.workflow.id {
            return Err(DefinitionDiffError::WorkflowIdMismatch {
                base: base.workflow.id.clone(),
                target: target.workflow.id.clone(),
            });
        }

        let base_by_id = Self::index_nodes(base, "base")?;
        let target_by_id = Self::index_nodes(target, "target")?;
        let mut changes = Vec::new();
        let mut matched_base = BTreeSet::new();
        let mut matched_target = BTreeSet::new();

        let removed = base_by_id
            .keys()
            .filter(|id| !target_by_id.contains_key(*id))
            .cloned()
            .collect::<Vec<_>>();
        let added = target_by_id
            .keys()
            .filter(|id| !base_by_id.contains_key(*id))
            .cloned()
            .collect::<Vec<_>>();
        if options.detect_renames {
            let mut target_identities = BTreeMap::<String, Vec<String>>::new();
            for new_id in &added {
                let identity = Self::rename_identity(target_by_id[new_id])?;
                target_identities
                    .entry(identity.to_string())
                    .or_default()
                    .push(new_id.clone());
            }
            let mut candidates = Vec::new();
            for old_id in &removed {
                let old_identity = Self::rename_identity(base_by_id[old_id])?.to_string();
                if let Some(matches) = target_identities.get(&old_identity)
                    && matches.len() == 1
                {
                    candidates.push((old_id.clone(), matches[0].clone()));
                }
            }
            let target_counts = candidates.iter().fold(BTreeMap::new(), |mut counts, pair| {
                *counts.entry(pair.1.clone()).or_insert(0usize) += 1;
                counts
            });
            for (old_id, new_id) in candidates {
                if target_counts.get(&new_id) != Some(&1) {
                    continue;
                }
                matched_base.insert(old_id.clone());
                matched_target.insert(new_id.clone());
                let before = Self::serialized_node(base_by_id[&old_id], "base")?;
                let after = Self::serialized_node(target_by_id[&new_id], "target")?;
                changes.push(Self::change(
                    "renamed_node",
                    format!("nodes.{old_id}"),
                    ChangeDetails {
                        message: format!("node \"{old_id}\" was renamed to \"{new_id}\""),
                        compatibility: COMPATIBILITY_RISKY,
                        before: Some(before),
                        after: Some(after),
                        before_path: Some(format!("nodes.{old_id}")),
                        after_path: Some(format!("nodes.{new_id}")),
                    },
                    options,
                ));
            }
        }

        for (id, before) in &base_by_id {
            if matched_base.contains(id) {
                continue;
            }
            match target_by_id.get(id) {
                Some(after) => {
                    matched_base.insert(id.clone());
                    matched_target.insert(id.clone());
                    Self::compare_node(id, before, after, options, &mut changes)?;
                }
                None => {
                    let value = Self::serialized_node(before, "base")?;
                    changes.push(Self::change(
                        "removed_node",
                        format!("nodes.{id}"),
                        ChangeDetails {
                            message: format!("node \"{id}\" was removed"),
                            compatibility: COMPATIBILITY_BREAKING,
                            before: Some(value),
                            after: None,
                            before_path: None,
                            after_path: None,
                        },
                        options,
                    ));
                }
            }
        }
        for (id, after) in &target_by_id {
            if matched_target.contains(id) {
                continue;
            }
            let value = Self::serialized_node(after, "target")?;
            changes.push(Self::change(
                "added_node",
                format!("nodes.{id}"),
                ChangeDetails {
                    message: format!("node \"{id}\" was added"),
                    compatibility: Self::added_node_compatibility(target, id),
                    before: None,
                    after: Some(value),
                    before_path: None,
                    after_path: None,
                },
                options,
            ));
        }

        Self::compare_workflow(base, target, options, &mut changes)?;
        Self::compare_consts(&base.consts, &target.consts, options, &mut changes)?;
        Self::compare_hooks(&base.hooks, &target.hooks, options, &mut changes)?;
        Self::compare_templates(
            &base.node_templates,
            &target.node_templates,
            options,
            &mut changes,
        )?;

        let (edges_added, edges_removed) =
            Self::compare_edges(base, target, options, &mut changes)?;
        changes.sort_by(|left, right| {
            left.path
                .cmp(&right.path)
                .then(left.change_type.cmp(&right.change_type))
        });
        let nodes_added = changes
            .iter()
            .filter(|change| change.change_type == "added_node")
            .filter_map(|change| Self::node_from_path(&change.path))
            .collect::<Vec<_>>();
        let nodes_removed = changes
            .iter()
            .filter(|change| change.change_type == "removed_node")
            .filter_map(|change| Self::node_from_path(&change.path))
            .collect::<Vec<_>>();
        let nodes_changed = changes
            .iter()
            .filter(|change| {
                change.path.starts_with("nodes.")
                    && !matches!(change.change_type.as_str(), "added_node" | "removed_node")
            })
            .filter_map(|change| {
                if change.change_type == "renamed_node" {
                    change.after_path.as_deref().and_then(Self::node_from_path)
                } else {
                    Self::node_from_path(&change.path)
                }
            })
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>();
        let top_level_changed = changes
            .iter()
            .any(|change| !change.path.starts_with("nodes.") && !change.path.starts_with("edges."));
        let impacts_all_nodes = changes.iter().any(|change| {
            if change.path.starts_with("nodes.") || change.path.starts_with("edges.") {
                return false;
            }
            !(change.change_type == "workflow_changed" && change.path == "workflow.name")
        });
        let mut changed_node_set = nodes_added
            .iter()
            .chain(&nodes_removed)
            .chain(&nodes_changed)
            .cloned()
            .collect::<BTreeSet<_>>();
        for change in changes
            .iter()
            .filter(|change| change.change_type == "renamed_node")
        {
            if let Some(node) = change.before_path.as_deref().and_then(Self::node_from_path) {
                changed_node_set.insert(node);
            }
            if let Some(node) = change.after_path.as_deref().and_then(Self::node_from_path) {
                changed_node_set.insert(node);
            }
        }
        let affected_nodes =
            Self::affected_nodes(base, target, &changed_node_set, impacts_all_nodes);
        let compatibility = Self::overall_compatibility(&changes).to_string();
        let suggested_bump = Self::suggest_bump(&changes).to_string();
        Ok(Self {
            changed: !changes.is_empty(),
            changes,
            suggested_bump,
            compatibility,
            nodes_added,
            nodes_removed,
            nodes_changed,
            edges_added,
            edges_removed,
            affected_nodes,
            top_level_changed,
            base_fingerprint: Some(DocumentHash::semantic_fingerprint(base).map_err(|source| {
                DefinitionDiffError::Serialization {
                    side: "base",
                    source,
                }
            })?),
            target_fingerprint: Some(DocumentHash::semantic_fingerprint(target).map_err(
                |source| DefinitionDiffError::Serialization {
                    side: "target",
                    source,
                },
            )?),
        })
    }

    pub fn summary(&self) -> Value {
        json!({
            "changed": self.changed,
            "compatibility": self.compatibility,
            "suggestedBump": self.suggested_bump,
            "changes": self.changes,
            "nodesAdded": self.nodes_added,
            "nodesRemoved": self.nodes_removed,
            "nodesChanged": self.nodes_changed,
            "addedActivities": self.nodes_added,
            "removedActivities": self.nodes_removed,
            "changedActivities": self.nodes_changed,
            "edgesAdded": self.edges_added,
            "edgesRemoved": self.edges_removed,
            "affectedNodes": self.affected_nodes,
            "topLevelChanged": self.top_level_changed,
        })
    }

    pub fn validate_acyclic(document: &WorkflowDocument) -> Result<(), CoreError> {
        Self::validate_document(document, "workflow").map_err(Into::into)
    }

    pub fn diff(base: &WorkflowDocument, target: &WorkflowDocument) -> Result<Value, CoreError> {
        Ok(Self::compare(base, target)?.summary())
    }

    pub(super) fn validate_document(
        document: &WorkflowDocument,
        side: &'static str,
    ) -> Result<(), DefinitionDiffError> {
        document
            .guard_canonical_shape()
            .map_err(|reason| DefinitionDiffError::InvalidDocument { side, reason })?;
        let document_bytes = DocumentHash::canonical_definition_bytes(document)
            .map_err(|source| DefinitionDiffError::Serialization { side, source })?;
        if document_bytes.len() > MAX_DOCUMENT_BYTES {
            return Err(DefinitionDiffError::InvalidDocument {
                side,
                reason: format!(
                    "workflow document is {} bytes, over the {MAX_DOCUMENT_BYTES} byte limit",
                    document_bytes.len()
                ),
            });
        }
        if document.workflow.id.trim().is_empty() {
            return Err(DefinitionDiffError::InvalidDocument {
                side,
                reason: "workflow.id must not be empty".into(),
            });
        }
        let mut ids = BTreeSet::new();
        for node in &document.nodes {
            if node.id.trim().is_empty() {
                return Err(DefinitionDiffError::InvalidDocument {
                    side,
                    reason: "node id must not be empty".into(),
                });
            }
            if !ids.insert(node.id.clone()) {
                return Err(DefinitionDiffError::InvalidDocument {
                    side,
                    reason: format!("duplicate node id: {}", node.id),
                });
            }
        }
        for (index, edge) in document.edges.iter().enumerate() {
            Self::validate_edge_endpoint(&edge.from, &ids, true, &format!("edges[{index}].from"))?;
            Self::validate_edge_endpoint(&edge.to, &ids, false, &format!("edges[{index}].to"))?;
        }
        let readiness = ReadinessGraph::index(&document.nodes, &document.edges);
        for (node_id, formula) in &readiness {
            if let Some(node) = document.node(node_id) {
                formula
                    .validate()
                    .map_err(|reason| DefinitionDiffError::InvalidDocument {
                        side,
                        reason: format!("node {} readiness: {reason}", node.id),
                    })?;
            }
        }
        let node_refs = document.nodes.iter().collect::<Vec<_>>();
        if let Some(node) = ReadinessGraph::detect_cycle(&node_refs, &readiness) {
            return Err(DefinitionDiffError::Cycle { side, node });
        }
        Ok(())
    }

    fn validate_edge_endpoint(
        endpoint: &Endpoint,
        node_ids: &BTreeSet<String>,
        is_source: bool,
        path: &str,
    ) -> Result<(), DefinitionDiffError> {
        let check_name = |name: &str| {
            if name.trim().is_empty() {
                return Err(format!("{path} must name a non-empty node"));
            }
            if is_source && name == ROOT_NODE {
                return Ok(());
            }
            if node_ids.contains(name) {
                Ok(())
            } else {
                Err(format!("{path} references unknown node \"{name}\""))
            }
        };
        let result = match endpoint {
            Endpoint::Node(name) => check_name(name),
            Endpoint::Reference(reference) => check_name(&reference.node),
            Endpoint::All(group) => {
                if group.all.is_empty() {
                    Err(format!("{path}.all must not be empty"))
                } else {
                    for (index, child) in group.all.iter().enumerate() {
                        Self::validate_edge_endpoint(
                            child,
                            node_ids,
                            is_source,
                            &format!("{path}.all[{index}]"),
                        )?;
                    }
                    Ok(())
                }
            }
            Endpoint::Any(group) => {
                if group.any.is_empty() {
                    Err(format!("{path}.any must not be empty"))
                } else {
                    for (index, child) in group.any.iter().enumerate() {
                        Self::validate_edge_endpoint(
                            child,
                            node_ids,
                            is_source,
                            &format!("{path}.any[{index}]"),
                        )?;
                    }
                    Ok(())
                }
            }
        };
        result.map_err(|reason| DefinitionDiffError::InvalidDocument {
            side: "workflow",
            reason,
        })
    }

    pub(super) fn index_nodes<'a>(
        document: &'a WorkflowDocument,
        side: &'static str,
    ) -> Result<BTreeMap<String, &'a NodeDefinition>, DefinitionDiffError> {
        let mut result = BTreeMap::new();
        for node in &document.nodes {
            if result.insert(node.id.clone(), node).is_some() {
                return Err(DefinitionDiffError::InvalidDocument {
                    side,
                    reason: format!("duplicate node id: {}", node.id),
                });
            }
        }
        Ok(result)
    }

    pub(super) fn serialized_node(
        node: &NodeDefinition,
        side: &'static str,
    ) -> Result<Value, DefinitionDiffError> {
        serde_json::to_value(node)
            .map(|value| DocumentHash::canonicalize_value(Self::without_trigger_ids(value)))
            .map_err(|source| DefinitionDiffError::Serialization { side, source })
    }

    pub(super) fn without_trigger_ids(mut value: Value) -> Value {
        match &mut value {
            Value::Object(object) => {
                if object.get("event").is_some_and(Value::is_string) {
                    object.remove("id");
                }
                for child in object.values_mut() {
                    *child = Self::without_trigger_ids(MemTake(child));
                }
            }
            Value::Array(values) => {
                for child in values {
                    *child = Self::without_trigger_ids(MemTake(child));
                }
            }
            Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
        }
        value
    }

    pub(super) fn rename_identity(node: &NodeDefinition) -> Result<Value, DefinitionDiffError> {
        let mut value = Self::serialized_node(node, "node")?;
        if let Value::Object(object) = &mut value {
            object.remove("id");
        }
        Ok(value)
    }

    pub(super) fn compare_node(
        id: &str,
        before: &NodeDefinition,
        after: &NodeDefinition,
        options: &ComparisonOptions,
        changes: &mut Vec<DiffChange>,
    ) -> Result<(), DefinitionDiffError> {
        let before_value = Self::serialized_node(before, "base")?;
        let after_value = Self::serialized_node(after, "target")?;
        let before_object =
            before_value
                .as_object()
                .ok_or_else(|| DefinitionDiffError::InvalidDocument {
                    side: "base",
                    reason: format!("node {id} is not an object"),
                })?;
        let after_object =
            after_value
                .as_object()
                .ok_or_else(|| DefinitionDiffError::InvalidDocument {
                    side: "target",
                    reason: format!("node {id} is not an object"),
                })?;
        let fields = vec![
            "operation",
            "template",
            "with",
            "respond",
            "input",
            "preconditions",
            "policies",
            "output_schema",
            "cache",
            "placement",
        ];
        for field in fields {
            let left = before_object.get(field);
            let right = after_object.get(field);
            if left == right {
                continue;
            }
            let path = format!("nodes.{id}.{}", Self::camel(field));
            let kind = match field {
                "operation" => "kind_changed",
                "preconditions" => "precondition_changed",
                "policies" => "policy_changed",
                "output_schema" => "output_schema_changed",
                "cache" => "cache_changed",
                "placement" => "placement_changed",
                "respond" => "response_changed",
                "input" => "input_changed",
                "with" => "with_changed",
                "template" => "template_changed",
                _ => "modified_field",
            };
            let compatibility = if field == "operation" {
                COMPATIBILITY_BREAKING
            } else if field == "output_schema" {
                Self::schema_compatibility(left, right, false)
            } else if field == "respond" {
                COMPATIBILITY_BREAKING
            } else {
                COMPATIBILITY_RISKY
            };
            if field == "output_schema" {
                Self::compare_schema(left, right, &path, false, options, changes);
            } else {
                Self::push_value_changes(kind, &path, left, right, compatibility, options, changes);
            }
        }
        Ok(())
    }

    pub(super) fn compare_workflow(
        base: &WorkflowDocument,
        target: &WorkflowDocument,
        options: &ComparisonOptions,
        changes: &mut Vec<DiffChange>,
    ) -> Result<(), DefinitionDiffError> {
        if base.api_version != target.api_version {
            let before = serde_json::to_value(base.api_version).map_err(|source| {
                DefinitionDiffError::Serialization {
                    side: "base",
                    source,
                }
            })?;
            let after = serde_json::to_value(target.api_version).map_err(|source| {
                DefinitionDiffError::Serialization {
                    side: "target",
                    source,
                }
            })?;
            changes.push(Self::change(
                "api_version_changed",
                "apiVersion".into(),
                ChangeDetails {
                    message: "workflow API version changed".into(),
                    compatibility: COMPATIBILITY_BREAKING,
                    before: Some(before),
                    after: Some(after),
                    before_path: None,
                    after_path: None,
                },
                options,
            ));
        }
        let mut left = serde_json::to_value(&base.workflow).map_err(|source| {
            DefinitionDiffError::Serialization {
                side: "base",
                source,
            }
        })?;
        let mut right = serde_json::to_value(&target.workflow).map_err(|source| {
            DefinitionDiffError::Serialization {
                side: "target",
                source,
            }
        })?;
        if let Value::Object(object) = &mut left {
            object.remove("store_policy");
        }
        if let Value::Object(object) = &mut right {
            object.remove("store_policy");
        }
        let left = DocumentHash::canonicalize_value(left);
        let right = DocumentHash::canonicalize_value(right);
        let left = left
            .as_object()
            .ok_or_else(|| DefinitionDiffError::InvalidDocument {
                side: "base",
                reason: "workflow is not an object".into(),
            })?;
        let right = right
            .as_object()
            .ok_or_else(|| DefinitionDiffError::InvalidDocument {
                side: "target",
                reason: "workflow is not an object".into(),
            })?;
        let keys = left
            .keys()
            .chain(right.keys())
            .filter(|key| key.as_str() != "id")
            .cloned()
            .collect::<BTreeSet<_>>();
        for key in keys {
            let before = left.get(&key);
            let after = right.get(&key);
            if before == after {
                continue;
            }
            let path = format!("workflow.{}", Self::camel(&key));
            if key == "input_schema" || key == "event_schema" {
                Self::compare_schema(before, after, &path, true, options, changes);
            } else {
                Self::push_value_changes(
                    "workflow_changed",
                    &path,
                    before,
                    after,
                    Self::workflow_compatibility(&key),
                    options,
                    changes,
                );
            }
        }
        Ok(())
    }

    pub(super) fn compare_consts(
        base: &[ConstEntry],
        target: &[ConstEntry],
        options: &ComparisonOptions,
        changes: &mut Vec<DiffChange>,
    ) -> Result<(), DefinitionDiffError> {
        let before =
            serde_json::to_value(base).map_err(|source| DefinitionDiffError::Serialization {
                side: "base",
                source,
            })?;
        let after =
            serde_json::to_value(target).map_err(|source| DefinitionDiffError::Serialization {
                side: "target",
                source,
            })?;
        let before = DocumentHash::canonicalize_value(before);
        let after = DocumentHash::canonicalize_value(after);
        if before != after {
            Self::push_value_changes(
                "constant_changed",
                "consts",
                Some(&before),
                Some(&after),
                COMPATIBILITY_RISKY,
                options,
                changes,
            );
        }
        Ok(())
    }

    pub(super) fn compare_hooks(
        base: &LifecycleHooks,
        target: &LifecycleHooks,
        options: &ComparisonOptions,
        changes: &mut Vec<DiffChange>,
    ) -> Result<(), DefinitionDiffError> {
        for moment in HookMoment::ALL {
            let key = serde_json::to_value(moment)
                .map_err(|source| DefinitionDiffError::Serialization {
                    side: "base",
                    source,
                })?
                .as_str()
                .unwrap_or("hook")
                .to_string();
            let path = format!("hooks.{key}");
            let before = base
                .get(moment)
                .map(|node| Self::serialized_node(node, "base"))
                .transpose()?;
            let after = target
                .get(moment)
                .map(|node| Self::serialized_node(node, "target"))
                .transpose()?;
            if before == after {
                continue;
            }
            let kind = match (&before, &after) {
                (None, Some(_)) => "hook_added",
                (Some(_), None) => "hook_removed",
                _ => "hook_changed",
            };
            Self::push_atomic_change(
                kind,
                &path,
                before.as_ref(),
                after.as_ref(),
                if kind == "hook_removed" {
                    COMPATIBILITY_BREAKING
                } else {
                    COMPATIBILITY_RISKY
                },
                options,
                changes,
            );
        }
        Ok(())
    }

    pub(super) fn compare_templates(
        base: &BTreeMap<String, NodeTemplate>,
        target: &BTreeMap<String, NodeTemplate>,
        options: &ComparisonOptions,
        changes: &mut Vec<DiffChange>,
    ) -> Result<(), DefinitionDiffError> {
        let names = base
            .keys()
            .chain(target.keys())
            .cloned()
            .collect::<BTreeSet<_>>();
        for name in names {
            let before = base
                .get(&name)
                .map(serde_json::to_value)
                .transpose()
                .map_err(|source| DefinitionDiffError::Serialization {
                    side: "base",
                    source,
                })?
                .map(DocumentHash::canonicalize_value);
            let after = target
                .get(&name)
                .map(serde_json::to_value)
                .transpose()
                .map_err(|source| DefinitionDiffError::Serialization {
                    side: "target",
                    source,
                })?
                .map(DocumentHash::canonicalize_value);
            if before == after {
                continue;
            }
            let kind = match (&before, &after) {
                (None, Some(_)) => "template_added",
                (Some(_), None) => "template_removed",
                _ => "template_changed",
            };
            Self::push_atomic_change(
                kind,
                &format!("nodeTemplates.{name}"),
                before.as_ref(),
                after.as_ref(),
                if kind == "template_removed" {
                    COMPATIBILITY_BREAKING
                } else {
                    COMPATIBILITY_RISKY
                },
                options,
                changes,
            );
        }
        Ok(())
    }

    pub(super) fn compare_edges(
        base: &WorkflowDocument,
        target: &WorkflowDocument,
        options: &ComparisonOptions,
        changes: &mut Vec<DiffChange>,
    ) -> Result<(Vec<DiffEdge>, Vec<DiffEdge>), DefinitionDiffError> {
        let base_edges = Self::edges(base);
        let target_edges = Self::edges(target);
        let added = target_edges
            .difference(&base_edges)
            .cloned()
            .collect::<Vec<_>>();
        let removed = base_edges
            .difference(&target_edges)
            .cloned()
            .collect::<Vec<_>>();
        for edge in &removed {
            let value = serde_json::to_value(edge).map_err(|source| {
                DefinitionDiffError::Serialization {
                    side: "base",
                    source,
                }
            })?;
            changes.push(Self::change(
                "removed_edge",
                format!("edges.{}.{}", edge.source, edge.target),
                ChangeDetails {
                    message: format!("edge {edge} was removed"),
                    compatibility: COMPATIBILITY_RISKY,
                    before: Some(value),
                    after: None,
                    before_path: None,
                    after_path: None,
                },
                options,
            ));
        }
        for edge in &added {
            let value = serde_json::to_value(edge).map_err(|source| {
                DefinitionDiffError::Serialization {
                    side: "target",
                    source,
                }
            })?;
            changes.push(Self::change(
                "added_edge",
                format!("edges.{}.{}", edge.source, edge.target),
                ChangeDetails {
                    message: format!("edge {edge} was added"),
                    compatibility: COMPATIBILITY_RISKY,
                    before: None,
                    after: Some(value),
                    before_path: None,
                    after_path: None,
                },
                options,
            ));
        }
        Ok((added, removed))
    }

    pub(super) fn edges(document: &WorkflowDocument) -> BTreeSet<DiffEdge> {
        let mut edges = BTreeSet::new();
        if !document.edges.is_empty() {
            for (index, edge) in document.edges.iter().enumerate() {
                let mut sources = Vec::new();
                let mut targets = Vec::new();
                Self::collect_edge_sources(
                    &edge.from,
                    edge.on,
                    edge.when.as_ref(),
                    &format!("edges[{index}].from"),
                    &mut sources,
                );
                Self::collect_edge_targets(&edge.to, &format!("edges[{index}].to"), &mut targets);
                for (source, event, source_condition, source_path) in &sources {
                    for (target, target_condition, target_path) in &targets {
                        edges.insert(DiffEdge {
                            source: source.clone(),
                            target: target.clone(),
                            event: event.clone(),
                            expression_path: format!("{source_path}->{target_path}"),
                            condition: Self::merge_conditions(
                                source_condition.as_ref(),
                                target_condition.as_ref(),
                            ),
                        });
                    }
                }
            }
        }
        edges
    }

    fn collect_edge_sources(
        endpoint: &Endpoint,
        default_on: Option<EdgeOutcome>,
        edge_when: Option<&Map<String, Value>>,
        path: &str,
        output: &mut Vec<EdgeSource>,
    ) {
        match endpoint {
            Endpoint::Node(node) => output.push((
                node.clone(),
                Self::outcome_name(default_on.unwrap_or(EdgeOutcome::Succeeded)),
                edge_when.cloned(),
                path.into(),
            )),
            Endpoint::Reference(reference) => output.push((
                reference.node.clone(),
                Self::outcome_name(
                    reference
                        .on
                        .or(default_on)
                        .unwrap_or(EdgeOutcome::Succeeded),
                ),
                Self::merge_conditions(edge_when, reference.when.as_ref()),
                path.into(),
            )),
            Endpoint::All(group) => {
                for (index, child) in group.all.iter().enumerate() {
                    Self::collect_edge_sources(
                        child,
                        default_on,
                        edge_when,
                        &format!("{path}.all[{index}]"),
                        output,
                    );
                }
            }
            Endpoint::Any(group) => {
                for (index, child) in group.any.iter().enumerate() {
                    Self::collect_edge_sources(
                        child,
                        default_on,
                        edge_when,
                        &format!("{path}.any[{index}]"),
                        output,
                    );
                }
            }
        }
    }

    fn collect_edge_targets(endpoint: &Endpoint, path: &str, output: &mut Vec<EdgeTarget>) {
        match endpoint {
            Endpoint::Node(node) => output.push((node.clone(), None, path.into())),
            Endpoint::Reference(reference) => {
                output.push((reference.node.clone(), reference.when.clone(), path.into()))
            }
            Endpoint::All(group) => {
                for (index, child) in group.all.iter().enumerate() {
                    Self::collect_edge_targets(child, &format!("{path}.all[{index}]"), output);
                }
            }
            Endpoint::Any(group) => {
                for (index, child) in group.any.iter().enumerate() {
                    Self::collect_edge_targets(child, &format!("{path}.any[{index}]"), output);
                }
            }
        }
    }

    fn merge_conditions(
        left: Option<&Map<String, Value>>,
        right: Option<&Map<String, Value>>,
    ) -> Option<Map<String, Value>> {
        match (left, right) {
            (None, None) => None,
            (Some(value), None) | (None, Some(value)) => Some(value.clone()),
            (Some(left), Some(right)) => Some(Map::from_iter([(
                "$and".into(),
                Value::Array(vec![
                    Value::Object(left.clone()),
                    Value::Object(right.clone()),
                ]),
            )])),
        }
    }

    fn outcome_name(outcome: EdgeOutcome) -> String {
        match outcome {
            EdgeOutcome::Succeeded => "succeeded",
            EdgeOutcome::Failed => "failed",
            EdgeOutcome::Skipped => "skipped",
            EdgeOutcome::TimedOut => "timed_out",
        }
        .into()
    }

    pub(super) fn affected_nodes(
        base: &WorkflowDocument,
        target: &WorkflowDocument,
        changed: &BTreeSet<String>,
        top_level_changed: bool,
    ) -> Vec<String> {
        let all_nodes = base
            .nodes
            .iter()
            .chain(&target.nodes)
            .map(|node| node.id.clone())
            .collect::<BTreeSet<_>>();
        if top_level_changed {
            return all_nodes.into_iter().collect();
        }
        let adjacency = Self::dependency_adjacency(base)
            .into_iter()
            .chain(Self::dependency_adjacency(target))
            .fold(
                BTreeMap::<String, BTreeSet<String>>::new(),
                |mut graph, (source, targets)| {
                    graph.entry(source).or_default().extend(targets);
                    graph
                },
            );
        let mut reverse = BTreeMap::<String, BTreeSet<String>>::new();
        for (source, targets) in &adjacency {
            for target in targets {
                reverse
                    .entry(target.clone())
                    .or_default()
                    .insert(source.clone());
            }
        }
        let mut affected = changed.clone();
        let mut queue = changed.iter().cloned().collect::<VecDeque<_>>();
        while let Some(node) = queue.pop_front() {
            for neighbor in adjacency
                .get(&node)
                .into_iter()
                .flatten()
                .chain(reverse.get(&node).into_iter().flatten())
            {
                if affected.insert(neighbor.clone()) {
                    queue.push_back(neighbor.clone());
                }
            }
        }
        all_nodes
            .into_iter()
            .filter(|node| affected.contains(node))
            .collect()
    }

    pub(super) fn dependency_adjacency(
        document: &WorkflowDocument,
    ) -> BTreeMap<String, BTreeSet<String>> {
        let mut graph = BTreeMap::<String, BTreeSet<String>>::new();
        for node in &document.nodes {
            let mut sources =
                NodeOutputReferenceCollector::collect(&Value::Object(node.input.clone()));
            sources.extend(NodeOutputReferenceCollector::collect(&Value::Object(
                node.with.clone(),
            )));
            for precondition in &node.preconditions {
                sources.extend(NodeOutputReferenceCollector::collect(&Value::Object(
                    precondition.condition.clone(),
                )));
            }
            for source in sources {
                graph.entry(source).or_default().insert(node.id.clone());
            }
        }
        for (index, edge) in document.edges.iter().enumerate() {
            let mut edge_sources = Vec::new();
            let mut edge_targets = Vec::new();
            Self::collect_edge_sources(
                &edge.from,
                edge.on,
                edge.when.as_ref(),
                &format!("edges[{index}].from"),
                &mut edge_sources,
            );
            Self::collect_edge_targets(&edge.to, &format!("edges[{index}].to"), &mut edge_targets);
            for (source, _, _, _) in edge_sources {
                for (target, _, _) in &edge_targets {
                    graph
                        .entry(source.clone())
                        .or_default()
                        .insert(target.clone());
                }
            }
        }
        graph
    }

    pub(super) fn push_value_changes(
        kind: &str,
        path: &str,
        before: Option<&Value>,
        after: Option<&Value>,
        compatibility: &str,
        options: &ComparisonOptions,
        changes: &mut Vec<DiffChange>,
    ) {
        if let (Some(Value::Object(left)), Some(Value::Object(right))) = (before, after) {
            let keys = left
                .keys()
                .chain(right.keys())
                .cloned()
                .collect::<BTreeSet<_>>();
            for key in keys {
                Self::push_value_changes(
                    kind,
                    &format!("{path}.{}", Self::camel(&key)),
                    left.get(&key),
                    right.get(&key),
                    compatibility,
                    options,
                    changes,
                );
            }
            return;
        }
        if before == after {
            return;
        }
        let before = before.map(|value| Self::redact(value.clone(), path, options));
        let after = after.map(|value| Self::redact(value.clone(), path, options));
        let message = match (&before, &after) {
            (Some(left), Some(right)) => format!("{path} changed from {left} to {right}"),
            (Some(left), None) => format!("{path} was removed (was {left})"),
            (None, Some(right)) => format!("{path} was added with value {right}"),
            (None, None) => format!("{path} changed"),
        };
        changes.push(DiffChange {
            change_type: kind.into(),
            path: path.into(),
            message,
            compatibility: compatibility.into(),
            before,
            after,
            before_path: None,
            after_path: None,
        });
    }

    pub(super) fn push_atomic_change(
        kind: &str,
        path: &str,
        before: Option<&Value>,
        after: Option<&Value>,
        compatibility: &str,
        options: &ComparisonOptions,
        changes: &mut Vec<DiffChange>,
    ) {
        if before == after {
            return;
        }
        let before = before.map(|value| Self::redact(value.clone(), path, options));
        let after = after.map(|value| Self::redact(value.clone(), path, options));
        let message = match (&before, &after) {
            (Some(left), Some(right)) => format!("{path} changed from {left} to {right}"),
            (Some(left), None) => format!("{path} was removed (was {left})"),
            (None, Some(right)) => format!("{path} was added with value {right}"),
            (None, None) => format!("{path} changed"),
        };
        changes.push(DiffChange {
            change_type: kind.into(),
            path: path.into(),
            message,
            compatibility: compatibility.into(),
            before,
            after,
            before_path: None,
            after_path: None,
        });
    }

    pub(super) fn compare_schema(
        before: Option<&Value>,
        after: Option<&Value>,
        path: &str,
        input_contract: bool,
        options: &ComparisonOptions,
        changes: &mut Vec<DiffChange>,
    ) {
        let Some(Value::Object(left)) = before else {
            Self::push_value_changes(
                "schema_changed",
                path,
                before,
                after,
                if after.is_some() {
                    COMPATIBILITY_RISKY
                } else {
                    COMPATIBILITY_BREAKING
                },
                options,
                changes,
            );
            return;
        };
        let Some(Value::Object(right)) = after else {
            Self::push_value_changes(
                "schema_changed",
                path,
                before,
                after,
                if input_contract {
                    COMPATIBILITY_BREAKING
                } else {
                    COMPATIBILITY_RISKY
                },
                options,
                changes,
            );
            return;
        };
        let keys = left
            .keys()
            .chain(right.keys())
            .cloned()
            .collect::<BTreeSet<_>>();
        for key in keys {
            let child_path = format!("{path}.{}", Self::camel(&key));
            let left_value = left.get(&key);
            let right_value = right.get(&key);
            if matches!(key.as_str(), "required" | "enum") {
                let left_set = Self::canonical_schema_set(left_value);
                let right_set = Self::canonical_schema_set(right_value);
                if left_set == right_set {
                    continue;
                }
                let compatibility = if key == "required" {
                    Self::required_compatibility(left_set.as_ref(), right_set.as_ref())
                } else {
                    COMPATIBILITY_BREAKING
                };
                Self::push_value_changes(
                    if key == "required" {
                        "schema_required_changed"
                    } else {
                        "schema_constraint_changed"
                    },
                    &child_path,
                    left_set.as_ref(),
                    right_set.as_ref(),
                    compatibility,
                    options,
                    changes,
                );
                continue;
            }
            if left_value == right_value {
                continue;
            }
            if key == "properties" {
                Self::compare_schema_properties(
                    left_value,
                    right_value,
                    &child_path,
                    input_contract,
                    options,
                    changes,
                );
            } else if key == "type" || key == "const" {
                Self::push_value_changes(
                    "schema_constraint_changed",
                    &child_path,
                    left_value,
                    right_value,
                    COMPATIBILITY_BREAKING,
                    options,
                    changes,
                );
            } else {
                Self::push_value_changes(
                    "schema_changed",
                    &child_path,
                    left_value,
                    right_value,
                    COMPATIBILITY_RISKY,
                    options,
                    changes,
                );
            }
        }
    }

    pub(super) fn compare_schema_properties(
        before: Option<&Value>,
        after: Option<&Value>,
        path: &str,
        input_contract: bool,
        options: &ComparisonOptions,
        changes: &mut Vec<DiffChange>,
    ) {
        let left = before.and_then(Value::as_object);
        let right = after.and_then(Value::as_object);
        let keys = left
            .into_iter()
            .flat_map(|object| object.keys())
            .chain(right.into_iter().flat_map(|object| object.keys()))
            .cloned()
            .collect::<BTreeSet<_>>();
        for key in keys {
            let child_path = format!("{path}.{}", Self::camel(&key));
            let left_value = before.and_then(|value| value.get(&key));
            let right_value = after.and_then(|value| value.get(&key));
            let compatibility = if left_value.is_some() && right_value.is_none() {
                if input_contract {
                    COMPATIBILITY_COMPATIBLE
                } else {
                    COMPATIBILITY_BREAKING
                }
            } else if left_value.is_none() && right_value.is_some() && input_contract {
                COMPATIBILITY_COMPATIBLE
            } else {
                COMPATIBILITY_RISKY
            };
            if left_value.is_some() && right_value.is_some() {
                Self::compare_schema(
                    left_value,
                    right_value,
                    &child_path,
                    input_contract,
                    options,
                    changes,
                );
            } else {
                Self::push_value_changes(
                    "schema_property_changed",
                    &child_path,
                    left_value,
                    right_value,
                    compatibility,
                    options,
                    changes,
                );
            }
        }
    }

    pub(super) fn required_compatibility(
        before: Option<&Value>,
        after: Option<&Value>,
    ) -> &'static str {
        let before = before
            .and_then(Value::as_array)
            .map(|values| {
                values
                    .iter()
                    .filter_map(Value::as_str)
                    .collect::<BTreeSet<_>>()
            })
            .unwrap_or_default();
        let after = after
            .and_then(Value::as_array)
            .map(|values| {
                values
                    .iter()
                    .filter_map(Value::as_str)
                    .collect::<BTreeSet<_>>()
            })
            .unwrap_or_default();
        if after.difference(&before).next().is_some() {
            COMPATIBILITY_BREAKING
        } else {
            COMPATIBILITY_COMPATIBLE
        }
    }

    pub(super) fn canonical_schema_set(value: Option<&Value>) -> Option<Value> {
        let Some(Value::Array(values)) = value else {
            return value.cloned();
        };
        let mut values = values.clone();
        values.sort_by_key(|value| serde_json::to_string(value).unwrap_or_default());
        Some(Value::Array(values))
    }

    pub(super) fn schema_compatibility(
        before: Option<&Value>,
        after: Option<&Value>,
        _input_contract: bool,
    ) -> &'static str {
        if before.is_some() && after.is_none() {
            COMPATIBILITY_BREAKING
        } else {
            COMPATIBILITY_RISKY
        }
    }

    pub(super) fn workflow_compatibility(field: &str) -> &'static str {
        match field {
            "name" | "sensitive_data" | "metrics_policy" => COMPATIBILITY_COMPATIBLE,
            "response_node" => COMPATIBILITY_BREAKING,
            "completion_policy"
            | "event_mapping"
            | "output_mode"
            | "runtime_profile"
            | "placement"
            | "queue"
            | "decision_budget_ms"
            | "on_budget_exhausted" => COMPATIBILITY_RISKY,
            "id" | "api_version" => COMPATIBILITY_BREAKING,
            _ => COMPATIBILITY_RISKY,
        }
    }

    pub(super) fn added_node_compatibility(document: &WorkflowDocument, id: &str) -> &'static str {
        if document.workflow.entry.iter().any(|entry| entry == id) {
            COMPATIBILITY_RISKY
        } else {
            COMPATIBILITY_COMPATIBLE
        }
    }

    pub(super) fn overall_compatibility(changes: &[DiffChange]) -> &'static str {
        if changes
            .iter()
            .any(|change| change.compatibility == COMPATIBILITY_BREAKING)
        {
            COMPATIBILITY_BREAKING
        } else if changes
            .iter()
            .any(|change| change.compatibility == COMPATIBILITY_RISKY)
        {
            COMPATIBILITY_RISKY
        } else {
            COMPATIBILITY_COMPATIBLE
        }
    }

    pub(super) fn suggest_bump(changes: &[DiffChange]) -> &'static str {
        if changes
            .iter()
            .any(|change| change.compatibility == COMPATIBILITY_BREAKING)
        {
            "major"
        } else if changes.iter().any(|change| {
            matches!(
                change.change_type.as_str(),
                "added_node" | "added_edge" | "schema_property_changed"
            )
        }) {
            "minor"
        } else {
            "patch"
        }
    }

    pub(super) fn change(
        kind: &str,
        path: String,
        details: ChangeDetails,
        options: &ComparisonOptions,
    ) -> DiffChange {
        let before_path = details.before_path.clone().unwrap_or_else(|| path.clone());
        let after_path = details.after_path.clone().unwrap_or_else(|| path.clone());
        DiffChange {
            change_type: kind.into(),
            path,
            message: details.message,
            compatibility: details.compatibility.into(),
            before: details
                .before
                .map(|value| Self::redact(value, &before_path, options)),
            after: details
                .after
                .map(|value| Self::redact(value, &after_path, options)),
            before_path: details.before_path,
            after_path: details.after_path,
        }
    }

    pub(super) fn redact(mut value: Value, path: &str, options: &ComparisonOptions) -> Value {
        if !options.redact_sensitive_values {
            return value;
        }
        if Self::matches_sensitive_path(path, &options.sensitive_paths) {
            return Value::String(REDACTED_VALUE.into());
        }
        match &mut value {
            Value::Object(object) => {
                let keys = object.keys().cloned().collect::<Vec<_>>();
                for key in keys {
                    if let Some(child) = object.get_mut(&key) {
                        *child = Self::redact(
                            MemTake(child),
                            &format!("{path}.{}", Self::camel(&key)),
                            options,
                        );
                    }
                }
            }
            Value::Array(values) => {
                for (index, child) in values.iter_mut().enumerate() {
                    *child = Self::redact(MemTake(child), &format!("{path}[{index}]"), options);
                }
            }
            Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => {}
        }
        value
    }

    pub(super) fn matches_sensitive_path(path: &str, configured: &BTreeSet<String>) -> bool {
        configured.iter().any(|pattern| {
            let pattern = pattern.trim_end_matches(".*");
            path == pattern || path.starts_with(&format!("{pattern}."))
        })
    }

    pub(super) fn camel(value: &str) -> String {
        let mut result = String::with_capacity(value.len());
        let mut uppercase = false;
        for character in value.chars() {
            if character == '_' {
                uppercase = true;
            } else if uppercase {
                result.extend(character.to_uppercase());
                uppercase = false;
            } else {
                result.push(character);
            }
        }
        result
    }

    pub(super) fn node_from_path(path: &str) -> Option<String> {
        path.strip_prefix("nodes.")
            .and_then(|path| path.split('.').next())
            .map(str::to_string)
    }
}
