use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::domain::node::{HookMoment, NodeDefinition};
use crate::domain::workflow::WorkflowDocument;
use crate::domain::workflow::graph::{DefinitionDiff, DefinitionDiffError, DiffEdge};

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum DefinitionPatch {
    AddNode {
        node: NodeDefinition,
    },
    RemoveNode {
        node: NodeDefinition,
    },
    RenameNode {
        from: String,
        to: String,
    },
    UpdateNodeField {
        node_id: String,
        path: String,
        before: Option<Value>,
        after: Option<Value>,
    },
    AddEdge {
        edge: DiffEdge,
        after_trigger: Option<Value>,
    },
    RemoveEdge {
        edge: DiffEdge,
        after_trigger: Option<Value>,
    },
    UpdateWorkflowField {
        path: String,
        before: Option<Value>,
        after: Option<Value>,
    },
    UpdateConstant {
        path: String,
        before: Option<Value>,
        after: Option<Value>,
    },
    UpdateTemplate {
        name: String,
        before: Option<Value>,
        after: Option<Value>,
    },
    UpdateHook {
        moment: HookMoment,
        before: Option<Value>,
        after: Option<Value>,
    },
}

impl DefinitionPatch {
    pub fn from_diff(diff: &DefinitionDiff) -> Result<Vec<Self>, DefinitionDiffError> {
        let mut patches = Vec::new();
        for change in &diff.changes {
            match change.change_type.as_str() {
                "added_node" => {
                    patches.push(Self::AddNode {
                        node: serde_json::from_value(change.after.clone().ok_or_else(|| {
                            DefinitionDiffError::InvalidPatch(change.path.clone())
                        })?)
                        .map_err(|error| DefinitionDiffError::InvalidPatch(error.to_string()))?,
                    })
                }
                "removed_node" => {
                    patches.push(Self::RemoveNode {
                        node: serde_json::from_value(change.before.clone().ok_or_else(|| {
                            DefinitionDiffError::InvalidPatch(change.path.clone())
                        })?)
                        .map_err(|error| DefinitionDiffError::InvalidPatch(error.to_string()))?,
                    })
                }
                "renamed_node" => patches.push(Self::RenameNode {
                    from: change
                        .before_path
                        .as_deref()
                        .and_then(DefinitionDiff::node_from_path)
                        .ok_or_else(|| DefinitionDiffError::InvalidPatch(change.path.clone()))?,
                    to: change
                        .after_path
                        .as_deref()
                        .and_then(DefinitionDiff::node_from_path)
                        .ok_or_else(|| DefinitionDiffError::InvalidPatch(change.path.clone()))?,
                }),
                "added_edge" => {
                    patches.push(Self::AddEdge {
                        edge: serde_json::from_value(change.after.clone().ok_or_else(|| {
                            DefinitionDiffError::InvalidPatch(change.path.clone())
                        })?)
                        .map_err(|error| DefinitionDiffError::InvalidPatch(error.to_string()))?,
                        after_trigger: None,
                    })
                }
                "removed_edge" => {
                    patches.push(Self::RemoveEdge {
                        edge: serde_json::from_value(change.before.clone().ok_or_else(|| {
                            DefinitionDiffError::InvalidPatch(change.path.clone())
                        })?)
                        .map_err(|error| DefinitionDiffError::InvalidPatch(error.to_string()))?,
                        after_trigger: None,
                    })
                }
                kind if change.path.starts_with("workflow.") || kind == "api_version_changed" => {
                    patches.push(Self::UpdateWorkflowField {
                        path: change.path.clone(),
                        before: change.before.clone(),
                        after: change.after.clone(),
                    })
                }
                kind if kind.starts_with("constant") => patches.push(Self::UpdateConstant {
                    path: change.path.clone(),
                    before: change.before.clone(),
                    after: change.after.clone(),
                }),
                kind if kind.starts_with("template") => patches.push(Self::UpdateTemplate {
                    name: change.path.trim_start_matches("nodeTemplates.").to_string(),
                    before: change.before.clone(),
                    after: change.after.clone(),
                }),
                kind if kind.starts_with("hook") => patches.push(Self::UpdateHook {
                    moment: match change.path.as_str() {
                        "hooks.init" => HookMoment::Init,
                        "hooks.success" => HookMoment::Success,
                        "hooks.failure" => HookMoment::Failure,
                        "hooks.cancelled" => HookMoment::Cancelled,
                        "hooks.exit" => HookMoment::Exit,
                        _ => return Err(DefinitionDiffError::InvalidPatch(change.path.clone())),
                    },
                    before: change.before.clone(),
                    after: change.after.clone(),
                }),
                _ => patches.push(Self::UpdateNodeField {
                    node_id: DefinitionDiff::node_from_path(&change.path)
                        .ok_or_else(|| DefinitionDiffError::InvalidPatch(change.path.clone()))?,
                    path: change.path.clone(),
                    before: change.before.clone(),
                    after: change.after.clone(),
                }),
            }
        }
        Ok(patches)
    }

    pub fn apply(&self, document: &mut WorkflowDocument) -> Result<(), DefinitionDiffError> {
        match self {
            Self::AddNode { node } => {
                if document.node(&node.id).is_some() {
                    return Err(DefinitionDiffError::InvalidPatch(format!(
                        "node already exists: {}",
                        node.id
                    )));
                }
                document.nodes.push(node.clone());
            }
            Self::RemoveNode { node } => {
                let position = document
                    .nodes
                    .iter()
                    .position(|candidate| candidate.id == node.id)
                    .ok_or_else(|| {
                        DefinitionDiffError::InvalidPatch(format!("missing node: {}", node.id))
                    })?;
                document.nodes.remove(position);
            }
            Self::RenameNode { from, to } => {
                if document.node(to).is_some() {
                    return Err(DefinitionDiffError::InvalidPatch(format!(
                        "node already exists: {to}"
                    )));
                }
                let node = document
                    .nodes
                    .iter_mut()
                    .find(|node| node.id == *from)
                    .ok_or_else(|| {
                        DefinitionDiffError::InvalidPatch(format!("missing node: {from}"))
                    })?;
                node.id.clone_from(to);
            }
            Self::UpdateNodeField {
                node_id,
                path,
                after,
                ..
            } => {
                let node = document
                    .nodes
                    .iter_mut()
                    .find(|node| node.id == *node_id)
                    .ok_or_else(|| {
                        DefinitionDiffError::InvalidPatch(format!("missing node: {node_id}"))
                    })?;
                let mut value = serde_json::to_value(&*node)
                    .map_err(|error| DefinitionDiffError::InvalidPatch(error.to_string()))?;
                let relative = path
                    .strip_prefix(&format!("nodes.{node_id}."))
                    .ok_or_else(|| DefinitionDiffError::InvalidPatch(path.clone()))?;
                Self::set_json_path(&mut value, relative, after.clone())?;
                *node = serde_json::from_value(value)
                    .map_err(|error| DefinitionDiffError::InvalidPatch(error.to_string()))?;
            }
            Self::AddEdge { .. } | Self::RemoveEdge { .. } => {}
            Self::UpdateWorkflowField { path, after, .. } => {
                if path == "apiVersion" {
                    document.api_version = serde_json::from_value(
                        after
                            .clone()
                            .ok_or_else(|| DefinitionDiffError::InvalidPatch(path.clone()))?,
                    )
                    .map_err(|error| DefinitionDiffError::InvalidPatch(error.to_string()))?;
                } else {
                    let relative = path
                        .strip_prefix("workflow.")
                        .ok_or_else(|| DefinitionDiffError::InvalidPatch(path.clone()))?;
                    let mut value = serde_json::to_value(&document.workflow)
                        .map_err(|error| DefinitionDiffError::InvalidPatch(error.to_string()))?;
                    Self::set_json_path(&mut value, relative, after.clone())?;
                    document.workflow = serde_json::from_value(value)
                        .map_err(|error| DefinitionDiffError::InvalidPatch(error.to_string()))?;
                }
            }
            Self::UpdateConstant { after, .. } => {
                let value = after
                    .clone()
                    .ok_or_else(|| DefinitionDiffError::InvalidPatch("consts".into()))?;
                document.consts = serde_json::from_value(value)
                    .map_err(|error| DefinitionDiffError::InvalidPatch(error.to_string()))?;
            }
            Self::UpdateTemplate { name, after, .. } => match after {
                Some(value) => {
                    document.node_templates.insert(
                        name.clone(),
                        serde_json::from_value(value.clone()).map_err(|error| {
                            DefinitionDiffError::InvalidPatch(error.to_string())
                        })?,
                    );
                }
                None => {
                    document.node_templates.remove(name);
                }
            },
            Self::UpdateHook { moment, after, .. } => {
                let hook = after
                    .clone()
                    .map(serde_json::from_value)
                    .transpose()
                    .map_err(|error| DefinitionDiffError::InvalidPatch(error.to_string()))?;
                match moment {
                    HookMoment::Init => document.hooks.init = hook,
                    HookMoment::Success => document.hooks.success = hook,
                    HookMoment::Failure => document.hooks.failure = hook,
                    HookMoment::Cancelled => document.hooks.cancelled = hook,
                    HookMoment::Exit => document.hooks.exit = hook,
                }
            }
        }
        Ok(())
    }

    pub fn apply_all(
        document: &WorkflowDocument,
        patches: &[Self],
    ) -> Result<WorkflowDocument, DefinitionDiffError> {
        let mut result = document.clone();
        for patch in patches {
            patch.apply(&mut result)?;
        }
        Ok(result)
    }

    pub fn inverse(&self) -> Result<Self, DefinitionDiffError> {
        match self {
            Self::AddNode { node } => Ok(Self::RemoveNode { node: node.clone() }),
            Self::RemoveNode { node } => Ok(Self::AddNode { node: node.clone() }),
            Self::RenameNode { from, to } => Ok(Self::RenameNode {
                from: to.clone(),
                to: from.clone(),
            }),
            Self::UpdateNodeField {
                node_id,
                path,
                before,
                after,
            } => Ok(Self::UpdateNodeField {
                node_id: node_id.clone(),
                path: path.clone(),
                before: after.clone(),
                after: before.clone(),
            }),
            Self::AddEdge {
                edge,
                after_trigger,
            } => Ok(Self::RemoveEdge {
                edge: edge.clone(),
                after_trigger: after_trigger.clone(),
            }),
            Self::RemoveEdge {
                edge,
                after_trigger,
            } => Ok(Self::AddEdge {
                edge: edge.clone(),
                after_trigger: after_trigger.clone(),
            }),
            Self::UpdateWorkflowField {
                path,
                before,
                after,
            } => Ok(Self::UpdateWorkflowField {
                path: path.clone(),
                before: after.clone(),
                after: before.clone(),
            }),
            Self::UpdateConstant {
                path,
                before,
                after,
            } => Ok(Self::UpdateConstant {
                path: path.clone(),
                before: after.clone(),
                after: before.clone(),
            }),
            Self::UpdateTemplate {
                name,
                before,
                after,
            } => Ok(Self::UpdateTemplate {
                name: name.clone(),
                before: after.clone(),
                after: before.clone(),
            }),
            Self::UpdateHook {
                moment,
                before,
                after,
            } => Ok(Self::UpdateHook {
                moment: *moment,
                before: after.clone(),
                after: before.clone(),
            }),
        }
    }

    pub(super) fn set_json_path(
        value: &mut Value,
        path: &str,
        replacement: Option<Value>,
    ) -> Result<(), DefinitionDiffError> {
        let mut parts = path.split('.').map(str::to_string).collect::<Vec<_>>();
        if parts.is_empty() || parts.iter().any(|part| part.is_empty()) {
            return Err(DefinitionDiffError::InvalidPatch(path.into()));
        }
        parts[0] = Self::snake(&parts[0]);
        let mut current = value;
        for part in &parts[..parts.len() - 1] {
            current = current
                .get_mut(part)
                .ok_or_else(|| DefinitionDiffError::InvalidPatch(path.into()))?;
        }
        let object = current
            .as_object_mut()
            .ok_or_else(|| DefinitionDiffError::InvalidPatch(path.into()))?;
        let last = &parts[parts.len() - 1];
        match replacement {
            Some(value) => {
                object.insert(last.into(), value);
            }
            None => {
                object.remove(last);
            }
        }
        Ok(())
    }

    pub(super) fn snake(value: &str) -> String {
        let mut result = String::with_capacity(value.len());
        for character in value.chars() {
            if character.is_uppercase() {
                result.push('_');
                result.extend(character.to_lowercase());
            } else {
                result.push(character);
            }
        }
        result
    }
}
