use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::io::{Error as IoError, Write};
use std::sync::Arc;
use thiserror::Error;

use crate::domain::context::{DefinitionHash, ExecutionRef, ProductScope};
use crate::domain::node::SubscriptionKind;
use crate::domain::state::{
    ExecutionPins, ExecutionView, NodeClaim, STATE_SUBSCRIPTIONS, StateKeys,
};
use crate::domain::workflow::{
    DefinitionLifecycle, DocumentHash, ExecutionBinding, ExecutionProgramRef, NodeStatus,
    WorkflowDocument, WorkflowProgram, WorkflowRegistration,
};

pub const MIGRATION_MAP_FORMAT: &str = "flektor.migration-map/v1";
pub const MAX_MIGRATION_MAP_BYTES: usize = 1_048_576;
pub const MAX_MIGRATION_MAP_ENTRIES: usize = 10_000;
const MIGRATION_MAP_DIGEST_PREFIX: &[u8] = b"flektor-migration-map-v1\0";
const MIGRATION_PLAN_DIGEST_PREFIX: &[u8] = b"flektor-migration-plan-v1\0";
const MIGRATION_PINS_DIGEST_PREFIX: &[u8] = b"flektor-execution-pins-v1\0";
pub const MAX_MIGRATION_PLAN_BYTES: usize = 4_194_304;
pub const MAX_MIGRATION_INPUT_BYTES: usize = 4_194_304;

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MigrationMap {
    pub format: String,
    #[serde(default)]
    pub nodes: Vec<MigrationNodeMapping>,
    #[serde(default)]
    pub data: Vec<MigrationDataMapping>,
    #[serde(default)]
    pub defaults: Vec<MigrationDataDefault>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MigrationNodeMapping {
    pub from: String,
    pub to: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MigrationDataMapping {
    pub from: String,
    pub to: String,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MigrationDataDefault {
    pub to: String,
    pub value: Value,
}

#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum MigrationMapError {
    #[error("migration map format is unsupported")]
    UnsupportedFormat,
    #[error("migration map exceeds its configured size limit")]
    TooLarge,
    #[error("migration map exceeds its configured entry limit")]
    TooManyEntries,
    #[error("migration map contains an invalid node reference")]
    InvalidNodeReference,
    #[error("migration map references a node missing from the destination workflow")]
    MissingDestinationNode,
    #[error("migration map references a node missing from the source workflow")]
    MissingSourceNode,
    #[error("migration map contains duplicate sources or destinations")]
    DuplicateMapping,
    #[error("migration map contains a node mapping cycle")]
    NodeMappingCycle,
    #[error("migration map contains an invalid JSON Pointer")]
    InvalidJsonPointer,
    #[error("migration map cannot construct the destination data shape")]
    InvalidDestinationShape,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MigrationPlanClass {
    Compatible,
    RequiresTransform,
    NotMigratable,
}

impl MigrationPlanClass {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Compatible => "compatible",
            Self::RequiresTransform => "requires_transform",
            Self::NotMigratable => "not_migratable",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MigrationPlanStatus {
    Compatible,
    RequiresTransform,
    Blocked,
}

impl MigrationPlanStatus {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Compatible => "compatible",
            Self::RequiresTransform => "requires_transform",
            Self::Blocked => "blocked",
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MigrationVersionDigest {
    pub workflow_id: String,
    pub version: String,
    pub digest: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MigrationReceipt {
    pub migration_id: String,
    pub scope: ProductScope,
    pub execution: ExecutionRef,
    pub command_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_revision: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub principal: Option<String>,
    pub source_ref: MigrationVersionDigest,
    pub target_ref: MigrationVersionDigest,
    pub plan_digest: String,
    pub pin_digest_before: String,
    pub pin_digest_after: String,
    pub transform_id: String,
    pub transform_version: u32,
    pub applied_revision: i64,
    pub applied_at: DateTime<Utc>,
}

impl MigrationReceipt {
    pub fn validate(&self) -> Result<(), MigrationPlanningError> {
        self.scope
            .validate()
            .map_err(|_| MigrationPlanningError::NotAvailable)?;
        self.execution
            .validate()
            .map_err(|_| MigrationPlanningError::NotAvailable)?;
        if self.migration_id.is_empty()
            || self.command_id.is_empty()
            || self.expected_revision.is_some_and(|revision| revision < 0)
            || self.source_ref.workflow_id != self.target_ref.workflow_id
            || self.plan_digest.is_empty()
            || !is_sha256_digest(&self.pin_digest_before)
            || !is_sha256_digest(&self.pin_digest_after)
            || self.transform_id.is_empty()
            || self.transform_version == 0
            || self.applied_revision < 0
        {
            return Err(MigrationPlanningError::NotAvailable);
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MigrationEvent {
    pub migration_id: String,
    pub source_ref: MigrationVersionDigest,
    pub target_ref: MigrationVersionDigest,
    pub plan_digest: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MigrationPlanStep {
    pub node: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_node: Option<String>,
    pub status: NodeStatus,
    pub class: MigrationPlanClass,
    pub code: String,
    pub explanation: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MigrationWaitSummary {
    pub node: String,
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deadline: Option<DateTime<Utc>>,
    pub preserved: bool,
    pub code: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MigrationActivationSummary {
    pub node: String,
    pub lease_expires_at: Option<DateTime<Utc>>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MigrationBlocker {
    pub code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub node: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unblocks_at: Option<DateTime<Utc>>,
    pub explanation: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MigrationPlan {
    pub revision: i64,
    pub source: MigrationVersionDigest,
    pub target: MigrationVersionDigest,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transform_digest: Option<String>,
    pub class: MigrationPlanStatus,
    pub steps: Vec<MigrationPlanStep>,
    pub waits: Vec<MigrationWaitSummary>,
    pub timers: Vec<MigrationWaitSummary>,
    pub activations: Vec<MigrationActivationSummary>,
    pub required_values: Vec<String>,
    pub blockers: Vec<MigrationBlocker>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target_pins: Option<ExecutionPins>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pin_digest_before: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pin_digest_after: Option<String>,
    pub expires_at: DateTime<Utc>,
    pub plan_digest: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Error)]
pub enum MigrationPlanningError {
    #[error("execution is not available for migration planning")]
    NotAvailable,
    #[error("migration target is not registered and validated")]
    TargetNotAvailable,
    #[error("migration plan does not match the registered transformation")]
    StaleTransform,
    #[error("migration plan input or result exceeds its configured size limit")]
    TooLarge,
    #[error("migration map does not apply to the source workflow")]
    InvalidMap,
    #[error("migration plan is stale")]
    StalePlan,
}

struct MigrationInputSizeCounter {
    bytes: usize,
    max_bytes: usize,
}

impl MigrationInputSizeCounter {
    fn new(max_bytes: usize) -> Self {
        Self {
            bytes: 0,
            max_bytes,
        }
    }
}

impl Write for MigrationInputSizeCounter {
    fn write(&mut self, buffer: &[u8]) -> Result<usize, IoError> {
        let Some(bytes) = self.bytes.checked_add(buffer.len()) else {
            return Err(IoError::other("migration input size overflow"));
        };
        if bytes > self.max_bytes {
            return Err(IoError::other("migration input exceeds limit"));
        }
        self.bytes = bytes;
        Ok(buffer.len())
    }

    fn flush(&mut self) -> Result<(), IoError> {
        Ok(())
    }
}

impl MigrationMap {
    pub fn validate_destination(
        &self,
        destination: &WorkflowDocument,
    ) -> Result<(), MigrationMapError> {
        self.validate_shape()?;
        let mut destinations = BTreeSet::new();
        for mapping in &self.nodes {
            if destination.node(&mapping.to).is_none() {
                return Err(MigrationMapError::MissingDestinationNode);
            }
            if !destinations.insert(mapping.to.as_str()) {
                return Err(MigrationMapError::DuplicateMapping);
            }
        }
        Ok(())
    }

    pub fn validate_source(&self, source: &WorkflowDocument) -> Result<(), MigrationMapError> {
        self.validate_shape()?;
        if self
            .nodes
            .iter()
            .any(|mapping| source.node(&mapping.from).is_none())
        {
            return Err(MigrationMapError::MissingSourceNode);
        }
        Ok(())
    }

    pub fn digest(&self) -> Result<String, MigrationMapError> {
        self.validate_shape()?;
        let mut canonical = self.clone();
        canonical.nodes.sort_by(|left, right| {
            left.from
                .cmp(&right.from)
                .then_with(|| left.to.cmp(&right.to))
        });
        canonical.data.sort_by(|left, right| {
            left.from
                .cmp(&right.from)
                .then_with(|| left.to.cmp(&right.to))
        });
        canonical
            .defaults
            .sort_by(|left, right| left.to.cmp(&right.to));
        let bytes = serde_json::to_vec(&canonical).map_err(|_| MigrationMapError::TooLarge)?;
        if bytes.len() > MAX_MIGRATION_MAP_BYTES {
            return Err(MigrationMapError::TooLarge);
        }
        let mut hasher = Sha256::new();
        hasher.update(MIGRATION_MAP_DIGEST_PREFIX);
        hasher.update(bytes);
        Ok(format!("sha256:{}", hex::encode(hasher.finalize())))
    }

    pub fn required_values(&self, source: &Value) -> Result<Vec<String>, MigrationMapError> {
        self.validate_shape()?;
        let mut required = self
            .data
            .iter()
            .filter(|mapping| source.pointer(&mapping.from).is_none())
            .map(|mapping| mapping.from.clone())
            .collect::<Vec<_>>();
        required.sort();
        required.dedup();
        Ok(required)
    }

    pub fn transform_data(&self, source: &Value) -> Result<Value, MigrationMapError> {
        self.validate_shape()?;
        let mut transformed = Value::Object(serde_json::Map::new());
        for mapping in &self.data {
            if let Some(value) = source.pointer(&mapping.from) {
                Self::set_pointer(&mut transformed, &mapping.to, value.clone())?;
            }
        }
        for default in &self.defaults {
            Self::set_pointer(&mut transformed, &default.to, default.value.clone())?;
        }
        Ok(transformed)
    }

    fn validate_shape(&self) -> Result<(), MigrationMapError> {
        if self.format != MIGRATION_MAP_FORMAT {
            return Err(MigrationMapError::UnsupportedFormat);
        }
        let entries = self.nodes.len() + self.data.len() + self.defaults.len();
        if entries > MAX_MIGRATION_MAP_ENTRIES {
            return Err(MigrationMapError::TooManyEntries);
        }
        let mut size = MigrationInputSizeCounter::new(MAX_MIGRATION_MAP_BYTES);
        serde_json::to_writer(&mut size, self).map_err(|_| MigrationMapError::TooLarge)?;

        let mut node_sources = BTreeSet::new();
        let mut node_destinations = BTreeSet::new();
        let mut graph = BTreeMap::new();
        let mut indegrees = BTreeMap::new();
        for mapping in &self.nodes {
            if !Self::valid_node_id(&mapping.from) || !Self::valid_node_id(&mapping.to) {
                return Err(MigrationMapError::InvalidNodeReference);
            }
            if !node_sources.insert(mapping.from.as_str())
                || !node_destinations.insert(mapping.to.as_str())
            {
                return Err(MigrationMapError::DuplicateMapping);
            }
            indegrees.entry(mapping.from.as_str()).or_insert(0usize);
            if mapping.from != mapping.to {
                graph.insert(mapping.from.as_str(), mapping.to.as_str());
                *indegrees.entry(mapping.to.as_str()).or_insert(0usize) += 1;
            }
        }
        let mut ready = indegrees
            .iter()
            .filter_map(|(node, degree)| (*degree == 0).then_some(*node))
            .collect::<Vec<_>>();
        let mut visited = 0usize;
        while let Some(node) = ready.pop() {
            visited += 1;
            if let Some(next) = graph.get(node)
                && let Some(degree) = indegrees.get_mut(next)
            {
                *degree -= 1;
                if *degree == 0 {
                    ready.push(next);
                }
            }
        }
        if visited != indegrees.len() {
            return Err(MigrationMapError::NodeMappingCycle);
        }

        let mut data_sources = BTreeSet::new();
        let mut data_destinations = BTreeSet::new();
        let mut destination_paths = Vec::with_capacity(self.data.len() + self.defaults.len());
        for mapping in &self.data {
            Self::validate_pointer(&mapping.from)?;
            Self::validate_pointer(&mapping.to)?;
            if !data_sources.insert(mapping.from.as_str())
                || !data_destinations.insert(mapping.to.as_str())
            {
                return Err(MigrationMapError::DuplicateMapping);
            }
            destination_paths.push(mapping.to.as_str());
        }
        for default in &self.defaults {
            Self::validate_pointer(&default.to)?;
            if !data_destinations.insert(default.to.as_str()) {
                return Err(MigrationMapError::DuplicateMapping);
            }
            destination_paths.push(default.to.as_str());
        }
        for (index, left) in destination_paths.iter().enumerate() {
            for right in destination_paths.iter().skip(index + 1) {
                if Self::pointers_overlap(left, right) {
                    return Err(MigrationMapError::InvalidDestinationShape);
                }
            }
        }
        Ok(())
    }

    fn pointers_overlap(left: &str, right: &str) -> bool {
        fn segments(pointer: &str) -> Vec<String> {
            if pointer.is_empty() {
                return Vec::new();
            }
            pointer[1..]
                .split('/')
                .map(|segment| segment.replace("~1", "/").replace("~0", "~"))
                .collect()
        }
        let left = segments(left);
        let right = segments(right);
        left.starts_with(&right) || right.starts_with(&left)
    }

    fn valid_node_id(value: &str) -> bool {
        !value.is_empty()
            && value.len() <= 256
            && value.trim() == value
            && !value.chars().any(char::is_control)
    }

    fn explicit_target_for<'a>(map: Option<&'a Self>, source_node: &str) -> Option<&'a str> {
        map?.nodes
            .iter()
            .find(|mapping| mapping.from == source_node)
            .map(|mapping| mapping.to.as_str())
    }

    fn validate_pointer(pointer: &str) -> Result<(), MigrationMapError> {
        if pointer.is_empty() {
            return Ok(());
        }
        if !pointer.starts_with('/') {
            return Err(MigrationMapError::InvalidJsonPointer);
        }
        let bytes = pointer.as_bytes();
        let mut index = 0usize;
        while index < bytes.len() {
            if bytes[index] == b'~' {
                if index + 1 >= bytes.len() || !matches!(bytes[index + 1], b'0' | b'1') {
                    return Err(MigrationMapError::InvalidJsonPointer);
                }
                index += 1;
            }
            index += 1;
        }
        Ok(())
    }

    fn set_pointer(root: &mut Value, pointer: &str, value: Value) -> Result<(), MigrationMapError> {
        if pointer.is_empty() {
            *root = value;
            return Ok(());
        }
        let segments = pointer
            .strip_prefix('/')
            .ok_or(MigrationMapError::InvalidJsonPointer)?
            .split('/')
            .map(|segment| segment.replace("~1", "/").replace("~0", "~"))
            .collect::<Vec<_>>();
        let mut current = root;
        for (index, segment) in segments.iter().enumerate() {
            let last = index + 1 == segments.len();
            match current {
                Value::Object(object) => {
                    if last {
                        object.insert(segment.clone(), value);
                        return Ok(());
                    }
                    let next = &segments[index + 1];
                    current = object.entry(segment.clone()).or_insert_with(|| {
                        if next.parse::<usize>().is_ok() {
                            Value::Array(Vec::new())
                        } else {
                            Value::Object(serde_json::Map::new())
                        }
                    });
                }
                Value::Array(array) => {
                    let position = segment
                        .parse::<usize>()
                        .map_err(|_| MigrationMapError::InvalidDestinationShape)?;
                    if position > MAX_MIGRATION_MAP_ENTRIES {
                        return Err(MigrationMapError::InvalidDestinationShape);
                    }
                    if array.len() <= position {
                        array.resize(position + 1, Value::Null);
                    }
                    if last {
                        array[position] = value;
                        return Ok(());
                    }
                    let next = &segments[index + 1];
                    current = array
                        .get_mut(position)
                        .ok_or(MigrationMapError::InvalidDestinationShape)?;
                    if current.is_null() {
                        *current = if next.parse::<usize>().is_ok() {
                            Value::Array(Vec::new())
                        } else {
                            Value::Object(serde_json::Map::new())
                        };
                    }
                }
                _ => return Err(MigrationMapError::InvalidDestinationShape),
            }
        }
        Err(MigrationMapError::InvalidDestinationShape)
    }
}

struct MigrationPlanBuildInput<'ctx> {
    view: &'ctx ExecutionView,
    target: &'ctx WorkflowRegistration,
    source_binding: &'ctx ExecutionBinding,
    target_document: &'ctx WorkflowDocument,
    migration_map: Option<&'ctx MigrationMap>,
    claims: &'ctx [NodeClaim],
    now: DateTime<Utc>,
    expires_at: DateTime<Utc>,
    transform_digest: Option<String>,
}

struct MigrationPlanBuildContext<'ctx> {
    input: MigrationPlanBuildInput<'ctx>,
    steps: Vec<MigrationPlanStep>,
    blockers: Vec<MigrationBlocker>,
    mapped_destinations: BTreeSet<String>,
    waits: Vec<MigrationWaitSummary>,
    timers: Vec<MigrationWaitSummary>,
    activations: Vec<MigrationActivationSummary>,
    required_values: Vec<String>,
    has_data_transform: bool,
}

impl<'ctx> MigrationPlanBuildContext<'ctx> {
    fn new(input: MigrationPlanBuildInput<'ctx>) -> Self {
        let steps = Vec::with_capacity(
            input.view.definition.nodes.len() + input.target_document.nodes.len(),
        );
        let activations = Vec::with_capacity(input.view.pending_invocations.len());
        Self {
            input,
            steps,
            blockers: Vec::new(),
            mapped_destinations: BTreeSet::new(),
            waits: Vec::new(),
            timers: Vec::new(),
            activations,
            required_values: Vec::new(),
            has_data_transform: false,
        }
    }

    fn collect_node_steps(&mut self) {
        let MigrationPlanBuildContext {
            input,
            steps,
            blockers,
            mapped_destinations,
            ..
        } = self;
        let MigrationPlanBuildInput {
            view,
            target_document,
            migration_map,
            ..
        } = input;
        for source_node in &view.definition.nodes {
            let status = view
                .nodes
                .get(&source_node.id)
                .map_or(NodeStatus::Pending, |node| node.status);
            let explicit_target = migration_map
                .and_then(|migration_map| {
                    migration_map
                        .nodes
                        .iter()
                        .find(|mapping| mapping.from == source_node.id)
                })
                .map(|mapping| mapping.to.as_str());
            let target_id = explicit_target.or_else(|| {
                target_document
                    .node(&source_node.id)
                    .map(|node| node.id.as_str())
            });
            let target_node = target_id.and_then(|node_id| target_document.node(node_id));
            let same_identity_and_semantics =
                target_node.is_some_and(|node| node.id == source_node.id && node == source_node);
            let terminal = status.is_terminal();
            let (class, code, explanation) = if same_identity_and_semantics {
                (
                    MigrationPlanClass::Compatible,
                    "node_unchanged",
                    "Node identity and definition match the registered destination.",
                )
            } else if terminal && explicit_target.is_some() {
                (
                    MigrationPlanClass::RequiresTransform,
                    "node_mapping_requires_transform",
                    "A registered node mapping changes the destination identity or definition.",
                )
            } else if terminal {
                (
                    MigrationPlanClass::NotMigratable,
                    "completed_node_changed",
                    "A completed node changed and has no explicit destination mapping.",
                )
            } else {
                (
                    MigrationPlanClass::Compatible,
                    "node_will_run_on_target",
                    "The unfinished node will be scheduled by the destination definition.",
                )
            };
            if let Some(target_id) = target_id {
                mapped_destinations.insert(target_id.to_owned());
            }
            if class == MigrationPlanClass::NotMigratable {
                blockers.push(MigrationBlocker {
                    code: code.into(),
                    node: Some(source_node.id.clone()),
                    unblocks_at: None,
                    explanation: explanation.into(),
                });
            }
            steps.push(MigrationPlanStep {
                node: target_id.unwrap_or(&source_node.id).to_owned(),
                source_node: Some(source_node.id.clone()),
                status,
                class,
                code: code.into(),
                explanation: explanation.into(),
            });
        }

        for target_node in &target_document.nodes {
            if !mapped_destinations.contains(&target_node.id) {
                steps.push(MigrationPlanStep {
                    node: target_node.id.clone(),
                    source_node: None,
                    status: NodeStatus::Pending,
                    class: MigrationPlanClass::Compatible,
                    code: "new_node_pending".into(),
                    explanation:
                        "A destination-only node remains pending and receives no invented output."
                            .into(),
                });
            }
        }
    }

    fn collect_data_requirements(&mut self) -> Result<(), MigrationPlanningError> {
        let MigrationPlanBuildContext {
            input,
            blockers,
            required_values,
            has_data_transform,
            ..
        } = self;
        let MigrationPlanBuildInput {
            view,
            target_document,
            migration_map,
            ..
        } = input;
        let schema_changed = view.definition.workflow.input_schema
            != target_document.workflow.input_schema
            || view.definition.workflow.output_schema != target_document.workflow.output_schema
            || view.definition.workflow.event_schema != target_document.workflow.event_schema
            || view.definition.workflow.event_mapping != target_document.workflow.event_mapping;
        *required_values = if let Some(migration_map) = migration_map {
            migration_map
                .required_values(&Value::Object((*view.variables).clone()))
                .map_err(|_| MigrationPlanningError::InvalidMap)?
        } else {
            Vec::new()
        };
        required_values.sort();
        required_values.dedup();
        if !required_values.is_empty() {
            for value in required_values.iter() {
                blockers.push(MigrationBlocker {
                    code: "required_value".into(),
                    node: None,
                    unblocks_at: None,
                    explanation: format!("Required source value {value} is not present."),
                });
            }
        }
        *has_data_transform = migration_map.is_some_and(|migration_map| {
            !migration_map.data.is_empty() || !migration_map.defaults.is_empty()
        });
        if schema_changed && !*has_data_transform {
            blockers.push(MigrationBlocker {
                code: "data_schema_changed".into(),
                node: None,
                unblocks_at: None,
                explanation: "Workflow data schemas changed without a declarative data mapping."
                    .into(),
            });
        }
        Ok(())
    }

    fn collect_waits(&mut self) {
        let MigrationPlanBuildContext {
            input,
            blockers,
            waits,
            timers,
            ..
        } = self;
        let MigrationPlanBuildInput {
            view,
            target_document,
            migration_map,
            ..
        } = input;
        let subscriptions = StateKeys::subscriptions(view.state.get(STATE_SUBSCRIPTIONS));
        for subscription in subscriptions
            .entries()
            .iter()
            .filter(|subscription| subscription.state.is_active())
        {
            let unchanged = view
                .definition
                .node(&subscription.node)
                .zip(target_document.node(&subscription.node))
                .is_some_and(|(source, target)| source == target)
                && MigrationMap::explicit_target_for(*migration_map, &subscription.node)
                    .is_none_or(|target| target == subscription.node);
            let (kind, is_timer) = match &subscription.kind {
                SubscriptionKind::Timer => ("timer", true),
                SubscriptionKind::Event { .. } => ("event", false),
                _ => ("unsupported", false),
            };
            let preserved = unchanged && kind != "unsupported";
            let summary = MigrationWaitSummary {
                node: subscription.node.clone(),
                kind: kind.into(),
                deadline: subscription.expires_at,
                preserved,
                code: if preserved {
                    "wait_preserved"
                } else {
                    "wait_not_preserved"
                }
                .into(),
            };
            if !preserved {
                blockers.push(MigrationBlocker {
                    code: "wait_not_preserved".into(),
                    node: Some(subscription.node.clone()),
                    unblocks_at: None,
                    explanation: "The destination cannot preserve this wait identity and deadline."
                        .into(),
                });
            }
            if is_timer {
                timers.push(summary);
            } else {
                waits.push(summary);
            }
        }
    }

    fn collect_activations(&mut self) {
        let MigrationPlanBuildContext {
            input,
            blockers,
            activations,
            ..
        } = self;
        let MigrationPlanBuildInput {
            view, claims, now, ..
        } = input;
        let mut lease_expirations = BTreeMap::new();
        for claim in *claims {
            if claim.execution == view.execution
                && claim.expires_at > *now
                && lease_expirations
                    .get(&(claim.node.as_str(), claim.invocation_id.as_str()))
                    .is_none_or(|expires_at| expires_at < &claim.expires_at)
            {
                lease_expirations.insert(
                    (claim.node.as_str(), claim.invocation_id.as_str()),
                    claim.expires_at,
                );
            }
        }
        for (node, invocation_id) in &view.pending_invocations {
            let lease_expires_at = lease_expirations
                .get(&(node.as_str(), invocation_id.as_str()))
                .copied();
            activations.push(MigrationActivationSummary {
                node: node.clone(),
                lease_expires_at,
            });
            if let Some(lease_expires_at) = lease_expires_at {
                blockers.push(MigrationBlocker {
                    code: "active_lease".into(),
                    node: Some(node.clone()),
                    unblocks_at: Some(lease_expires_at),
                    explanation:
                        "An active worker lease blocks migration until it completes or expires."
                            .into(),
                });
            }
        }
    }

    fn finish(self) -> Result<MigrationPlan, MigrationPlanningError> {
        let MigrationPlanBuildContext {
            input,
            mut steps,
            mut blockers,
            mut waits,
            mut timers,
            mut activations,
            required_values,
            has_data_transform,
            ..
        } = self;
        let MigrationPlanBuildInput {
            view,
            target,
            source_binding,
            expires_at,
            transform_digest,
            ..
        } = input;
        let class = if !blockers.is_empty() {
            MigrationPlanStatus::Blocked
        } else if steps
            .iter()
            .any(|step| step.class == MigrationPlanClass::RequiresTransform)
            || has_data_transform
        {
            MigrationPlanStatus::RequiresTransform
        } else {
            MigrationPlanStatus::Compatible
        };
        steps.sort_by(|left, right| left.node.cmp(&right.node));
        waits.sort_by(|left, right| left.node.cmp(&right.node));
        timers.sort_by(|left, right| left.node.cmp(&right.node));
        activations.sort_by(|left, right| left.node.cmp(&right.node));
        blockers.sort_by(|left, right| {
            left.code
                .cmp(&right.code)
                .then_with(|| left.node.cmp(&right.node))
        });
        let mut plan = MigrationPlan {
            revision: view.revision,
            source: MigrationVersionDigest {
                workflow_id: source_binding.definition_id.clone(),
                version: source_binding.version.to_string(),
                digest: source_binding.digest.to_string(),
            },
            target: MigrationVersionDigest {
                workflow_id: target.definition_id.clone(),
                version: target.version.to_string(),
                digest: target.artifact.digest.to_string(),
            },
            transform_digest,
            class,
            steps,
            waits,
            timers,
            activations,
            required_values,
            blockers,
            target_pins: None,
            pin_digest_before: Some(migration_pins_digest(&view.pins)?),
            pin_digest_after: None,
            expires_at,
            plan_digest: String::new(),
        };
        let encoded = serde_json::to_vec(&plan).map_err(|_| MigrationPlanningError::TooLarge)?;
        if encoded.len() > MAX_MIGRATION_PLAN_BYTES {
            return Err(MigrationPlanningError::TooLarge);
        }
        plan.plan_digest = plan.digest()?;
        Ok(plan)
    }
}

impl MigrationPlan {
    fn validate_input_size(view: &ExecutionView) -> Result<(), MigrationPlanningError> {
        let mut counter = MigrationInputSizeCounter::new(MAX_MIGRATION_INPUT_BYTES);
        serde_json::to_writer(&mut counter, view).map_err(|_| MigrationPlanningError::TooLarge)
    }

    /// Builds a deterministic, read-only Graph migration plan from one execution snapshot.
    ///
    /// The returned plan contains only references, statuses, deadlines, stable reason codes, and
    /// digests. It never includes workflow payloads, node outputs, correlation values, or secrets.
    pub fn build(
        view: &ExecutionView,
        target: &WorkflowRegistration,
        claims: &[NodeClaim],
        requested_transform_digest: Option<&str>,
        now: DateTime<Utc>,
        ttl: Duration,
    ) -> Result<Self, MigrationPlanningError> {
        let expires_at = now
            .checked_add_signed(ttl)
            .ok_or(MigrationPlanningError::TooLarge)?;
        Self::build_until(
            view,
            target,
            claims,
            requested_transform_digest,
            now,
            expires_at,
        )
    }

    pub fn build_until(
        view: &ExecutionView,
        target: &WorkflowRegistration,
        claims: &[NodeClaim],
        requested_transform_digest: Option<&str>,
        now: DateTime<Utc>,
        expires_at: DateTime<Utc>,
    ) -> Result<Self, MigrationPlanningError> {
        Self::validate_input_size(view)?;
        if view.status.is_terminal() || view.revision < 0 || expires_at <= now {
            return Err(MigrationPlanningError::NotAvailable);
        }
        if !matches!(
            target.lifecycle,
            DefinitionLifecycle::Validated | DefinitionLifecycle::Trusted
        ) {
            return Err(MigrationPlanningError::TargetNotAvailable);
        }
        let Some(source_binding) = view.pins.definition.as_ref() else {
            return Err(MigrationPlanningError::NotAvailable);
        };
        if source_binding.scope != target.scope
            || source_binding.definition_id != target.definition_id
            || view.definition.workflow.id != target.definition_id
        {
            return Err(MigrationPlanningError::NotAvailable);
        }
        let source_is_graph = view
            .program
            .as_ref()
            .is_none_or(|program| program.owner_key == "graph");
        let WorkflowProgram::Graph {
            document: target_document,
        } = &target.program
        else {
            return Self::not_migratable_format(view, target, source_binding, expires_at);
        };
        if !source_is_graph {
            return Self::not_migratable_format(view, target, source_binding, expires_at);
        }

        let migration_map = target.migration_map.as_ref();
        let transform_digest = migration_map
            .map(MigrationMap::digest)
            .transpose()
            .map_err(|_| MigrationPlanningError::InvalidMap)?;
        if requested_transform_digest
            .is_some_and(|requested| Some(requested) != transform_digest.as_deref())
        {
            return Err(MigrationPlanningError::StaleTransform);
        }
        if let Some(migration_map) = migration_map {
            migration_map
                .validate_source(&view.definition)
                .map_err(|_| MigrationPlanningError::InvalidMap)?;
            migration_map
                .validate_destination(target_document)
                .map_err(|_| MigrationPlanningError::InvalidMap)?;
        }

        let mut build = MigrationPlanBuildContext::new(MigrationPlanBuildInput {
            view,
            target,
            source_binding,
            target_document,
            migration_map,
            claims,
            now,
            expires_at,
            transform_digest,
        });
        build.collect_node_steps();
        build.collect_data_requirements()?;
        build.collect_waits();
        build.collect_activations();
        build.finish()
    }

    fn not_migratable_format(
        view: &ExecutionView,
        target: &WorkflowRegistration,
        source_binding: &ExecutionBinding,
        expires_at: DateTime<Utc>,
    ) -> Result<Self, MigrationPlanningError> {
        let explanation = "This workflow format has no migration planner.";
        let steps = view
            .definition
            .nodes
            .iter()
            .map(|node| MigrationPlanStep {
                node: node.id.clone(),
                source_node: Some(node.id.clone()),
                status: view
                    .nodes
                    .get(&node.id)
                    .map_or(NodeStatus::Pending, |state| state.status),
                class: MigrationPlanClass::NotMigratable,
                code: "workflow_format_not_supported".into(),
                explanation: explanation.into(),
            })
            .collect();
        let mut plan = Self {
            revision: view.revision,
            source: MigrationVersionDigest {
                workflow_id: source_binding.definition_id.clone(),
                version: source_binding.version.to_string(),
                digest: source_binding.digest.to_string(),
            },
            target: MigrationVersionDigest {
                workflow_id: target.definition_id.clone(),
                version: target.version.to_string(),
                digest: target.artifact.digest.to_string(),
            },
            transform_digest: None,
            class: MigrationPlanStatus::Blocked,
            steps,
            waits: Vec::new(),
            timers: Vec::new(),
            activations: Vec::new(),
            required_values: Vec::new(),
            blockers: vec![MigrationBlocker {
                code: "workflow_format_not_supported".into(),
                node: None,
                unblocks_at: None,
                explanation: explanation.into(),
            }],
            target_pins: None,
            pin_digest_before: Some(migration_pins_digest(&view.pins)?),
            pin_digest_after: None,
            expires_at,
            plan_digest: String::new(),
        };
        let encoded = serde_json::to_vec(&plan).map_err(|_| MigrationPlanningError::TooLarge)?;
        if encoded.len() > MAX_MIGRATION_PLAN_BYTES {
            return Err(MigrationPlanningError::TooLarge);
        }
        plan.plan_digest = plan.digest()?;
        Ok(plan)
    }

    pub fn digest(&self) -> Result<String, MigrationPlanningError> {
        let mut canonical = self.clone();
        canonical.plan_digest.clear();
        let bytes = serde_json::to_vec(&canonical).map_err(|_| MigrationPlanningError::TooLarge)?;
        if bytes.len() > MAX_MIGRATION_PLAN_BYTES {
            return Err(MigrationPlanningError::TooLarge);
        }
        let mut hasher = Sha256::new();
        hasher.update(MIGRATION_PLAN_DIGEST_PREFIX);
        hasher.update(bytes);
        Ok(format!("sha256:{}", hex::encode(hasher.finalize())))
    }

    pub fn with_target_pins(
        mut self,
        target_pins: ExecutionPins,
        mut blockers: Vec<MigrationBlocker>,
    ) -> Result<Self, MigrationPlanningError> {
        self.pin_digest_after = Some(migration_pins_digest(&target_pins)?);
        self.target_pins = Some(target_pins);
        self.blockers.append(&mut blockers);
        self.blockers.sort_by(|left, right| {
            left.code
                .cmp(&right.code)
                .then_with(|| left.node.cmp(&right.node))
                .then_with(|| left.explanation.cmp(&right.explanation))
        });
        self.blockers.dedup();
        if !self.blockers.is_empty() {
            self.class = MigrationPlanStatus::Blocked;
        }
        self.plan_digest.clear();
        self.plan_digest = self.digest()?;
        Ok(self)
    }

    pub fn apply_to(
        &self,
        source: &ExecutionView,
        target: &WorkflowRegistration,
        now: DateTime<Utc>,
    ) -> Result<ExecutionView, MigrationPlanningError> {
        let target_transform_digest = target
            .migration_map
            .as_ref()
            .map(MigrationMap::digest)
            .transpose()
            .map_err(|_| MigrationPlanningError::InvalidMap)?;
        let source_binding = source
            .pins
            .definition
            .as_ref()
            .ok_or(MigrationPlanningError::StalePlan)?;
        let source_pin_digest = migration_pins_digest(&source.pins)?;
        let target_pin_digest = self
            .target_pins
            .as_ref()
            .map(migration_pins_digest)
            .transpose()?;
        if source.revision != self.revision
            || now >= self.expires_at
            || self.class == MigrationPlanStatus::Blocked
            || !self.blockers.is_empty()
            || self.plan_digest != self.digest()?
            || self.pin_digest_before.as_ref() != Some(&source_pin_digest)
            || self.pin_digest_after.as_ref() != target_pin_digest.as_ref()
            || self.target_pins.is_none()
            || self.source.workflow_id != source_binding.definition_id
            || self.source.version != source_binding.version.to_string()
            || self.source.digest != source_binding.digest.to_string()
            || self.target.digest != target.artifact.digest.to_string()
            || self.target.workflow_id != target.definition_id
            || self.target.version != target.version.to_string()
            || self.transform_digest != target_transform_digest
        {
            return Err(MigrationPlanningError::StalePlan);
        }
        let WorkflowProgram::Graph { document } = &target.program else {
            return Err(MigrationPlanningError::TargetNotAvailable);
        };
        let mut migrated = source.clone();
        migrated.revision = source
            .revision
            .checked_add(1)
            .ok_or(MigrationPlanningError::StalePlan)?;
        migrated.definition = Arc::new(document.clone());
        migrated.definition_hash = DefinitionHash::new(
            DocumentHash::definition_hash(document)
                .map_err(|_| MigrationPlanningError::TooLarge)?,
        )
        .map_err(|_| MigrationPlanningError::TooLarge)?;
        migrated.program = Some(ExecutionProgramRef::from_registration(
            target,
            source
                .program
                .as_ref()
                .and_then(|program| program.protocol.clone()),
        ));
        let mut target_pins = self
            .target_pins
            .clone()
            .ok_or(MigrationPlanningError::TargetNotAvailable)?;
        target_pins.definition = Some(
            target
                .binding()
                .map_err(|_| MigrationPlanningError::TargetNotAvailable)?,
        );
        target_pins.definition_provenance = Some(target.artifact.provenance.clone());
        target_pins
            .runtime_profile
            .clone_from(&source.pins.runtime_profile);
        target_pins.deployment.clone_from(&source.pins.deployment);
        migrated.pins = target_pins;
        migrated
            .metadata
            .workflow_id
            .clone_from(&target.definition_id);
        migrated.metadata.version = target.version.to_string();
        migrated.metadata.now = Some(now);

        if let Some(migration_map) = &target.migration_map
            && (!migration_map.data.is_empty() || !migration_map.defaults.is_empty())
        {
            let transformed = migration_map
                .transform_data(&Value::Object((*source.variables).clone()))
                .map_err(|_| MigrationPlanningError::InvalidMap)?;
            migrated.variables = transformed
                .as_object()
                .cloned()
                .ok_or(MigrationPlanningError::InvalidMap)?
                .into();
        }

        let mut migrated_nodes = BTreeMap::new();
        for step in &self.steps {
            let Some(source_node) = &step.source_node else {
                continue;
            };
            let Some(mut node) = source.nodes.get(source_node).cloned() else {
                continue;
            };
            node.name.clone_from(&step.node);
            migrated_nodes.insert(step.node.clone(), node);
        }
        migrated.nodes = migrated_nodes.into();
        Ok(migrated)
    }
}

fn migration_pins_digest(pins: &ExecutionPins) -> Result<String, MigrationPlanningError> {
    let bytes = serde_json::to_vec(pins).map_err(|_| MigrationPlanningError::TooLarge)?;
    let mut hasher = Sha256::new();
    hasher.update(MIGRATION_PINS_DIGEST_PREFIX);
    hasher.update(bytes);
    Ok(format!("sha256:{}", hex::encode(hasher.finalize())))
}

fn is_sha256_digest(value: &str) -> bool {
    let Some(hex_digest) = value.strip_prefix("sha256:") else {
        return false;
    };
    hex_digest.len() == 64
        && hex_digest
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;

    use chrono::{Duration, TimeZone, Utc};
    use serde_json::{Value, from_value, json};

    use crate::domain::context::{DefinitionHash, ExecutionRef, ProductScope};
    use crate::domain::node::SubscriptionKind;
    use crate::domain::state::{
        ExecutionView, FencingToken, NORMALIZED_SCHEMA_VERSION, NodeClaim, NodeState, OperatorPin,
        STATE_SUBSCRIPTIONS,
    };
    use crate::domain::utils::{ENGINE_SEMANTICS_VERSION, JsonMap, Version};
    use crate::domain::workflow::{
        DefinitionArtifact, DefinitionLifecycle, DefinitionProvenance, DocumentHash,
        ExecutionBinding, ExecutionProgramRef, MAX_MIGRATION_INPUT_BYTES, MAX_MIGRATION_MAP_BYTES,
        MAX_MIGRATION_MAP_ENTRIES, MIGRATION_MAP_FORMAT, MigrationDataDefault,
        MigrationDataMapping, MigrationMap, MigrationMapError, MigrationNodeMapping, MigrationPlan,
        MigrationPlanClass, MigrationPlanStatus, MigrationPlanningError, NodeStatus,
        WorkflowDocument, WorkflowProgram, WorkflowRegistration, WorkflowStatus,
    };

    fn map() -> MigrationMap {
        MigrationMap {
            format: MIGRATION_MAP_FORMAT.into(),
            nodes: vec![MigrationNodeMapping {
                from: "validate_v1".into(),
                to: "validate_v2".into(),
            }],
            data: vec![MigrationDataMapping {
                from: "/order/id".into(),
                to: "/order/id".into(),
            }],
            defaults: vec![MigrationDataDefault {
                to: "/risk/level".into(),
                value: json!("unknown"),
            }],
        }
    }

    fn document(operation: &str) -> WorkflowDocument {
        WorkflowDocument::from_test_value(&json!({
            "workflow": {"id": "orders", "entry": ["work"]},
            "nodes": [{"id": "work", "operation": operation}]
        }))
    }

    fn registration(
        document: &WorkflowDocument,
        version: Version,
        migration_map: Option<MigrationMap>,
    ) -> WorkflowRegistration {
        WorkflowRegistration {
            scope: ProductScope::new("org", "project", "prod").expect("scope"),
            definition_id: "orders".into(),
            version,
            version_tag: None,
            source_ref: None,
            artifact: DefinitionArtifact::from_workflow_document(
                document,
                DefinitionProvenance::local(),
            ),
            lifecycle: DefinitionLifecycle::Validated,
            program: WorkflowProgram::Graph {
                document: document.clone(),
            },
            invocation_triggers: Vec::new(),
            migration_map,
        }
    }

    fn execution_view(
        source: &WorkflowRegistration,
        source_document: &WorkflowDocument,
    ) -> ExecutionView {
        let execution = ExecutionRef::new("execution-1", "run-1").expect("execution");
        let scope = source.scope.clone();
        let mut view = ExecutionView {
            schema_version: NORMALIZED_SCHEMA_VERSION,
            engine_semantics: ENGINE_SEMANTICS_VERSION,
            pinned_protocol: None,
            program: None,
            random_seed: Some(7),
            generation: 0,
            execution,
            target: Default::default(),
            definition: Arc::new(source_document.clone()),
            definition_hash: DefinitionHash::new(
                DocumentHash::definition_hash(source_document)
                    .expect("source workflow definition hash"),
            )
            .expect("source definition hash is valid"),
            event: Default::default(),
            context: Default::default(),
            config: Default::default(),
            runtime_config_revision: None,
            runtime_config_fingerprint: None,
            feature_decision_catalog_digest: Default::default(),
            feature_decision_snapshot: Default::default(),
            workflow_circuit_admission: None,
            extensions_state: Default::default(),
            workflow_extension_state: Default::default(),
            workflow_extension_journal_changes: Default::default(),
            extension_versions: Default::default(),
            variables: Default::default(),
            state: Default::default(),
            kv_state: Default::default(),
            status: WorkflowStatus::Running,
            revision: 8,
            pending_invocations: Default::default(),
            metadata: Default::default(),
            started_at: Some(Utc::now()),
            finished_at: None,
            termination_error: None,
            retention: None,
            timeline: Default::default(),
            timeline_boundary: None,
            incidents: Vec::new(),
            nodes: BTreeMap::from([(
                "work".into(),
                NodeState {
                    name: "work".into(),
                    status: NodeStatus::Succeeded,
                    ..Default::default()
                },
            )])
            .into(),
            hook_results: Vec::new(),
            control: Default::default(),
            pins: Default::default(),
        };
        view.metadata.scope = scope.clone();
        view.metadata.namespace = scope.project_id;
        view.metadata.environment = scope.environment;
        view.pins.definition = Some(
            ExecutionBinding::new(
                source.scope.clone(),
                source.definition_id.clone(),
                source.version,
                source.artifact.digest.clone(),
            )
            .expect("source definition pin"),
        );
        view
    }

    fn plan(
        view: &ExecutionView,
        target: &WorkflowRegistration,
        claims: &[NodeClaim],
        digest: Option<&str>,
    ) -> Result<MigrationPlan, MigrationPlanningError> {
        MigrationPlan::build(
            view,
            target,
            claims,
            digest,
            Utc.timestamp_opt(1_800_000_000, 0).single().expect("time"),
            Duration::minutes(15),
        )
    }

    #[test]
    fn migration_map_validates_target_and_transforms_data_deterministically() {
        // Arrange
        let migration_map = map();
        let destination = WorkflowDocument::from_test_value(&json!({
            "workflow": {"id": "orders", "entry": ["validate_v2"]},
            "nodes": [{"id": "validate_v2", "operation": "mapping"}]
        }));
        let source_data = json!({"order": {"id": "order-1"}});

        // Act
        let result = migration_map.validate_destination(&destination);
        let transformed = migration_map.transform_data(&source_data);

        // Assert
        assert!(result.is_ok());
        assert_eq!(
            transformed.expect("transformed state"),
            json!({"order": {"id": "order-1"}, "risk": {"level": "unknown"}})
        );
    }

    #[test]
    fn migration_plan_applies_the_target_pin_and_pure_state_transform() {
        // Arrange
        let source_document = document("mapping");
        let source = registration(&source_document, Version::new(1, 0, 0), None);
        let target_document = document("mapping");
        let target = registration(
            &target_document,
            Version::new(2, 0, 0),
            Some(MigrationMap {
                format: MIGRATION_MAP_FORMAT.into(),
                nodes: Vec::new(),
                data: vec![MigrationDataMapping {
                    from: "/old/id".into(),
                    to: "/order/id".into(),
                }],
                defaults: vec![MigrationDataDefault {
                    to: "/risk/level".into(),
                    value: json!("unknown"),
                }],
            }),
        );
        assert_ne!(
            source.artifact.digest.to_string(),
            DocumentHash::definition_hash(&source_document).expect("source workflow hash")
        );
        let mut view = execution_view(&source, &source_document);
        view.program = Some(ExecutionProgramRef::from_registration(&source, None));
        view.variables = from_value(json!({"old": {"id": "order-1"}})).expect("source variables");
        let now = Utc.timestamp_opt(1_800_000_000, 0).single().expect("time");
        let plan = MigrationPlan::build(&view, &target, &[], None, now, Duration::minutes(5))
            .expect("plan")
            .with_target_pins(view.pins.clone(), Vec::new())
            .expect("target pins");

        // Act
        let migrated = plan.apply_to(&view, &target, now);

        // Assert
        let migrated = migrated.expect("migrated execution");
        assert_eq!(migrated.revision, view.revision + 1);
        assert_eq!(
            migrated.definition_hash,
            DefinitionHash::new(
                DocumentHash::definition_hash(&target_document).expect("target workflow hash"),
            )
            .expect("target definition hash is valid")
        );
        assert_eq!(
            migrated.pins.definition.as_ref().map(|pin| pin.version),
            Some(target.version)
        );
        assert_eq!(migrated.definition.workflow, target_document.workflow);
        assert_eq!(
            migrated.variables,
            from_value::<JsonMap>(
                json!({"order": {"id": "order-1"}, "risk": {"level": "unknown"}})
            )
            .expect("target variables")
        );
        assert!(migrated.nodes.contains_key("work"));
    }

    #[test]
    fn migration_adds_target_operator_pins_for_a_waiting_execution() {
        // Arrange
        let source_document = document("mapping");
        let source = registration(&source_document, Version::new(1, 0, 0), None);
        let target_document = WorkflowDocument::from_test_value(&json!({
            "workflow": {"id": "orders", "entry": ["work"]},
            "nodes": [
                {"id": "work", "operation": "mapping"},
                {"id": "notify", "operation": "ACME.DATA:RUN"}
            ]
        }));
        let target = registration(&target_document, Version::new(2, 0, 0), None);
        let mut view = execution_view(&source, &source_document);
        view.status = WorkflowStatus::Running;
        view.nodes_mut()
            .get_mut("work")
            .expect("source node")
            .status = NodeStatus::Waiting;
        view.pins.operators.insert(
            "MAPPING".into(),
            OperatorPin::native(
                "MAPPING",
                "1",
                "sha256:0000000000000000000000000000000000000000000000000000000000000000",
                Default::default(),
                Default::default(),
                Default::default(),
                Default::default(),
                Default::default(),
            ),
        );
        let now = Utc.timestamp_opt(1_800_000_000, 0).single().expect("time");
        let mut target_pins = view.pins.clone();
        target_pins.operators.insert(
            "ACME.DATA:RUN".into(),
            OperatorPin::plugin(
                "ACME.DATA:RUN",
                "acme.data",
                "1",
                format!("sha256:{}", "1".repeat(64)),
                "wasm",
                Default::default(),
                Default::default(),
                Default::default(),
                Default::default(),
                Default::default(),
            ),
        );
        let plan = MigrationPlan::build(&view, &target, &[], None, now, Duration::minutes(5))
            .expect("plan")
            .with_target_pins(target_pins, Vec::new())
            .expect("target pins");

        // Act
        let migrated = plan
            .apply_to(&view, &target, now)
            .expect("migrated execution");

        // Assert
        assert!(
            migrated.pins.operators.contains_key("ACME.DATA:RUN"),
            "migration must pin the target-only operator before the next delivery"
        );
    }

    #[test]
    fn migration_plan_apply_rejects_expired_tampered_and_wrong_target_inputs() {
        // Arrange
        let source_document = document("mapping");
        let source = registration(&source_document, Version::new(1, 0, 0), None);
        let target_document = document("mapping");
        let target = registration(&target_document, Version::new(2, 0, 0), None);
        let wrong_target = registration(&target_document, Version::new(3, 0, 0), None);
        let view = execution_view(&source, &source_document);
        let now = Utc.timestamp_opt(1_800_000_000, 0).single().expect("time");
        let plan = MigrationPlan::build(&view, &target, &[], None, now, Duration::minutes(5))
            .expect("plan")
            .with_target_pins(view.pins.clone(), Vec::new())
            .expect("target pins");
        let mut tampered = plan.clone();
        tampered.steps[0].node.push_str("-changed");

        // Act
        let expired = plan.apply_to(&view, &target, plan.expires_at);
        let tampered = tampered.apply_to(&view, &target, now);
        let wrong_target = plan.apply_to(&view, &wrong_target, now);

        // Assert
        assert!(matches!(expired, Err(MigrationPlanningError::StalePlan)));
        assert!(matches!(tampered, Err(MigrationPlanningError::StalePlan)));
        assert!(matches!(
            wrong_target,
            Err(MigrationPlanningError::StalePlan)
        ));
    }

    #[test]
    fn migration_map_digest_ignores_mapping_order() {
        // Arrange
        let mut first = map();
        let mut second = map();
        first.nodes.push(MigrationNodeMapping {
            from: "prepare_v1".into(),
            to: "prepare_v2".into(),
        });
        second.nodes.push(MigrationNodeMapping {
            from: "prepare_v1".into(),
            to: "prepare_v2".into(),
        });
        first.nodes.reverse();

        // Act
        let first_digest = first.digest();
        let second_digest = second.digest();

        // Assert
        assert_eq!(
            first_digest.expect("first digest"),
            second_digest.expect("second digest")
        );
    }

    #[test]
    fn migration_map_rejects_unknown_fields_and_cycles() {
        // Arrange
        let unknown = serde_json::from_value::<MigrationMap>(json!({
            "format": MIGRATION_MAP_FORMAT,
            "nodes": [],
            "data": [],
            "defaults": [],
            "script": "not allowed"
        }));
        let mut cyclic = map();
        cyclic.nodes.push(MigrationNodeMapping {
            from: "validate_v2".into(),
            to: "validate_v1".into(),
        });

        // Act
        let cycle_result = cyclic.digest();

        // Assert
        assert!(unknown.is_err());
        assert_eq!(cycle_result, Err(MigrationMapError::NodeMappingCycle));
    }

    #[test]
    fn migration_map_enforces_byte_and_entry_limits_and_registered_node_references() {
        // Arrange
        let source = document("mapping");
        let destination = document("mapping");
        let oversized = MigrationMap {
            format: MIGRATION_MAP_FORMAT.into(),
            nodes: Vec::new(),
            data: vec![MigrationDataMapping {
                from: format!("/{}", "x".repeat(MAX_MIGRATION_MAP_BYTES)),
                to: "/x".into(),
            }],
            defaults: Vec::new(),
        };
        let too_many_entries = MigrationMap {
            format: MIGRATION_MAP_FORMAT.into(),
            nodes: (0..=MAX_MIGRATION_MAP_ENTRIES)
                .map(|index| MigrationNodeMapping {
                    from: format!("source_{index}"),
                    to: format!("destination_{index}"),
                })
                .collect(),
            data: Vec::new(),
            defaults: Vec::new(),
        };
        let mut missing_source = map();
        missing_source.nodes[0].from = "missing_source".into();
        let mut missing_destination = map();
        missing_destination.nodes[0].to = "missing_destination".into();

        // Act
        let size_result = oversized.digest();
        let entry_result = too_many_entries.digest();
        let source_result = missing_source.validate_source(&source);
        let destination_result = missing_destination.validate_destination(&destination);

        // Assert
        assert_eq!(size_result, Err(MigrationMapError::TooLarge));
        assert_eq!(entry_result, Err(MigrationMapError::TooManyEntries));
        assert_eq!(source_result, Err(MigrationMapError::MissingSourceNode));
        assert_eq!(
            destination_result,
            Err(MigrationMapError::MissingDestinationNode)
        );
    }

    #[test]
    fn migration_map_reports_missing_source_values_without_exposing_them() {
        // Arrange
        let migration_map = map();
        let source_data = json!({});

        // Act
        let required = migration_map.required_values(&source_data);

        // Assert
        assert_eq!(required.expect("required paths"), vec!["/order/id"]);
    }

    #[test]
    fn migration_planner_is_read_only_and_pins_the_registered_versions() {
        // Arrange
        let source_document = document("mapping");
        let source = registration(&source_document, Version::new(1, 0, 0), None);
        let target = registration(&document("mapping"), Version::new(2, 0, 0), None);
        let mut view = execution_view(&source, &source_document);
        Arc::make_mut(&mut view.event).insert("password".into(), json!("do-not-return"));
        let before = serde_json::to_value(&view).expect("snapshot serialization");

        // Act
        let result = plan(&view, &target, &[], None);

        // Assert
        let plan = result.expect("migration plan");
        assert_eq!(plan.class, MigrationPlanStatus::Compatible);
        assert_eq!(plan.revision, 8);
        assert_eq!(plan.source.version, "1.0.0");
        assert_eq!(plan.target.version, "2.0.0");
        assert!(
            !serde_json::to_string(&plan)
                .expect("plan serialization")
                .contains("do-not-return")
        );
        assert_eq!(
            serde_json::to_value(&view).expect("snapshot after plan"),
            before
        );
    }

    #[test]
    fn migration_planner_rejects_oversized_execution_without_truncation() {
        // Arrange
        let source_document = document("mapping");
        let source = registration(&source_document, Version::new(1, 0, 0), None);
        let target = registration(&document("mapping"), Version::new(2, 0, 0), None);
        let mut view = execution_view(&source, &source_document);
        Arc::make_mut(&mut view.event).insert(
            "large".into(),
            Value::String("x".repeat(MAX_MIGRATION_INPUT_BYTES)),
        );

        // Act
        let result = plan(&view, &target, &[], None);

        // Assert
        assert_eq!(result, Err(MigrationPlanningError::TooLarge));
    }

    #[test]
    fn migration_plans_match_golden_fixtures() {
        // Arrange
        let source_document = document("mapping");
        let source = registration(&source_document, Version::new(1, 0, 0), None);
        let view = execution_view(&source, &source_document);
        let compatible_target = registration(&document("mapping"), Version::new(2, 0, 0), None);
        let transformed_target = registration(
            &document("task"),
            Version::new(2, 0, 0),
            Some(MigrationMap {
                format: MIGRATION_MAP_FORMAT.into(),
                nodes: vec![MigrationNodeMapping {
                    from: "work".into(),
                    to: "work".into(),
                }],
                data: Vec::new(),
                defaults: Vec::new(),
            }),
        );
        let blocked_target = registration(&document("task"), Version::new(2, 0, 0), None);

        // Act
        let fixtures = json!({
            "compatible": plan(&view, &compatible_target, &[], None).expect("compatible plan"),
            "requires_transform": plan(&view, &transformed_target, &[], None)
                .expect("transform plan"),
            "blocked": plan(&view, &blocked_target, &[], None).expect("blocked plan"),
            "stale": match plan(
                &view,
                &transformed_target,
                &[],
                Some("sha256:0000000000000000000000000000000000000000000000000000000000000000"),
            ) {
                Err(MigrationPlanningError::StaleTransform) => json!({"error": "stale_transform"}),
                other => panic!("expected stale plan error, got {other:?}"),
            },
        });
        let expected: Value = serde_json::from_str(include_str!("migration_plan_golden.json"))
            .expect("migration plan golden fixture");
        assert_eq!(fixtures, expected);
    }

    #[test]
    fn unsupported_workflow_program_returns_not_migratable_reason() {
        // Arrange
        let source_document = document("mapping");
        let source = registration(&source_document, Version::new(1, 0, 0), None);
        let target = registration(&document("mapping"), Version::new(2, 0, 0), None);
        let mut view = execution_view(&source, &source_document);
        view.program = Some(ExecutionProgramRef {
            owner_key: "code".into(),
            workflow_revision: source.artifact.digest.to_string(),
            protocol: None,
        });

        // Act
        let result = plan(&view, &target, &[], None);

        // Assert
        let plan = result.expect("unsupported formats still return an explanatory plan");
        assert_eq!(plan.class, MigrationPlanStatus::Blocked);
        assert_eq!(plan.steps[0].class, MigrationPlanClass::NotMigratable);
        assert_eq!(plan.steps[0].code, "workflow_format_not_supported");
        assert_eq!(plan.blockers[0].code, "workflow_format_not_supported");
    }

    #[test]
    fn terminal_unpinned_and_unvalidated_migration_sources_are_unavailable() {
        // Arrange
        let source_document = document("mapping");
        let source = registration(&source_document, Version::new(1, 0, 0), None);
        let target = registration(&document("mapping"), Version::new(2, 0, 0), None);
        let mut terminal = execution_view(&source, &source_document);
        terminal.status = WorkflowStatus::Succeeded;
        let mut unpinned = execution_view(&source, &source_document);
        unpinned.pins.definition = None;
        let mut staged_target = target.clone();
        staged_target.lifecycle = DefinitionLifecycle::Staged;
        let active = execution_view(&source, &source_document);

        // Act
        let terminal_result = plan(&terminal, &target, &[], None);
        let unpinned_result = plan(&unpinned, &target, &[], None);
        let staged_result = plan(&active, &staged_target, &[], None);

        // Assert
        assert_eq!(terminal_result, Err(MigrationPlanningError::NotAvailable));
        assert_eq!(unpinned_result, Err(MigrationPlanningError::NotAvailable));
        assert_eq!(
            staged_result,
            Err(MigrationPlanningError::TargetNotAvailable)
        );
    }

    #[test]
    fn active_activation_blocks_the_plan_until_its_matching_claim_expires() {
        // Arrange
        let source_document = document("mapping");
        let source = registration(&source_document, Version::new(1, 0, 0), None);
        let target = registration(&document("mapping"), Version::new(2, 0, 0), None);
        let mut view = execution_view(&source, &source_document);
        view.pending_invocations
            .insert("work".into(), "pending-invocation".into());
        let expires_at = Utc
            .timestamp_opt(1_800_000_060, 0)
            .single()
            .expect("expiry");
        let claim = NodeClaim {
            execution: view.execution.clone(),
            node: "work".into(),
            invocation_id: "pending-invocation".into(),
            generation: 0,
            owner_id: "worker-1".into(),
            engine_instance_id: None,
            engine_epoch: None,
            fencing_token: FencingToken(1),
            expires_at,
        };

        // Act
        let result = plan(&view, &target, &[claim], None);

        // Assert
        let plan = result.expect("blocked plan");
        assert_eq!(plan.class, MigrationPlanStatus::Blocked);
        assert_eq!(plan.blockers[0].code, "active_lease");
        assert_eq!(plan.blockers[0].unblocks_at, Some(expires_at));
        assert_eq!(plan.activations[0].lease_expires_at, Some(expires_at));
    }

    #[test]
    fn unclaimed_pending_activation_does_not_block_a_migration_plan() {
        // Arrange
        let source_document = document("mapping");
        let source = registration(&source_document, Version::new(1, 0, 0), None);
        let target = registration(&document("mapping"), Version::new(2, 0, 0), None);
        let mut view = execution_view(&source, &source_document);
        view.pending_invocations
            .insert("work".into(), "pending-invocation".into());

        // Act
        let plan = plan(&view, &target, &[], None).expect("unclaimed plan");

        // Assert
        assert_eq!(plan.class, MigrationPlanStatus::Compatible);
        assert_eq!(plan.activations.len(), 1);
        assert_eq!(plan.activations[0].node, "work");
        assert_eq!(plan.activations[0].lease_expires_at, None);
        assert!(plan.blockers.is_empty());
    }

    #[test]
    fn unchanged_event_wait_and_timer_preserve_correlation_deadline_and_state_read_only() {
        // Arrange
        let source_document = WorkflowDocument::from_test_value(&json!({
            "workflow": {"id": "orders", "entry": ["work"]},
            "nodes": [
                {"id": "work", "operation": "mapping"},
                {"id": "timer", "operation": "mapping"}
            ]
        }));
        let source = registration(&source_document, Version::new(1, 0, 0), None);
        let target = registration(&source_document, Version::new(2, 0, 0), None);
        let mut view = execution_view(&source, &source_document);
        let event_deadline = Utc
            .timestamp_opt(1_800_000_030, 0)
            .single()
            .expect("event deadline");
        let timer_deadline = Utc
            .timestamp_opt(1_800_000_060, 0)
            .single()
            .expect("timer deadline");
        let event_correlation_digest = SubscriptionKind::correlation_digest("order-42");
        view.state.insert(
            STATE_SUBSCRIPTIONS.into(),
            json!([
                {
                    "node": "work",
                    "invocationId": "event-wait",
                    "kind": {
                        "type": "event",
                        "event_name": "order.approved",
                        "correlation_digest": event_correlation_digest
                    },
                    "registeredAt": "2027-01-15T08:00:00Z",
                    "expiresAt": event_deadline,
                    "state": "pending",
                    "registration": {
                        "kind": "event",
                        "event_name": "order.approved",
                        "correlationKey": "order-42"
                    }
                },
                {
                    "node": "timer",
                    "invocationId": "timer-wait",
                    "kind": {"type": "timer"},
                    "registeredAt": "2027-01-15T08:00:00Z",
                    "expiresAt": timer_deadline,
                    "state": "pending"
                }
            ]),
        );
        let before = serde_json::to_value(&view).expect("snapshot before planning");

        // Act
        let result = plan(&view, &target, &[], None);

        // Assert
        let plan = result.expect("preservable subscriptions");
        assert_eq!(plan.waits.len(), 1);
        assert_eq!(plan.waits[0].kind, "event");
        assert!(plan.waits[0].preserved);
        assert_eq!(plan.waits[0].deadline, Some(event_deadline));
        assert_eq!(plan.timers.len(), 1);
        assert!(plan.timers[0].preserved);
        assert_eq!(plan.timers[0].deadline, Some(timer_deadline));
        let serialized = serde_json::to_string(&plan).expect("plan serialization");
        assert!(!serialized.contains("order-42"));
        assert!(!serialized.contains(&event_correlation_digest));
        assert_eq!(
            serde_json::to_value(view).expect("snapshot after planning"),
            before
        );
    }

    #[test]
    fn completed_semantic_change_blocks_and_transform_digest_mismatch_is_stale() {
        // Arrange
        let source_document = document("mapping");
        let source = registration(&source_document, Version::new(1, 0, 0), None);
        let target_document = document("task");
        let untransformed_target = registration(&target_document, Version::new(2, 0, 0), None);
        let target_map = MigrationMap {
            format: MIGRATION_MAP_FORMAT.into(),
            nodes: vec![MigrationNodeMapping {
                from: "work".into(),
                to: "work".into(),
            }],
            data: Vec::new(),
            defaults: Vec::new(),
        };
        let transformed_target =
            registration(&target_document, Version::new(2, 0, 0), Some(target_map));
        let view = execution_view(&source, &source_document);
        let wrong_digest =
            "sha256:0000000000000000000000000000000000000000000000000000000000000000";

        // Act
        let blocked = plan(&view, &untransformed_target, &[], None);
        let stale = plan(&view, &transformed_target, &[], Some(wrong_digest));

        // Assert
        let blocked = blocked.expect("migration blockers are returned in the plan");
        assert_eq!(blocked.class, MigrationPlanStatus::Blocked);
        assert_eq!(blocked.blockers[0].code, "completed_node_changed");
        assert_eq!(stale, Err(MigrationPlanningError::StaleTransform));
    }

    #[test]
    fn identity_node_mappings_are_valid_but_overlapping_data_destinations_are_rejected() {
        // Arrange
        let mut identity = map();
        identity.nodes = vec![MigrationNodeMapping {
            from: "validate_v1".into(),
            to: "validate_v1".into(),
        }];
        let mut overlapping = map();
        overlapping.data.push(MigrationDataMapping {
            from: "/order/number".into(),
            to: "/order".into(),
        });

        // Act
        let identity_result = identity.digest();
        let overlap_result = overlapping.digest();

        // Assert
        assert!(identity_result.is_ok());
        assert_eq!(
            overlap_result,
            Err(MigrationMapError::InvalidDestinationShape)
        );
    }
}
