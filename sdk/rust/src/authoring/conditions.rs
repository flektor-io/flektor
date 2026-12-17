#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
/// Reference to one workflow node for expression and dependency authoring.
pub struct NodeHandle {
    pub(super) builder: u64,
    pub(super) index: u32,
    pub(super) id: Arc<str>,
}

impl NodeHandle {
    /// Returns an expression that reads this node's output.
    pub fn output(&self) -> ValueExpr {
        ValueExpr::OutputRef {
            node: self.id.to_string(),
            path: Path::new(),
        }
    }

    /// Returns a condition that passes when this node succeeds.
    pub fn succeeded(&self) -> Condition {
        Condition::Status {
            builder: self.builder,
            id: Arc::clone(&self.id),
            status: StatusKind::Succeeded,
        }
    }

    /// Returns a condition that passes when this node fails.
    pub fn failed(&self) -> Condition {
        Condition::Status {
            builder: self.builder,
            id: Arc::clone(&self.id),
            status: StatusKind::Failed,
        }
    }

    /// Returns a condition that passes when this node is skipped.
    pub fn skipped(&self) -> Condition {
        Condition::Status {
            builder: self.builder,
            id: Arc::clone(&self.id),
            status: StatusKind::Skipped,
        }
    }

    /// Returns a condition that passes when this node times out.
    pub fn timed_out(&self) -> Condition {
        Condition::Status {
            builder: self.builder,
            id: Arc::clone(&self.id),
            status: StatusKind::TimedOut,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
/// Terminal outcome that can be used in a node condition.
pub enum StatusKind {
    /// The node completed successfully.
    Succeeded,
    /// The node failed.
    Failed,
    /// The node was skipped.
    Skipped,
    /// The node exceeded its timeout.
    TimedOut,
}

#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
/// Boolean condition over a node status or a group of child conditions.
pub enum Condition {
    /// Matches a node with the requested identifier and status.
    Status {
        /// Identity of the workflow builder that created the node handle.
        builder: u64,
        /// Node identifier whose status is evaluated.
        id: Arc<str>,
        /// Required terminal status for the condition to pass.
        status: StatusKind,
    },
    /// Condition that passes when every child condition passes.
    All(Vec<Condition>),
    /// Condition that passes when at least one child condition passes.
    Any(Vec<Condition>),
}

/// Creates a condition that requires every supplied child condition to pass.
pub fn all(conditions: Vec<Condition>) -> Condition {
    Condition::All(conditions)
}

/// Creates a condition that passes when any supplied child condition passes.
pub fn any(conditions: Vec<Condition>) -> Condition {
    Condition::Any(conditions)
}
pub(super) fn condition_to_endpoint(condition: &Condition) -> Endpoint {
    match condition {
        Condition::Status { id, status, .. } => Endpoint::Reference(NodeRef {
            node: id.to_string(),
            on: Some(match status {
                StatusKind::Succeeded => EdgeOutcome::Succeeded,
                StatusKind::Failed => EdgeOutcome::Failed,
                StatusKind::Skipped => EdgeOutcome::Skipped,
                StatusKind::TimedOut => EdgeOutcome::TimedOut,
            }),
            when: None,
            weight: None,
        }),
        Condition::All(children) => Endpoint::All(AllEndpoints {
            all: children.iter().map(condition_to_endpoint).collect(),
        }),
        Condition::Any(children) => Endpoint::Any(AnyEndpoints {
            any: children.iter().map(condition_to_endpoint).collect(),
            select: None,
        }),
    }
}
pub(super) fn condition_builder(condition: &Condition) -> Option<u64> {
    match condition {
        Condition::Status { builder, .. } => Some(*builder),
        Condition::All(children) => children.iter().find_map(condition_builder),
        Condition::Any(children) => children.iter().find_map(condition_builder),
    }
}
