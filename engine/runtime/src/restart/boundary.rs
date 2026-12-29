use serde::{Deserialize, Serialize};
use std::fmt::{Display, Formatter, Result as FmtResult};

use crate::contracts::ports::ExecutionEvent;
use crate::domain::error::CoreError;
use crate::domain::state::ExecutionView;
use crate::domain::state::STATE_SAGA;
use crate::domain::utils::Version;
use crate::domain::workflow::{NodeStatus, WorkflowStatus};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct JournalSequence(pub u64);

impl From<u64> for JournalSequence {
    fn from(value: u64) -> Self {
        Self(value)
    }
}

impl From<JournalSequence> for u64 {
    fn from(value: JournalSequence) -> Self {
        value.0
    }
}

impl Display for JournalSequence {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        write!(formatter, "{}", self.0)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JournalRange {
    pub first_sequence: JournalSequence,
    pub last_sequence: JournalSequence,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DurableSeed(pub u64);

impl From<u64> for DurableSeed {
    fn from(value: u64) -> Self {
        Self(value)
    }
}

impl From<DurableSeed> for u64 {
    fn from(value: DurableSeed) -> Self {
        value.0
    }
}

#[derive(Clone, Copy, Debug)]
pub struct BoundaryFacts {
    pub available_from: Option<u64>,
    pub current_semantics: Version,
    pub identity_active: bool,
    pub unconfirmed_effects: bool,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PrefixVerdict {
    Reusable {
        range: JournalRange,
        state: Box<ExecutionView>,
        seed: DurableSeed,
    },
    Rejected(PrefixRejection),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum PrefixRejection {
    NotTerminal { status: WorkflowStatus },
    JournalCompacted { available_from: u64, requested: u64 },
    SequenceOutOfRange { last: u64 },
    DanglingEffect { sequence: u64, node: String },
    UnconfirmedEffect { sequence: u64 },
    OpenSaga { sequence: u64 },
    OpenChild { child: String },
    SemanticsIncompatible { pinned: Version, current: Version },
    IdentityStillActive { execution_id: String },
}

impl Display for PrefixRejection {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        match self {
            Self::NotTerminal { status } => write!(formatter, "execution is {status}"),
            Self::JournalCompacted {
                available_from,
                requested,
            } => write!(
                formatter,
                "sequence {requested} is below the retained range, available from {available_from}"
            ),
            Self::SequenceOutOfRange { last } => {
                write!(formatter, "journal prefix ends at sequence {last}")
            }
            Self::DanglingEffect { sequence, node } => write!(
                formatter,
                "node {node} is incomplete at sequence {sequence}"
            ),
            Self::UnconfirmedEffect { sequence } => write!(
                formatter,
                "sequence {sequence} published an effect without persisted confirmation"
            ),
            Self::OpenSaga { sequence } => write!(
                formatter,
                "sequence {sequence} leaves a saga partially compensated"
            ),
            Self::OpenChild { child } => {
                write!(formatter, "child {child} outlives the prefix")
            }
            Self::SemanticsIncompatible { pinned, current } => write!(
                formatter,
                "semantics {pinned} are incompatible with {current}"
            ),
            Self::IdentityStillActive { execution_id } => write!(
                formatter,
                "execution identity {execution_id} is still active"
            ),
        }
    }
}

impl From<PrefixRejection> for CoreError {
    fn from(rejection: PrefixRejection) -> Self {
        let reason = rejection.to_string();
        match rejection {
            PrefixRejection::NotTerminal { status } => CoreError::RestartNotTerminal {
                status: status.to_string(),
            },
            PrefixRejection::JournalCompacted {
                available_from,
                requested,
            } => CoreError::JournalRangeUnavailable {
                requested,
                available_from,
            },
            PrefixRejection::SequenceOutOfRange { last } => CoreError::JournalBoundaryInvalid {
                sequence: last,
                reason,
            },
            PrefixRejection::DanglingEffect { sequence, node } => {
                CoreError::DanglingEffect { sequence, node }
            }
            PrefixRejection::UnconfirmedEffect { sequence }
            | PrefixRejection::OpenSaga { sequence } => {
                CoreError::JournalBoundaryInvalid { sequence, reason }
            }
            PrefixRejection::OpenChild { .. } => CoreError::JournalBoundaryInvalid {
                sequence: 0,
                reason,
            },
            PrefixRejection::SemanticsIncompatible { current, .. } => {
                CoreError::CapabilityIncompatible {
                    capability: "engine.semantics".into(),
                    reason: format!("{reason} (current {current})"),
                }
            }
            PrefixRejection::IdentityStillActive { execution_id } => {
                CoreError::RestartIdentityConflict { execution_id }
            }
        }
    }
}

pub fn validate_prefix(
    events: &[ExecutionEvent],
    original: &ExecutionView,
    up_to_sequence: JournalSequence,
    facts: BoundaryFacts,
) -> PrefixVerdict {
    let requested = up_to_sequence.0;

    if !original.status.is_terminal() {
        return PrefixVerdict::Rejected(PrefixRejection::NotTerminal {
            status: original.status,
        });
    }
    if let Some(available_from) = facts.available_from
        && available_from > 0
        && requested < available_from
    {
        return PrefixVerdict::Rejected(PrefixRejection::JournalCompacted {
            available_from,
            requested,
        });
    }
    let Some(last) = events.last().map(|event| event.sequence) else {
        return PrefixVerdict::Rejected(PrefixRejection::SequenceOutOfRange { last: 0 });
    };
    if requested > last {
        return PrefixVerdict::Rejected(PrefixRejection::SequenceOutOfRange { last });
    }
    if original.engine_semantics != facts.current_semantics {
        return PrefixVerdict::Rejected(PrefixRejection::SemanticsIncompatible {
            pinned: original.engine_semantics,
            current: facts.current_semantics,
        });
    }
    if facts.identity_active {
        return PrefixVerdict::Rejected(PrefixRejection::IdentityStillActive {
            execution_id: original.execution.execution_id.to_string(),
        });
    }

    let Some(prefix) = events.iter().find(|event| event.sequence == requested) else {
        return PrefixVerdict::Rejected(PrefixRejection::SequenceOutOfRange { last });
    };

    if let Some((node, _)) = prefix
        .after
        .nodes
        .iter()
        .find(|(_, state)| matches!(state.status, NodeStatus::Running | NodeStatus::Waiting))
    {
        return PrefixVerdict::Rejected(PrefixRejection::DanglingEffect {
            sequence: requested,
            node: node.clone(),
        });
    }
    if facts.unconfirmed_effects {
        return PrefixVerdict::Rejected(PrefixRejection::UnconfirmedEffect {
            sequence: requested,
        });
    }
    if has_open_saga(&prefix.after) {
        return PrefixVerdict::Rejected(PrefixRejection::OpenSaga {
            sequence: requested,
        });
    }

    if let Some((invocation, _)) = prefix.after.pending_invocations.first_key_value() {
        return PrefixVerdict::Rejected(PrefixRejection::OpenChild {
            child: invocation.clone(),
        });
    }
    PrefixVerdict::Reusable {
        range: JournalRange {
            first_sequence: JournalSequence(events.first().map_or(0, |event| event.sequence)),
            last_sequence: up_to_sequence,
        },
        seed: DurableSeed(prefix.after.durable_random_seed()),
        state: Box::new((*prefix.after).clone()),
    }
}

fn has_open_saga(view: &ExecutionView) -> bool {
    view.state
        .get(STATE_SAGA)
        .and_then(|saga| saga.get("stack"))
        .and_then(|stack| stack.as_array())
        .is_some_and(|stack| !stack.is_empty())
}
