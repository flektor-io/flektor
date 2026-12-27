use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use std::slice::from_ref as SliceFromRef;

use crate::domain::context::ExecutionRef;
use crate::domain::error::{CoreError, FailureBehavior};
use crate::domain::state::{NodeState, TimelineEntry};
use crate::domain::utils::{Component, redact_text};
use crate::domain::workflow::EventKind;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Ord, PartialOrd, Serialize, Deserialize)]
#[serde(rename_all = "PascalCase")]
pub enum IncidentType {
    RetryExhausted,
    Suspended,
    Failed,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum IncidentState {
    #[default]
    Open,
    Resolved,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Incident {
    pub incident_id: u64,
    pub execution_id: String,
    pub r#type: IncidentType,
    pub node_id: String,
    pub activity: String,
    pub invocation_id: String,
    pub state: IncidentState,
    pub message: String,
    pub first_transition_id: u64,
    pub last_transition_id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub resolved_at: Option<DateTime<Utc>>,
}

impl Incident {
    /// Validates the incidents of one execution, including that their keys and ids are unique.
    pub(crate) fn validate_all(
        incidents: &[Self],
        execution: &ExecutionRef,
    ) -> Result<(), CoreError> {
        let mut keys = BTreeSet::new();
        let mut ids = BTreeSet::new();
        for incident in incidents {
            incident
                .validate()
                .map_err(|error| CoreError::InvalidCommand {
                    reason: error.into(),
                })?;
            if incident.execution_id.as_str() != execution.execution_id.as_ref() {
                return Err(CoreError::InvalidCommand {
                    reason: "incident execution_id does not match the snapshot".into(),
                });
            }
            if !keys.insert(incident.key()) {
                return Err(CoreError::InvalidCommand {
                    reason: "duplicate incident key in the snapshot".into(),
                });
            }
            if !ids.insert(incident.incident_id) {
                return Err(CoreError::InvalidCommand {
                    reason: "duplicate incident id in the snapshot".into(),
                });
            }
        }
        Ok(())
    }

    #[expect(
        clippy::unwrap_used,
        reason = "SHA-256 always provides at least eight bytes for the fixed-width incident identifier."
    )]
    pub fn incident_id(execution_id: &str, node_id: &str, r#type: IncidentType) -> u64 {
        let mut digest = Sha256::new();
        digest.update(b"flektor-incident-v1\0");
        for value in [execution_id, node_id, r#type.as_str()] {
            digest.update((value.len() as u64).to_be_bytes());
            digest.update(value.as_bytes());
        }
        u64::from_be_bytes(digest.finalize()[..8].try_into().unwrap()).max(1)
    }

    pub fn key(&self) -> (&str, IncidentType) {
        (&self.node_id, self.r#type)
    }

    pub fn validate(&self) -> Result<(), &'static str> {
        Component::validate(&self.execution_id, "execution_id")
            .map_err(|_| "incident execution_id is invalid")?;
        Component::validate(&self.node_id, "node_id").map_err(|_| "incident node_id is invalid")?;
        Component::validate(&self.activity, "activity")
            .map_err(|_| "incident activity is invalid")?;
        Component::validate(&self.invocation_id, "invocation_id")
            .map_err(|_| "incident invocation_id is invalid")?;
        if self.message.len() > 16 * 1024 {
            return Err("incident message exceeds the limit");
        }
        if self.first_transition_id > self.last_transition_id {
            return Err("incident transition range is invalid");
        }
        Ok(())
    }

    pub fn is_open(&self) -> bool {
        self.state == IncidentState::Open
    }

    pub fn resolve(&mut self, now: DateTime<Utc>) -> bool {
        if !self.is_open() {
            return false;
        }
        self.state = IncidentState::Resolved;
        self.resolved_at = Some(now);
        true
    }
}

impl IncidentType {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::RetryExhausted => "retry_exhausted",
            Self::Suspended => "suspended",
            Self::Failed => "failed",
        }
    }
}

pub fn reconcile(
    execution_id: &str,
    invocation_id: &str,
    timeline: &[TimelineEntry],
    nodes: &BTreeMap<String, NodeState>,
    existing: &[Incident],
    transition_id: u64,
) -> Result<Vec<Incident>, &'static str> {
    Component::validate(execution_id, "execution_id")
        .map_err(|_| "incident execution_id is invalid")?;
    let mut incidents = existing.to_vec();
    for incident in &incidents {
        incident.validate()?;
    }

    for entry in timeline {
        let Some(incident_type) = incident_type(entry, nodes) else {
            continue;
        };
        Component::validate(invocation_id, "invocation_id")
            .map_err(|_| "incident invocation_id is invalid")?;
        if entry.node_id.trim().is_empty() {
            continue;
        }
        let message = redact_text(message_for(entry));
        if let Some(incident) = incidents.iter_mut().find(|incident| {
            incident.execution_id == execution_id
                && incident.node_id == entry.node_id
                && incident.r#type == incident_type
        }) {
            if incident.last_transition_id < transition_id {
                incident.last_transition_id = transition_id;
                incident.message = message;
            }
            continue;
        }
        let activity = nodes
            .get(&entry.node_id)
            .map(|node| node.name.clone())
            .filter(|name| !name.trim().is_empty())
            .unwrap_or_else(|| entry.node_id.clone());
        let incident = Incident {
            incident_id: Incident::incident_id(execution_id, &entry.node_id, incident_type),
            execution_id: execution_id.to_owned(),
            r#type: incident_type,
            node_id: entry.node_id.clone(),
            activity,
            invocation_id: invocation_id.to_owned(),
            state: IncidentState::Open,
            message,
            first_transition_id: transition_id,
            last_transition_id: transition_id,
            resolved_at: None,
        };
        incident.validate()?;
        incidents.push(incident);
    }
    incidents.sort_by_key(|incident| (incident.node_id.clone(), incident.r#type));
    Ok(incidents)
}

pub fn derive_from_timeline(
    execution_id: &str,
    invocation_id: &str,
    timeline: &[TimelineEntry],
    nodes: &BTreeMap<String, NodeState>,
) -> Result<Vec<Incident>, &'static str> {
    let mut incidents = Vec::new();
    for (index, entry) in timeline.iter().enumerate() {
        incidents = reconcile(
            execution_id,
            invocation_id,
            SliceFromRef(entry),
            nodes,
            &incidents,
            (index as u64).saturating_add(1),
        )?;
    }
    Ok(incidents)
}

pub(crate) fn is_incident_candidate(entry: &TimelineEntry) -> bool {
    entry.failure.is_some()
        || entry
            .error
            .as_ref()
            .is_some_and(|error| error.behavior.is_some())
        || (entry.kind == EventKind::ExecutionSuspended && entry.cause.is_some())
}

fn incident_type(
    entry: &TimelineEntry,
    nodes: &BTreeMap<String, NodeState>,
) -> Option<IncidentType> {
    if !is_incident_candidate(entry) {
        return None;
    }
    let behavior = entry
        .failure
        .as_ref()
        .map(|failure| &failure.behavior)
        .or_else(|| {
            entry
                .error
                .as_ref()
                .and_then(|error| error.behavior.as_ref())
        });
    let attempts_exhausted = behavior.is_some_and(|behavior| {
        matches!(
            behavior,
            FailureBehavior::Pause { .. } | FailureBehavior::Fail
        ) && nodes
            .get(&entry.node_id)
            .is_some_and(|node| node.max_attempts > 0 && node.attempts >= node.max_attempts)
    });
    if attempts_exhausted {
        return Some(IncidentType::RetryExhausted);
    }
    if entry.kind == EventKind::ExecutionSuspended && entry.cause.is_some() {
        return Some(IncidentType::Suspended);
    }
    if matches!(
        behavior,
        Some(FailureBehavior::Fail | FailureBehavior::Terminate { .. })
    ) && matches!(
        entry.kind,
        EventKind::NodeFinished
            | EventKind::NodeFailedTerminal
            | EventKind::ErrorRaised
            | EventKind::ExecutionTerminated
    ) {
        return Some(IncidentType::Failed);
    }
    None
}

fn message_for(entry: &TimelineEntry) -> &str {
    entry
        .failure
        .as_ref()
        .map(|failure| failure.message.as_str())
        .or_else(|| entry.error.as_ref().map(|error| error.message.as_str()))
        .unwrap_or(&entry.error_message)
}

#[cfg(test)]
mod tests {
    use super::{incident_type, is_incident_candidate, reconcile};
    use crate::domain::error::{ErrorCode, FailureBehavior, NodeFailure};
    use crate::domain::state::{Incident, IncidentState, IncidentType, derive_from_timeline};
    use crate::domain::state::{NodeState, TimelineEntry};
    use crate::domain::workflow::{EventKind, SuspensionCause};
    use chrono::{TimeZone, Utc};
    use std::collections::BTreeMap;

    fn incident() -> Incident {
        Incident {
            incident_id: 7,
            execution_id: "execution".into(),
            r#type: IncidentType::RetryExhausted,
            node_id: "node".into(),
            activity: "mapping".into(),
            invocation_id: "invocation".into(),
            state: IncidentState::Open,
            message: "failed".into(),
            first_transition_id: 3,
            last_transition_id: 3,
            resolved_at: None,
        }
    }

    #[test]
    fn incidents_validate_and_resolve_once() {
        // Arrange
        let mut incident = incident();
        let now = Utc.with_ymd_and_hms(2026, 1, 2, 3, 4, 5).unwrap();

        // Act
        let valid = incident.validate();
        let resolved = incident.resolve(now);
        let duplicate = incident.resolve(now);

        // Assert
        assert_eq!(valid, Ok(()));
        assert!(resolved);
        assert!(!duplicate);
        assert_eq!(incident.state, IncidentState::Resolved);
        assert_eq!(incident.resolved_at, Some(now));
    }

    #[test]
    fn incidents_reject_invalid_transition_ranges_and_oversized_messages() {
        // Arrange
        let mut invalid_range = incident();
        invalid_range.first_transition_id = 8;
        let mut maximum_message = incident();
        maximum_message.message = "x".repeat(16 * 1024);
        let mut oversized = incident();
        oversized.message = "x".repeat(16 * 1024 + 1);

        // Act
        let range_result = invalid_range.validate();
        let maximum_result = maximum_message.validate();
        let message_result = oversized.validate();

        // Assert
        assert_eq!(range_result, Err("incident transition range is invalid"));
        assert_eq!(maximum_result, Ok(()));
        assert_eq!(message_result, Err("incident message exceeds the limit"));
    }

    #[test]
    fn retry_exhaustion_reconciles_once_for_pause_and_fail() {
        let mut nodes = BTreeMap::new();
        nodes.insert(
            "node".into(),
            NodeState {
                name: "mapping".into(),
                attempts: 3,
                max_attempts: 3,
                ..NodeState::default()
            },
        );
        let entries = [
            TimelineEntry {
                kind: EventKind::NodeFinished,
                node_id: "node".into(),
                failure: Some(NodeFailure::new(
                    ErrorCode::NodeFailed,
                    "password=hunter2",
                    FailureBehavior::Pause {
                        reason: "wait".into(),
                    },
                )),
                ..TimelineEntry::default()
            },
            TimelineEntry {
                kind: EventKind::NodeFailedTerminal,
                node_id: "node".into(),
                failure: Some(NodeFailure::new(
                    ErrorCode::NodeFailed,
                    "terminal",
                    FailureBehavior::Fail,
                )),
                ..TimelineEntry::default()
            },
        ];

        let incidents = reconcile("execution", "invocation", &entries, &nodes, &[], 4).unwrap();

        assert_eq!(
            incidents
                .iter()
                .map(|incident| incident.r#type)
                .collect::<Vec<_>>(),
            vec![IncidentType::RetryExhausted]
        );
        assert_eq!(incidents[0].activity, "mapping");
        assert!(!incidents[0].message.contains("hunter2"));
    }

    #[test]
    fn incident_candidates_require_failure_or_a_suspended_event_with_cause() {
        let cause = SuspensionCause::Debug {
            node_id: "node".into(),
            attempt: 1,
            resumed: false,
        };
        assert!(!is_incident_candidate(&TimelineEntry {
            kind: EventKind::NodeFinished,
            cause: Some(cause),
            ..TimelineEntry::default()
        }));
        assert!(!is_incident_candidate(&TimelineEntry {
            kind: EventKind::ExecutionSuspended,
            ..TimelineEntry::default()
        }));

        let suspended_failure = TimelineEntry {
            kind: EventKind::ExecutionSuspended,
            failure: Some(NodeFailure::new(
                ErrorCode::NodeFailed,
                "paused",
                FailureBehavior::Pause {
                    reason: "wait".into(),
                },
            )),
            ..TimelineEntry::default()
        };
        assert_eq!(incident_type(&suspended_failure, &BTreeMap::new()), None);
    }

    #[test]
    fn retry_exhaustion_requires_an_exhaustion_behavior_and_a_positive_limit() {
        let retry_nodes = BTreeMap::from([(
            "node".into(),
            NodeState {
                attempts: 3,
                max_attempts: 3,
                ..NodeState::default()
            },
        )]);
        let retry_behavior = TimelineEntry {
            kind: EventKind::NodeFinished,
            node_id: "node".into(),
            failure: Some(NodeFailure::new(
                ErrorCode::NodeFailed,
                "still retrying",
                FailureBehavior::Retry {
                    next_delay_ms: Some(10),
                },
            )),
            ..TimelineEntry::default()
        };
        assert_eq!(incident_type(&retry_behavior, &retry_nodes), None);

        let zero_limit_nodes = BTreeMap::from([(
            "node".into(),
            NodeState {
                attempts: 0,
                max_attempts: 0,
                ..NodeState::default()
            },
        )]);
        let fail_behavior = TimelineEntry {
            kind: EventKind::NodeFailedTerminal,
            node_id: "node".into(),
            failure: Some(NodeFailure::new(
                ErrorCode::NodeFailed,
                "failed",
                FailureBehavior::Fail,
            )),
            ..TimelineEntry::default()
        };
        assert_eq!(
            incident_type(&fail_behavior, &zero_limit_nodes),
            Some(IncidentType::Failed)
        );

        let failure_on_non_terminal_event = TimelineEntry {
            kind: EventKind::NodeStarted,
            failure: Some(NodeFailure::new(
                ErrorCode::NodeFailed,
                "not terminal",
                FailureBehavior::Fail,
            )),
            ..TimelineEntry::default()
        };
        let retry_on_terminal_event = TimelineEntry {
            kind: EventKind::NodeFailedTerminal,
            failure: Some(NodeFailure::new(
                ErrorCode::NodeFailed,
                "retrying",
                FailureBehavior::Retry {
                    next_delay_ms: Some(10),
                },
            )),
            ..TimelineEntry::default()
        };
        assert_eq!(
            incident_type(&failure_on_non_terminal_event, &BTreeMap::new()),
            None
        );
        assert_eq!(
            incident_type(&retry_on_terminal_event, &BTreeMap::new()),
            None
        );
    }

    #[test]
    fn reconciliation_keeps_execution_and_incident_type_in_the_deduplication_key() {
        let retry_nodes = BTreeMap::from([(
            "node".into(),
            NodeState {
                attempts: 3,
                max_attempts: 3,
                ..NodeState::default()
            },
        )]);
        let retry_entry = TimelineEntry {
            kind: EventKind::NodeFinished,
            node_id: "node".into(),
            failure: Some(NodeFailure::new(
                ErrorCode::NodeFailed,
                "retry exhausted",
                FailureBehavior::Pause {
                    reason: "wait".into(),
                },
            )),
            ..TimelineEntry::default()
        };
        let existing = [incident()];

        let different_execution = reconcile(
            "other-execution",
            "invocation",
            &[retry_entry],
            &retry_nodes,
            &existing,
            4,
        )
        .unwrap();
        let different_type = reconcile(
            "execution",
            "invocation",
            &[TimelineEntry {
                kind: EventKind::NodeFailedTerminal,
                node_id: "node".into(),
                failure: Some(NodeFailure::new(
                    ErrorCode::NodeFailed,
                    "terminal failure",
                    FailureBehavior::Fail,
                )),
                ..TimelineEntry::default()
            }],
            &BTreeMap::new(),
            &existing,
            4,
        )
        .unwrap();

        assert_eq!(different_execution.len(), 2);
        assert_eq!(different_type.len(), 2);
        assert!(
            different_type
                .iter()
                .any(|value| value.r#type == IncidentType::Failed)
        );
        assert!(
            different_type
                .iter()
                .any(|value| value.r#type == IncidentType::RetryExhausted)
        );
    }

    #[test]
    fn replaying_the_same_transition_does_not_replace_its_message() {
        let entry = |message: &str| TimelineEntry {
            kind: EventKind::NodeFailedTerminal,
            node_id: "node".into(),
            failure: Some(NodeFailure::new(
                ErrorCode::NodeFailed,
                message,
                FailureBehavior::Fail,
            )),
            ..TimelineEntry::default()
        };
        let first = reconcile(
            "execution",
            "invocation",
            &[entry("first")],
            &BTreeMap::new(),
            &[],
            4,
        )
        .unwrap();
        let replay = reconcile(
            "execution",
            "invocation",
            &[entry("password=second")],
            &BTreeMap::new(),
            &first,
            4,
        )
        .unwrap();

        assert_eq!(replay.len(), 1);
        assert_eq!(replay[0].message, "first");
        assert_eq!(replay[0].last_transition_id, 4);
    }

    #[test]
    fn suspension_and_replay_are_idempotent_and_preserve_resolution() {
        let nodes = BTreeMap::from([(
            "wait".into(),
            NodeState {
                name: "wait".into(),
                ..NodeState::default()
            },
        )]);
        let entries = [TimelineEntry {
            kind: EventKind::ExecutionSuspended,
            node_id: "wait".into(),
            cause: Some(SuspensionCause::Debug {
                node_id: "wait".into(),
                attempt: 1,
                resumed: false,
            }),
            ..TimelineEntry::default()
        }];
        let first = reconcile("execution", "invocation", &entries, &nodes, &[], 4).unwrap();
        let replay = reconcile("execution", "invocation", &entries, &nodes, &first, 4).unwrap();
        let mut resolved = replay.clone();
        assert!(resolved[0].resolve(Utc::now()));
        let advanced =
            reconcile("execution", "invocation", &entries, &nodes, &resolved, 5).unwrap();

        assert_eq!(first, replay);
        assert_eq!(advanced.len(), 1);
        assert_eq!(advanced[0].state, IncidentState::Resolved);
        assert_eq!(advanced[0].first_transition_id, 4);
        assert_eq!(advanced[0].last_transition_id, 5);
    }

    #[test]
    fn the_v1_upgrade_fixture_derives_the_v2_incident_set() {
        let fixture: serde_json::Value = serde_json::from_str(include_str!(
            "../../../../../contracts/1.0.0/fixtures/incident-upgrade.json"
        ))
        .unwrap();
        let timeline: Vec<TimelineEntry> =
            serde_json::from_value(fixture["timeline"].clone()).unwrap();
        let nodes: BTreeMap<String, NodeState> =
            serde_json::from_value(fixture["nodes"].clone()).unwrap();

        let incidents = derive_from_timeline(
            fixture["executionId"].as_str().unwrap(),
            fixture["invocationId"].as_str().unwrap(),
            &timeline,
            &nodes,
        )
        .unwrap();

        assert_eq!(
            serde_json::to_value(incidents).unwrap(),
            fixture["expectedIncidents"]
        );
    }
}
