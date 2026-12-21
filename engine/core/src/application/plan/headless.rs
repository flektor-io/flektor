use crate::domain::utils::JsonMap;
use crate::domain::workflow::NodeStatus;
use crate::plan::{Planner, StatusCounts};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::error::Error;
use std::fmt::{Display, Formatter, Result as FmtResult};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlannerNodeInspection {
    pub name: String,
    pub node_type: String,
    pub status: NodeStatus,
    pub compensation_only: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlannerInspection {
    pub definition_hash: String,
    pub workflow_status: String,
    pub counts: StatusCounts,
    pub nodes: Vec<PlannerNodeInspection>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PartialExecutionLimits {
    pub max_steps: usize,
    pub max_output_bytes: usize,
}

impl Default for PartialExecutionLimits {
    fn default() -> Self {
        Self {
            max_steps: 100,
            max_output_bytes: 16 * 1024 * 1024,
        }
    }
}

impl PartialExecutionLimits {
    pub fn validate(&self) -> Result<(), PartialExecutionError> {
        if self.max_steps == 0 {
            return Err(PartialExecutionError::InvalidLimit("maxSteps"));
        }
        if self.max_output_bytes == 0 {
            return Err(PartialExecutionError::InvalidLimit("maxOutputBytes"));
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PartialTransition {
    pub node: String,
    #[serde(default)]
    pub output: JsonMap,
    pub error: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum PartialStopReason {
    Completed,
    StepLimit,
    OutputLimit,
    InputExhausted,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PartialExecutionResult {
    pub steps: usize,
    pub stop_reason: PartialStopReason,
    pub inspection: PlannerInspection,
    pub outputs: BTreeMap<String, JsonMap>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PartialExecutionError {
    InvalidLimit(&'static str),
    Planner(String),
    OutputLimit,
}

impl Display for PartialExecutionError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        match self {
            Self::InvalidLimit(field) => write!(formatter, "{field} must be greater than zero"),
            Self::Planner(message) => formatter.write_str(message),
            Self::OutputLimit => formatter.write_str("partial execution output limit exceeded"),
        }
    }
}

impl Error for PartialExecutionError {}

pub struct HeadlessExecutor;

impl HeadlessExecutor {
    pub fn inspect_planner(
        planner: &Planner,
        definition_hash: impl Into<String>,
    ) -> PlannerInspection {
        let mut nodes = planner
            .nodes()
            .iter()
            .map(|node| PlannerNodeInspection {
                name: node.spec.id.clone(),
                node_type: node.spec.operation.to_string(),
                status: planner.status(&node.spec.id).unwrap_or(NodeStatus::Pending),
                compensation_only: planner.is_compensation_only(&node.spec.id),
            })
            .collect::<Vec<_>>();
        nodes.sort_by(|left, right| left.name.cmp(&right.name));
        PlannerInspection {
            definition_hash: definition_hash.into(),
            workflow_status: planner.workflow_status_public().to_string(),
            counts: planner.status_counts(),
            nodes,
        }
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "The published API signature takes ownership"
    )]
    pub fn execute_partial(
        planner: &mut Planner,
        definition_hash: impl Into<String>,
        transitions: &[PartialTransition],
        limits: PartialExecutionLimits,
    ) -> Result<PartialExecutionResult, PartialExecutionError> {
        limits.validate()?;
        let definition_hash = definition_hash.into();
        let _ = planner.initial_scheduled();
        let mut steps = 0;
        for transition in transitions {
            if steps >= limits.max_steps {
                return Ok(Self::result(
                    planner,
                    definition_hash,
                    steps,
                    PartialStopReason::StepLimit,
                ));
            }
            if planner.status(&transition.node) != Some(NodeStatus::Running) {
                let _ = planner.plan_pending();
            }
            if planner.status(&transition.node) != Some(NodeStatus::Running) {
                return Err(PartialExecutionError::Planner(format!(
                    "node {} is not runnable",
                    transition.node
                )));
            }
            planner
                .complete_scheduled_with_hold(
                    &transition.node,
                    transition.output.clone(),
                    transition.error.as_deref(),
                )
                .map_err(|error| PartialExecutionError::Planner(error.to_string()))?;
            steps += 1;
            let bytes = serde_json::to_vec(&planner.outputs())
                .map_err(|error| PartialExecutionError::Planner(error.to_string()))?;
            if bytes.len() > limits.max_output_bytes {
                return Err(PartialExecutionError::OutputLimit);
            }
            if planner.workflow_status_public().is_terminal() {
                return Ok(Self::result(
                    planner,
                    definition_hash,
                    steps,
                    PartialStopReason::Completed,
                ));
            }
        }
        Ok(Self::result(
            planner,
            definition_hash,
            steps,
            PartialStopReason::InputExhausted,
        ))
    }

    fn result(
        planner: &Planner,
        definition_hash: String,
        steps: usize,
        stop_reason: PartialStopReason,
    ) -> PartialExecutionResult {
        PartialExecutionResult {
            steps,
            stop_reason,
            inspection: Self::inspect_planner(planner, definition_hash),
            outputs: planner.outputs().into_iter().collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::workflow::{NodeStatus, WorkflowDocument};
    use crate::plan::headless::{
        HeadlessExecutor, PartialExecutionError, PartialExecutionLimits, PartialStopReason,
        PartialTransition,
    };
    use crate::{plan::Planner, validate::ValidatedDocument};
    use serde_json::{Map, json};

    fn planner() -> Planner {
        let document: WorkflowDocument = serde_json::from_value(json!({
            "api_version": "1.0.0",
            "workflow": {
                "id": "partial",
                "entry": [
                    "start"
                ]
            },
            "nodes": [
                {
                    "id": "start",
                    "operation": "mapping",
                    "input": {}
                },
                {
                    "id": "finish",
                    "operation": "end",
                    "input": {}
                }
            ],
            "edges": [{"from": "start", "to": "finish"}]
        }))
        .expect("document");
        let validated = ValidatedDocument::try_from(document).expect("valid");
        Planner::new(&validated, Map::new(), Map::new()).expect("planner")
    }

    #[test]
    fn partial_execution_is_bounded_and_inspectable() {
        // Arrange
        let mut planner = planner();

        // Act
        let result = HeadlessExecutor::execute_partial(
            &mut planner,
            "definition",
            &[PartialTransition {
                node: "start".into(),
                output: [("ok".into(), json!(true))].into_iter().collect(),
                error: None,
            }],
            PartialExecutionLimits {
                max_steps: 1,
                max_output_bytes: 1024,
            },
        )
        .expect("partial execution");
        // Assert
        assert_eq!(result.steps, 1);
        assert_eq!(result.stop_reason, PartialStopReason::InputExhausted);
        assert_eq!(result.inspection.definition_hash, "definition");
        assert_eq!(result.inspection.nodes[1].status, NodeStatus::Succeeded);
    }

    #[test]
    fn partial_execution_rejects_invalid_limits_and_enforces_output_bounds() {
        // Arrange
        let mut invalid_limit_planner = planner();
        let mut output_limited_planner = planner();
        let empty_transitions: [PartialTransition; 0] = [];
        let large_output = [PartialTransition {
            node: "start".into(),
            output: [("large".into(), json!("xxxxxxxx"))].into_iter().collect(),
            error: None,
        }];

        // Act
        let invalid_limits = HeadlessExecutor::execute_partial(
            &mut invalid_limit_planner,
            "definition",
            &empty_transitions,
            PartialExecutionLimits {
                max_steps: 0,
                max_output_bytes: 1,
            },
        );
        let output_limit = HeadlessExecutor::execute_partial(
            &mut output_limited_planner,
            "definition",
            &large_output,
            PartialExecutionLimits {
                max_steps: 1,
                max_output_bytes: 1,
            },
        );

        // Assert
        assert_eq!(
            invalid_limits,
            Err(PartialExecutionError::InvalidLimit("maxSteps"))
        );
        let error = output_limit.expect_err("output must be bounded");
        assert_eq!(error, PartialExecutionError::OutputLimit);
    }

    #[test]
    fn partial_execution_is_deterministic_for_the_same_transition_vector() {
        // Arrange
        let transitions = [PartialTransition {
            node: "start".into(),
            output: [("ok".into(), json!(true))].into_iter().collect(),
            error: None,
        }];
        let mut left = planner();
        let mut right = planner();

        // Act
        let left = HeadlessExecutor::execute_partial(
            &mut left,
            "definition",
            &transitions,
            PartialExecutionLimits::default(),
        )
        .expect("left execution");
        let right = HeadlessExecutor::execute_partial(
            &mut right,
            "definition",
            &transitions,
            PartialExecutionLimits::default(),
        )
        .expect("right execution");

        // Assert
        assert_eq!(left, right);
    }
}
