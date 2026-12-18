use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SagaOp {
    Push {
        node: String,
        compensate_with: String,
    },
    MarkCompensating {
        node: String,
    },
    MarkCompensated {
        node: String,
    },
    MarkFailed {
        node: String,
        error: String,
    },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum StepState {
    #[default]
    Pending,
    Compensating,
    Compensated,
    Failed,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CompensationStep {
    pub node: String,
    pub compensate_with: String,
    pub completed_at: DateTime<Utc>,
    #[serde(default)]
    pub state: StepState,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub error: String,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct SagaStack {
    steps: Vec<CompensationStep>,
}

impl SagaStack {
    pub fn is_empty(&self) -> bool {
        self.steps.is_empty()
    }

    pub fn len(&self) -> usize {
        self.steps.len()
    }

    pub fn steps(&self) -> &[CompensationStep] {
        &self.steps
    }

    pub fn step(&self, node: &str) -> Option<&CompensationStep> {
        self.steps.iter().find(|step| step.node == node)
    }

    pub fn discard(&mut self, node: &str) -> bool {
        let before = self.steps.len();
        self.steps.retain(|step| step.node != node);
        self.steps.len() != before
    }

    pub fn push(&mut self, node: String, compensate_with: String, completed_at: DateTime<Utc>) {
        if self.steps.iter().any(|step| step.node == node) {
            return;
        }
        self.steps.push(CompensationStep {
            node,
            compensate_with,
            completed_at,
            state: StepState::Pending,
            error: String::new(),
        });
    }

    pub fn next_pending(&self) -> Option<&CompensationStep> {
        for step in self.steps.iter().rev() {
            match step.state {
                StepState::Compensated => continue,
                StepState::Pending => return Some(step),
                StepState::Compensating | StepState::Failed => return None,
            }
        }
        None
    }

    pub fn any_failed(&self) -> bool {
        self.steps
            .iter()
            .any(|step| step.state == StepState::Failed)
    }

    pub fn is_fully_compensated(&self) -> bool {
        !self.steps.is_empty()
            && self
                .steps
                .iter()
                .all(|step| step.state == StepState::Compensated)
    }

    pub fn resume(&mut self) -> bool {
        let mut resumed = false;
        for step in &mut self.steps {
            if step.state == StepState::Failed {
                step.state = StepState::Pending;
                step.error.clear();
                resumed = true;
            }
        }
        resumed
    }

    pub fn apply(&mut self, ops: &[SagaOp], at: DateTime<Utc>) {
        for op in ops {
            match op {
                SagaOp::Push {
                    node,
                    compensate_with,
                } => self.push(node.clone(), compensate_with.clone(), at),
                SagaOp::MarkCompensating { node } => {
                    self.set_state(node, StepState::Compensating, String::new());
                }
                SagaOp::MarkCompensated { node } => {
                    self.set_state(node, StepState::Compensated, String::new());
                }
                SagaOp::MarkFailed { node, error } => {
                    self.set_state(node, StepState::Failed, error.clone());
                }
            }
        }
    }

    fn set_state(&mut self, node: &str, state: StepState, error: String) {
        if let Some(step) = self.steps.iter_mut().find(|step| step.node == node) {
            step.state = state;
            step.error = error;
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::state::{DateTime, SagaOp, SagaStack, StepState, Utc};
    use chrono::TimeZone;

    fn at(second: i64) -> DateTime<Utc> {
        Utc.timestamp_opt(second, 0).single().expect("timestamp")
    }

    fn stack_of(count: usize) -> SagaStack {
        let mut stack = SagaStack::default();
        for i in 1..=count {
            stack.push(format!("step{i}"), format!("undo{i}"), at(i as i64));
        }
        stack
    }

    #[test]
    fn applying_a_push_operation_adds_the_step_to_the_stack() {
        // Arrange
        let mut stack = SagaStack::default();
        let ops = vec![SagaOp::Push {
            node: "charge".into(),
            compensate_with: "refund".into(),
        }];

        // Act
        stack.apply(&ops, at(1));

        // Assert
        let mut expected = SagaStack::default();
        expected.push("charge".into(), "refund".into(), at(1));
        assert_eq!(stack, expected);
    }

    #[test]
    fn the_stack_unwinds_in_strict_reverse_order() {
        // Arrange
        let mut stack = stack_of(5);
        let mut seen = Vec::new();

        // Act
        while let Some(step) = stack.next_pending() {
            let name = step.node.clone();
            seen.push(name.clone());
            stack.apply(&[SagaOp::MarkCompensated { node: name }], at(99));
        }

        // Assert
        assert_eq!(seen, ["step5", "step4", "step3", "step2", "step1"]);
        assert!(stack.is_fully_compensated());
        assert!(!stack.any_failed());
    }

    #[test]
    fn a_failed_step_halts_the_unwind_and_preserves_the_rest() {
        // Arrange
        let mut stack = stack_of(5);
        for name in ["step5", "step4"] {
            stack.apply(&[SagaOp::MarkCompensated { node: name.into() }], at(99));
        }
        stack.apply(
            &[SagaOp::MarkFailed {
                node: "step3".into(),
                error: "refund endpoint 500".into(),
            }],
            at(99),
        );

        // Act

        assert_eq!(stack.next_pending(), None, "el fallo detiene el desapilado");

        // Assert
        assert!(stack.any_failed());
        assert!(!stack.is_fully_compensated());
        for name in ["step1", "step2"] {
            assert_eq!(stack.step(name).map(|s| s.state), Some(StepState::Pending));
        }
        assert_eq!(
            stack.step("step3").map(|s| s.error.as_str()),
            Some("refund endpoint 500")
        );
    }

    #[test]
    fn resume_puts_a_failed_step_back_in_the_queue() {
        // Arrange
        let mut stack = stack_of(3);

        // Act
        stack.apply(
            &[SagaOp::MarkFailed {
                node: "step3".into(),
                error: "boom".into(),
            }],
            at(99),
        );

        // Assert
        assert_eq!(stack.next_pending(), None);

        assert!(stack.resume());
        assert_eq!(
            stack.next_pending().map(|step| step.node.as_str()),
            Some("step3")
        );
        assert!(stack.step("step3").expect("step").error.is_empty());
        assert!(!stack.resume());
    }

    #[test]
    fn a_step_in_flight_blocks_the_next_one() {
        // Arrange
        let mut stack = stack_of(3);

        // Act
        stack.apply(
            &[SagaOp::MarkCompensating {
                node: "step3".into(),
            }],
            at(99),
        );

        // Assert
        assert_eq!(stack.next_pending(), None);
    }

    #[test]
    fn pushing_the_same_node_twice_is_a_no_op() {
        // Arrange
        let mut stack = SagaStack::default();
        stack.push("charge".into(), "refund".into(), at(1));

        // Act
        stack.push("charge".into(), "refund".into(), at(2));

        // Assert
        assert_eq!(stack.len(), 1);
        assert_eq!(stack.step("charge").expect("step").completed_at, at(1));
    }

    #[test]
    fn an_empty_stack_is_not_fully_compensated() {
        // Arrange
        let stack = SagaStack::default();

        // Act
        let empty = stack.is_empty();
        let compensated = stack.is_fully_compensated();
        let pending = stack.next_pending();

        // Assert
        assert!(empty);
        assert!(!compensated);
        assert_eq!(pending, None);
    }

    #[test]
    fn the_stack_round_trips_through_serde_with_mixed_states() {
        // Arrange
        let mut stack = stack_of(4);
        stack.apply(
            &[
                SagaOp::MarkCompensated {
                    node: "step4".into(),
                },
                SagaOp::MarkFailed {
                    node: "step3".into(),
                    error: "boom".into(),
                },
            ],
            at(99),
        );

        // Act

        let encoded = serde_json::to_value(&stack).expect("serializes");

        // Assert
        assert!(encoded.is_array(), "{encoded}");
        let decoded: SagaStack = serde_json::from_value(encoded).expect("deserializes");
        assert_eq!(decoded, stack);
        assert_eq!(
            decoded.steps().iter().map(|s| s.state).collect::<Vec<_>>(),
            [
                StepState::Pending,
                StepState::Pending,
                StepState::Failed,
                StepState::Compensated
            ]
        );
    }

    #[test]
    fn marking_an_unknown_node_is_ignored() {
        // Arrange
        let mut stack = stack_of(2);
        let before = stack.clone();

        // Act
        stack.apply(
            &[SagaOp::MarkCompensated {
                node: "ghost".into(),
            }],
            at(99),
        );

        // Assert
        assert_eq!(stack, before);
    }
}
