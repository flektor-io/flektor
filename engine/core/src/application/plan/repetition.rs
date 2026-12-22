use crate::domain::context::DurableRng;
use crate::domain::error::CoreError;
use crate::domain::node::{NodeDefinition, RepeatMode, VariablePatch};
use crate::domain::runtime::SecretMode;
use crate::domain::utils::JsonMap;
use crate::domain::workflow::NodeStatus;
use crate::expressions::{Env, ExpressionResolver};
use crate::plan::Planner;
use crate::plan::types::RepeatDecision;
use serde_json::Value;

impl Planner {
    pub fn evaluate_repeat(
        &self,
        spec: &NodeDefinition,
        output: &JsonMap,
        previous_iteration: u32,
    ) -> Result<RepeatDecision, CoreError> {
        let Some(policy) = spec.policies.repeat.as_ref() else {
            return Ok(RepeatDecision::Stop);
        };

        let current = Value::Object(output.clone());
        let environment = Env {
            event: &self.state.event,
            context: &self.state.context,
            outputs: self.state.outputs.values(),
            errors: &self.state.errors,
            statuses: self,
            secrets: SecretMode::Deny,
            cache_generation: self.state.options.cache_generation,
            variables: &self.state.variables,
            config: &self.state.config,
            consts: self.state.consts.as_ref(),
            execution: &self.state.execution,
            item: None,
            accumulator: None,
            current_output: Some((spec.id.as_str(), &current)),
            strict_null_comparisons: self.state.strict_null_comparisons,
            ..Env::empty()
        };
        let condition =
            ExpressionResolver::evaluate(&Value::Object(policy.condition.clone()), &environment)
                .map_err(|error| CoreError::Message {
                    message: error.to_string(),
                })?;
        let should_repeat = match policy.mode {
            RepeatMode::While => condition,
            RepeatMode::Until => !condition,
        };
        if !should_repeat {
            return Ok(RepeatDecision::Stop);
        }
        let iteration = previous_iteration.saturating_add(1).max(1);
        if iteration >= policy.limit {
            return Ok(RepeatDecision::Limit(policy.on_limit));
        }
        let multiplier = policy.backoff_multiplier.unwrap_or(1.0).max(1.0);
        let exponent = iteration.saturating_sub(1) as i32;
        let grown = (policy.interval_ms as f64) * multiplier.powi(exponent);
        let capped = policy
            .max_interval_ms
            .map_or(grown, |maximum| grown.min(maximum as f64));
        let mut interval = capped.max(1.0).round() as u64;
        if let Some(jitter) = policy.jitter {
            let seed = self.state.execution.random_seed.unwrap_or_else(|| {
                DurableRng::derive_execution_seed(&self.state.execution.execution)
            });
            let mut rng = DurableRng::new(DurableRng::derive_node_seed(
                seed,
                &spec.id,
                iteration as i32,
            ));
            let unit = rng.next_u64() as f64 / u64::MAX as f64;
            let factor = 1.0 - jitter + (2.0 * jitter * unit);
            interval = ((interval as f64) * factor).max(1.0).round() as u64;
        }
        Ok(RepeatDecision::Repeat {
            iteration,
            interval_ms: interval,
        })
    }

    pub fn prepare_repeat(
        &mut self,
        name: &str,
        output: JsonMap,
        variables: &VariablePatch,
    ) -> Result<(), CoreError> {
        if !self.is_status(name, NodeStatus::Running) {
            return Err(CoreError::Message {
                message: format!("node \"{name}\" is not running"),
            });
        }
        self.apply_variables(variables);
        self.set_status(name, NodeStatus::Waiting);
        self.state
            .outputs
            .insert(name.to_string(), Value::Object(output));
        Ok(())
    }

    pub fn resume_repeat(&mut self, name: &str) -> bool {
        if !self.is_status(name, NodeStatus::Waiting) {
            return false;
        }
        self.set_status(name, NodeStatus::Running);
        true
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::node::{NodeDefinition, VariablePatch};
    use crate::domain::node::{OnRepeatLimit, RepeatPolicy};
    use crate::domain::utils::JsonMap;
    use crate::plan::fixtures::{ValidatedDocument, ir, json};
    use crate::plan::repetition::{Planner, RepeatDecision, RepeatMode};

    #[test]
    fn repeat_condition_and_backoff_are_evaluated_from_the_previous_output() {
        // Arrange
        let definition = ir(&json!({
            "event_schema": {
                "type": "object"
            },
            "nodes": [
                {
                    "id": "poll",
                    "operation": "mapping",
                    "input": {},
                    "policies": {
                        "repeat": {
                            "mode": "until",
                            "condition": {
                                "$eq": [
                                    "@node.poll.output.status",
                                    "ready"
                                ]
                            },
                            "interval_ms": 100,
                            "backoff_multiplier": 2.0,
                            "max_interval_ms": 250,
                            "limit": 4,
                            "jitter": 0.0
                        }
                    }
                }
            ],
            "workflow": {
                "entry": [
                    "poll"
                ]
            }
        }));
        let definition = ValidatedDocument::try_from(definition).expect("document");
        let planner = Planner::new(&definition, JsonMap::new(), JsonMap::new()).expect("planner");
        // Act
        let spec = planner.nodes()[0].spec.clone();

        // Assert
        assert_eq!(
            planner
                .evaluate_repeat(
                    &spec,
                    &json!({"status": "pending"}).as_object().cloned().unwrap(),
                    0,
                )
                .expect("repeat"),
            RepeatDecision::Repeat {
                iteration: 1,
                interval_ms: 100,
            }
        );
        assert_eq!(
            planner
                .evaluate_repeat(
                    &spec,
                    &json!({"status": "pending"}).as_object().cloned().unwrap(),
                    1,
                )
                .expect("repeat"),
            RepeatDecision::Repeat {
                iteration: 2,
                interval_ms: 200,
            }
        );
        assert_eq!(
            planner
                .evaluate_repeat(
                    &spec,
                    &json!({"status": "ready"}).as_object().cloned().unwrap(),
                    2,
                )
                .expect("stop"),
            RepeatDecision::Stop
        );

        assert_eq!(
            planner.evaluate_repeat(&NodeDefinition::default(), &JsonMap::new(), 0),
            Ok(RepeatDecision::Stop)
        );

        let mut lifecycle =
            Planner::new(&definition, JsonMap::new(), JsonMap::new()).expect("planner");
        lifecycle.initial_scheduled();

        let prepared = lifecycle.prepare_repeat("poll", JsonMap::new(), &VariablePatch::default());
        let resumed = lifecycle.resume_repeat("poll");
        let resumed_again = lifecycle.resume_repeat("poll");
        let missing =
            lifecycle.prepare_repeat("missing", JsonMap::new(), &VariablePatch::default());

        assert!(prepared.is_ok());
        assert!(resumed);
        assert!(!resumed_again);
        assert!(missing.is_err());
    }

    #[test]
    fn repeat_jitter_is_stable_for_the_same_execution_and_iteration() {
        // Arrange
        let policy = RepeatPolicy {
            mode: RepeatMode::While,
            condition: json!({"$eq": ["@node.poll.output.ok", true]})
                .as_object()
                .cloned()
                .unwrap(),
            interval_ms: 1000,
            backoff_multiplier: None,
            max_interval_ms: None,
            limit: 10,
            on_limit: OnRepeatLimit::Fail,
            jitter: Some(0.2),
        };
        let value = serde_json::to_value(policy).expect("policy");
        let document = ir(&json!({
            "event_schema": {"type": "object"},
            "workflow": {"id": "repeat", "entry": ["poll"]},
            "nodes": [{
                "id": "poll", "operation": "mapping", "input": {},
                "policies": {"repeat": value}
            }]
        }));
        let document = ValidatedDocument::try_from(document).expect("document");
        let left = Planner::new(&document, JsonMap::new(), JsonMap::new()).expect("planner");
        let right = Planner::new(&document, JsonMap::new(), JsonMap::new()).expect("planner");
        let spec = left.nodes()[0].spec.clone();
        // Act
        let output = json!({"ok": true}).as_object().cloned().unwrap();
        // Assert
        assert_eq!(
            left.evaluate_repeat(&spec, &output, 3).expect("repeat"),
            right.evaluate_repeat(&spec, &output, 3).expect("repeat")
        );
    }
}
