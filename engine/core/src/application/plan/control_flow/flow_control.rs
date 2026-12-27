use crate::domain::error::CoreError;
use crate::domain::node::FlowControl;
use crate::domain_expressions::FlowControlExpressionValidation;

#[derive(Clone, Debug, PartialEq)]
pub struct FlowControlPlan {
    pub policy: FlowControl,
}

impl FlowControlPlan {
    pub fn compile(policy: &FlowControl) -> Result<Self, CoreError> {
        policy.validate()?;
        Ok(Self {
            policy: policy.clone(),
        })
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::node::{ConcurrencyControl, ConcurrencyScope, FlowControl};
    use crate::plan::control_flow::flow_control::FlowControlPlan;
    use serde_json::json;

    #[test]
    fn compiling_a_flow_control_policy_keeps_the_domain_policy() {
        let policy = FlowControl {
            concurrency: Some(ConcurrencyControl {
                key: json!("orders"),
                limit: 3,
                scope: ConcurrencyScope::Trigger,
            }),
            ..FlowControl::default()
        };

        let compiled = FlowControlPlan::compile(&policy).expect("flow control");

        assert_eq!(compiled.policy, policy);
    }
}
