use crate::domain::utils::JsonMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use crate::contracts::ports::{Error, NodeOperator, NodeRuntime};
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::node::{NodeDefinition, ResolvedInput, RunOutcome};
use crate::operators::executors::ExecutorSupport;
use async_trait::async_trait;

pub type CustomValidateFn = Arc<dyn Fn(&NodeDefinition) -> Result<(), CoreError> + Send + Sync>;

pub type CustomRunFn = Arc<
    dyn Fn(
            NodeContext,
            ResolvedInput,
            NodeRuntime,
        ) -> Pin<Box<dyn Future<Output = Result<RunOutcome, Error>> + Send>>
        + Send
        + Sync,
>;

pub struct Custom {
    spec: NodeDefinition,
    validate_fn: Option<CustomValidateFn>,
    run_fn: Option<CustomRunFn>,
}

impl Custom {
    pub fn new(
        kind: &str,
        input: Option<JsonMap>,
        validate_fn: Option<CustomValidateFn>,
        run_fn: CustomRunFn,
    ) -> Self {
        let trimmed = kind.trim().to_string();
        Self {
            spec: ExecutorSupport::task_spec(&trimmed, input),
            validate_fn,
            run_fn: Some(run_fn),
        }
    }
}

#[async_trait]
impl NodeOperator for Custom {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    fn validate(&self) -> Result<(), CoreError> {
        if self.spec.execution_kind().is_empty() || self.run_fn.is_none() {
            return Err(CoreError::Message {
                message: "custom operator type and run function are required".into(),
            });
        }
        if let Some(validate_fn) = &self.validate_fn {
            return validate_fn(&self.spec);
        }
        Ok(())
    }

    async fn run(
        &self,
        context: &NodeContext,
        input: ResolvedInput,
        runtime: &NodeRuntime,
    ) -> Result<RunOutcome, Error> {
        self.validate().map_err(ExecutorSupport::core_err_to_node)?;
        let run_fn = self.run_fn.as_ref().ok_or_else(|| {
            Error::Message("custom operator type and run function are required".into())
        })?;
        run_fn(context.clone(), input, runtime.clone()).await
    }
}

#[cfg(test)]
mod tests {
    use crate::contracts::ports::{NodeOperator, NodeRuntime};
    use crate::domain::context::NodeContext;
    use crate::domain::node::ResolvedInput;
    use crate::operators::executors::CustomValidateFn;
    use crate::operators::executors::custom::{Custom, CustomRunFn, Error, JsonMap, RunOutcome};
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    fn completing_run() -> CustomRunFn {
        Arc::new(|_, _, _| {
            Box::pin(async { Ok(RunOutcome::complete(JsonMap::new())) })
                as Pin<Box<dyn Future<Output = Result<RunOutcome, Error>> + Send>>
        })
    }

    #[tokio::test]
    async fn custom_operator_validates_and_runs_the_supplied_function() {
        // Arrange
        let operator = Custom::new("vendor.custom", None, None, completing_run());

        // Act
        let validation = operator.validate();
        let outcome = operator
            .run(
                &NodeContext::default(),
                ResolvedInput::default(),
                &NodeRuntime::default(),
            )
            .await;

        // Assert
        assert!(validation.is_ok());
        assert!(outcome.expect("custom run").as_complete().is_some());
    }

    #[test]
    fn custom_operator_invokes_its_validation_callback() {
        // Arrange
        let called = Arc::new(AtomicBool::new(false));
        let marker = Arc::clone(&called);
        let validator: CustomValidateFn = Arc::new(move |_| {
            marker.store(true, Ordering::Relaxed);
            Ok(())
        });
        let operator = Custom::new("vendor.custom", None, Some(validator), completing_run());

        // Act
        let result = operator.validate();

        // Assert
        assert!(result.is_ok());
        assert!(called.load(Ordering::Relaxed));
    }

    #[test]
    fn empty_custom_kind_is_rejected_before_execution() {
        // Arrange
        let operator = Custom::new("", None, None, completing_run());

        // Act
        let result = operator.validate();

        // Assert
        assert!(result.is_err());
    }
}
