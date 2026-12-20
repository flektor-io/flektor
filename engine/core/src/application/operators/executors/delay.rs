use crate::contracts::ports::{Error, NodeOperator, NodeRuntime};
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::node::{NodeDefinition, Output, ResolvedInput, RunOutcome, SuspendRequest};
use crate::domain::utils::JsonMap;
use async_trait::async_trait;
use serde_json::json;

use crate::domain::utils::JsonOps;
use crate::operators::config::DelayConfig;
use crate::operators::executors::ExecutorSupport;
use crate::operators::helpers::OperatorInput;

pub struct Delay {
    spec: NodeDefinition,
}

impl Delay {
    pub fn new(input: Option<JsonMap>) -> Self {
        Self {
            spec: ExecutorSupport::task_spec("DELAY", input),
        }
    }

    pub fn with_config(config: DelayConfig) -> Result<Self, CoreError> {
        config.validate()?;
        let input = OperatorInput::config_map(config)?;
        Ok(Self::new(Some(input)))
    }
}

#[async_trait]
impl NodeOperator for Delay {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    fn validate(&self) -> Result<(), CoreError> {
        ExecutorSupport::validate_spec(&self.spec, "DELAY")
    }

    async fn run(
        &self,
        context: &NodeContext,
        input: ResolvedInput,
        runtime: &NodeRuntime,
    ) -> Result<RunOutcome, Error> {
        self.validate().map_err(ExecutorSupport::core_err_to_node)?;
        let config =
            DelayConfig::from_input(&input.values).map_err(ExecutorSupport::core_err_to_node)?;
        let wait = config
            .wait_with_limit(|| context.now(), runtime.ports.limits.max_timer_ms)
            .map_err(ExecutorSupport::core_err_to_node)?;
        let resource =
            JsonOps::resource_name(&input.values).map_err(ExecutorSupport::core_err_to_node)?;

        let suspension = runtime
            .suspension_ports()
            .map_err(ExecutorSupport::core_err_to_node)?;
        if suspension.scheduler().is_some() {
            return Ok(RunOutcome::Suspend(SuspendRequest::Timer {
                duration: wait,
            }));
        }

        if let Some(timer) = suspension.timer() {
            timer
                .wait(context, resource.as_deref(), wait)
                .await
                .map_err(ExecutorSupport::core_err_to_node)?;
        } else {
            let platform = runtime.execution_platform().ok_or_else(|| {
                ExecutorSupport::core_err_to_node(CoreError::AdapterNotConfigured {
                    adapter: "ExecutionPlatform for delay".into(),
                })
            })?;
            tokio::select! {
                () = context.cancellation.cancelled() => {
                    return Err(Error::Message("context canceled".into()));
                }
                () = platform.sleep(wait) => {}
            }
        }

        let mut values = JsonMap::new();
        values.insert("waitedMs".into(), json!(wait.as_millis() as i64));
        Ok(Output {
            values,
            variables: Default::default(),
            extension_state: Default::default(),
        }
        .into_outcome())
    }
}

#[cfg(test)]
mod tests {
    use crate::contracts::ports::{NodeOperator, RuntimePorts, TimerPort};
    use crate::domain::context::{ExecutionContext, NodeContext};
    use crate::domain::error::CoreError;
    use crate::domain::node::ExecutionSnapshot;
    use crate::operators::executors::delay::{
        Delay, DelayConfig, JsonMap, NodeDefinition, NodeRuntime, ResolvedInput,
    };
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::time::Duration as TimeDuration;

    struct TimerProbe(Arc<Mutex<Option<TimeDuration>>>);

    #[async_trait::async_trait]
    impl TimerPort for TimerProbe {
        async fn wait(
            &self,
            _context: &NodeContext,
            _resource: Option<&str>,
            duration: TimeDuration,
        ) -> Result<(), CoreError> {
            *self.0.lock().expect("timer probe lock") = Some(duration);
            Ok(())
        }
    }

    #[tokio::test]
    async fn delay_completes_with_the_waited_milliseconds() {
        // Arrange
        let observed = Arc::new(Mutex::new(None));
        let runtime = NodeRuntime::with_ports(RuntimePorts {
            timer: Some(Arc::new(TimerProbe(Arc::clone(&observed)))),
            ..RuntimePorts::default()
        });
        let input = ResolvedInput {
            node: Arc::new(NodeDefinition::default()),
            values: JsonMap::from_iter([("durationMs".into(), serde_json::json!(1))]),
            snapshot: Arc::new(ExecutionSnapshot::default()),
            ..ResolvedInput::default()
        };

        // Act
        let outcome = Delay::new(None)
            .run(&NodeContext::new(), input, &runtime)
            .await
            .expect("delay outcome");

        // Assert
        assert_eq!(
            *observed.lock().expect("timer probe lock"),
            Some(TimeDuration::from_millis(1))
        );
        assert_eq!(
            outcome.as_complete().expect("complete").values["waitedMs"],
            1
        );
    }

    #[tokio::test]
    async fn absolute_delay_uses_the_durable_context_time() {
        // Arrange
        let now = chrono::DateTime::parse_from_rfc3339("2026-01-02T03:04:05Z")
            .expect("timestamp")
            .with_timezone(&chrono::Utc);
        let mut context = NodeContext::new();
        context.execution = ExecutionContext {
            now: Some(now),
            ..ExecutionContext::default()
        };
        let observed = Arc::new(Mutex::new(None));
        let input = ResolvedInput {
            node: Arc::new(NodeDefinition::default()),
            values: JsonMap::from_iter([(
                "until".into(),
                serde_json::json!("2026-01-02T03:04:06Z"),
            )]),
            snapshot: Arc::new(ExecutionSnapshot::default()),
            ..ResolvedInput::default()
        };
        let runtime = NodeRuntime::with_ports(RuntimePorts {
            timer: Some(Arc::new(TimerProbe(observed.clone()))),
            ..RuntimePorts::default()
        });

        // Act
        let outcome = Delay::new(None)
            .run(&context, input, &runtime)
            .await
            .expect("delay outcome");

        // Assert
        assert_eq!(
            *observed.lock().expect("timer probe lock"),
            Some(TimeDuration::from_secs(1))
        );
        assert_eq!(
            outcome.as_complete().expect("complete").values["waitedMs"],
            1_000
        );
    }

    #[test]
    fn delay_with_config_serializes_a_duration() {
        // Arrange
        let config = DelayConfig {
            duration_ms: 10,
            ..Default::default()
        };

        // Act
        let operator = Delay::with_config(config).expect("DELAY operator");

        // Assert
        assert!(operator.validate().is_ok());
        assert_eq!(operator.spec().execution_kind(), "DELAY");
    }
}
