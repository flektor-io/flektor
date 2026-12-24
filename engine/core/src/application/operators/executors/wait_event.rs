use std::time::Duration;

use async_trait::async_trait;
use serde_json::{Value, json};

use crate::contracts::ports::{Error, NodeOperator, NodeRuntime};
use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::domain::node::{
    NodeDefinition, Output, ResolvedInput, RunOutcome, SuspendRequest, WaitTimeout,
};
use crate::domain::utils::JsonMap;
use crate::domain::utils::JsonOps;
use crate::domain_expressions::WaitEventMatcher;
use crate::operators::config::WaitEventConfig;
use crate::operators::executors::ExecutorSupport;
use crate::operators::helpers::OperatorInput;

pub struct WaitEvent {
    spec: NodeDefinition,
}

impl WaitEvent {
    pub fn new(input: Option<JsonMap>) -> Self {
        Self {
            spec: ExecutorSupport::task_spec("WAIT_EVENT", input),
        }
    }

    pub fn with_config(config: WaitEventConfig) -> Result<Self, CoreError> {
        config.validate()?;
        let input = OperatorInput::config_map(config)?;
        Ok(Self::new(Some(input)))
    }
}

#[async_trait]
impl NodeOperator for WaitEvent {
    fn spec(&self) -> &NodeDefinition {
        &self.spec
    }

    fn validate(&self) -> Result<(), CoreError> {
        ExecutorSupport::validate_spec(&self.spec, "WAIT_EVENT")
    }

    async fn run(
        &self,
        context: &NodeContext,
        input: ResolvedInput,
        runtime: &NodeRuntime,
    ) -> Result<RunOutcome, Error> {
        self.validate().map_err(ExecutorSupport::core_err_to_node)?;

        let config = WaitEventConfig::from_input(&input.values)
            .map_err(ExecutorSupport::core_err_to_node)?;
        config
            .validate_with_limit(runtime.ports.limits.max_timer_ms)
            .map_err(ExecutorSupport::core_err_to_node)?;
        let event_name = config.event_name.clone();
        let correlation_key = config.correlation_key.clone();
        let timeout_ms = config.timeout_ms;

        if config.matches(input.event()) {
            let mut values = JsonMap::new();
            values.insert("eventName".into(), Value::String(event_name));
            values.insert("correlationKey".into(), Value::String(correlation_key));
            values.insert("matched".into(), json!(true));
            return Ok(Output {
                values,
                variables: Default::default(),
                extension_state: Default::default(),
            }
            .into_outcome());
        }

        let timeout = Duration::from_millis(timeout_ms as u64);
        let resource =
            JsonOps::resource_name(&input.values).map_err(ExecutorSupport::core_err_to_node)?;

        let suspension = runtime
            .suspension_ports()
            .map_err(ExecutorSupport::core_err_to_node)?;
        if suspension.scheduler().is_some() {
            return Ok(RunOutcome::Suspend(SuspendRequest::Event {
                event_name,
                correlation_key,
                timeout,
                match_expression: config.match_expression.clone(),
                on_timeout: WaitTimeout::Fail,
            }));
        }

        if let Some(events) = suspension.events() {
            let platform = runtime.execution_platform().ok_or_else(|| {
                ExecutorSupport::core_err_to_node(CoreError::AdapterNotConfigured {
                    adapter: "ExecutionPlatform for event wait".into(),
                })
            })?;
            let started = platform.monotonic_now();
            loop {
                let remaining = timeout.checked_sub(started.elapsed()).unwrap_or_default();
                let matched = events
                    .wait(
                        context,
                        resource.as_deref(),
                        &event_name,
                        &correlation_key,
                        remaining,
                    )
                    .await
                    .map_err(ExecutorSupport::core_err_to_node)?;
                if WaitEventMatcher::matches(config.match_expression.as_ref(), &matched)
                    .map_err(|error| CoreError::Message {
                        message: error.to_string(),
                    })
                    .map_err(ExecutorSupport::core_err_to_node)?
                {
                    let mut values = JsonMap::new();
                    values.insert("eventName".into(), Value::String(event_name.clone()));
                    values.insert(
                        "correlationKey".into(),
                        Value::String(correlation_key.clone()),
                    );
                    values.insert("matched".into(), json!(true));
                    values.insert("event".into(), Value::Object(matched));
                    return Ok(Output {
                        values,
                        variables: Default::default(),
                        extension_state: Default::default(),
                    }
                    .into_outcome());
                }
                if timeout.is_zero() || started.elapsed() >= timeout {
                    return Ok(Output {
                        values: JsonMap::from_iter([
                            ("matched".into(), json!(false)),
                            ("reason".into(), json!("timeout")),
                            ("timedOut".into(), json!(true)),
                        ]),
                        variables: Default::default(),
                        extension_state: Default::default(),
                    }
                    .into_outcome());
                }
            }
        }

        let platform = runtime.execution_platform().ok_or_else(|| {
            ExecutorSupport::core_err_to_node(CoreError::AdapterNotConfigured {
                adapter: "ExecutionPlatform for event wait".into(),
            })
        })?;
        tokio::select! {
            () = context.cancellation.cancelled() => {
                Err(Error::Message("context canceled".into()))
            }
            () = platform.sleep(timeout) => {
                Ok(Output {
                    values: JsonMap::from_iter([
                        ("matched".into(), json!(false)),
                        ("reason".into(), json!("timeout")),
                        ("timedOut".into(), json!(true)),
                    ]),
                    variables: Default::default(),
                    extension_state: Default::default(),
                }
                .into_outcome())
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque as CollectionsVecDeque;
    use std::future::pending as FuturePending;
    use std::sync::Arc as SyncArc;
    use std::sync::Mutex as SyncMutex;
    use std::time::Duration as TimeDuration;
    use std::time::Duration;

    use crate::contracts::platform::{ExecutionPlatform, MonotonicInstant, TaskHandle};
    use crate::contracts::ports::{EventPort, EventWaitRequest, NodeOperator, RuntimePorts};
    use crate::domain::context::NodeContext;
    use crate::domain::error::CoreError;
    use crate::domain::node::ExecutionSnapshot;
    use crate::operators::executors::wait_event::{
        JsonMap, NodeDefinition, NodeRuntime, ResolvedInput, WaitEvent, WaitEventConfig,
    };
    use async_trait::async_trait;
    use futures::future::BoxFuture;

    use std::sync::Arc;

    struct TestExecutionPlatform;

    impl ExecutionPlatform for TestExecutionPlatform {
        fn spawn(&self, _task: BoxFuture<'static, ()>) -> TaskHandle {
            panic!("wait event tests do not spawn platform tasks")
        }

        fn sleep(&self, _duration: Duration) -> BoxFuture<'static, ()> {
            Box::pin(FuturePending())
        }

        fn monotonic_now(&self) -> MonotonicInstant {
            MonotonicInstant::now()
        }
    }

    #[tokio::test]
    async fn wait_event_completes_immediately_when_the_input_event_matches() {
        // Arrange
        let input = ResolvedInput {
            node: Arc::new(NodeDefinition::default()),
            values: JsonMap::from_iter([
                ("eventName".into(), serde_json::json!("order.created")),
                ("correlationKey".into(), serde_json::json!("order-1")),
                ("timeoutMs".into(), serde_json::json!(1000)),
            ]),
            snapshot: Arc::new(ExecutionSnapshot {
                event: Arc::new(JsonMap::from_iter([
                    ("eventName".into(), serde_json::json!("order.created")),
                    ("correlationKey".into(), serde_json::json!("order-1")),
                    ("orderId".into(), serde_json::json!(7)),
                ])),
                ..ExecutionSnapshot::default()
            }),
            ..ResolvedInput::default()
        };

        let outcome = WaitEvent::new(None)
            .run(&NodeContext::new(), input, &NodeRuntime::default())
            .await
            .expect("wait event outcome");

        // Act
        let values = &outcome.as_complete().expect("complete").values;
        // Assert
        assert_eq!(values["eventName"], "order.created");
        assert_eq!(values["correlationKey"], "order-1");
        assert_eq!(values["matched"], true);
    }

    struct SequenceEventPort(SyncMutex<CollectionsVecDeque<JsonMap>>);

    #[async_trait]
    impl EventPort for SequenceEventPort {
        async fn wait(
            &self,
            _context: &NodeContext,
            _resource: Option<&str>,
            _name: &str,
            _correlation_id: &str,
            _timeout: TimeDuration,
        ) -> Result<JsonMap, CoreError> {
            Ok(self
                .0
                .lock()
                .expect("event sequence lock")
                .pop_front()
                .unwrap_or_default())
        }

        async fn register_wait(
            &self,
            _context: &NodeContext,
            _resource: Option<&str>,
            _request: EventWaitRequest,
        ) -> Result<String, CoreError> {
            Ok("wait".into())
        }

        async fn cancel_wait(
            &self,
            _context: &NodeContext,
            _resource: Option<&str>,
            _wait_id: &str,
        ) -> Result<(), CoreError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn wait_event_direct_port_keeps_waiting_after_a_non_matching_payload() {
        // Arrange
        let event_port = SyncArc::new(SequenceEventPort(SyncMutex::new(
            CollectionsVecDeque::from([
                JsonMap::from_iter([(String::from("kind"), serde_json::json!("invoice"))]),
                JsonMap::from_iter([(String::from("kind"), serde_json::json!("order"))]),
            ]),
        )));
        let runtime = NodeRuntime::with_ports(RuntimePorts {
            events: Some(event_port),
            ..Default::default()
        })
        .with_execution_platform(Arc::new(TestExecutionPlatform));
        let input = ResolvedInput {
            node: Arc::new(NodeDefinition::default()),
            values: JsonMap::from_iter([
                ("eventName".into(), serde_json::json!("order.created")),
                ("correlationKey".into(), serde_json::json!("order-1")),
                ("timeoutMs".into(), serde_json::json!(1000)),
                (
                    "match".into(),
                    serde_json::json!({"$eq": ["@event.kind", "order"]}),
                ),
            ]),
            ..ResolvedInput::default()
        };

        // Act
        let outcome = WaitEvent::new(None)
            .run(&NodeContext::new(), input, &runtime)
            .await
            .expect("wait event outcome");

        // Assert
        let values = &outcome.as_complete().expect("complete").values;
        assert_eq!(values["matched"], true);
        assert_eq!(values["event"]["kind"], "order");
    }

    #[test]
    fn wait_event_with_config_requires_a_valid_timeout() {
        // Arrange
        let config = WaitEventConfig {
            event_name: "created".into(),
            correlation_key: "id".into(),
            timeout_ms: 100,
            ..Default::default()
        };

        // Act
        let operator = WaitEvent::with_config(config).expect("WAIT_EVENT operator");

        // Assert
        assert!(operator.validate().is_ok());
        assert_eq!(operator.spec().execution_kind(), "WAIT_EVENT");
    }
}
