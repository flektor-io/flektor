//! Lifecycle and health reporting for runtime resources.

use crate::domain::context::NodeContext;
use crate::domain::error::CoreError;
use crate::ports::RuntimePortSet;
use crate::ports::runtime::port_set::runtime_ports::RuntimePorts;
use crate::ports::runtime::{
    EmitLogRequest, LogLevel, LogRecord, ResourceHealth, ResourceHealthReport,
};
use crate::telemetry::{GuardedSink, SinkKind};
use std::time::{Duration, Instant};

impl RuntimePorts {
    /// Checks health for providers required by the selected runtime ports.
    pub async fn ensure_profile_provider_health(
        &self,
        required_ports: &RuntimePortSet,
    ) -> Result<(), CoreError> {
        for resource in &self.resources {
            let Some(capability) = resource.profile_admission_capability(required_ports) else {
                continue;
            };
            if resource.health().await.is_err() {
                return Err(CoreError::ProfileProviderUnavailable {
                    capability: capability.to_owned(),
                });
            }
        }
        Ok(())
    }

    /// Returns health reports for all configured runtime resources.
    pub async fn resource_health(&self) -> Vec<ResourceHealthReport> {
        let mut reports = Vec::with_capacity(self.resources.len());
        for resource in &self.resources {
            let started = Instant::now();
            let result = resource.health().await;
            reports.push(ResourceHealthReport {
                resource: resource.name().to_string(),
                health: if result.is_ok() {
                    ResourceHealth::Healthy
                } else {
                    ResourceHealth::Unavailable
                },
                latency_ms: started.elapsed().as_millis().min(u64::MAX as u128) as u64,
                error: result.err().map(|error| error.to_string()),
            });
        }
        reports
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: telemetry view construction cannot fail."
    )]
    /// Emits a log through configured telemetry resources when replay policy permits it.
    pub async fn emit_log(&self, context: &NodeContext, request: EmitLogRequest) {
        if request.replaying && !request.on_replay {
            return;
        }
        if self
            .minimum_log_level
            .is_some_and(|minimum| log_level_rank(request.level) < log_level_rank(minimum))
        {
            return;
        }
        let telemetry = self
            .telemetry()
            .expect("telemetry view construction cannot fail");
        let Some(sink) = telemetry.log_sink() else {
            return;
        };
        let record = LogRecord {
            level: request.level,
            message: request.message,
            fields: request.fields,
            execution: context.execution.execution.clone(),
            node_id: request.node_id,
            invocation_id: Some(context.execution.invocation_id.clone()),
            attempt: context.execution.attempt.max(0) as u32,
            trace_id: context.execution.trace_id.clone(),
            occurred_at: context.now(),
            emitted_during_replay: request.replaying,
        };
        let _emitted = GuardedSink::emit(
            SinkKind::Logs,
            telemetry.sink_timeout(),
            sink.emit(context, record),
        )
        .await;
    }

    /// Stops configured resources from accepting new work.
    pub fn quiesce_resources(&self) {
        for resource in &self.resources {
            resource.quiesce();
        }
    }

    /// Shuts down configured resources within the supplied per-resource deadline.
    pub async fn shutdown_resources(&self, deadline: Duration) -> Result<(), CoreError> {
        for resource in &self.resources {
            resource.shutdown(deadline).await?;
        }
        Ok(())
    }
}

const fn log_level_rank(level: LogLevel) -> u8 {
    match level {
        LogLevel::Trace => 0,
        LogLevel::Debug => 1,
        LogLevel::Info => 2,
        LogLevel::Warn => 3,
        LogLevel::Error => 4,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use async_trait::async_trait;

    use crate::domain::context::NodeContext;
    use crate::domain::error::CoreError;
    use crate::ports::{
        EmitLogRequest, LogLevel, LogRecord, LogSink, ResourceLifecycle, RuntimePortSet,
    };

    use super::RuntimePorts;

    struct ProfileHealth {
        healthy: bool,
        capability: &'static str,
        port: &'static str,
    }

    #[async_trait]
    impl ResourceLifecycle for ProfileHealth {
        fn name(&self) -> &str {
            "profile-provider"
        }

        fn quiesce(&self) {}

        async fn health(&self) -> Result<(), CoreError> {
            if self.healthy {
                Ok(())
            } else {
                Err(CoreError::ProfileProviderUnavailable {
                    capability: self.capability.to_owned(),
                })
            }
        }

        fn profile_capability(&self) -> Option<&'static str> {
            Some(self.capability)
        }

        fn profile_admission_capability(
            &self,
            required_ports: &RuntimePortSet,
        ) -> Option<&'static str> {
            required_ports
                .iter()
                .any(|port| port.as_str() == self.port)
                .then_some(self.capability)
        }
    }

    #[tokio::test]
    async fn unhealthy_provider_stops_dependent_starts_but_not_independent_ones() {
        // Arrange
        let ports = RuntimePorts {
            resources: vec![Arc::new(ProfileHealth {
                healthy: false,
                capability: "durable_state",
                port: "timer",
            })],
            ..RuntimePorts::default()
        };
        let timer_required = RuntimePortSet::parse(&["timer".into()]).expect("timer port");
        let independent = RuntimePortSet::default();

        // Act
        let timer_result = ports.ensure_profile_provider_health(&timer_required).await;
        let independent_result = ports.ensure_profile_provider_health(&independent).await;

        // Assert
        assert!(matches!(
            timer_result,
            Err(CoreError::ProfileProviderUnavailable { capability })
                if capability == "durable_state"
        ));
        assert_eq!(independent_result, Ok(()));
    }

    struct CountingLogSink(AtomicUsize);

    #[async_trait]
    impl LogSink for CountingLogSink {
        async fn emit(&self, _context: &NodeContext, _record: LogRecord) -> Result<(), CoreError> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    #[tokio::test]
    async fn minimum_log_level_filters_before_record_emission_and_keeps_replay_policy() {
        // Arrange
        let sink = Arc::new(CountingLogSink(AtomicUsize::new(0)));
        let ports = RuntimePorts {
            log_sink: Some(sink.clone()),
            minimum_log_level: Some(LogLevel::Warn),
            ..RuntimePorts::default()
        };

        // Act
        for (level, replaying, on_replay) in [
            (LogLevel::Debug, false, false),
            (LogLevel::Error, true, false),
            (LogLevel::Info, false, false),
            (LogLevel::Warn, true, true),
        ] {
            ports
                .emit_log(
                    &NodeContext::new(),
                    EmitLogRequest {
                        level,
                        message: "workflow log".into(),
                        fields: Default::default(),
                        node_id: None,
                        on_replay,
                        replaying,
                    },
                )
                .await;
        }

        // Assert
        assert_eq!(sink.0.load(Ordering::Relaxed), 1);
    }
}
