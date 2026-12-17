use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use flektor_sdk::plugins::api::{
    CapabilityDescriptor, CapabilityInvocationContext, CapabilityInvocationRequest,
    CapabilityInvoker, ConnectorErrorKind, OperatorError,
};
use serde_json::{Value, json};
use tokio::sync::Notify;
use tokio::time::{Instant, timeout_at};

use crate::contracts::telemetry::metrics::Metrics;
use crate::core_runtime::internal::{
    DEFAULT_DEPENDENCY_ACQUIRE_TIMEOUT_MS, MAX_DEPENDENCY_ACQUIRE_TIMEOUT_MS,
    MAX_DEPENDENCY_MAX_IN_FLIGHT, RuntimeConfigManager,
};
use flektor_host::{CapabilityBinding, CapabilityBindingInternal};
use flektor_runtime::composition::internal::CoreError;

const DEPENDENCY_SATURATED: &str = "DEPENDENCY_SATURATED";

pub(super) struct CapabilityRegistry {
    providers: BTreeMap<String, Arc<dyn CapabilityInvoker>>,
    gates: BTreeMap<String, Arc<DependencyGate>>,
    config: Arc<RuntimeConfigManager>,
}

impl CapabilityRegistry {
    pub(super) fn new(
        bindings: Vec<CapabilityBinding>,
        config: Arc<RuntimeConfigManager>,
    ) -> Result<Self, CoreError> {
        let mut providers = BTreeMap::new();
        let mut gates = BTreeMap::new();
        let mut capacities = BTreeMap::new();
        for binding in bindings {
            binding
                .validate()
                .map_err(|error| CoreError::InvalidCommand {
                    reason: error.to_string(),
                })?;
            let capability = binding.capability().to_owned();
            let provider = binding.provider();
            let capacity = provider.max_in_flight(&capability).unwrap_or(1);
            if capacity == 0 || capacity > MAX_DEPENDENCY_MAX_IN_FLIGHT {
                return Err(CoreError::InvalidCommand {
                    reason: "dependency provider capacity is outside the Host bounds".into(),
                });
            }
            if capability.len() > 64 {
                return Err(CoreError::InvalidCommand {
                    reason: "dependency binding exceeds the Host identifier bound".into(),
                });
            }
            if providers.insert(capability.clone(), provider).is_some() {
                return Err(CoreError::InvalidCommand {
                    reason: format!("duplicate capability binding: {capability}"),
                });
            }
            capacities.insert(capability.clone(), capacity);
            gates.insert(
                capability.clone(),
                Arc::new(DependencyGate::new(capability, capacity)),
            );
        }
        config.register_dependency_capacities(capacities)?;
        Ok(Self {
            providers,
            gates,
            config,
        })
    }

    async fn acquire(
        &self,
        capability: &str,
        context: &CapabilityInvocationContext,
    ) -> Result<DependencyPermit, OperatorError> {
        let gate = self
            .gates
            .get(capability)
            .ok_or_else(|| OperatorError::capability_missing(capability))?;
        let provider_capacity = gate.capacity;
        let settings = self
            .config
            .dependency_config(capability)
            .await
            .unwrap_or_default();
        let limit = settings.max_in_flight.unwrap_or(provider_capacity);
        let timeout_ms = settings
            .acquire_timeout_ms
            .unwrap_or(DEFAULT_DEPENDENCY_ACQUIRE_TIMEOUT_MS)
            .min(MAX_DEPENDENCY_ACQUIRE_TIMEOUT_MS);
        let started = Instant::now();
        let configured_deadline = started + Duration::from_millis(timeout_ms);
        let (deadline, request_deadline_wins) =
            request_deadline(context).map_or((configured_deadline, false), |request_deadline| {
                if request_deadline <= configured_deadline {
                    (request_deadline, true)
                } else {
                    (configured_deadline, false)
                }
            });

        match gate.acquire(limit, deadline).await {
            Ok(permit) => {
                Metrics::dependency_acquire_wait(capability, started.elapsed());
                Ok(permit)
            }
            Err(()) if request_deadline_wins => {
                Metrics::dependency_acquire_wait(capability, started.elapsed());
                Err(OperatorError::deadline_exceeded())
            }
            Err(()) => {
                let waited_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
                Metrics::dependency_acquire_wait(capability, started.elapsed());
                Metrics::dependency_saturated(capability);
                let mut error = OperatorError::new(
                    DEPENDENCY_SATURATED,
                    "dependency admission limit is saturated",
                )
                .with_kind(ConnectorErrorKind::RateLimited);
                error.details.insert("dependency".into(), json!(capability));
                error.details.insert("maxInFlight".into(), json!(limit));
                error.details.insert("waitedMs".into(), json!(waited_ms));
                Err(error)
            }
        }
    }
}

fn request_deadline(context: &CapabilityInvocationContext) -> Option<Instant> {
    let deadline_unix_ms = context.deadline_unix_ms?;
    let now_unix_ms = u64::try_from(
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .ok()?
            .as_millis(),
    )
    .ok()?;
    let remaining_ms = deadline_unix_ms
        .saturating_sub(now_unix_ms)
        .min(MAX_DEPENDENCY_ACQUIRE_TIMEOUT_MS);
    Some(Instant::now() + Duration::from_millis(remaining_ms))
}

#[async_trait]
impl CapabilityInvoker for CapabilityRegistry {
    async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
        let provider = self
            .providers
            .get(capability)
            .ok_or_else(|| OperatorError::capability_missing(capability))?;
        let context = CapabilityInvocationContext::default();
        let _permit = self.acquire(capability, &context).await?;
        let output = provider.invoke(capability, input).await;
        if let Err(error) = &output {
            Metrics::dependency_error(capability, error.kind.as_str());
        }
        output
    }

    fn has_capability(&self, capability: &str) -> bool {
        self.providers.contains_key(capability)
    }

    fn capability_descriptor(&self, capability: &str) -> Option<&CapabilityDescriptor> {
        self.providers
            .get(capability)?
            .capability_descriptor(capability)
    }

    async fn invoke_with_context(
        &self,
        request: CapabilityInvocationRequest,
    ) -> Result<Value, OperatorError> {
        let (binding, provider) = self
            .providers
            .get_key_value(&request.capability)
            .ok_or_else(|| OperatorError::capability_missing(&request.capability))?;
        let _permit = self.acquire(&request.capability, &request.context).await?;
        let output = provider.invoke_with_context(request).await;
        if let Err(error) = &output {
            Metrics::dependency_error(binding, error.kind.as_str());
        }
        output
    }
}

struct DependencyGate {
    binding: String,
    capacity: usize,
    state: Mutex<DependencyGateState>,
    notify: Notify,
}

struct DependencyGateState {
    active: usize,
}

impl DependencyGate {
    fn new(binding: String, capacity: usize) -> Self {
        Self {
            binding,
            capacity,
            state: Mutex::new(DependencyGateState { active: 0 }),
            notify: Notify::new(),
        }
    }

    async fn acquire(
        self: &Arc<Self>,
        limit: usize,
        deadline: Instant,
    ) -> Result<DependencyPermit, ()> {
        let limit = limit.min(self.capacity);
        loop {
            if Instant::now() >= deadline {
                return Err(());
            }
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut state = self
                    .state
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if state.active < limit {
                    state.active += 1;
                    Metrics::dependency_in_flight(&self.binding, state.active);
                    return Ok(DependencyPermit {
                        gate: Arc::clone(self),
                        started_at: Instant::now(),
                    });
                }
            }
            if timeout_at(deadline, notified).await.is_err() {
                return Err(());
            }
        }
    }

    fn release(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        state.active = state.active.saturating_sub(1);
        let active = state.active;
        drop(state);
        Metrics::dependency_in_flight(&self.binding, active);
        self.notify.notify_waiters();
    }
}

struct DependencyPermit {
    gate: Arc<DependencyGate>,
    started_at: Instant,
}

impl Drop for DependencyPermit {
    fn drop(&mut self) {
        Metrics::dependency_request_duration(&self.gate.binding, self.started_at.elapsed());
        self.gate.release();
    }
}

#[cfg(test)]
mod tests {
    use std::future::pending;
    use std::sync::Arc;
    use std::time::Duration;

    use tokio::sync::oneshot;
    use tokio::time::Instant;

    use super::DependencyGate;

    #[tokio::test]
    async fn dependency_gate_enforces_new_limits_and_releases_permits_on_drop() {
        let gate = Arc::new(DependencyGate::new("FLEKTOR.SQL:QUERY".into(), 2));
        let first = gate
            .acquire(2, Instant::now() + Duration::from_secs(1))
            .await
            .expect("first permit");
        let second = gate
            .acquire(2, Instant::now() + Duration::from_secs(1))
            .await
            .expect("second permit");

        drop(first);
        assert!(
            gate.acquire(1, Instant::now() + Duration::from_millis(5))
                .await
                .is_err(),
            "a new acquisition must respect the lowered limit"
        );

        drop(second);
        let permit = gate
            .acquire(1, Instant::now() + Duration::from_secs(1))
            .await
            .expect("permit after release");
        drop(permit);
    }

    #[tokio::test]
    async fn expired_permit_deadline_is_enforced_before_acquisition() {
        let gate = Arc::new(DependencyGate::new("FLEKTOR.SQL:QUERY".into(), 1));

        assert!(
            gate.acquire(1, Instant::now() - Duration::from_millis(1))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn cancelling_provider_work_releases_its_dependency_permit() {
        let gate = Arc::new(DependencyGate::new("FLEKTOR.SQL:QUERY".into(), 1));
        let worker_gate = Arc::clone(&gate);
        let (acquired, acquired_rx) = oneshot::channel();
        let worker = tokio::spawn(async move {
            let _permit = worker_gate
                .acquire(1, Instant::now() + Duration::from_secs(1))
                .await
                .expect("permit");
            acquired.send(()).expect("signal permit acquisition");
            pending::<()>().await;
        });
        acquired_rx.await.expect("worker acquired permit");
        worker.abort();
        let _ = worker.await;

        let permit = gate
            .acquire(1, Instant::now() + Duration::from_secs(1))
            .await
            .expect("cancellation released the permit");
        drop(permit);
    }
}
