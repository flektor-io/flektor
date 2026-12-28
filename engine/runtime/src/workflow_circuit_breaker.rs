use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use serde_json::Value;

use crate::contracts::ports::{
    WorkflowCircuitBreakerAdmission, WorkflowCircuitBreakerMode, WorkflowCircuitBreakerSnapshot,
    WorkflowCircuitBreakerState, WorkflowCircuitBreakerStore, WorkflowCircuitBreakerTransition,
};
use crate::domain::error::CoreError;
use crate::domain::expressions::{Environment, ExpressionResolver};
use crate::domain::state::ExecutionView;
use crate::domain::workflow::{WorkflowCircuitBreakerPolicy, WorkflowStatus};
use crate::engine::NodeContext;
use crate::telemetry::Metrics;

/// Process-local workflow circuit-breaker store for single-process Hosts and tests.
///
/// Distributed Hosts should use the Redis implementation. The mutex keeps the state and both
/// rolling counters consistent for each admission or recording operation.
pub struct InMemoryWorkflowCircuitBreakerStore {
    states: Mutex<HashMap<String, BreakerEntry>>,
}

impl InMemoryWorkflowCircuitBreakerStore {
    /// Creates a new empty process-local workflow circuit-breaker store.
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            states: Mutex::new(HashMap::new()),
        })
    }
}

#[derive(Clone, Copy, Debug, Default)]
struct Counter {
    value: u32,
    expires_at_ms: Option<i64>,
}

impl Counter {
    fn expire(&mut self, now_ms: i64) {
        if self
            .expires_at_ms
            .is_some_and(|deadline| now_ms >= deadline)
        {
            *self = Self::default();
        }
    }

    fn increment(&mut self, now_ms: i64, window_ms: u64) -> u32 {
        self.expire(now_ms);
        self.value = self.value.saturating_add(1);
        self.expires_at_ms = Some(now_ms.saturating_add(window_ms as i64));
        self.value
    }
}

#[derive(Clone, Copy, Debug)]
struct BreakerEntry {
    state: WorkflowCircuitBreakerState,
    open_until_ms: Option<i64>,
    failures: Counter,
    successes: Counter,
}

impl Default for BreakerEntry {
    fn default() -> Self {
        Self {
            state: WorkflowCircuitBreakerState::Closed,
            open_until_ms: None,
            failures: Counter::default(),
            successes: Counter::default(),
        }
    }
}

impl BreakerEntry {
    fn expire_counters(&mut self, now_ms: i64) {
        self.failures.expire(now_ms);
        self.successes.expire(now_ms);
    }

    fn snapshot(&mut self, now_ms: i64) -> WorkflowCircuitBreakerSnapshot {
        self.expire_counters(now_ms);
        WorkflowCircuitBreakerSnapshot {
            state: self.state,
            open_until_ms: self.open_until_ms,
            failures: self.failures.value,
            successes: self.successes.value,
        }
    }
}

#[derive(Clone, Copy)]
enum BreakerEvent<'a> {
    Admit,
    Record {
        mode: WorkflowCircuitBreakerMode,
        failed: bool,
        policy: &'a WorkflowCircuitBreakerPolicy,
    },
    SetState {
        state: WorkflowCircuitBreakerState,
        open_until_ms: Option<i64>,
    },
    ResetCounters {
        failures: bool,
        successes: bool,
    },
    Snapshot,
}

#[derive(Default)]
struct BreakerEffect {
    admission: Option<WorkflowCircuitBreakerAdmission>,
    transition: Option<WorkflowCircuitBreakerTransition>,
}

/// Applies one state-machine event without reading a clock or performing I/O.
fn transition(
    mut entry: BreakerEntry,
    now_ms: i64,
    event: BreakerEvent<'_>,
) -> (BreakerEntry, BreakerEffect) {
    let previous = entry.state;
    let mut effect = BreakerEffect::default();
    match event {
        BreakerEvent::Admit => {
            entry.expire_counters(now_ms);
            if entry.state == WorkflowCircuitBreakerState::Open
                && entry
                    .open_until_ms
                    .is_some_and(|deadline| now_ms >= deadline)
            {
                entry.state = WorkflowCircuitBreakerState::Recovering;
                entry.open_until_ms = None;
                entry.successes = Counter::default();
            }
            effect.admission = Some(match entry.state {
                WorkflowCircuitBreakerState::Closed => WorkflowCircuitBreakerAdmission {
                    admitted: true,
                    mode: WorkflowCircuitBreakerMode::CountFailures,
                    state: entry.state,
                    open_until_ms: entry.open_until_ms,
                },
                WorkflowCircuitBreakerState::Recovering => WorkflowCircuitBreakerAdmission {
                    admitted: true,
                    mode: WorkflowCircuitBreakerMode::CountSuccesses,
                    state: entry.state,
                    open_until_ms: entry.open_until_ms,
                },
                WorkflowCircuitBreakerState::Open => WorkflowCircuitBreakerAdmission {
                    admitted: false,
                    mode: WorkflowCircuitBreakerMode::None,
                    state: entry.state,
                    open_until_ms: entry.open_until_ms,
                },
            });
        }
        BreakerEvent::Record {
            mode,
            failed,
            policy,
        } => {
            entry.expire_counters(now_ms);
            match (mode, failed) {
                (WorkflowCircuitBreakerMode::CountFailures, true) => {
                    let failures = entry
                        .failures
                        .increment(now_ms, policy.failure.counter_window_ms);
                    if failures > policy.failure.threshold {
                        entry.state = WorkflowCircuitBreakerState::Open;
                        entry.open_until_ms =
                            Some(now_ms.saturating_add(policy.failure.open_for_ms as i64));
                    }
                }
                (WorkflowCircuitBreakerMode::CountSuccesses, false) => {
                    let successes = entry
                        .successes
                        .increment(now_ms, policy.recovery.counter_window_ms);
                    if successes > policy.recovery.threshold {
                        entry.state = WorkflowCircuitBreakerState::Closed;
                        entry.open_until_ms = None;
                        entry.failures = Counter::default();
                    }
                }
                (WorkflowCircuitBreakerMode::CountSuccesses, true) => {
                    entry.state = WorkflowCircuitBreakerState::Open;
                    entry.open_until_ms =
                        Some(now_ms.saturating_add(policy.failure.open_for_ms as i64));
                }
                (
                    WorkflowCircuitBreakerMode::CountFailures | WorkflowCircuitBreakerMode::None,
                    false,
                )
                | (WorkflowCircuitBreakerMode::None, true) => {}
            }
        }
        BreakerEvent::SetState {
            state,
            open_until_ms,
        } => {
            entry.state = state;
            entry.open_until_ms = match state {
                WorkflowCircuitBreakerState::Open => open_until_ms,
                WorkflowCircuitBreakerState::Closed | WorkflowCircuitBreakerState::Recovering => {
                    None
                }
            };
            if state == WorkflowCircuitBreakerState::Recovering {
                entry.successes = Counter::default();
            }
        }
        BreakerEvent::ResetCounters {
            failures,
            successes,
        } => {
            if failures {
                entry.failures = Counter::default();
            }
            if successes {
                entry.successes = Counter::default();
            }
        }
        BreakerEvent::Snapshot => entry.expire_counters(now_ms),
    }
    if previous != entry.state {
        effect.transition = Some(WorkflowCircuitBreakerTransition {
            from: previous,
            to: entry.state,
        });
    }
    (entry, effect)
}

#[async_trait]
impl WorkflowCircuitBreakerStore for InMemoryWorkflowCircuitBreakerStore {
    async fn admit(
        &self,
        context: &NodeContext,
        key: &str,
        policy: &WorkflowCircuitBreakerPolicy,
    ) -> Result<WorkflowCircuitBreakerAdmission, CoreError> {
        validate_policy(policy)?;
        let now_ms = context.authority_now().timestamp_millis();
        let mut states = self.states.lock().map_err(|_| CoreError::Store {
            reason: "workflow circuit breaker lock poisoned".into(),
        })?;
        let (entry, effect) = transition(
            states.get(key).copied().unwrap_or_default(),
            now_ms,
            BreakerEvent::Admit,
        );
        states.insert(key.to_owned(), entry);
        if let Some(transition) = effect.transition {
            Metrics::workflow_circuit_transition(transition.from.as_str(), transition.to.as_str());
        }
        Ok(effect.admission.unwrap_or(WorkflowCircuitBreakerAdmission {
            admitted: false,
            mode: WorkflowCircuitBreakerMode::None,
            state: entry.state,
            open_until_ms: entry.open_until_ms,
        }))
    }

    async fn record(
        &self,
        context: &NodeContext,
        key: &str,
        mode: WorkflowCircuitBreakerMode,
        failed: bool,
        policy: &WorkflowCircuitBreakerPolicy,
    ) -> Result<Option<WorkflowCircuitBreakerTransition>, CoreError> {
        validate_policy(policy)?;
        if mode == WorkflowCircuitBreakerMode::None {
            return Ok(None);
        }
        let now_ms = context.authority_now().timestamp_millis();
        let mut states = self.states.lock().map_err(|_| CoreError::Store {
            reason: "workflow circuit breaker lock poisoned".into(),
        })?;
        let (entry, effect) = transition(
            states.get(key).copied().unwrap_or_default(),
            now_ms,
            BreakerEvent::Record {
                mode,
                failed,
                policy,
            },
        );
        states.insert(key.to_owned(), entry);
        if let Some(transition) = effect.transition {
            Metrics::workflow_circuit_transition(transition.from.as_str(), transition.to.as_str());
        }
        Ok(effect.transition)
    }

    async fn snapshot(
        &self,
        context: &NodeContext,
        key: &str,
    ) -> Result<WorkflowCircuitBreakerSnapshot, CoreError> {
        let now_ms = context.authority_now().timestamp_millis();
        let mut states = self.states.lock().map_err(|_| CoreError::Store {
            reason: "workflow circuit breaker lock poisoned".into(),
        })?;
        let (mut entry, _) = transition(
            states.get(key).copied().unwrap_or_default(),
            now_ms,
            BreakerEvent::Snapshot,
        );
        let snapshot = entry.snapshot(now_ms);
        states.insert(key.to_owned(), entry);
        Ok(snapshot)
    }

    async fn set_state(
        &self,
        context: &NodeContext,
        key: &str,
        state: WorkflowCircuitBreakerState,
        open_until_ms: Option<i64>,
    ) -> Result<WorkflowCircuitBreakerSnapshot, CoreError> {
        let now_ms = context.authority_now().timestamp_millis();
        let mut states = self.states.lock().map_err(|_| CoreError::Store {
            reason: "workflow circuit breaker lock poisoned".into(),
        })?;
        let (mut entry, effect) = transition(
            states.get(key).copied().unwrap_or_default(),
            now_ms,
            BreakerEvent::SetState {
                state,
                open_until_ms,
            },
        );
        if let Some(transition) = effect.transition {
            Metrics::workflow_circuit_transition(transition.from.as_str(), transition.to.as_str());
        }
        let snapshot = entry.snapshot(now_ms);
        states.insert(key.to_owned(), entry);
        Ok(snapshot)
    }

    async fn reset_counters(
        &self,
        context: &NodeContext,
        key: &str,
        failures: bool,
        successes: bool,
    ) -> Result<WorkflowCircuitBreakerSnapshot, CoreError> {
        let now_ms = context.authority_now().timestamp_millis();
        let mut states = self.states.lock().map_err(|_| CoreError::Store {
            reason: "workflow circuit breaker lock poisoned".into(),
        })?;
        let (mut entry, _) = transition(
            states.get(key).copied().unwrap_or_default(),
            now_ms,
            BreakerEvent::ResetCounters {
                failures,
                successes,
            },
        );
        let snapshot = entry.snapshot(now_ms);
        states.insert(key.to_owned(), entry);
        Ok(snapshot)
    }
}

fn validate_policy(policy: &WorkflowCircuitBreakerPolicy) -> Result<(), CoreError> {
    policy.validate().map_err(|error| CoreError::Message {
        message: error.to_string(),
    })
}

pub(crate) fn classify_workflow_circuit_outcome(
    view: &ExecutionView,
    policy: &WorkflowCircuitBreakerPolicy,
    outcome: Value,
) -> bool {
    if let Some(expression) = policy.failure_when.as_ref() {
        let mut execution = view.metadata.clone();
        execution
            .metadata
            .insert("__flektor_outcome".into(), outcome);
        let environment = Environment {
            event: Value::Object(view.event.as_ref().clone()),
            context: Value::Object(view.context.as_ref().clone()),
            execution,
            ..Environment::default()
        };
        return ExpressionResolver::resolve_owned(expression, &environment.as_env())
            .ok()
            .and_then(|value| value.as_bool())
            .unwrap_or(true);
    }
    let response_status = view
        .definition
        .workflow
        .response_node
        .as_ref()
        .and_then(|node_id| view.nodes.get(node_id))
        .and_then(|node| node.output.get("statusCode"))
        .and_then(Value::as_i64);
    view.status != WorkflowStatus::Succeeded || response_status.is_none_or(|status| status >= 500)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicI64, Ordering};

    use chrono::{DateTime, TimeZone, Utc};

    use crate::contracts::ports::{
        WorkflowCircuitBreakerMode, WorkflowCircuitBreakerState, WorkflowCircuitBreakerStore,
    };
    use crate::domain::context::{Clock, NodeContext};
    use crate::domain::workflow::{
        WorkflowCircuitBreakerFailurePolicy, WorkflowCircuitBreakerPolicy,
        WorkflowCircuitBreakerRecoveryPolicy,
    };
    use crate::workflow_circuit_breaker::{
        BreakerEntry, BreakerEvent, Counter, InMemoryWorkflowCircuitBreakerStore, transition,
    };

    #[derive(Clone)]
    struct TestClock {
        now_ms: Arc<AtomicI64>,
    }

    impl TestClock {
        fn new(now_ms: i64) -> Self {
            Self {
                now_ms: Arc::new(AtomicI64::new(now_ms)),
            }
        }

        fn set(&self, now_ms: i64) {
            self.now_ms.store(now_ms, Ordering::SeqCst);
        }
    }

    impl Clock for TestClock {
        fn now(&self) -> DateTime<Utc> {
            Utc.timestamp_millis_opt(self.now_ms.load(Ordering::SeqCst))
                .single()
                .expect("test timestamp is valid")
        }
    }

    fn context(clock: Arc<dyn Clock>) -> NodeContext {
        let mut context = NodeContext::new();
        context.clock = clock;
        context
    }

    fn policy() -> WorkflowCircuitBreakerPolicy {
        WorkflowCircuitBreakerPolicy {
            failure: WorkflowCircuitBreakerFailurePolicy {
                threshold: 1,
                counter_window_ms: 1_000,
                open_for_ms: 2_000,
            },
            recovery: WorkflowCircuitBreakerRecoveryPolicy {
                threshold: 1,
                counter_window_ms: 1_000,
            },
            ..WorkflowCircuitBreakerPolicy::default()
        }
    }

    fn entry(
        state: WorkflowCircuitBreakerState,
        open_until_ms: Option<i64>,
        failures: u32,
        successes: u32,
    ) -> BreakerEntry {
        BreakerEntry {
            state,
            open_until_ms,
            failures: Counter {
                value: failures,
                expires_at_ms: None,
            },
            successes: Counter {
                value: successes,
                expires_at_ms: None,
            },
        }
    }

    #[test]
    fn pure_transition_covers_reference_admission_and_recording_rows() {
        enum Event<'a> {
            Admit,
            Record {
                mode: WorkflowCircuitBreakerMode,
                failed: bool,
                policy: &'a WorkflowCircuitBreakerPolicy,
            },
        }
        struct Case<'a> {
            name: &'static str,
            before: BreakerEntry,
            now_ms: i64,
            event: Event<'a>,
            expected_state: WorkflowCircuitBreakerState,
            expected_open_until_ms: Option<i64>,
            expected_failures: u32,
            expected_successes: u32,
            expected_admission: Option<(bool, WorkflowCircuitBreakerMode)>,
            expected_transition: Option<(WorkflowCircuitBreakerState, WorkflowCircuitBreakerState)>,
        }

        let policy = policy();
        let cases = [
            Case {
                name: "closed admission counts failures",
                before: BreakerEntry::default(),
                now_ms: 10_000,
                event: Event::Admit,
                expected_state: WorkflowCircuitBreakerState::Closed,
                expected_open_until_ms: None,
                expected_failures: 0,
                expected_successes: 0,
                expected_admission: Some((true, WorkflowCircuitBreakerMode::CountFailures)),
                expected_transition: None,
            },
            Case {
                name: "recovering admission counts successes",
                before: entry(WorkflowCircuitBreakerState::Recovering, None, 0, 0),
                now_ms: 10_000,
                event: Event::Admit,
                expected_state: WorkflowCircuitBreakerState::Recovering,
                expected_open_until_ms: None,
                expected_failures: 0,
                expected_successes: 0,
                expected_admission: Some((true, WorkflowCircuitBreakerMode::CountSuccesses)),
                expected_transition: None,
            },
            Case {
                name: "manual open rejects",
                before: entry(WorkflowCircuitBreakerState::Open, None, 0, 0),
                now_ms: 10_000,
                event: Event::Admit,
                expected_state: WorkflowCircuitBreakerState::Open,
                expected_open_until_ms: None,
                expected_failures: 0,
                expected_successes: 0,
                expected_admission: Some((false, WorkflowCircuitBreakerMode::None)),
                expected_transition: None,
            },
            Case {
                name: "timed open rejects before expiry",
                before: entry(WorkflowCircuitBreakerState::Open, Some(10_001), 0, 0),
                now_ms: 10_000,
                event: Event::Admit,
                expected_state: WorkflowCircuitBreakerState::Open,
                expected_open_until_ms: Some(10_001),
                expected_failures: 0,
                expected_successes: 0,
                expected_admission: Some((false, WorkflowCircuitBreakerMode::None)),
                expected_transition: None,
            },
            Case {
                name: "expired open admits all recovery traffic and clears successes",
                before: entry(WorkflowCircuitBreakerState::Open, Some(10_000), 2, 1),
                now_ms: 10_000,
                event: Event::Admit,
                expected_state: WorkflowCircuitBreakerState::Recovering,
                expected_open_until_ms: None,
                expected_failures: 2,
                expected_successes: 0,
                expected_admission: Some((true, WorkflowCircuitBreakerMode::CountSuccesses)),
                expected_transition: Some((
                    WorkflowCircuitBreakerState::Open,
                    WorkflowCircuitBreakerState::Recovering,
                )),
            },
            Case {
                name: "failure at threshold remains closed",
                before: BreakerEntry::default(),
                now_ms: 10_000,
                event: Event::Record {
                    mode: WorkflowCircuitBreakerMode::CountFailures,
                    failed: true,
                    policy: &policy,
                },
                expected_state: WorkflowCircuitBreakerState::Closed,
                expected_open_until_ms: None,
                expected_failures: 1,
                expected_successes: 0,
                expected_admission: None,
                expected_transition: None,
            },
            Case {
                name: "failure over threshold opens for the configured duration",
                before: entry(WorkflowCircuitBreakerState::Closed, None, 1, 0),
                now_ms: 10_000,
                event: Event::Record {
                    mode: WorkflowCircuitBreakerMode::CountFailures,
                    failed: true,
                    policy: &policy,
                },
                expected_state: WorkflowCircuitBreakerState::Open,
                expected_open_until_ms: Some(12_000),
                expected_failures: 2,
                expected_successes: 0,
                expected_admission: None,
                expected_transition: Some((
                    WorkflowCircuitBreakerState::Closed,
                    WorkflowCircuitBreakerState::Open,
                )),
            },
            Case {
                name: "closed success does not reset failures",
                before: entry(WorkflowCircuitBreakerState::Closed, None, 1, 0),
                now_ms: 10_000,
                event: Event::Record {
                    mode: WorkflowCircuitBreakerMode::CountFailures,
                    failed: false,
                    policy: &policy,
                },
                expected_state: WorkflowCircuitBreakerState::Closed,
                expected_open_until_ms: None,
                expected_failures: 1,
                expected_successes: 0,
                expected_admission: None,
                expected_transition: None,
            },
            Case {
                name: "recovery success at threshold remains recovering",
                before: entry(WorkflowCircuitBreakerState::Recovering, None, 1, 0),
                now_ms: 10_000,
                event: Event::Record {
                    mode: WorkflowCircuitBreakerMode::CountSuccesses,
                    failed: false,
                    policy: &policy,
                },
                expected_state: WorkflowCircuitBreakerState::Recovering,
                expected_open_until_ms: None,
                expected_failures: 1,
                expected_successes: 1,
                expected_admission: None,
                expected_transition: None,
            },
            Case {
                name: "recovery success over threshold closes and clears failures",
                before: entry(WorkflowCircuitBreakerState::Recovering, None, 1, 1),
                now_ms: 10_000,
                event: Event::Record {
                    mode: WorkflowCircuitBreakerMode::CountSuccesses,
                    failed: false,
                    policy: &policy,
                },
                expected_state: WorkflowCircuitBreakerState::Closed,
                expected_open_until_ms: None,
                expected_failures: 0,
                expected_successes: 2,
                expected_admission: None,
                expected_transition: Some((
                    WorkflowCircuitBreakerState::Recovering,
                    WorkflowCircuitBreakerState::Closed,
                )),
            },
            Case {
                name: "recovery failure reopens with a fresh expiry",
                before: entry(WorkflowCircuitBreakerState::Recovering, None, 1, 0),
                now_ms: 10_000,
                event: Event::Record {
                    mode: WorkflowCircuitBreakerMode::CountSuccesses,
                    failed: true,
                    policy: &policy,
                },
                expected_state: WorkflowCircuitBreakerState::Open,
                expected_open_until_ms: Some(12_000),
                expected_failures: 1,
                expected_successes: 0,
                expected_admission: None,
                expected_transition: Some((
                    WorkflowCircuitBreakerState::Recovering,
                    WorkflowCircuitBreakerState::Open,
                )),
            },
            Case {
                name: "manual open with an expiry remains open before the deadline",
                before: entry(WorkflowCircuitBreakerState::Open, Some(20_000), 0, 0),
                now_ms: 10_000,
                event: Event::Record {
                    mode: WorkflowCircuitBreakerMode::None,
                    failed: true,
                    policy: &policy,
                },
                expected_state: WorkflowCircuitBreakerState::Open,
                expected_open_until_ms: Some(20_000),
                expected_failures: 0,
                expected_successes: 0,
                expected_admission: None,
                expected_transition: None,
            },
        ];

        for case in cases {
            let event = match case.event {
                Event::Admit => BreakerEvent::Admit,
                Event::Record {
                    mode,
                    failed,
                    policy,
                } => BreakerEvent::Record {
                    mode,
                    failed,
                    policy,
                },
            };
            let (after, effect) = transition(case.before, case.now_ms, event);
            assert_eq!(after.state, case.expected_state, "{}", case.name);
            assert_eq!(
                after.open_until_ms, case.expected_open_until_ms,
                "{}",
                case.name
            );
            assert_eq!(
                after.failures.value, case.expected_failures,
                "{}",
                case.name
            );
            assert_eq!(
                after.successes.value, case.expected_successes,
                "{}",
                case.name
            );
            assert_eq!(
                effect
                    .admission
                    .map(|admission| (admission.admitted, admission.mode)),
                case.expected_admission,
                "{}",
                case.name
            );
            assert_eq!(
                effect.transition.map(|value| (value.from, value.to)),
                case.expected_transition,
                "{}",
                case.name
            );
        }
    }

    #[tokio::test]
    async fn threshold_is_strictly_greater_than_configured_value() {
        let clock = TestClock::new(10_000);
        let store = InMemoryWorkflowCircuitBreakerStore::new();
        let context = context(Arc::new(clock));
        let policy = policy();

        store
            .record(
                &context,
                "tenant:workflow:1",
                WorkflowCircuitBreakerMode::CountFailures,
                true,
                &policy,
            )
            .await
            .unwrap();
        let after_one = store.snapshot(&context, "tenant:workflow:1").await.unwrap();
        store
            .record(
                &context,
                "tenant:workflow:1",
                WorkflowCircuitBreakerMode::CountFailures,
                true,
                &policy,
            )
            .await
            .unwrap();
        let after_two = store.snapshot(&context, "tenant:workflow:1").await.unwrap();

        assert_eq!(after_one.failures, 1);
        assert_eq!(after_one.state, WorkflowCircuitBreakerState::Closed);
        assert_eq!(after_two.failures, 2);
        assert_eq!(after_two.state, WorkflowCircuitBreakerState::Open);
    }

    #[tokio::test]
    async fn open_expiry_admits_all_recovery_traffic_and_closes_after_threshold() {
        let clock = TestClock::new(10_000);
        let store = InMemoryWorkflowCircuitBreakerStore::new();
        let context = context(Arc::new(clock.clone()));
        let policy = policy();
        store
            .set_state(
                &context,
                "tenant:workflow:1",
                WorkflowCircuitBreakerState::Open,
                Some(12_000),
            )
            .await
            .unwrap();
        assert!(
            !store
                .admit(&context, "tenant:workflow:1", &policy)
                .await
                .unwrap()
                .admitted
        );

        clock.set(12_000);
        let first = store
            .admit(&context, "tenant:workflow:1", &policy)
            .await
            .unwrap();
        let second = store
            .admit(&context, "tenant:workflow:1", &policy)
            .await
            .unwrap();
        store
            .record(&context, "tenant:workflow:1", first.mode, false, &policy)
            .await
            .unwrap();
        store
            .record(&context, "tenant:workflow:1", second.mode, false, &policy)
            .await
            .unwrap();

        assert!(first.admitted && second.admitted);
        assert_eq!(first.mode, WorkflowCircuitBreakerMode::CountSuccesses);
        assert_eq!(second.mode, WorkflowCircuitBreakerMode::CountSuccesses);
        assert_eq!(
            store
                .snapshot(&context, "tenant:workflow:1")
                .await
                .unwrap()
                .state,
            WorkflowCircuitBreakerState::Closed
        );
    }

    #[tokio::test]
    async fn counter_ttl_refreshes_on_increment_and_expires_at_the_deadline() {
        let clock = TestClock::new(10_000);
        let store = InMemoryWorkflowCircuitBreakerStore::new();
        let context = context(Arc::new(clock.clone()));
        let policy = policy();
        for now_ms in [10_000, 10_999, 11_998] {
            clock.set(now_ms);
            store
                .record(
                    &context,
                    "tenant:workflow:1",
                    WorkflowCircuitBreakerMode::CountFailures,
                    true,
                    &policy,
                )
                .await
                .unwrap();
        }
        assert_eq!(
            store
                .snapshot(&context, "tenant:workflow:1")
                .await
                .unwrap()
                .failures,
            3
        );

        clock.set(12_998);
        assert_eq!(
            store
                .snapshot(&context, "tenant:workflow:1")
                .await
                .unwrap()
                .failures,
            0
        );
    }

    #[tokio::test]
    async fn manual_disable_without_deadline_stays_open_until_enabled() {
        let clock = TestClock::new(10_000);
        let store = InMemoryWorkflowCircuitBreakerStore::new();
        let context = context(Arc::new(clock.clone()));
        let policy = policy();
        store
            .set_state(
                &context,
                "tenant:workflow:1",
                WorkflowCircuitBreakerState::Open,
                None,
            )
            .await
            .unwrap();
        clock.set(1_000_000);

        let admission = store
            .admit(&context, "tenant:workflow:1", &policy)
            .await
            .unwrap();
        assert!(!admission.admitted);
        assert_eq!(admission.open_until_ms, None);
        store
            .set_state(
                &context,
                "tenant:workflow:1",
                WorkflowCircuitBreakerState::Closed,
                None,
            )
            .await
            .unwrap();
        assert!(
            store
                .admit(&context, "tenant:workflow:1", &policy)
                .await
                .unwrap()
                .admitted
        );
    }

    #[tokio::test]
    async fn closed_success_does_not_reset_failure_counter() {
        let clock = TestClock::new(10_000);
        let store = InMemoryWorkflowCircuitBreakerStore::new();
        let context = context(Arc::new(clock));
        let mut policy = policy();
        policy.failure.threshold = 10;

        store
            .record(
                &context,
                "tenant:workflow:1",
                WorkflowCircuitBreakerMode::CountFailures,
                true,
                &policy,
            )
            .await
            .unwrap();
        store
            .record(
                &context,
                "tenant:workflow:1",
                WorkflowCircuitBreakerMode::CountFailures,
                false,
                &policy,
            )
            .await
            .unwrap();

        let snapshot = store.snapshot(&context, "tenant:workflow:1").await.unwrap();
        assert_eq!(snapshot.state, WorkflowCircuitBreakerState::Closed);
        assert_eq!(snapshot.failures, 1);
    }

    #[tokio::test]
    async fn recovery_failure_reopens_with_a_fresh_expiry() {
        let clock = TestClock::new(10_000);
        let store = InMemoryWorkflowCircuitBreakerStore::new();
        let context = context(Arc::new(clock.clone()));
        let policy = policy();
        store
            .set_state(
                &context,
                "tenant:workflow:1",
                WorkflowCircuitBreakerState::Open,
                Some(12_000),
            )
            .await
            .unwrap();

        clock.set(12_000);
        let admission = store
            .admit(&context, "tenant:workflow:1", &policy)
            .await
            .unwrap();
        assert_eq!(admission.mode, WorkflowCircuitBreakerMode::CountSuccesses);
        store
            .record(&context, "tenant:workflow:1", admission.mode, true, &policy)
            .await
            .unwrap();

        let snapshot = store.snapshot(&context, "tenant:workflow:1").await.unwrap();
        assert_eq!(snapshot.state, WorkflowCircuitBreakerState::Open);
        assert_eq!(snapshot.open_until_ms, Some(14_000));
    }

    #[tokio::test]
    async fn manual_counter_reset_clears_only_the_selected_counter() {
        let clock = TestClock::new(10_000);
        let store = InMemoryWorkflowCircuitBreakerStore::new();
        let context = context(Arc::new(clock));
        let policy = policy();

        store
            .record(
                &context,
                "tenant:workflow:1",
                WorkflowCircuitBreakerMode::CountFailures,
                true,
                &policy,
            )
            .await
            .unwrap();
        store
            .record(
                &context,
                "tenant:workflow:1",
                WorkflowCircuitBreakerMode::CountSuccesses,
                false,
                &policy,
            )
            .await
            .unwrap();
        let snapshot = store
            .reset_counters(&context, "tenant:workflow:1", false, true)
            .await
            .unwrap();

        assert_eq!(snapshot.failures, 1);
        assert_eq!(snapshot.successes, 0);
    }
}
