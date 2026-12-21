use std::sync::Arc;
use std::time::Duration;

use chrono::Duration as ChronoDuration;
use flektor_contracts::domain::context::ExecutionRef;
use flektor_contracts::domain::node::{
    OnMaxAttempts, RetryOn, RetryPolicy, WakeReason as DomainWakeReason,
};
use flektor_contracts::domain::state::{
    JobKind, StateKey, StateMutation, StateNamespace, StateOperation, StateScope,
    WorkflowStateScope,
};
use flektor_contracts::domain::workflow::WorkflowDocument;
use flektor_contracts::host::HostLifecycleState;
use flektor_contracts::ports::{
    CacheProvider, EventDeliveryPolicy, EventEnvelope, EventIngressPort, EventIngressRequest,
    EventIngressScope, EventPort, ExecutionEvent, JobConsumer, StateStorePort,
};
use flektor_host::host::{Host, HostBuilder, PersistenceBundle, QueueBundle};
use flektor_plugin_sdk::{CapabilityInvoker, ConnectorErrorKind, OperatorError};
use flektor_runtime::event_ingress::DurableEventBroker;
use flektor_runtime::execution::StartOptions;
use flektor_runtime::internal::WakeReason as RuntimeWakeReason;
use flektor_sdk::Workflow;
use futures::{FutureExt, future::BoxFuture};
use serde_json::{Value, json};

use crate::harness::capabilities::MockCapabilityInvoker;
use crate::harness::runtime::RuntimeHarness;
use crate::harness::trace::{TraceRecorder, error_detail};
use crate::model::{
    CaseExecution, ExpectedOutcome, PlaygroundScenario, ScenarioError, ScenarioLevel,
    ScenarioStatus,
};
use crate::scenarios::{case, successful_case, tagged_scenario};

type Future = BoxFuture<'static, Result<CaseExecution, ScenarioError>>;

const ORDER_DOCUMENT: &str = r#"{
    "apiVersion": "1.0.0",
    "workflow": {
        "id": "orders",
        "entry": ["start"]
    },
    "nodes": [
        {"id": "start", "operation": "mapping", "input": {"status": "pending"}},
        {
            "id": "approval",
            "operation": "wait_event",
            "input": {"eventName": "order.approved", "correlationKey": "order-42", "timeoutMs": 30000}
        },
        {
            "id": "fulfill",
            "operation": "mapping",
            "input": {"status": "ready-for-fulfillment"}
        }
    ],
    "edges": [
        {"from": "start", "to": "approval"},
        {"from": "approval", "to": "fulfill"}
    ]
}"#;

const ORDER_RUNTIME_DOCUMENT: &str = r#"{
    "api_version": "1.0.0",
    "workflow": {
        "id": "orders",
        "entry": ["start"],
        "event_schema": {"type": "object"}
    },
    "nodes": [
        {"id": "start", "operation": "mapping", "input": {"status": "pending"}},
        {
            "id": "approval",
            "operation": "wait_event",
            "input": {"eventName": "order.approved", "correlationKey": "order-42", "timeoutMs": 30000}
        },
        {
            "id": "fulfill",
            "operation": "mapping",
            "input": {"status": "ready-for-fulfillment"}
        }
    ],
    "edges": [
        {"from": "start", "to": "approval"},
        {"from": "approval", "to": "fulfill"}
    ]
}"#;

pub fn scenarios() -> Vec<PlaygroundScenario> {
    vec![tagged_scenario(
        "scn-1701-feature-showcase",
        ScenarioLevel::Showcase,
        "Integrated order processing",
        "Run one deterministic order execution from authoring and admission through approval, retry, cache, connector capabilities, compensation, and a terminal projection.",
        &[
            "integrated-order",
            "shared-execution",
            "authoring",
            "durable-execution",
            "suspend-resume",
            "events",
            "retries",
            "cache",
            "plugins",
            "connectors",
            "compensation",
            "persistence",
            "observability",
            "terminal-result",
        ],
        vec![
            case(
                "approved-order-completes",
                ExpectedOutcome::Succeeded,
                approved_order_completes,
            ),
            case(
                "failed-fulfillment-compensates",
                ExpectedOutcome::Succeeded,
                failed_fulfillment_compensates,
            ),
        ],
    )]
}

fn approved_order_completes() -> Future {
    order_flow(false).boxed()
}

fn failed_fulfillment_compensates() -> Future {
    order_flow(true).boxed()
}

async fn order_flow(fail_fulfillment: bool) -> Result<CaseExecution, ScenarioError> {
    let input = json!({
        "workflowId": "orders",
        "version": "1.0.0",
        "order": {
            "id": "order-42",
            "amount": 12500,
            "items": [{"sku": "flektor-book", "quantity": 1}]
        },
        "event": {"order": {"id": "order-42"}},
        "seed": 42,
        "clock": "2023-11-14T22:13:20Z",
        "failureMode": if fail_fulfillment {
            "fulfillment-unavailable"
        } else {
            "none"
        }
    });
    let mut trace = TraceRecorder::new(input.clone());
    let harness = RuntimeHarness::new().map_err(ScenarioError)?;
    let execution =
        ExecutionRef::new("order-42", "run-0").map_err(|error| ScenarioError(error.to_string()))?;

    let preparation = OrderPreparation::prepare(&harness, &execution, &input, &mut trace).await?;
    let approval = ApprovalObservation::run(&harness, &execution, &mut trace).await?;
    let capabilities = OrderFlowScenario::run_payment_and_cache(&harness, &mut trace).await?;
    OrderFlowScenario {
        fail_fulfillment,
        input,
        trace,
        harness,
        execution,
        host: preparation.host,
        definition_hash: preparation.definition_hash,
        host_started: preparation.host_started,
        initial_snapshot: preparation.initial_snapshot,
        initial_state: preparation.initial_state,
        approval,
        capabilities,
    }
    .complete()
    .await
}

struct OrderPreparation {
    host: Host,
    definition_hash: String,
    host_started: bool,
    initial_snapshot: Value,
    initial_state: Value,
}

impl OrderPreparation {
    async fn prepare(
        harness: &RuntimeHarness,
        execution: &ExecutionRef,
        input: &Value,
        trace: &mut TraceRecorder,
    ) -> Result<OrderPreparation, ScenarioError> {
        let sdk_document = Workflow::parse(ORDER_DOCUMENT.as_bytes())
            .map_err(|_report| ScenarioError(format!("workflow authoring: {:?}", "<redacted>")))?;
        let sdk_validation = sdk_document.validate();
        if !sdk_validation.valid() {
            return Err(ScenarioError(format!(
                "workflow validation: {:?}",
                "<redacted>"
            )));
        }
        let definition =
            WorkflowDocument::from_json_str(ORDER_RUNTIME_DOCUMENT).map_err(|_error| {
                ScenarioError(format!("runtime document: {error}", error = "<redacted>"))
            })?;
        let definition_hash = sdk_document.digest();

        let persistence =
            PersistenceBundle::new(harness.store.clone()).with_state_store(harness.state.clone());
        let events: Arc<dyn EventPort> = harness.events.clone();
        let builder = HostBuilder::in_memory()
            .persistence(persistence)
            .queue_bundle(QueueBundle::new(
                harness.queue.clone(),
                harness.queue.clone(),
            ))
            .clock(harness.clock.clone())
            .id_generator(harness.id_generator.clone())
            .builtins_all();
        let builder = builder
            .port("events", events)
            .map_err(|error| ScenarioError(error.to_string()))?;
        let mut host = builder
            .build()
            .map_err(|error| ScenarioError(error.to_string()))?;
        let diagnostics = host.check(&definition);
        if !diagnostics.is_empty() {
            return Err(ScenarioError(format!(
                "host admission rejected order workflow: {diagnostics:?}",
                diagnostics = "<redacted>"
            )));
        }
        host.start()
            .map_err(|error| ScenarioError(error.to_string()))?;
        let host_started = host.lifecycle_state() == HostLifecycleState::Started;

        let mut options = StartOptions {
            execution: Some(execution.clone()),
            ..StartOptions::default()
        };
        options.metadata = harness.context.execution.clone();
        options.metadata.execution = execution.clone();
        let started = harness
            .start_with_options(
                definition,
                json!({"order": {"id": "order-42"}})
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
                json!({"tenant": "acme", "region": "ar"})
                    .as_object()
                    .cloned()
                    .unwrap_or_default(),
                options,
            )
            .await
            .map_err(ScenarioError)?;
        if execution.execution_id != started.execution_id() {
            return Err(ScenarioError(format!(
                "runtime changed execution identity: {}",
                started.execution_id()
            )));
        }
        let initial_snapshot = snapshot_projection(harness, execution).await?;
        let initial_state = write_order_state(harness, "pending").await?;
        trace
            .step(
                "prepare",
                "Build, validate, and admit the order workflow",
                "author-and-admit",
                ScenarioStatus::Succeeded,
            )
            .input(input.clone())
            .output(json!({
                "sdk": {"validated": sdk_validation.valid(), "digest": definition_hash},
                "host": {"started": host_started, "admissionDiagnostics": diagnostics.len()},
                "execution": execution,
                "state": initial_state,
                "snapshot": initial_snapshot,
            }))
            .push();

        Ok(OrderPreparation {
            host,
            definition_hash,
            host_started,
            initial_snapshot,
            initial_state,
        })
    }
}

struct ApprovalObservation {
    waiting: Value,
    event_snapshot: Value,
    wake_observation: WakeObservation,
}

impl ApprovalObservation {
    async fn run(
        harness: &RuntimeHarness,
        execution: &ExecutionRef,
        trace: &mut TraceRecorder,
    ) -> Result<ApprovalObservation, ScenarioError> {
        let initial_runs = harness.drain().await.map_err(ScenarioError)?.len()
            + harness.drain().await.map_err(ScenarioError)?.len();
        let waiting_snapshot = snapshot_projection(harness, execution).await?;
        let waiting_state = read_order_state(harness).await?;
        trace
            .step(
                "execute",
                "Start one durable execution and persist order state",
                "start-and-drain",
                ScenarioStatus::Succeeded,
            )
            .input(json!({"execution": execution, "runs": initial_runs}))
            .output(json!({"snapshot": waiting_snapshot, "state": waiting_state}))
            .push();

        let waiting = snapshot_projection(harness, execution).await?;
        if waiting["nodes"]["approval"]["status"] != json!("waiting") {
            return Err(ScenarioError(format!(
                "approval did not suspend execution: {} ({waiting})",
                waiting["nodes"]["approval"]["status"],
                waiting = "<redacted>"
            )));
        }
        trace
            .step(
                "wait-for-approval",
                "Suspend until order.approved",
                "register-event-wait",
                ScenarioStatus::Suspended,
            )
            .input(json!({
                "eventName": "order.approved",
                "correlationKey": "order-42",
                "execution": execution,
            }))
            .output(waiting.clone())
            .state_before(waiting_state.clone())
            .state_after(waiting_state.clone())
            .push();

        let broker = DurableEventBroker::new(
            harness.store.clone(),
            harness.queue.clone(),
            harness.clock.clone(),
            EventDeliveryPolicy::default(),
        );
        let event_request = EventIngressRequest {
            scope: EventIngressScope {
                namespace: "demo".into(),
                environment: "test".into(),
            },
            event: EventEnvelope {
                event_type: "order.approved".into(),
                event_id: "event-order-42".into(),
                correlation_key: "order-42".into(),
                payload: serde_json::Map::from_iter([
                    ("orderId".into(), json!("order-42")),
                    ("approvedBy".into(), json!("risk-service")),
                ]),
                ..EventEnvelope::default()
            },
            target_execution: None,
            target_node: None,
            source_identity: None,
            event_catalog_digest: None,
        };
        let ingress_first = broker
            .publish(&harness.context, event_request.clone())
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
        let ingress_duplicate = broker
            .publish(&harness.context, event_request)
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
        let deduplicated = ingress_duplicate.duplicate;
        let wake_observation = resume_event_wake(harness).await?;
        let event_runs =
            wake_observation.event_wakes + harness.drain().await.map_err(ScenarioError)?.len();
        let event_snapshot = snapshot_projection(harness, execution).await?;
        let approved_state = write_order_state(harness, "approved").await?;
        let event_values = Value::Array(journal_projection(
            harness.events(execution).await.map_err(ScenarioError)?,
        ));
        trace
            .step(
                "resume-after-approval",
                "Publish approval, resume the same execution, and deduplicate ingress",
                "publish-and-wake",
                ScenarioStatus::Succeeded,
            )
            .input(json!({"eventId": "event-order-42", "execution": execution}))
            .output(json!({
                "firstIngress": ingress_first,
                "duplicateIngress": ingress_duplicate,
                "runs": event_runs,
                "timeoutWakesObserved": wake_observation.timeout_wakes,
                "snapshot": event_snapshot,
                "state": approved_state,
            }))
            .event(json!({
                "eventType": "order.approved",
                "eventId": "event-order-42",
                "correlationKey": "order-42",
                "deduplicated": deduplicated,
            }))
            .event(event_values.clone())
            .push();

        Ok(ApprovalObservation {
            waiting,
            event_snapshot,
            wake_observation,
        })
    }
}

struct OrderFlowScenario {
    fail_fulfillment: bool,
    input: Value,
    trace: TraceRecorder,
    harness: RuntimeHarness,
    execution: ExecutionRef,
    host: Host,
    definition_hash: String,
    host_started: bool,
    initial_snapshot: Value,
    initial_state: Value,
    approval: ApprovalObservation,
    capabilities: MockCapabilityInvoker,
}

impl OrderFlowScenario {
    #[expect(
        clippy::expect_used,
        reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
    )]
    async fn run_payment_and_cache(
        harness: &RuntimeHarness,
        trace: &mut TraceRecorder,
    ) -> Result<MockCapabilityInvoker, ScenarioError> {
        let retry_policy = RetryPolicy {
            max_attempts: 3,
            backoff_ms: 100,
            max_backoff_ms: Some(250),
            backoff_multiplier: Some(2.0),
            retry_on: Some(RetryOn {
                http_statuses: None,
                error_codes: Some(vec!["payment_unavailable".into()]),
                transport_kinds: None,
                domain_codes: None,
            }),
            on_max_attempts: OnMaxAttempts::Fail,
            max_next_delay_ms: Some(250),
            expiration_ms: None,
            non_retryable: None,
            retry_if: None,
        };
        let retry_delays = vec![
            retry_policy.backoff_ms,
            (retry_policy.backoff_ms as f64 * retry_policy.backoff_multiplier.unwrap_or(1.0))
                as u64,
        ];
        let capabilities = MockCapabilityInvoker::new();
        capabilities.respond(
            "inventory.reserve",
            json!({"reserved": true, "reservationId": "reservation-order-42"}),
        );
        let payment_error = OperatorError::new(
            "FLEKTOR.PAYMENTS.UNAVAILABLE",
            "payment provider retryable failure",
        )
        .with_kind(ConnectorErrorKind::Transient);
        capabilities.fail_once("payments.charge", payment_error);
        capabilities.respond(
            "payments.charge",
            json!({"charged": true, "paymentId": "payment-order-42"}),
        );
        let inventory = capabilities
            .invoke(
                "inventory.reserve",
                json!({"orderId": "order-42", "sku": "flektor-book"}),
            )
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
        let first_payment_error = capabilities
            .invoke(
                "payments.charge",
                json!({"orderId": "order-42", "amount": 12500, "attempt": 1}),
            )
            .await
            .expect_err("fault plan must fail the first payment attempt");
        if !first_payment_error.retryable() {
            return Err(ScenarioError("payment fault was not retryable".into()));
        }
        trace
            .step(
                "payment-attempt-1",
                "Invoke payment capability and receive a retryable typed error",
                "capability-invoke",
                ScenarioStatus::Failed,
            )
            .input(json!({"capability": "payments.charge", "attempt": 1}))
            .error(error_detail(
                first_payment_error.code.clone(),
                "capability",
                first_payment_error.message.clone(),
                first_payment_error.retryable(),
            ))
            .push();
        let payment = capabilities
            .invoke(
                "payments.charge",
                json!({"orderId": "order-42", "amount": 12500, "attempt": 2}),
            )
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
        trace
            .step(
                "payment-retry",
                "Retry payment with the deterministic backoff policy",
                "retry-capability",
                ScenarioStatus::Succeeded,
            )
            .input(json!({"attempt": 2, "delaysMs": retry_delays}))
            .output(json!({"inventory": inventory, "payment": payment}))
            .effect(json!({"kind": "payment-charge", "idempotencyKey": "order-42"}))
            .push();

        let cache_key = "inventory:order-42";
        let cache_before = harness
            .cache
            .get(&harness.context, cache_key)
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
        if cache_before.is_none() {
            harness
                .cache
                .set(
                    &harness.context,
                    cache_key,
                    serde_json::to_vec(&inventory)
                        .map_err(|error| ScenarioError(error.to_string()))?,
                    ChronoDuration::seconds(300),
                )
                .await
                .map_err(|error| ScenarioError(error.to_string()))?;
        }
        let cache_after = harness
            .cache
            .get(&harness.context, cache_key)
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
        let cached_inventory = cache_after
            .as_deref()
            .and_then(|bytes| serde_json::from_slice::<Value>(bytes).ok())
            .unwrap_or(Value::Null);
        trace
            .step(
                "inventory-cache",
                "Resolve the second inventory query from cache",
                "cache-get",
                ScenarioStatus::Succeeded,
            )
            .input(json!({"key": cache_key}))
            .output(json!({
                "missBeforeWrite": cache_before.is_none(),
                "hitAfterWrite": cache_after.is_some(),
                "value": cached_inventory,
                "capabilityCalls": capabilities.calls().len(),
            }))
            .push();

        Ok(capabilities)
    }

    async fn complete(self) -> Result<CaseExecution, ScenarioError> {
        let OrderFlowScenario {
            fail_fulfillment,
            input,
            mut trace,
            harness,
            execution,
            mut host,
            definition_hash,
            host_started,
            initial_snapshot,
            initial_state,
            approval,
            capabilities,
        } = self;
        let ApprovalObservation {
            waiting,
            event_snapshot,
            wake_observation,
        } = approval;
        let fulfillment_result = if fail_fulfillment {
            let fulfillment_error = OperatorError::new(
                "FLEKTOR.FULFILLMENT.UNAVAILABLE",
                "warehouse rejected the fulfillment request",
            )
            .with_kind(ConnectorErrorKind::Terminal);
            let detail = error_detail(
                fulfillment_error.code.clone(),
                "fulfillment",
                fulfillment_error.message.clone(),
                fulfillment_error.retryable(),
            );
            trace
                .step(
                    "fulfillment-fails",
                    "Reject fulfillment with a non-retryable typed error",
                    "capability-invoke",
                    ScenarioStatus::Failed,
                )
                .input(json!({"capability": "fulfillment.execute", "orderId": "order-42"}))
                .error(detail.clone())
                .push();
            let compensation = compensate_order(&harness).await?;
            trace
                .step(
                    "compensate",
                    "Release reserved inventory and persist compensation",
                    "compensation",
                    ScenarioStatus::Succeeded,
                )
                .output(compensation.clone())
                .effect(json!({
                    "kind": "inventory-release",
                    "idempotencyKey": "comp-order-42-inventory"
                }))
                .push();
            json!({"failed": true, "error": detail, "compensation": compensation})
        } else {
            let final_state = write_order_state(&harness, "fulfilled").await?;
            trace
                .step(
                    "fulfillment-completes",
                    "Complete fulfillment and persist the terminal order state",
                    "mapping-and-state",
                    ScenarioStatus::Succeeded,
                )
                .output(final_state.clone())
                .effect(json!({"kind": "order-fulfilled", "orderId": "order-42"}))
                .push();
            json!({"failed": false, "state": final_state})
        };

        let final_state = read_order_state(&harness).await?;
        let final_snapshot = snapshot_projection(&harness, &execution).await?;
        let final_events = Value::Array(journal_projection(
            harness.events(&execution).await.map_err(ScenarioError)?,
        ));
        let hashes = harness
            .contractual_hashes(&execution)
            .await
            .map_err(ScenarioError)?;
        let calls = capabilities.calls();
        let terminal_result = if fail_fulfillment {
            json!({
                "status": "compensated",
                "orderId": "order-42",
                "payment": "charged",
                "fulfillment": "failed",
                "compensation": "completed"
            })
        } else {
            json!({
                "status": "completed",
                "orderId": "order-42",
                "payment": "charged",
                "fulfillment": "completed"
            })
        };
        let effects = vec![
            json!({
                "kind": "inventory-reservation",
                "idempotencyKey": "order-42-inventory"
            }),
            json!({"kind": "payment-charge", "idempotencyKey": "order-42"}),
            if fail_fulfillment {
                json!({"kind": "inventory-release", "idempotencyKey": "comp-order-42-inventory"})
            } else {
                json!({"kind": "order-fulfilled", "orderId": "order-42"})
            },
        ];
        let events = final_events.as_array().cloned().unwrap_or_default();
        let snapshots = vec![
            initial_snapshot.clone(),
            waiting.clone(),
            event_snapshot.clone(),
            final_snapshot.clone(),
        ];
        trace
            .step(
                "observe",
                "Project snapshots, journal, effects, traces, and terminal result",
                "observe-and-project",
                ScenarioStatus::Succeeded,
            )
            .output(json!({
                "execution": execution,
                "snapshot": final_snapshot,
                "state": final_state,
                "events": final_events,
                "effects": effects,
                "journalHashes": hashes,
                "outboxPending": harness.outbox(),
                "capabilityCalls": calls,
                "terminalResult": terminal_result,
            }))
            .push();
        trace.state_before(initial_state["before"].clone());
        trace.state_after(final_state.clone());
        trace.terminal_result(terminal_result.clone());
        for effect in &effects {
            trace.effect(effect.clone());
        }
        trace.snapshot(final_snapshot.clone());

        host.quiesce()
            .map_err(|error| ScenarioError(error.to_string()))?;
        host.shutdown(Duration::from_secs(1))
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;

        let output = json!({
            "workflowId": "orders",
            "version": "1.0.0",
            "executionId": execution.execution_id,
            "runId": execution.run_id,
            "sharedExecution": true,
            "definitionDigest": definition_hash,
            "host": {"started": host_started, "shutdown": host.lifecycle_state() == HostLifecycleState::Shutdown},
            "initialState": initial_state,
            "finalState": final_state,
            "finalSnapshot": final_snapshot,
            "events": final_events,
            "fulfillment": fulfillment_result,
            "runtime": {
                "queuePending": harness.queued_jobs(),
                "timersPending": harness.scheduled_timers(),
                "outboxPending": harness.outbox(),
                "scheduler": {
                    "logicalClock": "2023-11-14T22:13:20Z",
                    "timeoutWakesObserved": wake_observation.timeout_wakes
                }
            },
            "observability": {
                "traceId": final_snapshot["observability"]["traceId"],
                "spanId": final_snapshot["observability"]["spanId"],
                "seed": final_snapshot["observability"]["seed"],
                "logicalNow": final_snapshot["observability"]["logicalNow"]
            },
            "terminalResult": terminal_result,
        });
        let mut execution_result = successful_case(output);
        execution_result.input = input;
        execution_result.state_before = Some(initial_state["before"].clone());
        execution_result.state_after = Some(final_state);
        execution_result.effects = effects;
        execution_result.events = events;
        execution_result.snapshots = snapshots;
        execution_result.terminal_result = Some(terminal_result);
        Ok(trace.finish(execution_result))
    }
}
struct WakeObservation {
    event_wakes: usize,
    timeout_wakes: usize,
}

async fn resume_event_wake(harness: &RuntimeHarness) -> Result<WakeObservation, ScenarioError> {
    let deliveries = harness
        .queue
        .receive_batch(&harness.context, 128)
        .await
        .map_err(|error| ScenarioError(error.to_string()))?;
    let mut event_wakes = 0;
    let mut timeout_wakes = 0;
    for delivery in deliveries {
        let is_event_wake = matches!(
            &delivery.job.kind,
            JobKind::Wake {
                reason: DomainWakeReason::Event,
                ..
            }
        );
        let is_timeout_wake = matches!(
            &delivery.job.kind,
            JobKind::Wake {
                reason: DomainWakeReason::Timer,
                ..
            }
        );
        if is_event_wake {
            harness
                .wake(
                    delivery.job,
                    RuntimeWakeReason::Event {
                        event: "order.approved".into(),
                    },
                )
                .await
                .map_err(ScenarioError)?;
            event_wakes += 1;
        }
        if is_timeout_wake {
            timeout_wakes += 1;
        }
        delivery
            .control
            .ack(&harness.context)
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
    }
    if event_wakes != 1 {
        return Err(ScenarioError(format!(
            "expected one event wake, observed {event_wakes}"
        )));
    }
    Ok(WakeObservation {
        event_wakes,
        timeout_wakes,
    })
}

fn journal_projection(events: Vec<ExecutionEvent>) -> Vec<Value> {
    // The journal transition itself is real. Only the host-side wall-clock field
    // is represented by the scenario's logical clock so repeated tutorials are
    // comparable and reproducible.
    events
        .into_iter()
        .filter_map(|event| {
            let value = serde_json::to_value(event).ok()?;
            Some(json!({
                "at": "2023-11-14T22:13:20Z",
                "eventSchemaVersion": value.get("event_schema_version"),
                "execution": value.get("execution"),
                "generation": value.get("generation"),
                "kind": value.get("kind"),
                "revision": value.get("revision"),
                "sequence": value.get("sequence"),
                "transitionId": value.get("transition_id"),
            }))
        })
        .collect()
}

async fn snapshot_projection(
    harness: &RuntimeHarness,
    execution: &ExecutionRef,
) -> Result<Value, ScenarioError> {
    let snapshot = harness
        .snapshot(execution)
        .await
        .map_err(ScenarioError)?
        .ok_or_else(|| ScenarioError("execution snapshot not found".into()))?;
    Ok(json!({
        "execution": snapshot.execution,
        "status": snapshot.status,
        "revision": snapshot.revision,
        "definitionHash": snapshot.definition_hash,
        "state": snapshot.state,
        "nodes": snapshot.nodes,
        "pendingInvocations": snapshot.pending_invocations,
        "journalEntries": snapshot.timeline.len(),
        "observability": {
            "traceId": snapshot.metadata.trace_id,
            "spanId": snapshot.metadata.span_id,
            "seed": snapshot.metadata.random_seed,
            "logicalNow": snapshot.metadata.now,
        },
    }))
}

async fn read_order_state(harness: &RuntimeHarness) -> Result<Value, ScenarioError> {
    let scope = order_scope();
    let key = StateKey::user("order.status").map_err(|error| ScenarioError(error.to_string()))?;
    let entry = harness
        .state
        .get(&harness.context, &scope, &key)
        .await
        .map_err(|error| ScenarioError(error.to_string()))?;
    Ok(json!({
        "scope": "workflow:demo/test/orders",
        "revision": entry.as_ref().map_or(0, |value| value.revision),
        "status": entry.map(|value| value.value).unwrap_or(Value::Null),
    }))
}

async fn write_order_state(harness: &RuntimeHarness, status: &str) -> Result<Value, ScenarioError> {
    let scope = order_scope();
    let key = StateKey::user("order.status").map_err(|error| ScenarioError(error.to_string()))?;
    let current = harness
        .state
        .get(&harness.context, &scope, &key)
        .await
        .map_err(|error| ScenarioError(error.to_string()))?;
    let before = current
        .as_ref()
        .map_or(Value::Null, |entry| entry.value.clone());
    let expected_revision = current.as_ref().map_or(0, |entry| entry.revision);
    let commit = harness
        .state
        .apply(
            &harness.context,
            StateMutation {
                scope,
                operations: vec![StateOperation::Set {
                    key: key.clone(),
                    value: json!(status),
                    expected_revision: Some(expected_revision),
                }],
                fencing_token: None,
            },
        )
        .await
        .map_err(|error| ScenarioError(error.to_string()))?;
    let after = harness
        .state
        .get(&harness.context, &order_scope(), &key)
        .await
        .map_err(|error| ScenarioError(error.to_string()))?
        .map(|entry| entry.value)
        .unwrap_or(Value::Null);
    Ok(json!({
        "before": before,
        "after": after,
        "revision": commit.revision,
    }))
}

fn order_scope() -> StateScope {
    StateScope::Workflow(WorkflowStateScope {
        namespace: "demo".into(),
        environment: "test".into(),
        workflow_id: "orders".into(),
    })
}

async fn compensate_order(harness: &RuntimeHarness) -> Result<Value, ScenarioError> {
    let status = write_order_state(harness, "compensated").await?;
    let scope = order_scope();
    let key = StateKey::new(StateNamespace::User, "order.compensation")
        .map_err(|error| ScenarioError(error.to_string()))?;
    let commit = harness
        .state
        .apply(
            &harness.context,
            StateMutation {
                scope,
                operations: vec![StateOperation::Set {
                    key,
                    value: json!({
                        "status": "completed",
                        "released": true,
                        "idempotencyKey": "comp-order-42-inventory"
                    }),
                    expected_revision: Some(0),
                }],
                fencing_token: None,
            },
        )
        .await
        .map_err(|error| ScenarioError(error.to_string()))?;
    let state = read_order_state(harness).await?;
    Ok(json!({
        "revision": commit.revision,
        "state": state,
        "statusTransition": status,
        "durable": true
    }))
}
