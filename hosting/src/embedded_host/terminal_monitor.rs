//! Terminal-result monitor of the embedded Control host.
//!
//! Each monitored start follows the sequence *outcome → delivery or discard → cleanup*: the
//! monitor waits until the execution is terminal, builds the response from the durable outcome,
//! completes the matching result reservation (or discards the response when nobody is waiting),
//! and only then releases the execution. Cleanup retries are bounded; when they are exhausted the
//! key stays in the pending set, which closes readiness and gates new starts. Metrics and logs
//! carry the cleanup phase and error classification, never payloads.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time::Instant as TimeInstant;
use tokio::time::sleep as TimeSleep;
use tokio::time::sleep_until as TimeSleepUntil;

use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::sync::{Mutex, RwLock, watch};
use tokio_util::sync::CancellationToken;

use crate::contracts::ports::{
    ControlReceiptIdentity, ControlReceiptRecord, ExecutionAuditCompletion,
    ExecutionAuditConnectorKey, ExecutionAuditIdentity, PurgeReport,
};
use crate::contracts::telemetry::Metrics;
use crate::domain::context::NodeContext;
use crate::domain::error::{CoreError, ErrorCode, ErrorPhase, FlektorError};
use crate::domain::state::{ExecutionTrace, ExecutionView};
use crate::domain::utils::{CanonicalJson, JsonMap};
use crate::engine_core::host::product::terminal_output;
use crate::engine_core::internal::{
    ControlScope, ExecutionRef as CoreExecutionRef, FlektorRuntime,
};
use crate::protocol_impl::WorkerActivationBroker;
use crate::protocol_impl::embedded_host::result_reservations::ResultReservations;
use crate::protocol_impl::embedded_host::start_admission::StatelessStartLease;
use crate::protocol_impl::embedded_host::terminal_cleanup::TerminalCleanup;
use crate::protocol_impl::embedded_host::terminal_retention::{RetentionLease, TerminalRetention};
use crate::protocol_impl::embedded_host::terminal_wakeups::TerminalWaiter;
use crate::protocol_impl::embedded_host::workflow_results::WorkflowResults;
use crate::protocol_impl::embedded_host::{
    ResultSessionKey, TERMINAL_PURGE_RETRY_INITIAL, TERMINAL_RESULT_POLL_INTERVAL,
    durable_error_envelope, log_terminal_cleanup_failure, result_session_key, span_export_enabled,
    trace_for_view,
};
use crate::protocol_impl::flektor_control_v1 as pb;

// A start can become terminal without a worker delivery to send a notification.
const TERMINAL_SIGNAL_FALLBACK_INTERVAL: Duration = Duration::from_secs(1);

pub(super) struct TerminalResultMonitor {
    pub(super) runtime: Arc<RwLock<FlektorRuntime>>,
    pub(super) reservations: Arc<ResultReservations>,
    pub(super) workflow_results: Arc<WorkflowResults>,
    pub(super) terminal_signal: Option<watch::Receiver<bool>>,
    /// Set when the store shares executions with other processes and sends hints.
    pub(super) terminal_waiter: Option<TerminalWaiter>,
    pub(super) receipts: Arc<Mutex<BTreeMap<ControlReceiptIdentity, ControlReceiptRecord>>>,
    pub(super) pending_purges: Arc<Mutex<BTreeSet<ResultSessionKey>>>,
    pub(super) failed_purges: Arc<Mutex<BTreeSet<ResultSessionKey>>>,
    pub(super) purge_idempotency_keys: Arc<Mutex<BTreeMap<ResultSessionKey, String>>>,
    pub(super) worker_broker: Option<Arc<WorkerActivationBroker>>,
    pub(super) retention: Option<Arc<TerminalRetention>>,
    pub(super) retention_window: Duration,
    pub(super) retention_capacity: usize,
    pub(super) cancellation: CancellationToken,
    pub(super) scope: ControlScope,
    pub(super) execution: CoreExecutionRef,
    pub(super) admission_lease: Option<StatelessStartLease>,
    pub(super) purge_terminal_record: bool,
    pub(super) max_failures: u64,
    pub(super) retry_initial: Duration,
    pub(super) retry_max: Duration,
}

impl TerminalResultMonitor {
    /// Waits for a terminal signal or polls an unsignaled store, then delivers and cleans up.
    pub(super) async fn run(mut self) {
        let key = result_session_key(&self.scope, &self.execution);
        let mut terminal_signal = self.terminal_signal.clone();
        let mut load_failures = 0_u64;
        let mut retry_delay = self.retry_initial;
        loop {
            let handle = { self.runtime.read().await.read_handle() };
            let loaded = tokio::select! {
                () = self.cancellation.cancelled() => return,
                loaded = handle.load_terminal_execution_with_invocation(
                    &self.execution,
                    "terminal-result-monitor",
                ) => loaded,
            };
            match loaded {
                Ok(Some(view)) if view.status.is_terminal() => {
                    self.admission_lease.take();
                    let retention = self.retention.as_ref().map(|retention| {
                        retention.retain(
                            key.clone(),
                            Instant::now(),
                            self.retention_window,
                            self.retention_capacity,
                        )
                    });
                    let include_trace_id = {
                        let runtime = self.runtime.read().await;
                        span_export_enabled(&runtime)
                    };
                    let trace = trace_for_view(&view, include_trace_id);
                    let audit = {
                        let runtime = self.runtime.read().await;
                        runtime
                            .host()
                            .ports()
                            .connector::<ExecutionAuditConnectorKey>()
                            .ok()
                    };
                    let (mut response, output_digest) = if audit.is_some() {
                        Self::terminal_response_with_trace_and_digest(&view, &trace)
                    } else {
                        (Self::terminal_response_with_trace(&view, &trace), None)
                    };
                    let mut audit_failed = false;
                    if let Some(audit) = audit {
                        let mut context = NodeContext::new().with_execution(
                            &view.execution,
                            "execution-audit-complete",
                            &view.metadata,
                        );
                        context.cancellation = self.cancellation.clone();
                        let status = view.status.as_str().to_owned();
                        let error_code = if matches!(status.as_str(), "succeeded" | "completed") {
                            None
                        } else {
                            Some(durable_error_envelope(&view, &status).code_str().to_owned())
                        };
                        let record = ExecutionAuditCompletion {
                            identity: ExecutionAuditIdentity {
                                scope: view.metadata.scope.clone(),
                                execution: view.execution.clone(),
                            },
                            workflow_id: view.definition.workflow.id.clone(),
                            workflow_version: view.metadata.version.clone(),
                            definition_digest: format!("sha256:{}", view.definition_hash),
                            status,
                            error_code,
                            started_at: view.started_at,
                            finished_at: view.finished_at.unwrap_or_else(chrono::Utc::now),
                            trace: serde_json::to_value(&trace).unwrap_or(Value::Null),
                            output_digest,
                        };
                        if audit.complete(&context, record).await.is_err() {
                            audit_failed = true;
                            response = execution_audit_failed_response(response, &view);
                        }
                    }
                    if self.purge_terminal_record {
                        self.pending_purges.lock().await.insert(key.clone());
                    }
                    self.reservations.complete(&key, response);
                    self.workflow_results.finish(&key, audit_failed);
                    if self.purge_terminal_record {
                        self.cleanup(&key).await;
                    } else if let (Some(retention), Some((lease, evicted))) =
                        (&self.retention, retention)
                    {
                        self.retain_until_expiry(retention, &key, lease, evicted)
                            .await;
                    }
                    return;
                }
                Ok(_) => {
                    load_failures = 0;
                    retry_delay = self.retry_initial;
                    if let Some(waiter) = &self.terminal_waiter {
                        tokio::select! {
                            () = self.cancellation.cancelled() => return,
                            () = waiter.wait(
                                TERMINAL_RESULT_POLL_INTERVAL,
                                TERMINAL_SIGNAL_FALLBACK_INTERVAL,
                            ) => {}
                        }
                    } else if let Some(signal) = terminal_signal.as_mut() {
                        let changed = tokio::select! {
                            () = self.cancellation.cancelled() => return,
                            changed = signal.changed() => Some(changed),
                            () = TimeSleep(TERMINAL_SIGNAL_FALLBACK_INTERVAL) => None,
                        };
                        if changed.is_some_and(|result| result.is_err()) {
                            terminal_signal = None;
                        }
                    } else if !self.pause(TERMINAL_RESULT_POLL_INTERVAL).await {
                        return;
                    }
                }
                Err(error) => {
                    load_failures += 1;
                    if load_failures == self.max_failures {
                        Metrics::stateless_terminal_cleanup_failed("load");
                        log_terminal_cleanup_failure("load", &error);
                        self.pending_purges.lock().await.insert(key.clone());
                        self.failed_purges.lock().await.insert(key.clone());
                        self.reservations.discard(&key);
                        self.workflow_results.abandon(&key);
                        return;
                    }
                    if !self.pause(retry_delay).await {
                        return;
                    }
                    retry_delay = retry_delay.saturating_mul(2).min(self.retry_max);
                }
            }
        }
    }

    /// Builds the response of a finished execution again, for a result that is taken after this
    /// monitor ended. An execution whose audit record failed keeps its output withheld.
    pub(super) fn deliverable_response(
        view: &ExecutionView,
        audit_failed: bool,
    ) -> pb::TakeExecutionResultResponse {
        let response = Self::terminal_response_with_trace(view, &trace_for_view(view, false));
        if audit_failed {
            execution_audit_failed_response(response, view)
        } else {
            response
        }
    }

    #[cfg(test)]
    fn terminal_response(
        view: &ExecutionView,
        include_trace_id: bool,
    ) -> pb::TakeExecutionResultResponse {
        let trace = trace_for_view(view, include_trace_id);
        Self::terminal_response_with_trace(view, &trace)
    }

    fn terminal_response_with_trace(
        view: &ExecutionView,
        trace: &ExecutionTrace,
    ) -> pb::TakeExecutionResultResponse {
        Self::terminal_response_with_optional_digest(view, trace, false).0
    }

    fn terminal_response_with_trace_and_digest(
        view: &ExecutionView,
        trace: &ExecutionTrace,
    ) -> (pb::TakeExecutionResultResponse, Option<String>) {
        Self::terminal_response_with_optional_digest(view, trace, true)
    }

    fn terminal_response_with_optional_digest(
        view: &ExecutionView,
        trace: &ExecutionTrace,
        include_digest: bool,
    ) -> (pb::TakeExecutionResultResponse, Option<String>) {
        let status = view.status.as_str().to_owned();
        let trace_id = trace.trace_id.clone().unwrap_or_default();
        let trace_json = serde_json::to_string(trace).unwrap_or_else(|_| "{}".into());
        let mut output_digest = None;
        let (result_json, error_message, error_envelope_json) =
            if status == "succeeded" || status == "completed" || status == "short_circuited" {
                match terminal_output(view) {
                    Ok(output) => {
                        if include_digest {
                            output_digest = execution_output_digest_from_output(&output);
                        }
                        (
                            serde_json::to_vec(&Value::Object(output))
                                .unwrap_or_else(|_| b"{}".to_vec()),
                            String::new(),
                            Vec::new(),
                        )
                    }
                    Err(error) => {
                        let envelope = FlektorError::scoped(
                            "sdk",
                            "ENGINE_INVALID_RESPONSE",
                            ErrorPhase::Dispatch,
                            error.to_string(),
                        );
                        (
                            Vec::new(),
                            envelope.message.clone(),
                            serde_json::to_vec(&envelope).unwrap_or_default(),
                        )
                    }
                }
            } else {
                let envelope = durable_error_envelope(view, &status);
                if include_digest {
                    output_digest = execution_output_digest(view);
                }
                (
                    Vec::new(),
                    envelope.message.clone(),
                    serde_json::to_vec(&envelope).unwrap_or_default(),
                )
            };
        (
            pb::TakeExecutionResultResponse {
                status,
                result_json,
                error_message,
                trace_json,
                error_envelope_json,
                trace_id,
            },
            output_digest,
        )
    }

    async fn cleanup(&self, key: &ResultSessionKey) {
        let scope = ControlScope {
            organization: key.0.clone(),
            namespace: key.1.clone(),
            environment: key.2.clone(),
        };
        let Ok(execution) = CoreExecutionRef::new(key.3.clone(), key.4.clone()) else {
            return;
        };
        self.cleanup_execution(key, &scope, &execution).await;
    }

    async fn retain_until_expiry(
        &self,
        retention: &TerminalRetention,
        key: &ResultSessionKey,
        lease: RetentionLease,
        evicted: Vec<ResultSessionKey>,
    ) {
        for evicted_key in evicted {
            self.pending_purges.lock().await.insert(evicted_key.clone());
            self.cleanup(&evicted_key).await;
        }
        let expires_at = TimeInstant::from_std(lease.expires_at);
        tokio::select! {
            () = self.cancellation.cancelled() => return,
            () = lease.cancellation.cancelled() => return,
            () = TimeSleepUntil(expires_at) => {}
        }
        if retention.expire(key, lease.generation, TimeInstant::now().into_std()) {
            self.pending_purges.lock().await.insert(key.clone());
            self.cleanup(key).await;
        }
    }

    async fn cleanup_execution(
        &self,
        key: &ResultSessionKey,
        scope: &ControlScope,
        execution: &CoreExecutionRef,
    ) {
        let mut retry_delay = TERMINAL_PURGE_RETRY_INITIAL;
        for attempt in 1..=self.max_failures {
            let cleaned = tokio::select! {
                () = self.cancellation.cancelled() => return,
                cleaned = self.cleanup_once(scope, execution) => cleaned,
            };
            match cleaned {
                Ok(report) => {
                    self.release_bookkeeping(&report, execution).await;
                    self.failed_purges.lock().await.remove(key);
                    self.pending_purges.lock().await.remove(key);
                    self.purge_idempotency_keys.lock().await.remove(key);
                    return;
                }
                Err(error) if attempt == self.max_failures => {
                    self.failed_purges.lock().await.insert(key.clone());
                    Metrics::stateless_terminal_cleanup_failed("purge");
                    log_terminal_cleanup_failure("purge", &error);
                    return;
                }
                Err(_) => {
                    self.failed_purges.lock().await.insert(key.clone());
                    if !self.pause(retry_delay).await {
                        return;
                    }
                    retry_delay = retry_delay.saturating_mul(2).min(self.retry_max);
                }
            }
        }
    }

    async fn cleanup_once(
        &self,
        scope: &ControlScope,
        execution: &CoreExecutionRef,
    ) -> Result<PurgeReport, CoreError> {
        let handle = { self.runtime.read().await.read_handle() };
        TerminalCleanup::resolve(&handle)?
            .run(scope, execution)
            .await
    }

    async fn release_bookkeeping(&self, report: &PurgeReport, execution: &CoreExecutionRef) {
        self.receipts
            .lock()
            .await
            .retain(|identity, _| identity.execution != *execution);
        if let Some(broker) = &self.worker_broker {
            broker
                .release_execution_activations(&execution.execution_id)
                .await;
        }
        if !report.retained.is_empty() {
            tracing::debug!(
                retained = ?report.retained,
                "stateless cleanup kept live obligations that drain on their own"
            );
        }
    }

    async fn pause(&self, delay: Duration) -> bool {
        tokio::select! {
            () = self.cancellation.cancelled() => false,
            () = TimeSleep(delay) => true,
        }
    }
}

fn execution_output_digest(view: &ExecutionView) -> Option<String> {
    let output = terminal_output(view).ok()?;
    execution_output_digest_from_output(&output)
}

fn execution_output_digest_from_output(output: &JsonMap) -> Option<String> {
    let bytes = CanonicalJson::serialize(output).ok()?;
    Some(format!("sha256:{}", hex::encode(Sha256::digest(bytes))))
}

fn execution_audit_failed_response(
    mut response: pb::TakeExecutionResultResponse,
    view: &ExecutionView,
) -> pb::TakeExecutionResultResponse {
    let mut error = FlektorError::new(
        ErrorCode::AuditRecordFailed,
        ErrorPhase::Dispatch,
        "execution completed but its audit record was not accepted; effects may exist",
    );
    error.details.insert(
        "executionId".into(),
        Value::String(view.execution.execution_id.to_string()),
    );
    error.details.insert(
        "runId".into(),
        Value::String(view.execution.run_id.to_string()),
    );
    error.details.insert(
        "workflowStatus".into(),
        Value::String(view.status.as_str().to_owned()),
    );
    error
        .details
        .insert("effectsMayExist".into(), Value::Bool(true));
    response.result_json.clear();
    response.error_message.clone_from(&error.message);
    response.error_envelope_json = serde_json::to_vec(&error).unwrap_or_default();
    response
}

#[cfg(test)]
mod tests {
    use std::hint::black_box;
    use std::time::Instant;

    use serde_json::json;

    use super::{
        TerminalResultMonitor, execution_audit_failed_response, execution_output_digest,
        trace_for_view,
    };
    use crate::domain::node::{NodeDefinition, Operation};
    use crate::domain::state::{
        ExecutionView, FEATURE_DECISION_CATALOG_DIGEST, FeatureDecisionSnapshot, NodeState,
    };
    use crate::domain::workflow::{NodeStatus, WorkflowStatus};
    use crate::protocol_impl::flektor_control_v1 as pb;

    fn failed_view(trace_id: &str) -> ExecutionView {
        let feature_decision_snapshot = serde_json::to_value(FeatureDecisionSnapshot::empty())
            .expect("feature decision snapshot");
        serde_json::from_value(json!({
            "schema_version": 1,
            "execution": {"executionId": "execution-1", "runId": "run-0"},
            "definition": {
                "api_version": "1.0.0",
                "workflow": {
                    "id": "diagnosis-test",
                    "entry": ["failed"],
                    "event_schema": {"type": "object"}
                },
                "nodes": []
            },
            "event": {},
            "context": {},
            "feature_decision_catalog_digest": FEATURE_DECISION_CATALOG_DIGEST,
            "feature_decision_snapshot": feature_decision_snapshot,
            "metadata": {
                "namespace": "orders",
                "environment": "test",
                "now": "2026-11-17T00:00:00Z",
                "traceId": trace_id,
                "featureDecisionCatalogDigest": FEATURE_DECISION_CATALOG_DIGEST,
                "featureDecisionSnapshot": feature_decision_snapshot
            },
            "state": {},
            "status": "failed",
            "revision": 1,
            "pending_invocations": {},
            "timeline": [],
            "nodes": {}
        }))
        .expect("execution view")
    }

    #[test]
    fn terminal_result_carries_the_trace_id_when_span_export_is_enabled() {
        // Arrange
        let trace_id = "0af7651916cd43dd8448eb211c80319c";
        let view = failed_view(trace_id);

        // Act
        let response = TerminalResultMonitor::terminal_response(&view, true);

        // Assert
        assert_eq!(response.trace_id, trace_id);
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&response.trace_json)
                .expect("trace JSON")
                .get("traceId")
                .and_then(serde_json::Value::as_str),
            Some(trace_id)
        );
    }

    #[test]
    fn terminal_result_omits_the_trace_id_when_span_export_is_disabled() {
        // Arrange
        let view = failed_view("0af7651916cd43dd8448eb211c80319c");

        // Act
        let response = TerminalResultMonitor::terminal_response(&view, false);

        // Assert
        assert!(response.trace_id.is_empty());
        assert!(
            serde_json::from_str::<serde_json::Value>(&response.trace_json)
                .expect("trace JSON")
                .get("traceId")
                .is_none()
        );
    }

    #[test]
    fn audited_terminal_response_reuses_output_without_changing_its_digest() {
        let mut view = failed_view("");
        view.status = WorkflowStatus::Succeeded;
        let trace = trace_for_view(&view, false);

        let (response, digest) =
            TerminalResultMonitor::terminal_response_with_trace_and_digest(&view, &trace);
        let expected = TerminalResultMonitor::terminal_response(&view, false);

        assert_eq!(response.result_json, expected.result_json);
        assert_eq!(response.error_envelope_json, expected.error_envelope_json);
        assert_eq!(digest, execution_output_digest(&view));
    }

    #[test]
    fn failed_audit_completion_withholds_the_terminal_output() {
        let view = failed_view("");
        let response = pb::TakeExecutionResultResponse {
            result_json: br#"{"answer":42}"#.to_vec(),
            ..Default::default()
        };

        let response = execution_audit_failed_response(response, &view);

        assert!(response.result_json.is_empty());
        let error: serde_json::Value =
            serde_json::from_slice(&response.error_envelope_json).expect("audit error envelope");
        assert_eq!(error["code"], "AUDIT_RECORD_FAILED");
        assert_eq!(error["details"]["executionId"], "execution-1");
        assert_eq!(error["details"]["effectsMayExist"], true);
    }

    /// A succeeded graph whose end node returns `rows` records.
    fn succeeded_view(rows: usize) -> ExecutionView {
        let mut view = failed_view("");
        view.status = WorkflowStatus::Succeeded;
        let mut definition = view.definition.as_ref().clone();
        definition.nodes.push(NodeDefinition {
            id: "done".into(),
            operation: Operation::End,
            ..NodeDefinition::default()
        });
        view.definition = definition.into();
        let records = (0..rows)
            .map(|index| json!({"id": index, "name": format!("customer-{index}"), "active": true}))
            .collect::<Vec<_>>();
        let output = json!({"kind": "data", "records": records});
        view.nodes.insert(
            "done".into(),
            NodeState {
                status: NodeStatus::Succeeded,
                output: output.as_object().cloned().expect("end output").into(),
                ..NodeState::default()
            },
        );
        view
    }

    #[test]
    fn audited_graph_output_keeps_its_response_and_digest() {
        // Arrange
        let view = succeeded_view(3);
        let trace = trace_for_view(&view, false);

        // Act
        let (response, digest) =
            TerminalResultMonitor::terminal_response_with_trace_and_digest(&view, &trace);

        // Assert
        let output: serde_json::Value =
            serde_json::from_slice(&response.result_json).expect("terminal output");
        assert_eq!(output["records"].as_array().map(Vec::len), Some(3));
        assert!(digest.is_some());
        assert_eq!(digest, execution_output_digest(&view));
    }

    /// Prints the time to build an audited response when the digest resolves the output again and
    /// when it reuses the output. Run it in Release with `--ignored --nocapture`.
    #[test]
    #[ignore = "measurement"]
    fn measure_audited_responses_with_and_without_a_second_resolution() {
        for rows in [10usize, 1_000, 20_000] {
            let view = succeeded_view(rows);
            let trace = trace_for_view(&view, false);
            let twice = || {
                let started = Instant::now();
                let response = TerminalResultMonitor::terminal_response_with_trace(&view, &trace);
                let digest = execution_output_digest(&view);
                let elapsed = started.elapsed();
                black_box((response, digest));
                elapsed
            };
            let once = || {
                let started = Instant::now();
                let result =
                    TerminalResultMonitor::terminal_response_with_trace_and_digest(&view, &trace);
                let elapsed = started.elapsed();
                black_box(result);
                elapsed
            };
            let (mut before, mut after) = (Vec::new(), Vec::new());
            for round in 0..101 {
                if round % 2 == 0 {
                    before.push(twice());
                    after.push(once());
                } else {
                    after.push(once());
                    before.push(twice());
                }
            }
            before.sort_unstable();
            after.sort_unstable();
            println!(
                "rows={rows} bytes={} twice_us={:.1} once_us={:.1}",
                TerminalResultMonitor::terminal_response(&view, false)
                    .result_json
                    .len(),
                before[50].as_secs_f64() * 1e6,
                after[50].as_secs_f64() * 1e6
            );
        }
    }
}
