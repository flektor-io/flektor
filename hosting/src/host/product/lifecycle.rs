use super::RuntimeConfigAdminOutcome;
#[cfg(feature = "protocol")]
use crate::adapters::plugin::CapabilityConnectorKey;
use crate::contracts::configuration::RuntimeConfigSnapshot;
use crate::contracts::ports::ResourceHealthReport;
use crate::contracts::ports::{
    AdminCommandClaim, HostAdminStoreConnectorKey, HostDrainDisposition, HostDrainOutcome,
};
use crate::contracts::telemetry::{Metrics, WorkflowMetricsControl};
use crate::core_runtime::execution::{Orchestrator, ShutdownOutcome};
use crate::core_runtime::internal::{
    EngineRuntimeConfig, RuntimeConfigApplier, RuntimeConfigManager,
};
use crate::domain::context::{HOST_EXECUTION_AUTHORITY_METADATA_KEY, NodeContext};
use crate::domain::error::CoreError;
use crate::domain::runtime::RuntimeConfigRejection;
use crate::domain::runtime::{AdmissionSelector, AdmissionState};
use crate::domain::workflow::WorkflowDocument;
use crate::engine_core::host::host_state::{Host, HostError, HostLifecycleState};
use crate::engine_core::host::product::FlektorRuntime;
use chrono::Utc;
#[cfg(feature = "protocol")]
use flektor_plugin_sdk::CapabilityInvoker;
use std::sync::Arc;
use std::time::Duration;
#[cfg(feature = "host-memory")]
use sysinfo::{ProcessRefreshKind, ProcessesToUpdate, System, get_current_pid};
use tokio::runtime::Handle as RuntimeHandle;
#[cfg(feature = "host-memory")]
use tokio::task::JoinHandle as TaskJoinHandle;
use tokio::time::Instant as TimeInstant;
#[cfg(feature = "host-memory")]
use tokio::time::MissedTickBehavior as TimeMissedTickBehavior;
#[cfg(feature = "host-memory")]
use tokio::time::interval as TimeInterval;
use tokio::time::timeout_at as TimeTimeoutAt;

struct WorkflowMetricsApplier(WorkflowMetricsControl);

impl RuntimeConfigApplier for WorkflowMetricsApplier {
    fn apply_runtime_config(&self, config: &EngineRuntimeConfig) -> Result<(), CoreError> {
        self.0.apply(config.observability.metrics.workflow.clone());
        Ok(())
    }
}

impl FlektorRuntime {
    pub(crate) async fn apply_admin_config(
        &self,
        snapshot: RuntimeConfigSnapshot,
        expected_revision: u64,
    ) -> Result<RuntimeConfigAdminOutcome, CoreError> {
        let worker = self.worker.as_ref().ok_or(CoreError::AdminUnavailable)?;
        let result = self
            .runtime_config
            .apply_with_expected_revision(snapshot, Some(expected_revision), worker.as_ref())
            .await;
        let status = self.runtime_config.status_view().await;
        match result {
            Ok(_) => Ok(RuntimeConfigAdminOutcome::applied(status, false)),
            Err(error) if matches!(&error, CoreError::AdminRevisionConflict { .. }) => Err(error),
            Err(_error) if status.last_rejection.is_some() => {
                Ok(RuntimeConfigAdminOutcome::rejected(status))
            }
            Err(error) => Err(error),
        }
    }

    pub(crate) async fn rollback_admin_config(
        &self,
        revision: &str,
        expected_revision: u64,
    ) -> Result<RuntimeConfigAdminOutcome, CoreError> {
        let worker = self.worker.as_ref().ok_or(CoreError::AdminUnavailable)?;
        let result = self
            .runtime_config
            .rollback_with_expected_revision(revision, Some(expected_revision), worker.as_ref())
            .await;
        let status = self.runtime_config.status_view().await;
        match result {
            Ok(_) => Ok(RuntimeConfigAdminOutcome::applied(status, true)),
            Err(error) if matches!(&error, CoreError::AdminRevisionConflict { .. }) => Err(error),
            Err(CoreError::CommandNotFound { .. }) => Ok(RuntimeConfigAdminOutcome {
                revision: None,
                pending_restart_paths: status.pending_restart_paths,
                rejection: Some(RuntimeConfigRejection::new(
                    "REVISION_NOT_RETAINED",
                    Vec::new(),
                )),
                rolled_back: false,
            }),
            Err(_error) if status.last_rejection.is_some() => {
                Ok(RuntimeConfigAdminOutcome::rejected(status))
            }
            Err(error) => Err(error),
        }
    }

    /// Pauses admission for a selector until resumed or its maximum duration expires.
    pub async fn pause_admission(
        &self,
        selector: AdmissionSelector,
        reason: &str,
        max_duration: Option<Duration>,
        expected_revision: Option<u64>,
    ) -> Result<AdmissionState, CoreError> {
        self.pause_admission_with_admin_identity(
            selector,
            reason,
            max_duration,
            expected_revision,
            None,
        )
        .await
    }

    pub(crate) async fn pause_admission_with_admin_identity(
        &self,
        selector: AdmissionSelector,
        reason: &str,
        max_duration: Option<Duration>,
        expected_revision: Option<u64>,
        claim: Option<&AdminCommandClaim>,
    ) -> Result<AdmissionState, CoreError> {
        self.require_started_membership().await?;
        let selector_kind = selector.kind();
        let previous = self.admission_state(&selector).await?;
        let state = self
            .worker
            .as_ref()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "durable runtime worker".into(),
            })?
            .set_admission_pause_for_admin(selector, reason, max_duration, expected_revision, claim)
            .await?;
        if !previous.is_paused() {
            tracing::info!(
                event = "host_admission_transition",
                action = "paused",
                selector_kind,
                revision = state.revision()
            );
        }
        Ok(state)
    }

    /// Resumes admission for a selector, optionally requiring an expected revision.
    pub async fn resume_admission(
        &self,
        selector: &AdmissionSelector,
        expected_revision: Option<u64>,
    ) -> Result<AdmissionState, CoreError> {
        self.resume_admission_with_admin_identity(selector, expected_revision, None)
            .await
    }

    pub(crate) async fn resume_admission_with_admin_identity(
        &self,
        selector: &AdmissionSelector,
        expected_revision: Option<u64>,
        claim: Option<&AdminCommandClaim>,
    ) -> Result<AdmissionState, CoreError> {
        self.require_started_membership().await?;
        let was_paused = self.admission_state(selector).await?.is_paused();
        let state = self
            .worker
            .as_ref()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "durable runtime worker".into(),
            })?
            .resume_admission_for_admin(selector, expected_revision, claim)
            .await?;
        if was_paused {
            tracing::info!(
                event = "host_admission_transition",
                action = "resumed",
                selector_kind = selector.kind(),
                revision = state.revision()
            );
        }
        Ok(state)
    }

    /// Reads the current admission state for a selector.
    pub async fn admission_state(
        &self,
        selector: &AdmissionSelector,
    ) -> Result<AdmissionState, CoreError> {
        self.worker
            .as_ref()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "durable runtime worker".into(),
            })?
            .admission_state(selector)
            .await
    }

    /// Drains the runtime until work completes or the supplied deadline is reached.
    pub async fn drain(
        &mut self,
        deadline: Duration,
        reason: &str,
        expected_revision: Option<u64>,
    ) -> Result<ShutdownOutcome, CoreError> {
        self.drain_with_admin_identity(deadline, reason, expected_revision, None)
            .await
    }

    pub(crate) async fn drain_with_admin_identity(
        &mut self,
        deadline: Duration,
        reason: &str,
        expected_revision: Option<u64>,
        claim: Option<&AdminCommandClaim>,
    ) -> Result<ShutdownOutcome, CoreError> {
        let started_at = TimeInstant::now();
        let deadline_at = started_at + deadline;
        self.require_started_membership().await?;
        self.record_drain_started(started_at, deadline_at);
        let worker =
            Arc::clone(
                self.worker
                    .as_ref()
                    .ok_or_else(|| CoreError::AdapterNotConfigured {
                        adapter: "durable runtime worker".into(),
                    })?,
            );
        let selector = AdmissionSelector::Host;
        let previous = self.admission_state(&selector).await?;
        let state = worker
            .set_admission_pause_for_admin(selector, reason, None, expected_revision, claim)
            .await?;
        if !previous.is_paused() {
            tracing::info!(
                event = "host_admission_transition",
                action = "paused",
                selector_kind = "host",
                revision = state.revision()
            );
        }
        self.finish_admin_drain(deadline_at, started_at, &worker)
            .await
    }

    pub(crate) async fn resume_admin_drain(
        &mut self,
        deadline: Duration,
    ) -> Result<ShutdownOutcome, CoreError> {
        let started_at = TimeInstant::now();
        let deadline_at = started_at + deadline;
        self.require_started_membership().await?;
        self.record_drain_started(started_at, deadline_at);
        let worker =
            Arc::clone(
                self.worker
                    .as_ref()
                    .ok_or_else(|| CoreError::AdapterNotConfigured {
                        adapter: "durable runtime worker".into(),
                    })?,
            );
        if !self
            .admission_state(&AdmissionSelector::Host)
            .await?
            .is_paused()
        {
            return Err(CoreError::AdminUnavailable);
        }
        self.finish_admin_drain(deadline_at, started_at, &worker)
            .await
    }

    async fn finish_admin_drain(
        &mut self,
        deadline_at: TimeInstant,
        started_at: TimeInstant,
        worker: &Orchestrator,
    ) -> Result<ShutdownOutcome, CoreError> {
        let starts_settled = TimeTimeoutAt(deadline_at, worker.wait_for_admitted_starts())
            .await
            .is_ok();
        self.shutdown_inner_until(deadline_at, started_at, true, !starts_settled)
            .await
    }

    async fn require_started_membership(&self) -> Result<(), CoreError> {
        if self.host.lifecycle_state() != HostLifecycleState::Started {
            return Err(CoreError::InvalidCommand {
                reason: "Host administration requires a started Host".into(),
            });
        }
        let worker = self
            .worker
            .as_ref()
            .ok_or_else(|| CoreError::AdapterNotConfigured {
                adapter: "durable runtime worker".into(),
            })?;
        if worker.has_current_membership().await {
            return Ok(());
        }
        Err(CoreError::AdapterNotConfigured {
            adapter: "current engine membership for Host administration".into(),
        })
    }

    #[cfg(feature = "protocol")]
    pub(crate) fn has_capability(&self, capability: &str) -> bool {
        self.host
            .ports()
            .connector::<CapabilityConnectorKey>()
            .is_ok_and(|invoker| CapabilityInvoker::has_capability(invoker.as_ref(), capability))
    }

    /// Starts host resources and the durable worker inside the current Tokio runtime.
    pub fn serve(&mut self) -> Result<(), HostError> {
        let runtime = RuntimeHandle::try_current()
            .map_err(|_| HostError::Usage("runtime serve requires a Tokio runtime".into()))?;
        let limit_validation = match self.workflow_registry_ledger.lock() {
            Ok(ledger) => ledger.validate_static_limits(),
            Err(_) => {
                return Err(HostError::Usage(
                    "workflow registry ledger is poisoned".into(),
                ));
            }
        };
        if let Err(error) = limit_validation {
            let reason = match &error {
                CoreError::Structured(error) => error.code.clone(),
                _ => error.to_string(),
            };
            return Err(HostError::Usage(reason));
        }
        let orchestrator = Arc::new(
            self.host
                .durable_orchestrator_with_config_and_workflow_extensions(
                    &self
                        .runtime_config
                        .try_config()
                        .map_err(|error| HostError::Usage(error.to_string()))?,
                    self.workflow_extensions.clone(),
                    Some(self.terminal_callback_with_registry()),
                )
                .map_err(|error| HostError::Usage(error.to_string()))?,
        );
        self.host.start()?;
        let handle = orchestrator.handle();
        *self
            .workflow_call_worker
            .lock()
            .map_err(|_| HostError::Usage("workflow call worker lock is poisoned".into()))? =
            Some(orchestrator.clone());
        let mut context = NodeContext::default();
        context.execution.metadata.insert(
            HOST_EXECUTION_AUTHORITY_METADATA_KEY.into(),
            serde_json::Value::String(
                if self.host.is_in_memory() {
                    "volatile"
                } else {
                    "durable"
                }
                .into(),
            ),
        );
        let task_orchestrator = orchestrator.clone();
        let task = runtime.spawn(async move { task_orchestrator.run_worker(&context).await });
        if self.runtime_config_reload_task.is_none() {
            let applier: Arc<dyn RuntimeConfigApplier> = orchestrator.clone();
            self.runtime_config_reload_task = self.runtime_config.spawn_reloader_with(applier);
        }
        #[cfg(feature = "host-memory")]
        if self.process_memory_task.is_none() {
            self.process_memory_task = Some(spawn_process_memory_sampler(runtime.clone()));
        }
        self.worker = Some(orchestrator);
        self.worker_handle = Some(handle);
        self.worker_task = Some(task);
        Ok(())
    }

    /// Quiesces host resources and drains the worker within the supplied deadline.
    pub async fn shutdown(&mut self, deadline: Duration) -> Result<(), CoreError> {
        self.shutdown_inner(deadline).await.map(|_| ())
    }

    async fn shutdown_inner(&mut self, deadline: Duration) -> Result<ShutdownOutcome, CoreError> {
        let started_at = TimeInstant::now();
        let deadline_at = started_at + deadline;
        self.record_drain_started(started_at, deadline_at);
        self.shutdown_inner_until(deadline_at, started_at, false, false)
            .await
    }

    fn record_drain_started(&self, started_at: TimeInstant, deadline_at: TimeInstant) {
        let in_flight = self
            .worker_handle
            .as_ref()
            .map_or(0, |handle| handle.in_flight());
        Metrics::host_drain("started", None);
        tracing::info!(
            event = "host_drain_transition",
            phase = "started",
            in_flight,
            deadline_ms = deadline_at
                .saturating_duration_since(started_at)
                .as_millis() as u64
        );
    }

    async fn shutdown_inner_until(
        &mut self,
        deadline_at: TimeInstant,
        started_at: TimeInstant,
        admission_closed: bool,
        mut forced: bool,
    ) -> Result<ShutdownOutcome, CoreError> {
        if let Some(task) = self.runtime_config_reload_task.take() {
            task.abort();
        }
        #[cfg(feature = "host-memory")]
        if let Some(task) = self.process_memory_task.take() {
            task.abort();
        }
        if self.worker_handle.is_none() && self.host.lifecycle_state() == HostLifecycleState::Built
        {
            return Ok(ShutdownOutcome::default());
        }
        if !admission_closed && let Some(worker) = &self.worker {
            worker
                .set_admission_pause(AdmissionSelector::Host, "host shutdown", None, None)
                .await?;
            forced |= TimeTimeoutAt(deadline_at, worker.wait_for_admitted_starts())
                .await
                .is_err();
        }
        let mut pending_at_deadline = 0;
        *self
            .workflow_call_worker
            .lock()
            .map_err(|_| CoreError::Message {
                message: "workflow call worker lock is poisoned".into(),
            })? = None;
        if let Some(handle) = &self.worker_handle {
            handle.quiesce();
            self.host.quiesce().map_err(|error| CoreError::Message {
                message: error.to_string(),
            })?;
            Metrics::host_drain("draining", None);
            tracing::info!(
                event = "host_drain_transition",
                phase = "draining",
                in_flight = handle.in_flight(),
                remaining_ms = deadline_at
                    .saturating_duration_since(TimeInstant::now())
                    .as_millis() as u64
            );
            forced |= !handle.drain_until(deadline_at).await;
            if forced {
                pending_at_deadline = u64::try_from(handle.in_flight()).unwrap_or(u64::MAX);
            }
        }
        if forced && let Some(handle) = &self.worker_handle {
            pending_at_deadline =
                pending_at_deadline.max(u64::try_from(handle.in_flight()).unwrap_or(u64::MAX));
            handle.cancel();
        }
        let mut outcome = ShutdownOutcome::default();
        if let Some(mut task) = self.worker_task.take() {
            let task_result = if forced {
                task.await
            } else {
                match TimeTimeoutAt(deadline_at, &mut task).await {
                    Ok(result) => result,
                    Err(_) => {
                        forced = true;
                        if let Some(handle) = &self.worker_handle {
                            pending_at_deadline = pending_at_deadline
                                .max(u64::try_from(handle.in_flight()).unwrap_or(u64::MAX));
                            handle.cancel();
                        }
                        task.await
                    }
                }
            };
            match task_result {
                Ok(Ok(worker_outcome)) => outcome = worker_outcome,
                Ok(Err(_error)) => {
                    self.record_last_drain_outcome(
                        deadline_at,
                        started_at,
                        true,
                        pending_at_deadline,
                        u64::try_from(outcome.aborted).unwrap_or(u64::MAX),
                    )
                    .await;
                    return Err(CoreError::Message {
                        message: format!(
                            "durable worker shutdown failed: {error}",
                            error = "<redacted>"
                        ),
                    });
                }
                Err(_error) => {
                    self.record_last_drain_outcome(
                        deadline_at,
                        started_at,
                        true,
                        pending_at_deadline,
                        u64::try_from(outcome.aborted).unwrap_or(u64::MAX),
                    )
                    .await;
                    return Err(CoreError::Message {
                        message: format!(
                            "durable worker task failed: {error}",
                            error = "<redacted>"
                        ),
                    });
                }
            }
        }
        let remaining = deadline_at.saturating_duration_since(TimeInstant::now());
        if let Err(error) = self.host.shutdown(remaining).await {
            self.record_last_drain_outcome(
                deadline_at,
                started_at,
                true,
                pending_at_deadline,
                u64::try_from(outcome.aborted).unwrap_or(u64::MAX),
            )
            .await;
            return Err(error);
        }
        if forced {
            let elapsed = started_at.elapsed().as_secs_f64();
            Metrics::host_drain("forced", Some(elapsed));
            let in_flight = self
                .worker_handle
                .as_ref()
                .map_or(0, |handle| handle.in_flight());
            tracing::info!(
                event = "host_drain_transition",
                phase = "forced",
                in_flight,
                remaining_ms = remaining.as_millis() as u64
            );
            self.record_last_drain_outcome(
                deadline_at,
                started_at,
                true,
                pending_at_deadline,
                u64::try_from(outcome.aborted).unwrap_or(u64::MAX),
            )
            .await;
            return Err(CoreError::Message {
                message: "durable worker drain timed out".into(),
            });
        }
        let elapsed = started_at.elapsed().as_secs_f64();
        Metrics::host_drain("stopped", Some(elapsed));
        let in_flight = self
            .worker_handle
            .as_ref()
            .map_or(0, |handle| handle.in_flight());
        tracing::info!(
            event = "host_drain_transition",
            phase = "stopped",
            in_flight,
            remaining_ms = remaining.as_millis() as u64
        );
        self.record_last_drain_outcome(
            deadline_at,
            started_at,
            false,
            0,
            u64::try_from(outcome.aborted).unwrap_or(u64::MAX),
        )
        .await;
        Ok(outcome)
    }

    async fn record_last_drain_outcome(
        &self,
        deadline_at: TimeInstant,
        started_at: TimeInstant,
        forced: bool,
        pending: u64,
        aborted: u64,
    ) {
        let Ok(store) = self.host.ports().connector::<HostAdminStoreConnectorKey>() else {
            return;
        };
        let record = HostDrainOutcome {
            outcome: if forced {
                HostDrainDisposition::Forced
            } else {
                HostDrainDisposition::Completed
            },
            deadline_ms: u64::try_from(
                deadline_at
                    .saturating_duration_since(started_at)
                    .as_millis(),
            )
            .unwrap_or(u64::MAX),
            pending,
            aborted,
            finished_at: Utc::now(),
        };
        if store.record_last_drain_outcome(&record).await.is_err() {
            tracing::warn!(
                event = "host_drain_outcome_persist_failed",
                code = "STORE_UNAVAILABLE",
                "last Host drain outcome could not be persisted"
            );
        }
    }

    /// Returns the composed Host backing this runtime.
    pub fn host(&self) -> &Host {
        &self.host
    }

    /// Reports whether this runtime uses in-memory execution storage.
    pub fn is_in_memory(&self) -> bool {
        self.host.is_in_memory()
    }

    /// Returns the shared live runtime configuration manager.
    pub fn runtime_config(&self) -> Arc<RuntimeConfigManager> {
        Arc::clone(&self.runtime_config)
    }

    /// Reloads persisted runtime configuration and reports whether it changed.
    pub async fn reload_runtime_config(&self) -> Result<bool, CoreError> {
        match &self.worker {
            Some(worker) => self.runtime_config.reload_with(worker.as_ref()).await,
            None => {
                self.runtime_config
                    .reload_with(&WorkflowMetricsApplier(
                        self.host.ports().workflow_metrics.clone(),
                    ))
                    .await
            }
        }
    }

    /// Returns health reports for managed runtime resources.
    pub async fn resource_health(&self) -> Vec<ResourceHealthReport> {
        self.host.resource_health().await
    }

    /// Returns a locally registered workflow document by identifier.
    pub fn workflow(&self, workflow_id: &str) -> Option<&WorkflowDocument> {
        self.workflows.get(workflow_id)
    }
}

#[cfg(feature = "host-memory")]
fn spawn_process_memory_sampler(runtime: RuntimeHandle) -> TaskJoinHandle<()> {
    runtime.spawn(async move {
        let Ok(pid) = get_current_pid() else {
            return;
        };
        let Ok(mut system) = System::new() else {
            return;
        };
        let mut interval = TimeInterval(Duration::from_secs(15));
        interval.set_missed_tick_behavior(TimeMissedTickBehavior::Delay);
        loop {
            interval.tick().await;
            system.refresh_processes_specifics(
                ProcessesToUpdate::Some(&[pid]),
                true,
                ProcessRefreshKind::nothing().with_memory(),
            );
            if let Some(process) = system.process(pid) {
                Metrics::process_resident_bytes(process.memory());
            }
        }
    })
}
