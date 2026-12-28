use serde_json::{Map, Value};

use flektor_contracts::telemetry::{CampaignMetricsSnapshot, Metrics};

const STAGE_COUNT: usize = 65;

/// Sums runtime campaign counters across sequential executions of one workflow.
#[derive(Default)]
pub(crate) struct StageTotals {
    values: Vec<u64>,
    executions: u64,
}

impl StageTotals {
    const NAMES: [&'static str; STAGE_COUNT] = [
        "casRetries",
        "storeCommits",
        "storeCommitConflicts",
        "storeCommitNanos",
        "laneAcquires",
        "laneWaitNanos",
        "transitionNanos",
        "deltaBuildNanos",
        "plannerNanos",
        "expressionNanos",
        "schedulerSchedules",
        "schedulerCancels",
        "admissionAcquires",
        "admissionSaturations",
        "claims",
        "claimRenewals",
        "outboxPublished",
        "queueEnqueues",
        "queueDequeues",
        "queueWaitNanos",
        "restoreNanos",
        "readinessCandidates",
        "readinessIndexBuilds",
        "readinessEdges",
        "predicatesEvaluated",
        "timelineEntriesScanned",
        "viewCloneTimelineEntries",
        "outputsHydrated",
        "outputBytesHydrated",
        "serializationNanos",
        "serializedBytes",
        "storeLoadNanos",
        "storeLoadTimelineEntries",
        "storeLoadNodes",
        "pinsValidationNanos",
        "materializeNanos",
        "artifactScanNanos",
        "redactionNanos",
        "nodeExecutionNanos",
        "jobHandlingNanos",
        "stateProjectionNanos",
        "claimNanos",
        "persistNanos",
        "prepareNanos",
        "nodeSpecNanos",
        "plannerSetupNanos",
        "plannerRestoreNanos",
        "heartbeatSetupNanos",
        "outputValidatorNanos",
        "finishNanos",
        "repeatEvalNanos",
        "persistSetupNanos",
        "postCommitNanos",
        "claimReloadNanos",
        "commitLoadNanos",
        "compileColdNanos",
        "compileHitNanos",
        "compileWaitNanos",
        "nameLookups",
        "nodeContextNanos",
        "inputResolutionNanos",
        "operatorRunNanos",
        "workerDispatchNanos",
        "executorSlotHeldNanos",
        "executorSlotReleasedNanos",
    ];

    pub(crate) fn reset() {
        Metrics::reset_campaign_metrics();
    }

    pub(crate) fn record_execution(&mut self) {
        let current = Self::values(&Metrics::campaign_metrics());
        if self.values.is_empty() {
            self.values = vec![0; STAGE_COUNT];
        }
        for (total, value) in self.values.iter_mut().zip(current) {
            *total = total.saturating_add(value);
        }
        self.executions += 1;
    }

    /// Divides the counters accumulated since the last reset by `executions`.
    ///
    /// Under concurrent load the counters also include activations of executions still in flight at
    /// the window's edges, so the result approximates the cost per completed execution.
    pub(crate) fn window_per_execution(executions: u64) -> Value {
        let mut totals = Self::default();
        totals.record_execution();
        totals.executions = executions;
        totals.per_execution()
    }

    pub(crate) fn per_execution(&self) -> Value {
        let divisor = self.executions.max(1);
        let mut map = Map::new();
        for (name, total) in Self::NAMES.iter().zip(&self.values) {
            map.insert((*name).into(), Value::from(total / divisor));
        }
        Value::Object(map)
    }

    fn values(snapshot: &CampaignMetricsSnapshot) -> [u64; STAGE_COUNT] {
        [
            snapshot.cas_retries,
            snapshot.store_commits,
            snapshot.store_commit_conflicts,
            snapshot.store_commit_nanos,
            snapshot.lane_acquires,
            snapshot.lane_wait_nanos,
            snapshot.transition_nanos,
            snapshot.delta_build_nanos,
            snapshot.planner_nanos,
            snapshot.expression_nanos,
            snapshot.scheduler_schedules,
            snapshot.scheduler_cancels,
            snapshot.admission_acquires,
            snapshot.admission_saturations,
            snapshot.claims,
            snapshot.claim_renewals,
            snapshot.outbox_published,
            snapshot.queue_enqueues,
            snapshot.queue_dequeues,
            snapshot.queue_wait_nanos,
            snapshot.restore_nanos,
            snapshot.readiness_candidates,
            snapshot.readiness_index_builds,
            snapshot.readiness_edges,
            snapshot.predicates_evaluated,
            snapshot.timeline_entries_scanned,
            snapshot.view_clone_timeline_entries,
            snapshot.outputs_hydrated,
            snapshot.output_bytes_hydrated,
            snapshot.serialization_nanos,
            snapshot.serialized_bytes,
            snapshot.store_load_nanos,
            snapshot.store_load_timeline_entries,
            snapshot.store_load_nodes,
            snapshot.pins_validation_nanos,
            snapshot.materialize_nanos,
            snapshot.artifact_scan_nanos,
            snapshot.redaction_nanos,
            snapshot.node_execution_nanos,
            snapshot.job_handling_nanos,
            snapshot.state_projection_nanos,
            snapshot.claim_nanos,
            snapshot.persist_nanos,
            snapshot.prepare_nanos,
            snapshot.node_spec_nanos,
            snapshot.planner_setup_nanos,
            snapshot.planner_restore_nanos,
            snapshot.heartbeat_setup_nanos,
            snapshot.output_validator_nanos,
            snapshot.finish_nanos,
            snapshot.repeat_eval_nanos,
            snapshot.persist_setup_nanos,
            snapshot.post_commit_nanos,
            snapshot.claim_reload_nanos,
            snapshot.commit_load_nanos,
            snapshot.compile_cold_nanos,
            snapshot.compile_hit_nanos,
            snapshot.compile_wait_nanos,
            snapshot.name_lookups,
            snapshot.node_context_nanos,
            snapshot.input_resolution_nanos,
            snapshot.operator_run_nanos,
            snapshot.worker_dispatch_nanos,
            snapshot.executor_slot_held_nanos,
            snapshot.executor_slot_released_nanos,
        ]
    }
}
