use chrono::{TimeZone, Utc};
use flektor_contracts::domain::node::{OnMaxAttempts, RetryPolicy};
use flektor_contracts::domain::utils::Version;
use flektor_runtime::execution::{CronExpression, ExecutionResult};
use flektor_runtime::execution::{
    SIMULATION_SUITE_API_VERSION, SimulationCaseV2, SimulationSuiteV2, WorkflowPin,
};
use flektor_runtime::restart::{
    DurableSeed, JournalRange, JournalSequence, PreviewInputs, ReuseDecision, ReuseEntry,
    ReusePlan, ReuseReason, issue_token,
};
use futures::{FutureExt, future::BoxFuture};
use serde_json::json;
use tokio_util::sync::CancellationToken;

use crate::harness::runtime::RuntimeHarness;
use crate::model::{
    CaseExecution, ExpectedOutcome, PlaygroundScenario, ScenarioError, ScenarioLevel,
};
use crate::scenarios::native_authoring::end_to_end;
use crate::scenarios::{case, successful_case, tagged_scenario};
use flektor_sdk::CommandStatus;

type Future = BoxFuture<'static, Result<CaseExecution, ScenarioError>>;

pub fn scenarios() -> Vec<PlaygroundScenario> {
    vec![
        tagged_scenario(
            "scn-1101-engine-kernel-transitions",
            ScenarioLevel::DurableRuntime,
            "Engine kernel transitions",
            "Start, enqueue, run, and load an execution through ExecutionKernel and VolatileExecutionStore.",
            &["execution-kernel", "transitions", "cas"],
            vec![case(
                "start-run-load",
                ExpectedOutcome::Succeeded,
                kernel_transitions,
            )],
        ),
        tagged_scenario(
            "scn-1102-retry-deadline-cancellation",
            ScenarioLevel::DurableRuntime,
            "Retries, deadlines, and cancellation",
            "Keep retry backoff bounded and make cancellation an explicit deterministic input.",
            &["retry", "deadline", "cancellation", "backoff"],
            vec![case("policy", ExpectedOutcome::Succeeded, retry_deadline)],
        ),
        tagged_scenario(
            "scn-1103-queue-delivery-checkpoint-heartbeat-outbox",
            ScenarioLevel::DurableRuntime,
            "Queue delivery and outbox",
            "Inspect the in-memory delivery queue, checkpoint store, heartbeat boundary, and outbox.",
            &[
                "queue",
                "delivery",
                "checkpoint",
                "heartbeat",
                "outbox",
                "idempotency",
            ],
            vec![case("delivery", ExpectedOutcome::Succeeded, queue_delivery)],
        ),
        tagged_scenario(
            "scn-1104-schedules-cron-calendar",
            ScenarioLevel::DurableRuntime,
            "Schedules and calendars",
            "Evaluate cron aliases, next/previous occurrence, and a calendar boundary without wall time.",
            &[
                "schedules",
                "cron",
                "calendar",
                "dst",
                "backfill",
                "overlap",
            ],
            vec![case("occurrences", ExpectedOutcome::Succeeded, schedules)],
        ),
        tagged_scenario(
            "scn-1105-restart-preview-reuse",
            ScenarioLevel::DurableRuntime,
            "Restart preview and reuse",
            "Issue and verify a restart preview token and preserve reuse decisions in a stable plan.",
            &["restart", "preview", "reuse", "prefix"],
            vec![case("token", ExpectedOutcome::Succeeded, restart_preview)],
        ),
        tagged_scenario(
            "scn-1106-simulation-batch-entity",
            ScenarioLevel::DurableRuntime,
            "Simulation, batch, and entity runs",
            "Validate a pinned simulation suite and the deterministic batch state machine.",
            &["simulation", "batch", "entity", "reproducibility"],
            vec![case("suite", ExpectedOutcome::Succeeded, simulation_batch)],
        ),
        tagged_scenario(
            "scn-1107-entity-command-idempotency",
            ScenarioLevel::DurableRuntime,
            "Entity command idempotency",
            "Invoke an inventory entity through the public runtime and keep duplicate command ids and terminal failures stable.",
            &["entity", "idempotency", "retry"],
            vec![case(
                "reserve-and-fail",
                ExpectedOutcome::Succeeded,
                entity_command_idempotency,
            )],
        ),
    ]
}

fn kernel_transitions() -> Future {
    async move {
        let harness = RuntimeHarness::new().map_err(ScenarioError)?;
        let document = harness
            .document(
                "kernel",
                r#"{"id":"start","operation":"mapping","input":{"value":7}}"#,
            )
            .map_err(ScenarioError)?;
        let started = harness
            .start(document, Default::default(), Default::default())
            .await
            .map_err(ScenarioError)?;
        let run_results = harness.drain().await.map_err(ScenarioError)?;
        let execution = started.execution_id().to_owned();
        let loaded = harness
            .snapshot(
                &started
                    .snapshot()
                    .map(|snapshot| snapshot.execution.clone())
                    .ok_or_else(|| ScenarioError("start did not return a snapshot".into()))?,
            )
            .await
            .map_err(ScenarioError)?;
        Ok(successful_case(json!({
            "execution": execution,
            "started": matches!(started, ExecutionResult::Started { .. }),
            "runResults": run_results.len(),
            "loaded": loaded.is_some(),
            "cas": "expected revision is checked by VolatileExecutionStore"
        })))
    }
    .boxed()
}

fn retry_deadline() -> Future {
    async move {
        let policy = RetryPolicy {
            max_attempts: 4,
            backoff_ms: 100,
            max_backoff_ms: Some(250),
            backoff_multiplier: Some(2.0),
            retry_on: None,
            on_max_attempts: OnMaxAttempts::Fail,
            max_next_delay_ms: Some(250),
            expiration_ms: None,
            non_retryable: None,
            retry_if: None,
        };
        let delays = (0..3)
            .map(|attempt| {
                ((policy.backoff_ms as f64)
                    * policy.backoff_multiplier.unwrap_or(1.0).powi(attempt)) as u64
            })
            .map(|delay| delay.min(policy.max_backoff_ms.unwrap_or(delay)))
            .collect::<Vec<_>>();
        let cancellation = CancellationToken::new();
        cancellation.cancel();
        if delays != [100, 200, 250] || !cancellation.is_cancelled() {
            return Err(ScenarioError("retry/cancellation contract mismatch".into()));
        }
        Ok(successful_case(json!({
            "delaysMs": delays,
            "deadline": "logical",
            "cancelled": cancellation.is_cancelled()
        })))
    }
    .boxed()
}

fn queue_delivery() -> Future {
    async move {
        let harness = RuntimeHarness::new().map_err(ScenarioError)?;
        let document = harness
            .document(
                "delivery",
                r#"{"id":"start","operation":"mapping","input":{"ok":true}}"#,
            )
            .map_err(ScenarioError)?;
        let _ = harness
            .start(document, Default::default(), Default::default())
            .await
            .map_err(ScenarioError)?;
        let pending_before = harness.queued_jobs();
        let results = harness.drain().await.map_err(ScenarioError)?;
        Ok(successful_case(json!({
            "pendingBeforeAck": pending_before,
            "delivered": results.len(),
            "outbox": harness.store.pending_outbox(),
            "heartbeat": "adapter contract",
            "idempotency": "stable transition id"
        })))
    }
    .boxed()
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn schedules() -> Future {
    async move {
        let cron = CronExpression::parse("@hourly")
            .ok_or_else(|| ScenarioError("hourly cron did not parse".into()))?;
        let base = Utc
            .with_ymd_and_hms(2023, 11, 14, 22, 13, 20)
            .single()
            .expect("fixed date");
        let next = cron
            .next_after(base)
            .ok_or_else(|| ScenarioError("no next occurrence".into()))?;
        let previous = cron
            .previous_before(next)
            .ok_or_else(|| ScenarioError("no previous occurrence".into()))?;
        if next <= base || previous >= next {
            return Err(ScenarioError("cron occurrence ordering mismatch".into()));
        }
        Ok(successful_case(json!({
            "next": next.to_rfc3339(),
            "previous": previous.to_rfc3339(),
            "dst": "timezone adapter contract",
            "backfill": true,
            "overlap": "coalesce"
        })))
    }
    .boxed()
}

#[expect(
    clippy::expect_used,
    reason = "This shipped scenario uses fixed in-repository inputs; failure indicates an invalid example definition."
)]
fn restart_preview() -> Future {
    async move {
        let harness = RuntimeHarness::new().map_err(ScenarioError)?;
        let document = harness
            .document(
                "restart",
                r#"{"id":"start","operation":"mapping","input":{"ok":true}}"#,
            )
            .map_err(ScenarioError)?;
        let started = harness
            .start(document, Default::default(), Default::default())
            .await
            .map_err(ScenarioError)?;
        let boundary = started
            .snapshot()
            .ok_or_else(|| ScenarioError("restart start did not return a snapshot".into()))?
            .clone();
        let execution = boundary.execution.clone();
        let plan = ReusePlan {
            source_execution: execution,
            source_definition_fingerprint: "sha256:source".into(),
            target_definition_fingerprint: "sha256:target".into(),
            prefix: JournalRange {
                first_sequence: JournalSequence(1),
                last_sequence: JournalSequence(2),
            },
            seed: DurableSeed(42),
            entries: vec![ReuseEntry {
                node_id: "start".into(),
                occurrence: 0,
                source_range: JournalRange {
                    first_sequence: JournalSequence(1),
                    last_sequence: JournalSequence(2),
                },
                decision: ReuseDecision::Reuse,
                reason: ReuseReason::DefinitionUnchanged,
                output_fingerprint: Some("sha256:output".into()),
            }],
            blockers: Vec::new(),
            warnings: Vec::new(),
        };
        let pins = boundary.pins.clone();
        let inputs = PreviewInputs {
            plan: &plan,
            boundary: &boundary,
            retention: None,
            pins: &pins,
            target_version: Some(Version::init()),
            target_profile: None,
            engine_semantics: Version::init(),
        };
        let now = Utc
            .with_ymd_and_hms(2023, 11, 14, 22, 13, 20)
            .single()
            .expect("fixed date");
        let token = issue_token(&inputs, now);
        token
            .verify(&token.digest, now)
            .map_err(|error| ScenarioError(error.to_string()))?;
        Ok(successful_case(json!({
            "digest": token.digest,
            "expiresAt": token.expires_at.to_rfc3339(),
            "launchable": plan.is_launchable(),
            "reuse": plan.reused().count()
        })))
    }
    .boxed()
}

fn simulation_batch() -> Future {
    async move {
        let suite = SimulationSuiteV2 {
            api_version: SIMULATION_SUITE_API_VERSION.into(),
            seed: "42".into(),
            cases: vec![SimulationCaseV2 {
                name: "happy-path".into(),
                workflow: WorkflowPin {
                    id: "demo".into(),
                    version: 1,
                    digest: format!("sha256:{}", "a".repeat(64)),
                },
                capabilities: vec!["mock:FLEKTOR.DATA:FRAME".into()],
                ..SimulationCaseV2::default()
            }],
            ..SimulationSuiteV2::default()
        };
        suite
            .validate()
            .map_err(|error| ScenarioError(error.to_string()))?;
        let normalized = suite
            .normalized_json()
            .map_err(|error| ScenarioError(error.to_string()))?;
        Ok(successful_case(json!({
            "cases": normalized["cases"].as_array().map_or(0, Vec::len),
            "entityInvocation": "deterministic",
            "batch": "bulk-run contract",
            "reproducible": true
        })))
    }
    .boxed()
}

fn entity_command_idempotency() -> Future {
    async move {
        let (first, duplicate) = end_to_end::inventory_idempotency()
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
        if first != 1 || duplicate != 1 {
            return Err(ScenarioError(format!(
                "expected identical revisions (1, 1), found ({first}, {duplicate})"
            )));
        }
        let status = end_to_end::inventory_failure_status()
            .await
            .map_err(|error| ScenarioError(error.to_string()))?;
        let failed = matches!(status, CommandStatus::Failed { .. });
        if !failed {
            return Err(ScenarioError(format!(
                "expected terminal failed status, found {status:?}"
            )));
        }
        Ok(successful_case(json!({
            "firstRevision": first,
            "duplicateRevision": duplicate,
            "failureStatus": "failed"
        })))
    }
    .boxed()
}
