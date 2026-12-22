//! Replay-based restart planning, preview, and durable restart operations.

use crate::contracts::ports::{DEFAULT_REPLAY_PAGE_SIZE, ExecutionEvent, StartRequest};
use crate::domain::context::{DefinitionHash, InvocationTarget, ProfileSelector};
use crate::domain::state::{STATE_PROMISES, TimelineBoundary};
use crate::domain::utils::Version;
use crate::domain::workflow::{DocumentHash, LimitMode, SuspensionCause};
use crate::engine::core::{RuntimeTimelineExt, RuntimeViewExt};
use crate::engine::lifecycle::start::{
    apply_reuse_plan, derive_restart_as_new_seed, has_unconfirmed_effects, planner_seed,
};
use crate::engine::{
    Arc, BTreeSet, CoreError, DefinitionDigest, ENGINE_SEMANTICS_VERSION, Engine, EventKind,
    ExecutionBinding, ExecutionRef, ExecutionView, Idempotency, IdempotencyKey, InvocationOutcome,
    LimitSet, NodeContext, NodeStatus, RequestFingerprint, STATE_CLAIMS, STATE_SUBSCRIPTIONS,
    StartOptions, StateKeys, TimelineEntry, WorkflowDocument, WorkflowStatus,
};
use crate::restart::{
    BoundaryFacts, JournalRange, JournalSequence, PrefixVerdict, PreviewInputs, PreviewToken,
    RestartAsNewSeed, RestartAsNewSelector, RestartBlocker, RestartPreview, RestartReceipt,
    RestartReceiptOutcome, RestartRequest, ReuseInputs, build_plan, derive_occurrences,
    issue_token, link, restart_as_new_key, restart_key, validate_prefix,
};

struct RestartAsNewPlan {
    original: ExecutionView,
    target: WorkflowDocument,
    target_version: Version,
    key: IdempotencyKey,
    seed: RestartAsNewSeed,
    fingerprint: RequestFingerprint,
    dedupe_key: String,
}

impl Engine {
    pub(super) fn debug_breakpoint_node(current: &ExecutionView) -> Option<&str> {
        if current.status != WorkflowStatus::Paused {
            return None;
        }
        current.timeline.iter().rev().find_map(|entry| {
            if entry.kind != EventKind::ExecutionSuspended {
                return None;
            }
            match entry.cause.as_ref() {
                Some(SuspensionCause::Debug {
                    node_id,
                    resumed: false,
                    ..
                }) => Some(node_id.as_str()),
                _ => None,
            }
        })
    }

    pub(super) fn validate_debug_breakpoint(
        current: &ExecutionView,
        node_id: &str,
    ) -> Result<(), CoreError> {
        let statuses = StateKeys::status_map(&current.nodes);
        let valid = current.status == WorkflowStatus::Paused
            && statuses.get(node_id) == Some(&NodeStatus::Waiting)
            && current.pending_invocations.contains_key(node_id)
            && Self::debug_breakpoint_node(current) == Some(node_id);
        if valid {
            Ok(())
        } else {
            Err(CoreError::InvalidCommand {
                reason: "execution is not suspended at a debug breakpoint for the requested node"
                    .into(),
            })
        }
    }

    pub(super) fn debug_prefix_nodes(current: &ExecutionView, node_id: &str) -> Vec<String> {
        let Some(target_index) = current
            .timeline
            .iter()
            .rposition(|entry| entry.kind == EventKind::NodeStarted && entry.node_id == node_id)
        else {
            return vec![node_id.to_string()];
        };
        current.timeline[..=target_index]
            .iter()
            .filter(|entry| entry.kind == EventKind::NodeStarted)
            .map(|entry| entry.node_id.clone())
            .collect()
    }

    async fn read_prefix_events(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        up_to_sequence: JournalSequence,
    ) -> Result<(Vec<ExecutionEvent>, Option<u64>), CoreError> {
        let limit = LimitSet::default().restart_events_examined;
        let target = u64::from(up_to_sequence);
        let mut events: Vec<ExecutionEvent> = Vec::new();
        let mut available_from = None;
        let mut cursor = None;

        loop {
            let page = self
                .store
                .replay_events_page(context, execution, cursor, DEFAULT_REPLAY_PAGE_SIZE)
                .await?;
            if available_from.is_none() {
                available_from = page.available_from;
            }
            let reached_boundary = page.events.iter().any(|event| event.sequence >= target);
            events.extend(
                page.events
                    .into_iter()
                    .filter(|event| event.sequence <= target),
            );
            if events.len() > limit {
                return Err(CoreError::RestartLimitExceeded {
                    limit: "restart.eventsExamined".into(),
                    measured: events.len(),
                    max: limit,
                });
            }
            match page.next_sequence {
                Some(next) if !reached_boundary => cursor = Some(next),
                _ => break,
            }
        }

        Ok((events, available_from))
    }

    async fn last_journal_sequence(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<u64, CoreError> {
        let limit = LimitSet::default().restart_events_examined;
        let mut cursor = None;
        let mut examined = 0;
        let mut last_sequence = 0;
        loop {
            let page = self
                .store
                .replay_events_page(context, execution, cursor, DEFAULT_REPLAY_PAGE_SIZE)
                .await?;
            examined += page.events.len();
            if examined > limit {
                return Err(CoreError::RestartLimitExceeded {
                    limit: "restart.eventsExamined".into(),
                    measured: examined,
                    max: limit,
                });
            }
            if let Some(sequence) = page.events.last().map(|event| event.sequence) {
                last_sequence = sequence;
            }
            let Some(next_sequence) = page.next_sequence else {
                break;
            };
            cursor = Some(next_sequence);
        }
        Ok(last_sequence)
    }

    pub(super) async fn unretained_outputs(
        &self,
        context: &NodeContext,
        original: &ExecutionView,
        boundary: &ExecutionView,
        now: chrono::DateTime<chrono::Utc>,
    ) -> Result<BTreeSet<String>, CoreError> {
        let expired = original
            .retention
            .as_ref()
            .and_then(|marks| marks.result_expires_at)
            .is_some_and(|expires_at| expires_at <= now);
        if expired {
            return Ok(boundary
                .nodes
                .iter()
                .filter(|(_, state)| !state.output.is_empty())
                .map(|(name, _)| name.clone())
                .collect());
        }

        let mut unretained = BTreeSet::new();
        for name in boundary.nodes.keys() {
            let referenced = BTreeSet::from([name.clone()]);
            if self
                .materialize_view_outputs_for_references(context, boundary, &referenced)
                .await
                .is_err()
            {
                unretained.insert(name.clone());
            }
        }
        Ok(unretained)
    }

    pub async fn preview_restart(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        up_to_sequence: u64,
        target_definition: Option<WorkflowDocument>,
        target_version: Option<Version>,
        profile_override: Option<ProfileSelector>,
    ) -> Result<RestartPreview, CoreError> {
        let (preview, _, _) = self
            .plan_restart(
                context,
                execution,
                JournalSequence(up_to_sequence),
                target_definition,
                target_version,
                profile_override,
            )
            .await?;
        Ok(preview)
    }

    pub async fn restart_as_new(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        selector: RestartAsNewSelector,
        target_definition: Option<WorkflowDocument>,
        target_version: Option<Version>,
        _reason: String,
    ) -> Result<RestartReceipt, CoreError> {
        let transition_context = self.context_at_transition(context);
        let plan = self
            .prepare_restart_as_new(
                &transition_context,
                execution,
                selector,
                target_definition,
                target_version,
            )
            .await?;
        let mut metadata = plan.original.metadata.clone();
        metadata.workflow_id = plan.target.workflow.id.clone();
        metadata.version = plan.target_version.to_string();
        metadata.root_execution = None;
        metadata.restarted_from = Some(plan.original.execution.clone());
        metadata.idempotency_key = plan.key.as_str().to_string();
        metadata.now = None;
        let options = StartOptions {
            metadata,
            idempotency: Idempotency::Key(plan.key),
            fingerprint: Some(plan.fingerprint),
            feature_decision_catalog_digest: plan.original.feature_decision_catalog_digest.clone(),
            feature_decision_snapshot: plan.original.feature_decision_snapshot.clone(),
            ..Default::default()
        };
        let receipt = self
            .start_receipt_with_seed(
                &transition_context,
                plan.target,
                plan.original.event.as_ref().clone(),
                plan.original.context.as_ref().clone(),
                options,
                Some(plan.seed),
            )
            .await?;
        let outcome = match receipt.outcome {
            InvocationOutcome::Created => RestartReceiptOutcome::Created,
            InvocationOutcome::Deduplicated => RestartReceiptOutcome::Deduplicated,
            InvocationOutcome::Conflict { .. } => RestartReceiptOutcome::Conflict,
        };
        Ok(RestartReceipt {
            source_execution: execution.clone(),
            new_execution: receipt.execution,
            outcome,
            dedupe_key: plan.dedupe_key,
        })
    }

    pub async fn validate_restart_as_new(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        selector: RestartAsNewSelector,
        target_definition: Option<WorkflowDocument>,
        target_version: Option<Version>,
    ) -> Result<(), CoreError> {
        let transition_context = self.context_at_transition(context);
        self.prepare_restart_as_new(
            &transition_context,
            execution,
            selector,
            target_definition,
            target_version,
        )
        .await
        .map(|_| ())
    }

    async fn prepare_restart_as_new(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        selector: RestartAsNewSelector,
        target_definition: Option<WorkflowDocument>,
        target_version: Option<Version>,
    ) -> Result<RestartAsNewPlan, CoreError> {
        let original = self
            .store
            .load(context, execution)
            .await?
            .ok_or(CoreError::ExecutionNotFound)?;
        if !original.status.is_terminal() {
            return Err(CoreError::RestartNotTerminal {
                status: original.status.to_string(),
            });
        }
        selector.validate()?;
        let target = target_definition.unwrap_or_else(|| (*original.definition).clone());
        let target_version = target_version.unwrap_or(target.api_version);
        let target_digest =
            DocumentHash::definition_hash(&target).map_err(|_error| CoreError::Message {
                message: format!("definition hash failed: {error}", error = "<redacted>"),
            })?;
        let dedupe_key = restart_as_new_key(execution, &target_digest, &selector);
        let key =
            IdempotencyKey::new(dedupe_key.clone()).map_err(|error| CoreError::InvalidCommand {
                reason: error.to_string(),
            })?;
        let target_invocation = InvocationTarget::WorkflowRun {
            workflow_id: target.workflow.id.clone(),
            version: target.api_version,
            scope: None,
        };
        let new_id = IdempotencyKey::derive_execution_id_for_invocation(
            &target_invocation,
            &original.metadata.namespace,
            &key,
        )?;
        let new_execution = ExecutionRef::new(new_id, original.execution.run_id.clone())?;
        let seed = derive_restart_as_new_seed(&original, &target, &new_execution, &selector)?;
        let derived_payload = serde_json::json!({
            "state": &seed.state,
            "kvState": &seed.kv_state,
            "outputs": &seed.outputs,
            "promises": &seed.promises,
            "featureDecisionSnapshotFingerprint": &original.feature_decision_snapshot.fingerprint,
        });
        let encoded_bytes = serde_json::to_vec(&derived_payload)
            .map_err(|_error| CoreError::Message {
                message: format!("restart derivation failed: {error}", error = "<redacted>"),
            })?
            .len();
        if self.ports.limits.mode == LimitMode::Enforce
            && encoded_bytes > self.ports.limits.state_bytes
        {
            return Err(CoreError::RetentionViolation {
                execution_id: execution.execution_id.to_string(),
                reason: format!(
                    "derived state exceeds stateBytes: {encoded_bytes} > {}",
                    self.ports.limits.state_bytes
                ),
            });
        }
        if self.ports.limits.mode == LimitMode::Enforce
            && seed.state.len() > self.ports.limits.state_keys
        {
            return Err(CoreError::RetentionViolation {
                execution_id: execution.execution_id.to_string(),
                reason: format!(
                    "derived state exceeds stateKeys: {} > {}",
                    seed.state.len(),
                    self.ports.limits.state_keys
                ),
            });
        }
        let fingerprint = RequestFingerprint::of(
            &target_invocation.canonical(),
            &original.metadata.namespace,
            &serde_json::json!({
                "sourceExecution": execution,
                "derive": selector.canonical(),
                "featureDecisionCatalogDigest": original.feature_decision_catalog_digest.as_str(),
                "featureDecisionSnapshotFingerprint": &original.feature_decision_snapshot.fingerprint,
            }),
        );
        Ok(RestartAsNewPlan {
            original,
            target,
            target_version,
            key,
            seed,
            fingerprint,
            dedupe_key,
        })
    }

    pub async fn reset_to_point(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        up_to_sequence: u64,
        preview_token: PreviewToken,
        reason: String,
    ) -> Result<ExecutionView, CoreError> {
        self.restart_from_prefix(
            context,
            execution,
            RestartRequest {
                up_to_sequence: JournalSequence(up_to_sequence),
                target_definition: None,
                target_version: None,
                preview_token: Some(preview_token),
                profile_override: None,
                reason,
            },
        )
        .await
    }

    async fn plan_restart(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        up_to_sequence: JournalSequence,
        target_definition: Option<WorkflowDocument>,
        target_version: Option<Version>,
        profile_override: Option<ProfileSelector>,
    ) -> Result<(RestartPreview, Box<ExecutionView>, WorkflowDocument), CoreError> {
        let original = self
            .store
            .load(context, execution)
            .await?
            .ok_or(CoreError::ExecutionNotFound)?;
        let (events, available_from) = self
            .read_prefix_events(context, execution, up_to_sequence)
            .await?;
        let pending_human_tasks = self.pending_human_tasks(context, execution).await?;

        let verdict = validate_prefix(
            &events,
            &original,
            up_to_sequence,
            BoundaryFacts {
                available_from,
                current_semantics: ENGINE_SEMANTICS_VERSION,
                identity_active: false,
                unconfirmed_effects: has_unconfirmed_effects(&original),
            },
        );
        let PrefixVerdict::Reusable {
            state: boundary,
            seed,
            range,
        } = verdict
        else {
            let PrefixVerdict::Rejected(rejection) = verdict else {
                unreachable!("prefix verdict is exhaustive")
            };
            return Err(rejection.into());
        };

        let occurrences = derive_occurrences(&events, up_to_sequence);
        let projected = LimitSet::default().restart_nodes_projected;
        if occurrences.len() > projected {
            return Err(CoreError::RestartLimitExceeded {
                limit: "restart.nodesProjected".into(),
                measured: occurrences.len(),
                max: projected,
            });
        }

        let source = boundary.definition.as_ref().clone();
        let target = target_definition.unwrap_or_else(|| source.clone());

        let effective_restart_profile = profile_override
            .as_ref()
            .map(ProfileSelector::canonical)
            .or_else(|| {
                original
                    .pins
                    .runtime_profile
                    .as_ref()
                    .map(|binding| binding.effective.canonical())
            });
        let now = self.clock.now();
        let unretained = self
            .unretained_outputs(context, &original, &boundary, now)
            .await?;

        let plan = build_plan(ReuseInputs {
            source_execution: execution,
            source: &source,
            target: &target,
            prefix: range,
            seed,
            occurrences: &occurrences,
            unretained: &unretained,
            human_tasks_pending: &pending_human_tasks,
        })
        .map_err(|_error| CoreError::Message {
            message: format!("restart fingerprint failed: {error}", error = "<redacted>"),
        })?;
        let token = issue_token(
            &PreviewInputs {
                plan: &plan,
                boundary: &boundary,
                retention: original.retention.as_ref(),
                pins: &original.pins,
                target_version,

                target_profile: effective_restart_profile.as_deref(),
                engine_semantics: ENGINE_SEMANTICS_VERSION,
            },
            now,
        );

        let last_sequence = self.last_journal_sequence(context, execution).await?;
        let discarded_suffix =
            (last_sequence > u64::from(range.last_sequence)).then_some(JournalRange {
                first_sequence: JournalSequence(u64::from(range.last_sequence) + 1),
                last_sequence: JournalSequence(last_sequence),
            });

        Ok((
            RestartPreview {
                plan,
                token,
                discarded_suffix,
            },
            boundary,
            target,
        ))
    }

    async fn pending_human_tasks(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
    ) -> Result<BTreeSet<String>, CoreError> {
        let Ok(port) = self.human_task_port() else {
            return Ok(BTreeSet::new());
        };
        Ok(port
            .list_tasks(context, execution)
            .await?
            .into_iter()
            .filter(|task| task.state == "awaiting")
            .map(|task| task.node_id)
            .collect())
    }

    pub async fn restart_from_prefix(
        &self,
        context: &NodeContext,
        execution: &ExecutionRef,
        request: RestartRequest,
    ) -> Result<ExecutionView, CoreError> {
        let transition_context = self.context_at_transition(context);
        let RestartRequest {
            up_to_sequence,
            target_definition,
            target_version,
            preview_token,
            profile_override,
            reason,
        } = request;
        let original = self
            .store
            .load(&transition_context, execution)
            .await?
            .ok_or(CoreError::ExecutionNotFound)?;
        let (preview, boundary, target) = self
            .plan_restart(
                &transition_context,
                execution,
                up_to_sequence,
                target_definition,
                target_version,
                profile_override.clone(),
            )
            .await?;

        if let Some(token) = preview_token {
            token.verify(&preview.token.digest, transition_context.now())?;
        }
        if let Some(RestartBlocker::OutputNotRetained { node, .. }) = preview.plan.blockers.first()
        {
            return Err(CoreError::OutputNotRetained { node: node.clone() });
        }

        let plan = preview.plan;
        let key = IdempotencyKey::new(restart_key(
            execution,
            up_to_sequence,
            &plan.target_definition_fingerprint,
        ))
        .map_err(|error| CoreError::InvalidCommand {
            reason: error.to_string(),
        })?;
        let new_id = IdempotencyKey::derive_execution_id_for_target(&original.target, &key)?;
        let new_execution = ExecutionRef::new(new_id, format!("restart-{up_to_sequence}"))?;

        let mut state = *boundary;
        state.execution = new_execution.clone();
        state.generation = 0;
        state.revision = 1;
        state.incidents.clear();
        state.status = WorkflowStatus::Running;
        state.finished_at = None;
        state.termination_error = None;
        state.retention = None;
        state.random_seed = Some(u64::from(plan.seed));
        state.pending_invocations.clear();
        state.state.remove(STATE_CLAIMS);
        state.state.remove(STATE_PROMISES);
        state.state.remove(STATE_SUBSCRIPTIONS);
        state.metadata.execution = new_execution.clone();
        state.metadata.root_execution = Some(new_execution.clone());
        state.metadata.restarted_from = Some(execution.clone());
        let restarted_at = transition_context.now();
        state.metadata.now = Some(restarted_at);

        if let Some(selector) = profile_override {
            let binding = self
                .resolve_runtime_profile(
                    &transition_context,
                    &target,
                    &state.metadata,
                    Some(&selector),
                    &state.pins,
                )
                .await?;
            state.metadata.runtime_profile =
                binding.as_ref().map(|binding| binding.effective.clone());
            state.pins.runtime_profile = binding;
        }

        state.definition_hash =
            DefinitionHash::new(DocumentHash::definition_hash(&target).map_err(|_error| {
                CoreError::Message {
                    message: format!("definition hash failed: {error}", error = "<redacted>"),
                }
            })?)?;
        state.definition = Arc::new(target);
        let target_digest = format!("sha256:{}", state.definition_hash)
            .parse::<DefinitionDigest>()
            .map_err(|error| CoreError::PolicyRejected {
                reason: error.to_string(),
            })?;
        state.pins.definition = Some(
            ExecutionBinding::new(
                state.metadata.scope.clone(),
                state.definition.workflow.id.clone(),
                state.definition.api_version,
                target_digest,
            )
            .map_err(|error| CoreError::PolicyRejected {
                reason: error.to_string(),
            })?,
        );

        apply_reuse_plan(&mut state, &plan, execution);

        let mut planner = self.new_planner_for_view(&state)?;
        let (statuses, outputs) = planner_seed(&state);
        planner.restore(&statuses, outputs);
        let scheduled = planner.plan_restart_frontier();
        if let Some(error) = planner.last_error() {
            return Err(CoreError::Message {
                message: error.to_string(),
            });
        }
        let namespace = original.metadata.namespace.clone();
        let environment = original.metadata.environment.clone();
        let (jobs, pending) = self.jobs_for(
            &new_execution,
            0,
            &planner,
            &scheduled,
            &namespace,
            &environment,
        )?;
        state.pending_invocations = pending;

        let statuses = planner.statuses();
        state.state = StateKeys::state_map_preserving(&state.state, &statuses).into();
        state.apply_node_statuses(&statuses);
        for (name, node) in state.nodes_mut().iter_mut() {
            if let Some(status) = statuses.get(name) {
                node.status = *status;
            }
        }

        state.timeline_mut().push(TimelineEntry {
            kind: EventKind::ExecutionRestarted,
            at: restarted_at,
            ..Default::default()
        });
        state
            .timeline_mut()
            .append_node_starts(&scheduled, restarted_at, 0);
        state.timeline_boundary = Some(TimelineBoundary::from_timeline(&state.timeline));

        let fingerprint = RequestFingerprint::of(
            &original.target.canonical(),
            &namespace,
            &serde_json::json!({
                "original": execution,
                "upToSequence": up_to_sequence,
                "target": plan.target_definition_fingerprint,
                "featureDecisionSnapshotFingerprint": &state.feature_decision_snapshot.fingerprint,
            }),
        );
        let receipt = self
            .store
            .start(
                &transition_context,
                StartRequest {
                    view: state,
                    jobs,
                    idempotency: Idempotency::Key(key),
                    fingerprint: Some(fingerprint),
                    idempotency_expires_at: None,

                    restart: Some(link(
                        execution.clone(),
                        new_execution.clone(),
                        up_to_sequence,
                        restarted_at,
                        reason,
                    )),
                },
            )
            .await?;
        match receipt.outcome {
            InvocationOutcome::Conflict { .. } => Err(CoreError::RestartIdentityConflict {
                execution_id: receipt.execution.execution_id.to_string(),
            }),

            InvocationOutcome::Created | InvocationOutcome::Deduplicated => Ok(receipt.view),
        }
    }
}
