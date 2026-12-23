use crate::application::plan::{Planner, ScheduledNode, SkippedNode, WorkflowCompiler};
use crate::application::validate::{
    ValidatedDocument, ValidatedDocumentCache, WorkflowDocumentValidationExt,
};
use crate::contracts::ports::{
    DeploymentRegistryConnectorKey, ExecutionAuditBegin, ExecutionAuditConnectorKey,
    ExecutionAuditError, ExecutionAuditIdentity, ExpressionFunctionConnectorKey,
    FlowControlStorePort, InvocationOutcome, InvocationReceipt, TenantQuotaExceeded,
};
use crate::domain::context::{
    DefinitionHash, ExecutionContext, ExecutionRef, InvocationTarget, RuntimeProfileBinding,
};
use crate::domain::error::{ERROR_CONTRACT_VERSION, ErrorPhase, StructuredError};
use crate::domain::expressions::{DEFAULT_MAX_FUNCTION_ROUNDS, Environment, ExpressionResolver};
use crate::domain::node::Subscriptions;
use crate::domain::runtime::{
    Idempotency, NegotiatedProtocol, PinnedProtocol, RequestFingerprint, TenantQuotaLimits,
};
use crate::domain::state::{
    ExecutionPins, ExpressionFunctionMemoEntry, FeatureDecisionSnapshot, STATE_PROMISES,
    SemanticDecisionCatalog, TimelineEntry,
};
use crate::domain::utils::{CanonicalJson, ENGINE_VERSION};
use crate::domain::workflow::{
    DefinitionDigest, DocumentHash, EventKind, ExecutionBinding, ExecutionProgramRef, LimitMode,
    LimitSet, WorkflowCircuitAdmissionRecord, WorkflowCircuitBreakerAdmission,
    WorkflowCircuitBreakerMode, WorkflowCircuitBreakerState,
    WorkflowCircuitBreakerStoreErrorPolicy,
};
use crate::engine::wiring::{
    ExecutionPinPlanner, StartAdmission, StartEvents, StartMetadataContext, apply_pending_statuses,
    build_start_timeline, cancel_on_subscription, cancel_on_trigger_node, commit_start_view,
    derive_keyless_execution_id, derive_start_identity, start_view_status, validate_start_input,
};
use crate::engine::{
    BTreeMap, CoreError, ENGINE_SEMANTICS_VERSION, Engine, ExecutionView, Job, JsonMap,
    NORMALIZED_SCHEMA_VERSION, NodeContext, NodeState, NodeStatus, StartOptions, StateMapExt,
    WorkflowDocument, WorkflowStatus, put_subscriptions,
};
use crate::engine_api::WorkflowOwnerKey;
use crate::execute::FunctionMemoResolver;
use crate::restart::RestartAsNewSeed;
use crate::telemetry::Metrics;
use chrono::Utc;
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::mem::take as MemTake;
use std::str::FromStr;
use std::sync::Arc;

struct PreparedStart {
    definition: Arc<WorkflowDocument>,
    validated: Arc<ValidatedDocument>,
    input: JsonMap,
    workflow_context: JsonMap,
    options: StartOptions,
    seed: Option<RestartAsNewSeed>,
    feature_decision_snapshot: FeatureDecisionSnapshot,
    idempotency: Idempotency,
    invocation_target: InvocationTarget,
    definition_hash: String,
    pinned_protocol: PinnedProtocol,
    execution_pins: ExecutionPins,
    profile_binding: Option<RuntimeProfileBinding>,
    fingerprint: Option<RequestFingerprint>,
    execution_metadata: ExecutionContext,
    start_context: NodeContext,
    workflow_circuit_admission: Option<WorkflowCircuitAdmissionRecord>,
    workflow_circuit_short_circuit_output: Option<JsonMap>,
}

struct InitialStartPlan {
    config: JsonMap,
    initial: Vec<ScheduledNode>,
    initial_skips: Vec<SkippedNode>,
    jobs: Vec<Job>,
    pending: BTreeMap<String, String>,
    variables: JsonMap,
    state: JsonMap,
    nodes: BTreeMap<String, NodeState>,
    status: WorkflowStatus,
    started_at: chrono::DateTime<Utc>,
    expression_function_results: Vec<ExpressionFunctionMemoEntry>,
    short_circuit_output: Option<JsonMap>,
}

impl Engine {
    pub(crate) fn preview_keyless_start_execution_id(
        &self,
        definition: &WorkflowDocument,
        input: JsonMap,
        workflow_context: &JsonMap,
        options: &StartOptions,
    ) -> Result<String, CoreError> {
        if options.idempotency.key().is_some() || options.execution.is_some() {
            return Err(CoreError::InvalidCommand {
                reason: "keyless start preview requires no explicit execution identity".into(),
            });
        }
        definition
            .validate_expression_functions(
                self.planner.function_resolver.as_ref(),
                self.ports
                    .connector::<ExpressionFunctionConnectorKey>()
                    .ok()
                    .as_deref(),
            )
            .map_err(|report| CoreError::Validation(Box::new(report)))?;
        self.validate_start_registration(options)?;
        let validated = ValidatedDocumentCache::global()
            .get_or_validate(definition, self.registry.as_operator_registry())
            .map_err(|report| CoreError::Validation(Box::new(report)))?;
        let input = validate_start_input(&validated, input, options)?;
        let feature_decision_snapshot = self.validate_start_feature_decisions(options)?;
        let (invocation_target, request_payload) = start_target_and_request_payload(
            definition,
            &input,
            workflow_context,
            options,
            &feature_decision_snapshot,
        )?;
        derive_keyless_execution_id(
            &invocation_target,
            &options.metadata.namespace,
            &request_payload,
            options.feature_decision_catalog_digest.as_str(),
            &feature_decision_snapshot.fingerprint,
            options.keyless_bucket_count,
            options.keyless_bucket,
        )
    }

    pub(crate) async fn start_receipt_with_seed(
        &self,
        context: &NodeContext,
        document: WorkflowDocument,
        input: JsonMap,
        workflow_context: JsonMap,
        mut options: StartOptions,
        seed: Option<RestartAsNewSeed>,
    ) -> Result<InvocationReceipt, CoreError> {
        document
            .validate_expression_functions(
                self.planner.function_resolver.as_ref(),
                self.ports
                    .connector::<ExpressionFunctionConnectorKey>()
                    .ok()
                    .as_deref(),
            )
            .map_err(|report| CoreError::Validation(Box::new(report)))?;
        self.ensure_membership(context).await?;
        options.metadata.include_node_outputs = options.include_node_outputs;
        self.validate_start_registration(&options)?;
        self.ensure_profile_provider_health(&document).await?;
        options.metadata.capture_failed_attempt_inputs = Some(
            document
                .workflow
                .trace
                .as_ref()
                .and_then(|trace| trace.capture_failed_attempt_inputs)
                != Some(false)
                && options.metadata.capture_failed_attempt_inputs != Some(false),
        );
        options.metadata.trace_capture_budget_bytes = Some(self.ports.limits.trace_capture_bytes);
        options.metadata.trace_capture_budget_bytes_used = Some(0);
        let _admission_permit = self
            .admission_gate
            .admit(&options.metadata.scope, &document.workflow.id, self.now())
            .await?;

        let mut prepared = self
            .prepare_start(context, document, input, workflow_context, options, seed)
            .await?;
        if let Some(receipt) = self.deduplicated_start_receipt(&prepared).await? {
            return Ok(receipt);
        }
        self.validate_workflow_call_parent(&prepared).await?;
        self.admit_workflow_circuit_breaker(&mut prepared).await?;
        self.select_start_deployment(&mut prepared).await?;
        let plan = self.prepare_initial_start_plan(&prepared).await?;
        let snapshot = self
            .build_initial_start_snapshot(&mut prepared, &plan)
            .await?;
        self.commit_initial_start(prepared, plan, snapshot).await
    }

    async fn prepare_start(
        &self,
        context: &NodeContext,
        definition: WorkflowDocument,
        input: JsonMap,
        workflow_context: JsonMap,
        options: StartOptions,
        seed: Option<RestartAsNewSeed>,
    ) -> Result<PreparedStart, CoreError> {
        let validated = ValidatedDocumentCache::global()
            .get_or_validate(&definition, self.registry.as_operator_registry())
            .map_err(|report| CoreError::Validation(Box::new(report)))?;
        let input = validate_start_input(&validated, input, &options)?;
        let feature_decision_snapshot = self.validate_start_feature_decisions(&options)?;
        let idempotency = options.idempotency.clone();
        let (invocation_target, request_payload) = start_target_and_request_payload(
            &definition,
            &input,
            &workflow_context,
            &options,
            &feature_decision_snapshot,
        )?;
        if idempotency.key().is_some() {
            LimitSet::measure(
                &request_payload,
                &LimitSet::default().with_mode(LimitMode::Enforce),
            )?;
        }
        let definition_hash =
            DocumentHash::definition_hash(&definition).map_err(|_error| CoreError::Message {
                message: format!("definition hash failed: {error}", error = "<redacted>"),
            })?;
        let selected_workflow_digest = options.workflow_registration.as_ref().map_or_else(
            || definition_hash.clone(),
            |registration| registration.artifact.digest.to_string(),
        );
        let pinned_protocol = options
            .pinned_protocol
            .clone()
            .unwrap_or_else(NegotiatedProtocol::current_pinned_protocol);
        let execution_pins =
            ExecutionPinPlanner::new(self.registry.as_ref(), Some(pinned_protocol.clone()))
                .for_definition(&definition)?;
        let profile_binding = self
            .resolve_runtime_profile(
                context,
                &definition,
                &options.metadata,
                options.profile.as_ref(),
                &execution_pins,
            )
            .await?;
        let (fingerprint, id) = derive_start_identity(
            self.id_gen.as_ref(),
            &options,
            &invocation_target,
            &request_payload,
            &selected_workflow_digest,
            &profile_binding,
        )?;
        let start_now = self.clock.now();
        let decision_budget = self.durable_ports()?.decision_budget();
        let (mut execution_metadata, _) = Self::finalize_start_metadata(&StartMetadataContext {
            options: &options,
            id: &id,
            definition: &definition,
            profile_binding: profile_binding.as_ref(),
            context,
            budget: decision_budget,
            max_timer_ms: self.ports.limits.max_timer_ms,
            start_at: &start_now,
        })?;
        execution_metadata.feature_decision_catalog_digest =
            options.feature_decision_catalog_digest.clone();
        execution_metadata.feature_decision_snapshot = Arc::new(feature_decision_snapshot.clone());
        execution_metadata.now = Some(start_now);
        let start_context =
            context.with_execution(&execution_metadata.execution, "", &execution_metadata);
        Ok(PreparedStart {
            definition: Arc::new(definition),
            validated,
            input,
            workflow_context,
            options,
            seed,
            feature_decision_snapshot,
            idempotency,
            invocation_target,
            definition_hash,
            pinned_protocol,
            execution_pins,
            profile_binding,
            fingerprint,
            execution_metadata,
            start_context,
            workflow_circuit_admission: None,
            workflow_circuit_short_circuit_output: None,
        })
    }

    async fn admit_workflow_circuit_breaker(
        &self,
        prepared: &mut PreparedStart,
    ) -> Result<(), CoreError> {
        let Some(policy) = prepared
            .definition
            .workflow
            .policies
            .circuit_breaker
            .as_ref()
        else {
            return Ok(());
        };
        policy.validate().map_err(|_| CoreError::InvalidCommand {
            reason: "workflow circuit breaker policy is invalid".into(),
        })?;
        let key_hash = workflow_circuit_key_hash(prepared, policy.key.as_ref())?;
        let store_result = match self.ports.workflow_circuit_breaker.as_ref() {
            Some(store) => {
                store
                    .admit(&prepared.start_context, &key_hash, policy)
                    .await
            }
            None => Err(CoreError::AdapterNotConfigured {
                adapter: "workflow circuit breaker store".into(),
            }),
        };
        let admission = match store_result {
            Ok(admission) => admission,
            Err(_) if policy.on_store_error == WorkflowCircuitBreakerStoreErrorPolicy::Allow => {
                Metrics::workflow_circuit_store_error();
                WorkflowCircuitBreakerAdmission {
                    admitted: true,
                    mode: WorkflowCircuitBreakerMode::None,
                    state: WorkflowCircuitBreakerState::Closed,
                    open_until_ms: None,
                }
            }
            Err(_) => {
                Metrics::workflow_circuit_store_error();
                WorkflowCircuitBreakerAdmission {
                    admitted: false,
                    mode: WorkflowCircuitBreakerMode::None,
                    state: WorkflowCircuitBreakerState::Open,
                    open_until_ms: None,
                }
            }
        };
        if !admission.admitted {
            if let Some(output) = policy
                .on_open
                .as_ref()
                .and_then(|open| open.output.as_ref())
            {
                prepared.workflow_circuit_short_circuit_output = output.as_object().cloned();
            } else {
                Metrics::workflow_circuit_admission("rejected", admission.state.as_str());
                return Err(workflow_circuit_open_error(&key_hash, &admission));
            }
        }
        let result = if !admission.admitted {
            "short_circuited"
        } else {
            "admitted"
        };
        Metrics::workflow_circuit_admission(result, admission.state.as_str());
        prepared.workflow_circuit_admission = Some(WorkflowCircuitAdmissionRecord {
            key_hash,
            admission,
            short_circuited_output: prepared
                .workflow_circuit_short_circuit_output
                .clone()
                .map(Value::Object),
        });
        Ok(())
    }

    async fn deduplicated_start_receipt(
        &self,
        prepared: &PreparedStart,
    ) -> Result<Option<InvocationReceipt>, CoreError> {
        let Some(snapshot) = self
            .load_existing_start_snapshot(
                &prepared.start_context,
                &prepared.execution_metadata.execution,
                &prepared.idempotency,
                &prepared.options.feature_decision_catalog_digest,
                &prepared.feature_decision_snapshot,
            )
            .await?
        else {
            return Ok(None);
        };
        if !snapshot.status.is_terminal()
            && let Some(deadline) = snapshot.metadata.workflow_timeout_at
        {
            self.schedule_workflow_timeout(&prepared.start_context, &snapshot.execution, deadline)
                .await?;
        }
        Ok(Some(InvocationReceipt {
            execution: snapshot.execution.clone(),
            outcome: InvocationOutcome::Deduplicated,
            view: snapshot,
        }))
    }

    async fn validate_workflow_call_parent(
        &self,
        prepared: &PreparedStart,
    ) -> Result<(), CoreError> {
        let execution_metadata = &prepared.execution_metadata;
        let workflow_call_invocation = execution_metadata
            .invocation_id
            .starts_with("workflow-call:");
        if workflow_call_invocation || execution_metadata.workflow_call_depth > 0 {
            if let Some(parent) = execution_metadata.parent_execution.as_ref() {
                let parent_context = prepared.start_context.with_execution(
                    parent,
                    &prepared.start_context.execution.invocation_id,
                    &prepared.start_context.execution,
                );
                let parent_view = self
                    .store
                    .load(&parent_context, parent)
                    .await?
                    .ok_or(CoreError::ExecutionNotFound)?;
                let is_workflow_call = workflow_call_invocation
                    || execution_metadata.workflow_call_depth
                        > parent_view.metadata.workflow_call_depth;
                if is_workflow_call
                    && (parent_view.control.cancellation_requested
                        || parent_view.status == WorkflowStatus::Cancelled)
                {
                    return Err(CoreError::PolicyRejected {
                        reason: "workflow call parent has been cancelled".into(),
                    });
                }
            } else if workflow_call_invocation {
                return Err(CoreError::InvalidCommand {
                    reason: "workflow call child must identify its parent execution".into(),
                });
            }
        }
        Ok(())
    }

    async fn select_start_deployment(&self, prepared: &mut PreparedStart) -> Result<(), CoreError> {
        if let Ok(registry) = self.ports.connector::<DeploymentRegistryConnectorKey>() {
            let selection_key = prepared
                .idempotency
                .key()
                .map(|key| key.as_str())
                .unwrap_or(&prepared.execution_metadata.execution.execution_id);
            prepared.execution_pins.deployment = registry
                .select_build(
                    &prepared.start_context,
                    &prepared.options.metadata.scope,
                    &prepared.definition.workflow.id,
                    selection_key,
                )
                .await?;
        }
        Ok(())
    }

    async fn prepare_initial_start_plan(
        &self,
        prepared: &PreparedStart,
    ) -> Result<InitialStartPlan, CoreError> {
        if let Some(output) = prepared.workflow_circuit_short_circuit_output.as_ref() {
            let started_at = prepared.execution_metadata.now.ok_or_else(|| {
                CoreError::MissingTransitionTimestamp {
                    node: "execution".into(),
                    field: "now".into(),
                }
            })?;
            return Ok(InitialStartPlan {
                config: JsonMap::new(),
                initial: Vec::new(),
                initial_skips: Vec::new(),
                jobs: Vec::new(),
                pending: BTreeMap::new(),
                variables: prepared.options.variables.clone(),
                state: JsonMap::new(),
                nodes: BTreeMap::new(),
                status: WorkflowStatus::ShortCircuited,
                started_at,
                expression_function_results: Vec::new(),
                short_circuit_output: Some(output.clone()),
            });
        }
        let config = self
            .load_start_config(
                &prepared.start_context,
                &prepared.definition,
                &prepared.profile_binding,
            )
            .await?;
        let mut planner_options = self.planner.clone();
        planner_options.config = config.clone();
        planner_options.variables = prepared.options.variables.clone();
        planner_options.execution = prepared.execution_metadata.clone();
        let compiled = WorkflowCompiler::global()
            .get_or_compile(&prepared.validated)
            .map_err(|error| CoreError::Message {
                message: error.to_string(),
            })?;
        let function_port = self
            .ports
            .connector::<ExpressionFunctionConnectorKey>()
            .ok();
        let mut function_results = Vec::new();
        let mut resolution_round = 0;
        let (mut planner, initial) = loop {
            let resolver = Arc::new(FunctionMemoResolver::new(
                Arc::clone(&self.planner.function_resolver),
                prepared.definition.functions.clone(),
                function_port.clone(),
                &function_results,
                false,
            ));
            planner_options.function_resolver = resolver.clone();
            let mut planner = Planner::new_with_compiled(
                Arc::clone(&compiled),
                prepared.input.clone(),
                prepared.workflow_context.clone(),
                planner_options.clone(),
            )?;
            let initial = if let Some(seed) = &prepared.seed {
                let statuses = seed
                    .outputs
                    .keys()
                    .map(|name| (name.clone(), NodeStatus::Succeeded))
                    .collect();
                planner.restore(&statuses, seed.outputs.clone().into_iter().collect());
                planner.plan_initial_after_hook()
            } else {
                planner.initial_scheduled()
            };
            if let Some(error) = planner.last_error() {
                let calls = resolver.pending_calls();
                if calls.is_empty() {
                    return Err(CoreError::Message {
                        message: error.to_string(),
                    });
                }
                if resolution_round == DEFAULT_MAX_FUNCTION_ROUNDS {
                    return Err(CoreError::Message {
                        message: "FLEKTOR.EXPR.FUNCTION_ROUNDS_EXCEEDED".into(),
                    });
                }
                resolver
                    .resolve_pending(&prepared.start_context, &calls)
                    .await?;
                function_results = resolver.recorded_results();
                resolution_round += 1;
                continue;
            }
            function_results = resolver.recorded_results();
            break (planner, initial);
        };
        let initial_skips = planner.take_skipped_events();
        if initial.is_empty() && initial_skips.is_empty() && prepared.seed.is_none() {
            return Err(CoreError::Message {
                message: "workflow has no node triggered by workflow.started".into(),
            });
        }
        let (jobs, pending, has_init_hook) = self.plan_initial_jobs(
            &prepared.execution_metadata,
            &prepared.validated,
            &planner,
            &initial,
            &prepared.definition,
        )?;
        let mut statuses = planner.statuses();
        apply_pending_statuses(&mut statuses, &initial, has_init_hook);
        let started_at = prepared.execution_metadata.now.ok_or_else(|| {
            CoreError::MissingTransitionTimestamp {
                node: "execution".into(),
                field: "now".into(),
            }
        })?;
        let mut nodes = initial_skips
            .iter()
            .map(|skipped| {
                (
                    skipped.name.clone(),
                    NodeState {
                        name: skipped.name.clone(),
                        status: NodeStatus::Skipped,
                        skip_reason: Some(skipped.reason.clone()),
                        ..NodeState::default()
                    },
                )
            })
            .collect::<BTreeMap<_, _>>();
        for scheduled in &initial {
            let name = scheduled.spec.id.clone();
            nodes.entry(name.clone()).or_insert_with(|| NodeState {
                name,
                status: statuses
                    .get(&scheduled.spec.id)
                    .copied()
                    .unwrap_or(NodeStatus::Pending),
                ..NodeState::default()
            });
        }
        let state = JsonMap::new().with_statuses(&statuses);
        let variables = planner.variables();
        let status = start_view_status(has_init_hook, initial.is_empty(), &planner);
        Ok(InitialStartPlan {
            config,
            initial,
            initial_skips,
            jobs,
            pending,
            variables,
            state,
            nodes,
            status,
            started_at,
            expression_function_results: function_results,
            short_circuit_output: None,
        })
    }

    async fn build_initial_start_snapshot(
        &self,
        prepared: &mut PreparedStart,
        plan: &InitialStartPlan,
    ) -> Result<ExecutionView, CoreError> {
        let mut execution_pins = MemTake(&mut prepared.execution_pins);
        execution_pins.runtime_profile = prepared.profile_binding.take();
        let mut timeline = build_start_timeline(
            &plan.initial,
            &plan.initial_skips,
            plan.started_at,
            &prepared.definition,
        );
        if !plan.expression_function_results.is_empty() {
            timeline.update_last(
                |entry| entry.kind == EventKind::WorkflowStarted,
                |entry| {
                    entry
                        .expression_function_results
                        .clone_from(&plan.expression_function_results);
                },
            );
        }
        if plan.short_circuit_output.is_some() {
            timeline.push(TimelineEntry {
                kind: EventKind::WorkflowFinished,
                at: plan.started_at,
                terminal_status: WorkflowStatus::ShortCircuited.to_string(),
                ..Default::default()
            });
        }
        let mut snapshot = ExecutionView {
            schema_version: NORMALIZED_SCHEMA_VERSION,
            engine_semantics: ENGINE_SEMANTICS_VERSION,
            pinned_protocol: Some(prepared.pinned_protocol.clone()),
            program: Some(prepared.options.workflow_registration.as_ref().map_or_else(
                || ExecutionProgramRef {
                    owner_key: "graph".into(),
                    workflow_revision: prepared.definition_hash.clone(),
                    protocol: Some(prepared.pinned_protocol.clone()),
                },
                |registration| {
                    ExecutionProgramRef::from_registration(
                        registration,
                        Some(prepared.pinned_protocol.clone()),
                    )
                },
            )),
            random_seed: prepared.execution_metadata.random_seed,
            generation: 0,
            execution: prepared.execution_metadata.execution.clone(),
            target: prepared.invocation_target.clone(),
            definition_hash: DefinitionHash::new(prepared.definition_hash.as_str())?,
            definition: Arc::clone(&prepared.definition),
            event: Arc::new(prepared.input.clone()),
            context: Arc::new(prepared.workflow_context.clone()),
            config: Arc::new(plan.config.clone()),
            runtime_config_revision: prepared.options.runtime_config_revision.clone(),
            runtime_config_fingerprint: prepared.options.runtime_config_fingerprint.clone(),
            feature_decision_catalog_digest: prepared
                .options
                .feature_decision_catalog_digest
                .clone(),
            feature_decision_snapshot: prepared.feature_decision_snapshot.clone(),
            extensions_state: BTreeMap::new(),
            workflow_extension_state: BTreeMap::new(),
            workflow_circuit_admission: prepared.workflow_circuit_admission.clone(),
            workflow_extension_journal_changes: BTreeMap::new(),
            extension_versions: BTreeMap::new(),
            variables: plan.variables.clone().into(),
            state: plan.state.clone().into(),
            kv_state: BTreeMap::new(),
            status: plan.status,
            revision: 1,
            pending_invocations: plan.pending.clone(),
            metadata: prepared.execution_metadata.clone(),
            started_at: Some(plan.started_at),
            finished_at: plan.short_circuit_output.as_ref().map(|_| plan.started_at),
            termination_error: None,
            retention: None,
            timeline: Arc::new(timeline),
            timeline_boundary: None,
            incidents: Vec::new(),
            nodes: plan.nodes.clone().into(),
            hook_results: Vec::new(),
            control: Default::default(),
            pins: execution_pins,
        };
        if let Some(output) = plan.short_circuit_output.as_ref()
            && let Some(record) = snapshot.workflow_circuit_admission.as_mut()
        {
            record.short_circuited_output = Some(Value::Object(output.clone()));
        }
        if let Some(seed) = prepared.seed.take() {
            Self::apply_restart_seed(&mut snapshot, seed);
        }
        let subscriptions = if plan.status == WorkflowStatus::ShortCircuited {
            Subscriptions::default()
        } else {
            Self::start_subscriptions(&snapshot, plan.started_at)?
        };
        put_subscriptions(&mut snapshot.state, &subscriptions);
        snapshot.pins.definition = Self::start_definition_binding(prepared, &snapshot)?;
        self.offload_snapshot(&prepared.start_context, &mut snapshot)
            .await?;
        Ok(snapshot)
    }

    fn apply_restart_seed(snapshot: &mut ExecutionView, seed: RestartAsNewSeed) {
        snapshot.state.extend(seed.state);
        snapshot.kv_state = seed.kv_state;
        if let Some(promises) = seed.promises {
            snapshot.state.insert(STATE_PROMISES.into(), promises);
        }
        for (name, output) in seed.outputs {
            let node = snapshot
                .nodes_mut()
                .entry(name.clone())
                .or_insert_with(|| NodeState {
                    name,
                    ..NodeState::default()
                });
            node.status = NodeStatus::Succeeded;
            node.output = output.into();
        }
    }

    fn start_subscriptions(
        snapshot: &ExecutionView,
        started_at: chrono::DateTime<Utc>,
    ) -> Result<Subscriptions, CoreError> {
        let mut subscriptions = Subscriptions::default();
        for node in &snapshot.definition.nodes {
            if let Some(cancel_on) = &node.cancel_on {
                subscriptions.register(cancel_on_subscription(
                    &snapshot.execution,
                    snapshot.generation,
                    node,
                    cancel_on,
                    started_at,
                )?);
            }
        }
        for trigger in &snapshot.definition.workflow.invocation_triggers {
            if let Some(cancel_on) = &trigger.cancel_on {
                let node = cancel_on_trigger_node(&trigger.id, cancel_on);
                subscriptions.register(cancel_on_subscription(
                    &snapshot.execution,
                    snapshot.generation,
                    &node,
                    cancel_on,
                    started_at,
                )?);
            }
        }
        Ok(subscriptions)
    }

    fn start_definition_binding(
        prepared: &PreparedStart,
        snapshot: &ExecutionView,
    ) -> Result<Option<ExecutionBinding>, CoreError> {
        if let Some(binding) = &prepared.options.graph_registration_binding {
            return Ok(Some(binding.clone()));
        }
        if let Some(registration) = &prepared.options.workflow_registration {
            return registration
                .binding()
                .map(Some)
                .map_err(|error| CoreError::PolicyRejected {
                    reason: error.to_string(),
                });
        }
        let definition_digest =
            DefinitionDigest::from_str(&format!("sha256:{}", snapshot.definition_hash)).map_err(
                |error| CoreError::PolicyRejected {
                    reason: error.to_string(),
                },
            )?;
        ExecutionBinding::new(
            snapshot.metadata.scope.clone(),
            snapshot.definition.workflow.id.clone(),
            snapshot.definition.api_version,
            definition_digest,
        )
        .map(Some)
        .map_err(|error| CoreError::PolicyRejected {
            reason: error.to_string(),
        })
    }

    async fn commit_initial_start(
        &self,
        prepared: PreparedStart,
        mut plan: InitialStartPlan,
        snapshot: ExecutionView,
    ) -> Result<InvocationReceipt, CoreError> {
        let tenant_organization = snapshot.metadata.scope.organization_id.clone();
        let tenant_execution = snapshot.execution.clone();
        let audit = self
            .ports
            .connector::<ExecutionAuditConnectorKey>()
            .ok()
            .filter(|audit| audit.begin_enabled())
            .map(|audit| -> Result<_, CoreError> {
                let input = CanonicalJson::serialize(&snapshot.event).map_err(|_error| {
                    CoreError::Message {
                        message: format!(
                            "execution audit input digest failed: {error}",
                            error = "<redacted>"
                        ),
                    }
                })?;
                Ok((
                    audit,
                    format!("sha256:{}", hex::encode(Sha256::digest(input))),
                ))
            })
            .transpose()?;
        let quota_store = self.ports.flow_control.as_deref();
        require_tenant_quota_store(quota_store.is_some(), &self.ports.tenant_quota_defaults)?;
        if let Some(flow_control) = quota_store
            && let Some(exceeded) = flow_control
                .admit_tenant_execution(
                    &prepared.start_context,
                    &tenant_organization,
                    &tenant_execution,
                    &self.ports.tenant_quota_defaults,
                    plan.started_at,
                )
                .await?
        {
            return Err(tenant_quota_error(
                &tenant_organization,
                &exceeded,
                plan.started_at,
            ));
        }
        if let Some((audit, input_digest)) = audit {
            let record = ExecutionAuditBegin {
                identity: ExecutionAuditIdentity {
                    scope: snapshot.metadata.scope.clone(),
                    execution: snapshot.execution.clone(),
                },
                workflow_id: snapshot.definition.workflow.id.clone(),
                workflow_version: snapshot.metadata.version.clone(),
                definition_digest: format!("sha256:{}", snapshot.definition_hash),
                request_id: (!snapshot.metadata.invocation_id.is_empty())
                    .then(|| snapshot.metadata.invocation_id.clone()),
                idempotency_key: (!snapshot.metadata.idempotency_key.is_empty())
                    .then(|| snapshot.metadata.idempotency_key.clone()),
                principal: snapshot.metadata.principal.clone(),
                started_at: plan.started_at,
                input_digest,
                host_build_identity: ENGINE_VERSION.into(),
            };
            if let Err(error) = audit.begin(&prepared.start_context, record).await {
                self.rollback_tenant_quota(
                    quota_store,
                    &prepared.start_context,
                    &tenant_organization,
                    &tenant_execution,
                    plan.started_at,
                )
                .await;
                return Err(execution_audit_start_error(&error, &snapshot));
            }
        }
        let start_result = commit_start_view(
            self,
            &prepared.start_context,
            &snapshot,
            plan.jobs,
            &StartAdmission {
                idempotency: &prepared.idempotency,
                fingerprint: prepared.fingerprint,
                idempotency_expires_at: prepared.options.idempotency_expires_at,
            },
            StartEvents {
                initial: MemTake(&mut plan.initial),
                initial_skips: MemTake(&mut plan.initial_skips),
            },
        )
        .await;
        if let Some(flow_control) = quota_store {
            let created = match &start_result {
                Ok(receipt) => matches!(receipt.outcome, InvocationOutcome::Created),
                Err(CoreError::IdempotencyConflict { .. }) => false,
                Err(_) => self
                    .store
                    .load(&prepared.start_context, &tenant_execution)
                    .await
                    .ok()
                    .flatten()
                    .is_some(),
            };
            if !created {
                self.rollback_tenant_quota(
                    Some(flow_control),
                    &prepared.start_context,
                    &tenant_organization,
                    &tenant_execution,
                    plan.started_at,
                )
                .await;
            }
        }
        start_result
    }

    async fn rollback_tenant_quota(
        &self,
        quota_store: Option<&dyn FlowControlStorePort>,
        context: &NodeContext,
        tenant_organization: &str,
        tenant_execution: &ExecutionRef,
        started_at: chrono::DateTime<Utc>,
    ) {
        if let Some(flow_control) = quota_store
            && let Err(_error) = flow_control
                .abort_tenant_execution(context, tenant_organization, tenant_execution, started_at)
                .await
        {
            tracing::warn!(
                event = "tenant_quota_start_rollback_failed",
                "tenant quota reservation cleanup failed"
            );
        }
    }

    fn validate_start_registration(&self, options: &StartOptions) -> Result<(), CoreError> {
        let Some(registration) = &options.workflow_registration else {
            return Ok(());
        };
        if registration.program.owner_key() == WorkflowOwnerKey::GRAPH {
            return Err(CoreError::InvalidCommand {
                reason: "extension start options cannot select the Graph owner".into(),
            });
        }
        self.workflow_extensions.validate_if_mounted(registration)?;
        let owner = WorkflowOwnerKey::new(registration.program.owner_key().to_owned()).map_err(
            |error| CoreError::InvalidCommand {
                reason: error.to_string(),
            },
        )?;
        if self.workflow_extensions.get(&owner).is_none() {
            return Err(CoreError::ExtensionUnavailable {
                owner_key: owner.to_string(),
            });
        }
        Ok(())
    }

    fn validate_start_feature_decisions(
        &self,
        options: &StartOptions,
    ) -> Result<FeatureDecisionSnapshot, CoreError> {
        let validation_started = self.execution_platform.monotonic_now();
        let snapshot = match options.feature_decision_snapshot.clone().normalized() {
            Ok(snapshot) => snapshot,
            Err(error) => {
                Metrics::feature_decision_admission("invalid");
                Metrics::feature_decision_rejection("invalid");
                Metrics::feature_decision_validation(validation_started.elapsed());
                return Err(CoreError::from(error));
            }
        };
        if let Err(error) = SemanticDecisionCatalog::empty()
            .validate_negotiated(&options.feature_decision_catalog_digest, &snapshot)
        {
            Metrics::feature_decision_admission("incompatible");
            Metrics::feature_decision_rejection("incompatible");
            Metrics::feature_decision_validation(validation_started.elapsed());
            return Err(CoreError::from(error));
        }
        let snapshot_bytes = match snapshot.canonical_bytes() {
            Ok(bytes) => bytes.len(),
            Err(error) => {
                Metrics::feature_decision_admission("invalid");
                Metrics::feature_decision_rejection("invalid");
                Metrics::feature_decision_validation(validation_started.elapsed());
                return Err(CoreError::from(error));
            }
        };
        Metrics::feature_decision_snapshot_bytes(snapshot_bytes);
        Metrics::feature_decision_validation(validation_started.elapsed());
        Metrics::feature_decision_admission("accepted");
        Ok(snapshot)
    }
}

const MAX_WORKFLOW_CIRCUIT_KEY_DISCRIMINATOR_BYTES: usize = 1_024;

fn workflow_circuit_key_hash(
    prepared: &PreparedStart,
    key_expression: Option<&Value>,
) -> Result<String, CoreError> {
    let scope = prepared.options.metadata.scope.canonical_key();
    let mut logical_key = format!(
        "flektor:wfcb:v1:{scope}:{}:{}",
        prepared.definition.workflow.id, prepared.options.metadata.version
    );
    if let Some(expression) = key_expression {
        let environment = Environment {
            event: Value::Object(prepared.input.clone()),
            context: Value::Object(prepared.workflow_context.clone()),
            execution: prepared.execution_metadata.clone(),
            ..Environment::default()
        };
        let discriminator = ExpressionResolver::resolve_owned(expression, &environment.as_env())
            .map_err(|_| CoreError::InvalidCommand {
                reason: "workflow circuit breaker key expression could not be evaluated".into(),
            })?;
        let discriminator = discriminator
            .as_str()
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: "workflow circuit breaker key expression must return a string".into(),
            })?;
        if discriminator.is_empty()
            || discriminator.len() > MAX_WORKFLOW_CIRCUIT_KEY_DISCRIMINATOR_BYTES
        {
            return Err(CoreError::InvalidCommand {
                reason: "workflow circuit breaker key is empty or exceeds its size limit".into(),
            });
        }
        logical_key.push(':');
        logical_key.push_str(discriminator);
    }
    Ok(format!(
        "sha256:{}",
        hex::encode(Sha256::digest(logical_key))
    ))
}

fn workflow_circuit_open_error(
    key_hash: &str,
    admission: &WorkflowCircuitBreakerAdmission,
) -> CoreError {
    let mut error = StructuredError::new(
        "FLEKTOR.WORKFLOW.CIRCUIT_OPEN",
        "workflow version circuit breaker is open",
    );
    error.phase = Some(ErrorPhase::Planning);
    error.retryable = Some(false);
    error.terminal = Some(true);
    error.details.push(serde_json::json!({
        "key": key_hash,
        "state": admission.state.as_str(),
        "openUntilMs": admission.open_until_ms,
    }));
    CoreError::Structured(Box::new(error))
}

fn tenant_quota_error(
    organization: &str,
    exceeded: &TenantQuotaExceeded,
    now: chrono::DateTime<Utc>,
) -> CoreError {
    CoreError::TenantQuotaExceeded {
        organization: organization.into(),
        quota: exceeded.quota.name().into(),
        limit: exceeded.limit,
        retry_after_ms: exceeded.retry_at.map(|retry_at| {
            retry_at
                .signed_duration_since(now)
                .num_milliseconds()
                .max(0) as u64
        }),
    }
}

fn require_tenant_quota_store(
    has_store: bool,
    defaults: &TenantQuotaLimits,
) -> Result<(), CoreError> {
    if has_store || defaults == &TenantQuotaLimits::default() {
        return Ok(());
    }
    Err(CoreError::AdapterNotConfigured {
        adapter: "FlowControlStorePort.tenant_quotas".into(),
    })
}

fn execution_audit_start_error(error: &ExecutionAuditError, view: &ExecutionView) -> CoreError {
    let conflict = !error.retryable && error.code.contains("CONFLICT");
    let code = if conflict {
        "AUDIT_CONFLICT"
    } else {
        "AUDIT_UNAVAILABLE"
    };
    let mut structured =
        StructuredError::new(code, "execution audit could not accept the begin record")
            .with_origin("execution_audit", code);
    structured.phase = Some(ErrorPhase::Planning);
    structured.retryable = Some(!conflict);
    structured.terminal = Some(conflict);
    structured.contract_version = Some(ERROR_CONTRACT_VERSION);
    structured.details = vec![serde_json::json!({
        "executionId": view.execution.execution_id,
        "runId": view.execution.run_id,
        "workflowStatus": "not_started",
        "effectsMayExist": false
    })];
    structured.into_error()
}

fn start_target_and_request_payload(
    definition: &WorkflowDocument,
    input: &JsonMap,
    workflow_context: &JsonMap,
    options: &StartOptions,
    feature_decision_snapshot: &FeatureDecisionSnapshot,
) -> Result<(InvocationTarget, Value), CoreError> {
    let invocation_target =
        options
            .target
            .clone()
            .unwrap_or_else(|| InvocationTarget::WorkflowRun {
                workflow_id: definition.workflow.id.clone(),
                version: options
                    .workflow_registration
                    .as_ref()
                    .map_or(definition.api_version, |registration| registration.version),
                scope: None,
            });
    match &invocation_target {
        InvocationTarget::WorkflowRun { workflow_id, .. }
            if workflow_id == &definition.workflow.id => {}
        target => {
            return Err(CoreError::UnsupportedTarget {
                target: target.canonical(),
            });
        }
    }
    invocation_target.validate()?;
    let request_payload = serde_json::json!({
        "input": input,
        "workflowContext": workflow_context,
        "variables": &options.variables,
        "featureDecisionCatalogDigest": options.feature_decision_catalog_digest.as_str(),
        "featureDecisionSnapshotFingerprint": &feature_decision_snapshot.fingerprint,
    });
    Ok((invocation_target, request_payload))
}

#[cfg(test)]
mod tests {
    use super::{require_tenant_quota_store, tenant_quota_error};
    use crate::contracts::ports::{TenantQuotaExceeded, TenantQuotaKind};
    use crate::domain::error::{CoreError, ErrorCode};
    use crate::domain::runtime::TenantQuotaLimits;
    use chrono::{Duration, Utc};

    #[test]
    fn configured_tenant_quotas_require_a_flow_control_store() {
        let defaults = TenantQuotaLimits {
            max_concurrent_executions: Some(2),
            ..TenantQuotaLimits::default()
        };

        assert!(require_tenant_quota_store(false, &defaults).is_err());
        assert!(require_tenant_quota_store(false, &TenantQuotaLimits::default()).is_ok());
        assert!(require_tenant_quota_store(true, &defaults).is_ok());
    }

    #[test]
    fn quota_rejection_uses_a_stable_retryable_error_with_quota_details() {
        let now = Utc::now();
        let error = tenant_quota_error(
            "org-a",
            &TenantQuotaExceeded {
                quota: TenantQuotaKind::MaxStartsPerMinute,
                limit: 12,
                retry_at: Some(now + Duration::seconds(30)),
            },
            now,
        );

        assert_eq!(ErrorCode::from(&error).as_str(), "TENANT_QUOTA_EXCEEDED");
        assert!(matches!(
            error,
            CoreError::TenantQuotaExceeded {
                ref organization,
                ref quota,
                limit: 12,
                retry_after_ms: Some(30_000),
            } if organization == "org-a" && quota == "maxStartsPerMinute"
        ));
    }
}
