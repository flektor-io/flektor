use super::*;
use crate::domain::state::NodeClaim;
use crate::domain::workflow::WorkflowRegistration;
use crate::engine_api::WorkflowCommandBatch;

struct ExtensionPin {
    owner_key: String,
    version: Version,
    registration: WorkflowRegistration,
}

struct ExtensionRun<'engine, 'context> {
    engine: &'engine Engine,
    node_context: &'context NodeContext,
    job: &'context Job,
    node: &'context NodeDefinition,
    planner: &'context Planner,
    claimed: &'context ExecutionView,
    pin: ExtensionPin,
    claim: Option<NodeClaim>,
    replay_commands: AppendOnlyHistory<CommandMessage>,
    notifications: AppendOnlyHistory<NotificationMessage>,
    opaque_state: Arc<Vec<u8>>,
    observed_cursor: u32,
    initial_notification_count: usize,
    pending_sleep: Option<ExtensionPendingSleep>,
    pending_calls: Vec<ExtensionPendingCall>,
    pending_promises: Vec<ExtensionPendingPromise>,
    state: JsonMap,
    now: DateTime<Utc>,
}

struct ExtensionActivationState {
    owner_key: String,
    version: Version,
    registration: WorkflowRegistration,
    claim: NodeClaim,
    replay_commands: AppendOnlyHistory<CommandMessage>,
    notifications: AppendOnlyHistory<NotificationMessage>,
    opaque_state: Arc<Vec<u8>>,
    observed_cursor: u32,
    initial_notification_count: usize,
    pending_sleep: Option<ExtensionPendingSleep>,
    pending_calls: Vec<ExtensionPendingCall>,
    pending_promises: Vec<ExtensionPendingPromise>,
    state: JsonMap,
    now: DateTime<Utc>,
    delivered_awakeable_keys: Vec<AwakeableTokenDeliveryKey>,
}

struct ExtensionCommandState<'a> {
    engine: &'a Engine,
    context: &'a NodeContext,
    node_context: &'a NodeContext,
    job: &'a Job,
    claimed: &'a ExecutionView,
    owner_key: &'a str,
    claim: &'a NodeClaim,
    command_results: &'a [NotificationMessage],
    outcome: &'a WorkflowExecutionOutcome,
    notifications: &'a mut AppendOnlyHistory<NotificationMessage>,
    pending_calls: &'a mut Vec<ExtensionPendingCall>,
    pending_promises: &'a mut Vec<ExtensionPendingPromise>,
    sleep_wait: &'a mut Option<ExtensionPendingSleep>,
    state: &'a mut JsonMap,
    resolved_cursor: u32,
    now: DateTime<Utc>,
}

impl<'engine, 'context> ExtensionRun<'engine, 'context> {
    async fn new(
        engine: &'engine Engine,
        node_context: &'context NodeContext,
        job: &'context Job,
        node: &'context NodeDefinition,
        planner: &'context Planner,
        claimed: &'context ExecutionView,
        pin: ExtensionPin,
    ) -> Result<Self, CoreError> {
        let extension_state = claimed
            .extensions_state
            .get(&pin.owner_key)
            .cloned()
            .unwrap_or_default();
        let WorkflowExtensionJournal {
            commands: replay_commands,
            notifications,
            opaque_state,
            observed_cursor,
        } = claimed
            .workflow_extension_state
            .get(&pin.owner_key)
            .cloned()
            .unwrap_or_default();
        let initial_notification_count = notifications.len();
        let pending_sleep = decode_extension_value(&extension_state, "__flektor_pending_sleep")?;
        let pending_calls = decode_extension_value(&extension_state, "__flektor_pending_calls")?
            .unwrap_or_default();
        let pending_promises =
            decode_extension_value(&extension_state, "__flektor_pending_promises")?
                .unwrap_or_default();
        let state =
            decode_extension_value(&extension_state, "__flektor_state")?.unwrap_or_default();
        let now = engine.clock.now();
        Ok(Self {
            engine,
            node_context,
            job,
            node,
            planner,
            claimed,
            pin,
            claim: None,
            replay_commands,
            notifications,
            opaque_state,
            observed_cursor,
            initial_notification_count,
            pending_sleep,
            pending_calls,
            pending_promises,
            state,
            now,
        })
    }

    async fn resume_pending(&mut self) -> Result<bool, CoreError> {
        self.resolve_pending_promises().await?;
        self.resolve_pending_sleep()?;
        self.load_claim()?;
        self.resolve_pending_timer_calls().await
    }

    async fn resolve_pending_promises(&mut self) -> Result<(), CoreError> {
        if self.pending_promises.is_empty() {
            return Ok(());
        }
        let promises = self.engine.durable_ports()?.promises().ok_or_else(|| {
            CoreError::AdapterNotConfigured {
                adapter: "DurablePromisePort".into(),
            }
        })?;
        let mut unresolved = Vec::new();
        for pending in self.pending_promises.drain(..) {
            match promises.peek(self.node_context, &pending.promise).await? {
                Some(view) if view.state.is_terminal() => {
                    append_extension_notification(
                        &mut self.notifications,
                        NotificationMessage {
                            completion_id: pending.completion_id,
                            result: extension_promise_result(&view)?,
                        },
                    )?;
                    self.observed_cursor = self
                        .observed_cursor
                        .max(pending.command_index.saturating_add(1));
                }
                _ => unresolved.push(pending),
            }
        }
        self.pending_promises = unresolved;
        Ok(())
    }

    fn resolve_pending_sleep(&mut self) -> Result<(), CoreError> {
        if !matches!(
            &self.job.kind,
            JobKind::ExtensionWake {
                reason: WakeReason::Timer,
                ..
            }
        ) {
            return Ok(());
        }
        if let Some(wait) = self.pending_sleep.take() {
            if wait.wake_at <= self.now {
                append_extension_notification(
                    &mut self.notifications,
                    NotificationMessage {
                        completion_id: wait.completion_id,
                        result: ValueOrFailure::Void,
                    },
                )?;
                self.observed_cursor = self
                    .observed_cursor
                    .max(wait.command_index.saturating_add(1));
            } else {
                self.pending_sleep = Some(wait);
            }
        }
        Ok(())
    }

    fn load_claim(&mut self) -> Result<(), CoreError> {
        let claim_key = (
            self.job.execution.execution_id.to_string(),
            self.job.invocation_id.to_string(),
        );
        let claim = self
            .engine
            .active_claims
            .with(&claim_key, |claims| claims.get(&claim_key).cloned())
            .ok()
            .flatten()
            .ok_or(CoreError::ExecutionConflict)?;
        if claim.expires_at <= self.now || claim.fencing_token.0 == 0 {
            return Err(CoreError::ExecutionConflict);
        }
        self.claim = Some(claim);
        Ok(())
    }

    async fn resolve_pending_timer_calls(&mut self) -> Result<bool, CoreError> {
        if !matches!(
            &self.job.kind,
            JobKind::ExtensionWake {
                reason: WakeReason::Timer,
                ..
            }
        ) {
            return Ok(false);
        }
        let mut unresolved = Vec::new();
        for pending in self.pending_calls.drain(..) {
            let Some(child) = self
                .engine
                .store
                .load(self.node_context, &pending.execution)
                .await?
            else {
                unresolved.push(pending);
                continue;
            };
            if child.status.is_terminal() {
                append_extension_notification(
                    &mut self.notifications,
                    NotificationMessage {
                        completion_id: pending.completion_id,
                        result: extension_child_result(&child)?,
                    },
                )?;
                self.observed_cursor = self
                    .observed_cursor
                    .max(pending.command_index.saturating_add(1));
            } else {
                unresolved.push(pending);
            }
        }
        self.pending_calls = unresolved;
        if !self.pending_calls.is_empty() || self.pending_sleep.is_some() {
            self.persist_pending_suspension().await?;
            return Ok(true);
        }
        Ok(false)
    }

    async fn persist_pending_suspension(&self) -> Result<(), CoreError> {
        let delay = pending_wake_delay(self.pending_sleep.as_ref(), &self.pending_calls, self.now);
        self.engine
            .persist_extension_suspension(
                self.node_context,
                self.job,
                self.node,
                self.planner,
                self.claimed,
                &self.pin.owner_key,
                &Arc::new(Vec::new()),
                &self.notifications,
                self.initial_notification_count,
                &self.opaque_state,
                self.observed_cursor,
                &self.state,
                self.pending_sleep.clone(),
                &self.pending_calls,
                &self.pending_promises,
                delay,
            )
            .await
    }
}

impl ExtensionCommandState<'_> {
    async fn apply_commands(&mut self, commands: &[CommandMessage]) -> Result<bool, CoreError> {
        for message in commands {
            if message.index < self.resolved_cursor {
                continue;
            }
            if self.apply_local_command(message)?
                || self.apply_promise_command(message).await?
                || self.apply_child_command(message).await?
                || self.apply_awakeable_command(message).await?
                || self.apply_execution_reference_command(message).await?
            {
                continue;
            }
            if self.apply_cancel_command(message).await? {
                return Ok(true);
            }
            return Err(CoreError::InvalidCommand {
                reason: "workflow extension command has no runtime handler".into(),
            });
        }
        Ok(false)
    }

    fn apply_local_command(&mut self, message: &CommandMessage) -> Result<bool, CoreError> {
        match &message.command {
            Command::Input { .. } | Command::Output { .. } | Command::End => {
                self.resolved_cursor = message.index.saturating_add(1);
            }
            Command::Run { completion_id, .. } => {
                let result = self
                    .command_results
                    .iter()
                    .find(|result| result.completion_id == *completion_id)
                    .cloned()
                    .ok_or_else(|| CoreError::InvalidCommand {
                        reason: format!(
                            "workflow extension Run command {} has no durable result",
                            message.index
                        ),
                    })?;
                append_extension_notification(self.notifications, result)?;
                self.resolved_cursor = message.index.saturating_add(1);
            }
            Command::GetState { key, completion_id } => {
                let value = self.state.get(&hex::encode(key)).and_then(Value::as_object);
                let result = value
                    .and_then(|stored| {
                        Some(ValueOrFailure::Value {
                            bytes: hex::decode(stored.get("bytes")?.as_str()?).ok()?,
                            content_type: stored
                                .get("contentType")
                                .and_then(Value::as_str)
                                .unwrap_or("application/octet-stream")
                                .to_owned(),
                        })
                    })
                    .unwrap_or(ValueOrFailure::Void);
                append_extension_notification(
                    self.notifications,
                    NotificationMessage {
                        completion_id: *completion_id,
                        result,
                    },
                )?;
                self.resolved_cursor = message.index.saturating_add(1);
            }
            Command::SetState {
                key,
                value,
                content_type,
            } => {
                self.state.insert(
                    hex::encode(key),
                    json!({
                        "bytes": hex::encode(value),
                        "contentType": content_type,
                    }),
                );
                self.resolved_cursor = message.index.saturating_add(1);
            }
            Command::ClearState { key } => {
                self.state.remove(&hex::encode(key));
                self.resolved_cursor = message.index.saturating_add(1);
            }
            Command::Sleep {
                duration_ms,
                completion_id,
                ..
            } => {
                *self.sleep_wait = Some(ExtensionPendingSleep {
                    command_index: message.index,
                    completion_id: *completion_id,
                    wake_at: self.now + Duration::from_millis((*duration_ms).max(1)),
                });
            }
            _ => return Ok(false),
        }
        Ok(true)
    }

    async fn apply_promise_command(&mut self, message: &CommandMessage) -> Result<bool, CoreError> {
        match &message.command {
            Command::GetPromise {
                name,
                completion_id,
            } => {
                let promises = self.engine.durable_ports()?.promises().ok_or_else(|| {
                    CoreError::AdapterNotConfigured {
                        adapter: "DurablePromisePort".into(),
                    }
                })?;
                let promise = PromiseRef::new(self.job.execution.clone(), name.clone())?;
                if let Some(view) = promises.peek(self.node_context, &promise).await?
                    && view.state.is_terminal()
                {
                    append_extension_notification(
                        self.notifications,
                        NotificationMessage {
                            completion_id: *completion_id,
                            result: extension_promise_result(&view)?,
                        },
                    )?;
                    self.resolved_cursor = message.index.saturating_add(1);
                } else {
                    append_extension_pending_promise(
                        self.pending_promises,
                        ExtensionPendingPromise {
                            command_index: message.index,
                            completion_id: *completion_id,
                            promise,
                        },
                    )?;
                }
            }
            Command::CompletePromise { name, value } => {
                self.complete_promise(name, value).await?;
                self.resolved_cursor = message.index.saturating_add(1);
            }
            _ => return Ok(false),
        }
        Ok(true)
    }

    async fn complete_promise(&self, name: &str, value: &ValueOrFailure) -> Result<(), CoreError> {
        let promises = self.engine.durable_ports()?.promises().ok_or_else(|| {
            CoreError::AdapterNotConfigured {
                adapter: "DurablePromisePort".into(),
            }
        })?;
        let promise = PromiseRef::new(self.job.execution.clone(), name.to_owned())?;
        match value {
            ValueOrFailure::Value {
                bytes,
                content_type,
            } if content_type == "application/json"
                || content_type == "application/vnd.flektor+json" =>
            {
                let value =
                    serde_json::from_slice(bytes).map_err(|_error| CoreError::InvalidCommand {
                        reason: format!(
                            "Code promise completion is invalid JSON: {error}",
                            error = "<redacted>"
                        ),
                    })?;
                promises
                    .resolve_owned(self.node_context, self.claim, &promise, value)
                    .await?;
            }
            ValueOrFailure::Value { .. } => {
                return Err(CoreError::InvalidCommand {
                    reason: format!(
                        "Code promise completion requires JSON, received {content_type}",
                        content_type = "<redacted>"
                    ),
                });
            }
            ValueOrFailure::Void => {
                promises
                    .resolve_owned(self.node_context, self.claim, &promise, Value::Null)
                    .await?;
            }
            ValueOrFailure::Failure(failure) => {
                self.reject_promise(promises, &promise, failure).await?;
            }
        }
        Ok(())
    }

    async fn reject_promise(
        &self,
        promises: &dyn DurablePromisePort,
        promise: &PromiseRef,
        failure: &Failure,
    ) -> Result<(), CoreError> {
        let mut details = JsonMap::new();
        let code = ErrorCode::from_wire(&failure.code);
        details.insert("sourceCode".into(), Value::String(failure.code.clone()));
        let error = ErrorEvent {
            code,
            phase: ErrorPhase::NodeRun,
            message: failure.message.clone(),
            // Command replay has a new activation attempt. Keep rejection identity stable.
            attempt: 1,
            behavior: None,
            next_attempt_at: None,
            details,
        };
        promises
            .reject_owned(self.node_context, self.claim, promise, error)
            .await
            .map(|_| ())
    }

    async fn apply_child_command(&mut self, message: &CommandMessage) -> Result<bool, CoreError> {
        match &message.command {
            Command::Call {
                target,
                payload,
                content_type,
                completion_id,
            } => {
                let child = self
                    .engine
                    .start_extension_child(
                        self.node_context,
                        self.claimed,
                        self.owner_key,
                        message.index,
                        target,
                        payload,
                        content_type,
                        None,
                    )
                    .await?;
                if matches!(
                    self.outcome,
                    WorkflowExecutionOutcome::Suspended { .. } | WorkflowExecutionOutcome::Running
                ) {
                    if let Some(view) = self.engine.store.load(self.node_context, &child).await?
                        && view.status.is_terminal()
                    {
                        append_extension_notification(
                            self.notifications,
                            NotificationMessage {
                                completion_id: *completion_id,
                                result: extension_child_result(&view)?,
                            },
                        )?;
                        self.resolved_cursor =
                            self.resolved_cursor.max(message.index.saturating_add(1));
                    } else {
                        append_extension_pending_call(
                            self.pending_calls,
                            ExtensionPendingCall {
                                command_index: message.index,
                                completion_id: *completion_id,
                                execution: child,
                            },
                        )?;
                    }
                } else {
                    self.resolved_cursor =
                        self.resolved_cursor.max(message.index.saturating_add(1));
                }
            }
            Command::Send {
                target,
                payload,
                content_type,
                idempotency_key,
            } => {
                self.engine
                    .start_extension_child(
                        self.node_context,
                        self.claimed,
                        self.owner_key,
                        message.index,
                        target,
                        payload,
                        content_type,
                        Some(idempotency_key.as_str()),
                    )
                    .await?;
                self.resolved_cursor = message.index.saturating_add(1);
            }
            _ => return Ok(false),
        }
        Ok(true)
    }

    async fn apply_cancel_command(&self, message: &CommandMessage) -> Result<bool, CoreError> {
        let Command::Cancel { reason } = &message.command else {
            return Ok(false);
        };
        if let Err(error) = self
            .engine
            .cancel(self.node_context, &self.job.execution, reason.clone())
            .await
        {
            self.engine
                .release_claim(self.context, self.claimed, &self.job.invocation_id)
                .await?;
            return Err(error);
        }
        Ok(true)
    }

    async fn apply_awakeable_command(
        &mut self,
        message: &CommandMessage,
    ) -> Result<bool, CoreError> {
        let Command::CreateAwakeable {
            name,
            ttl_ms,
            completion_id,
        } = &message.command
        else {
            return Ok(false);
        };
        let expires_in = ttl_ms.map(Duration::from_millis);
        if expires_in.is_some_and(|ttl| ttl.is_zero() || ttl > Duration::from_secs(24 * 60 * 60)) {
            return Err(CoreError::InvalidCommand {
                reason: "Code awakeable TTL must be between 1ms and 24h".into(),
            });
        }
        let promises = self.engine.durable_ports()?.promises().ok_or_else(|| {
            CoreError::AdapterNotConfigured {
                adapter: "DurablePromisePort".into(),
            }
        })?;
        let promise = PromiseRef::new(self.job.execution.clone(), name.clone())?;
        let key = AwakeableTokenDeliveryKey {
            execution: self.job.execution.clone(),
            invocation_id: self.job.invocation_id.to_string(),
            command_index: message.index,
        };
        promises
            .create_awakeable_owned(self.node_context, self.claim, &key, promise, expires_in)
            .await?;
        append_extension_notification(
            self.notifications,
            NotificationMessage {
                completion_id: *completion_id,
                result: awakeable_token_delivery_marker(&key)?,
            },
        )?;
        self.resolved_cursor = message.index.saturating_add(1);
        Ok(true)
    }

    async fn apply_execution_reference_command(
        &mut self,
        message: &CommandMessage,
    ) -> Result<bool, CoreError> {
        match &message.command {
            Command::Attach {
                execution,
                completion_id,
            } => {
                let Some(attached) = self.engine.store.load(self.node_context, execution).await?
                else {
                    return Err(CoreError::ExecutionNotFound);
                };
                if attached.metadata.scope != self.claimed.metadata.scope {
                    return Err(CoreError::ExecutionNotFound);
                }
                let bytes =
                    serde_json::to_vec(execution).map_err(|_error| CoreError::InvalidCommand {
                        reason: format!(
                            "Code execution reference serialization failed: {error}",
                            error = "<redacted>"
                        ),
                    })?;
                append_extension_notification(
                    self.notifications,
                    NotificationMessage {
                        completion_id: *completion_id,
                        result: ValueOrFailure::Value {
                            bytes,
                            content_type: "application/json".into(),
                        },
                    },
                )?;
                self.resolved_cursor = message.index.saturating_add(1);
            }
            Command::GetOutput {
                execution,
                completion_id,
            } => {
                self.apply_get_output(message, execution, *completion_id)
                    .await?
            }
            _ => return Ok(false),
        }
        Ok(true)
    }

    async fn apply_get_output(
        &mut self,
        message: &CommandMessage,
        execution: &ExecutionRef,
        completion_id: u32,
    ) -> Result<(), CoreError> {
        if execution == &self.job.execution {
            return Err(CoreError::InvalidCommand {
                reason: "Code cannot await its own execution output".into(),
            });
        }
        let Some(target) = self.engine.store.load(self.node_context, execution).await? else {
            return Err(CoreError::ExecutionNotFound);
        };
        if target.metadata.scope != self.claimed.metadata.scope {
            return Err(CoreError::ExecutionNotFound);
        }
        if target.status.is_terminal() {
            append_extension_notification(
                self.notifications,
                NotificationMessage {
                    completion_id,
                    result: extension_child_result(&target)?,
                },
            )?;
            self.resolved_cursor = message.index.saturating_add(1);
        } else if matches!(
            self.outcome,
            WorkflowExecutionOutcome::Suspended { .. } | WorkflowExecutionOutcome::Running
        ) {
            append_extension_pending_call(
                self.pending_calls,
                ExtensionPendingCall {
                    command_index: message.index,
                    completion_id,
                    execution: execution.clone(),
                },
            )?;
        } else {
            self.resolved_cursor = message.index.saturating_add(1);
        }
        Ok(())
    }
}

impl Engine {
    async fn pinned_extension_registration(
        &self,
        claimed: &ExecutionView,
    ) -> Result<ExtensionPin, CoreError> {
        let Some(program) = claimed.program.as_ref() else {
            return Err(CoreError::InvalidCommand {
                reason: "extension execution has no program pin".into(),
            });
        };
        let owner_key = program.owner_key.clone();
        let version = claimed
            .metadata
            .version
            .parse::<Version>()
            .map_err(|error| CoreError::PolicyRejected {
                reason: error.to_string(),
            })?;
        let registration = self
            .store
            .lookup_workflow(
                &claimed.metadata.scope,
                &claimed.metadata.workflow_id,
                VersionSelector::Version(version),
            )
            .await?
            .ok_or_else(|| CoreError::PolicyRejected {
                reason: "pinned workflow extension registration is missing".into(),
            })?
            .registration;
        if registration.program.owner_key() != owner_key
            || registration.artifact.digest.to_string() != program.workflow_revision
        {
            return Err(CoreError::PolicyRejected {
                reason: "workflow extension registration does not match the execution pin".into(),
            });
        }
        Ok(ExtensionPin {
            owner_key,
            version,
            registration,
        })
    }

    pub(super) async fn handle_workflow_extension_run(
        &self,
        context: &NodeContext,
        node_context: &NodeContext,
        job: &Job,
        node: &NodeDefinition,
        planner: &Planner,
        claimed: &ExecutionView,
    ) -> Result<(), CoreError> {
        let result = self
            .handle_workflow_extension_activation(
                context,
                node_context,
                job,
                node,
                planner,
                claimed,
            )
            .await;
        if result.is_err() {
            self.release_claim(context, claimed, &job.invocation_id)
                .await?;
        }
        result
    }

    async fn handle_workflow_extension_activation(
        &self,
        context: &NodeContext,
        node_context: &NodeContext,
        job: &Job,
        node: &NodeDefinition,
        planner: &Planner,
        claimed: &ExecutionView,
    ) -> Result<(), CoreError> {
        let pin = self.pinned_extension_registration(claimed).await?;
        let mut run =
            ExtensionRun::new(self, node_context, job, node, planner, claimed, pin).await?;
        if run.resume_pending().await? {
            return Ok(());
        }
        let mut state = Self::extension_activation_state(run)?;
        let activation = self
            .prepare_extension_activation(node_context, job, claimed, &mut state)
            .await?;
        let Some(batch) = self
            .execute_extension_activation(context, node_context, job, claimed, &state, activation)
            .await?
        else {
            return Ok(());
        };
        self.apply_and_commit_extension_batch(
            context,
            node_context,
            job,
            node,
            planner,
            claimed,
            state,
            batch,
        )
        .await
    }

    fn extension_activation_state(
        run: ExtensionRun<'_, '_>,
    ) -> Result<ExtensionActivationState, CoreError> {
        let ExtensionRun {
            pin:
                ExtensionPin {
                    owner_key,
                    version,
                    registration,
                },
            claim: Some(claim),
            replay_commands,
            notifications,
            opaque_state,
            observed_cursor,
            initial_notification_count,
            pending_sleep,
            pending_calls,
            pending_promises,
            state,
            now,
            ..
        } = run
        else {
            return Err(CoreError::ExecutionConflict);
        };
        Ok(ExtensionActivationState {
            owner_key,
            version,
            registration,
            claim,
            replay_commands,
            notifications,
            opaque_state,
            observed_cursor,
            initial_notification_count,
            pending_sleep,
            pending_calls,
            pending_promises,
            state,
            now,
            delivered_awakeable_keys: Vec::new(),
        })
    }

    async fn prepare_extension_activation(
        &self,
        node_context: &NodeContext,
        job: &Job,
        claimed: &ExecutionView,
        state: &mut ExtensionActivationState,
    ) -> Result<WorkflowExecutionContext, CoreError> {
        let mut replacements = BTreeMap::new();
        for notification in state.notifications.iter() {
            let Some(key) = awakeable_token_delivery_key(&notification.result)? else {
                continue;
            };
            let promises = self.durable_ports()?.promises().ok_or_else(|| {
                CoreError::AdapterNotConfigured {
                    adapter: "DurablePromisePort".into(),
                }
            })?;
            let token = promises
                .recover_awakeable_token_owned(node_context, &state.claim, &key)
                .await?;
            let bytes =
                serde_json::to_vec(token.as_str()).map_err(|_error| CoreError::InvalidCommand {
                    reason: format!(
                        "awakeable token serialization failed: {error}",
                        error = "<redacted>"
                    ),
                })?;
            replacements.insert(
                notification.completion_id,
                NotificationMessage {
                    completion_id: notification.completion_id,
                    result: ValueOrFailure::Value {
                        bytes,
                        content_type: "application/json".into(),
                    },
                },
            );
            state.delivered_awakeable_keys.push(key);
        }
        let notifications = if replacements.is_empty() {
            state.notifications.clone()
        } else {
            state
                .notifications
                .map_entries(|notification| replacements.remove(&notification.completion_id))
        };
        let attempt_number = claimed
            .nodes
            .get(job.node.id.as_ref())
            .map(|node_state| node_state.attempts.max(1) as u32)
            .unwrap_or(1);
        let delivery_attempt = u32::try_from(state.claim.fencing_token.0)
            .unwrap_or(u32::MAX)
            .max(1);
        Ok(WorkflowExecutionContext {
            scope: claimed.metadata.scope.clone(),
            workflow_id: claimed.metadata.workflow_id.clone(),
            version: state.version,
            execution: job.execution.clone(),
            idempotency_key: node_context.execution.idempotency_key.clone(),
            input: ActivationInput::for_job(&job.kind, &claimed.event),
            activation_id: job.invocation_id.to_string(),
            session_id: format!(
                "{}:{}:{}",
                job.execution.execution_id, job.execution.run_id, job.invocation_id
            ),
            lease_token: format!(
                "{}:{}:{}",
                state.claim.fencing_token.0,
                state.claim.owner_id,
                state.claim.engine_epoch.unwrap_or_default()
            ),
            fence: state.claim.fencing_token.0,
            delivery_attempt,
            invocation_attempt: attempt_number,
            lease_expires_at: state.claim.expires_at,
            deadline_at: claimed.metadata.deadline_at,
            trace_context: None,
            replay_commands: state.replay_commands.clone(),
            notifications,
            extension_state: Arc::clone(&state.opaque_state),
            observed_cursor: state.observed_cursor,
            now: state.now,
            cancellation_requested: claimed.control.cancellation_requested,
        })
    }

    async fn execute_extension_activation(
        &self,
        context: &NodeContext,
        node_context: &NodeContext,
        job: &Job,
        claimed: &ExecutionView,
        state: &ExtensionActivationState,
        activation: WorkflowExecutionContext,
    ) -> Result<Option<WorkflowCommandBatch>, CoreError> {
        self.register_cancellation(
            &job.execution.execution_id,
            &job.invocation_id,
            &node_context.cancellation,
        );
        let heartbeat_stop = CancellationToken::new();
        let ownership_lost = Arc::new(AtomicBool::new(false));
        let heartbeat = self.start_heartbeat(
            node_context,
            job,
            heartbeat_stop.clone(),
            ownership_lost.clone(),
        );
        let worker_activation = if self
            .ports
            .connector_ports
            .contains_key(WorkerActivationConnectorKey::NAME)
        {
            Some(
                self.ports
                    .connector::<WorkerActivationConnectorKey>()
                    .map_err(|error| CoreError::Message {
                        message: error.to_string(),
                    })?,
            )
        } else {
            None
        };
        let pinned_worker_activation =
            worker_activation
                .as_deref()
                .map(|inner| DeploymentPinnedWorkerActivationPort {
                    inner,
                    deployment_pin: claimed.pins.deployment.clone(),
                });
        let worker_activation = pinned_worker_activation
            .as_ref()
            .map(|port| port as &dyn WorkerActivationPort);
        let result = self
            .workflow_extensions
            .execute_registration(&state.registration, activation, worker_activation)
            .await;
        heartbeat_stop.cancel();
        drop(heartbeat);
        self.unregister_cancellation(&job.execution.execution_id, &job.invocation_id);
        if ownership_lost.load(Ordering::Acquire) {
            return Ok(None);
        }
        let batch = match result {
            Ok(batch) => batch,
            Err(error) => {
                self.release_claim(context, claimed, &job.invocation_id)
                    .await?;
                return Err(error);
            }
        };
        batch.validate()?;
        if batch.base_command_index
            != u32::try_from(state.replay_commands.len()).map_err(|_| {
                CoreError::InvalidCommand {
                    reason: "workflow command journal exceeds the index range".into(),
                }
            })?
            || batch.observed_cursor < state.observed_cursor
        {
            self.release_claim(context, claimed, &job.invocation_id)
                .await?;
            return Err(CoreError::InvalidCommand {
                reason: "workflow extension batch does not continue the committed command journal"
                    .into(),
            });
        }
        Ok(Some(batch))
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "This transaction needs separate runtime contexts, pinned job inputs, activation state, and the command batch."
    )]
    async fn apply_and_commit_extension_batch(
        &self,
        context: &NodeContext,
        node_context: &NodeContext,
        job: &Job,
        node: &NodeDefinition,
        planner: &Planner,
        claimed: &ExecutionView,
        mut state: ExtensionActivationState,
        batch: WorkflowCommandBatch,
    ) -> Result<(), CoreError> {
        let WorkflowCommandBatch {
            commands,
            command_results,
            extension_state,
            observed_cursor,
            outcome,
            ..
        } = batch;
        let commands_append = Arc::new(commands);
        state.observed_cursor = state.observed_cursor.max(observed_cursor);
        let (cancelled, resolved_cursor) = {
            let mut command_state = ExtensionCommandState {
                engine: self,
                context,
                node_context,
                job,
                claimed,
                owner_key: &state.owner_key,
                claim: &state.claim,
                command_results: &command_results,
                outcome: &outcome,
                notifications: &mut state.notifications,
                pending_calls: &mut state.pending_calls,
                pending_promises: &mut state.pending_promises,
                sleep_wait: &mut state.pending_sleep,
                state: &mut state.state,
                resolved_cursor: state.observed_cursor,
                now: state.now,
            };
            let cancelled = command_state.apply_commands(&commands_append).await?;
            (cancelled, command_state.resolved_cursor)
        };
        state.observed_cursor = resolved_cursor;
        if cancelled {
            return Ok(());
        }
        if matches!(
            &outcome,
            WorkflowExecutionOutcome::Suspended { .. } | WorkflowExecutionOutcome::Running
        ) || state.pending_sleep.is_some()
            || !state.pending_calls.is_empty()
        {
            let delay = pending_wake_delay(
                state.pending_sleep.as_ref(),
                &state.pending_calls,
                state.now,
            );
            self.persist_extension_suspension(
                node_context,
                job,
                node,
                planner,
                claimed,
                &state.owner_key,
                &commands_append,
                &state.notifications,
                state.initial_notification_count,
                &extension_state,
                state.observed_cursor,
                &state.state,
                state.pending_sleep,
                &state.pending_calls,
                &state.pending_promises,
                delay,
            )
            .await?;
            self.acknowledge_awakeable_deliveries(node_context, &state.delivered_awakeable_keys)
                .await?;
            return Ok(());
        }
        let result = self
            .persist_extension_outcome(
                node_context,
                job,
                node,
                planner,
                claimed,
                &state,
                &commands_append,
                &extension_state,
                state.observed_cursor,
                outcome,
            )
            .await;
        let result = match result {
            Ok(()) => {
                self.acknowledge_awakeable_deliveries(node_context, &state.delivered_awakeable_keys)
                    .await
            }
            Err(error) => Err(error),
        };
        if result.is_err() {
            self.release_claim(context, claimed, &job.invocation_id)
                .await?;
        }
        result
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Persisting an extension outcome carries explicit execution, job, state, result, and wake metadata."
    )]
    async fn persist_extension_outcome(
        &self,
        node_context: &NodeContext,
        job: &Job,
        node: &NodeDefinition,
        planner: &Planner,
        claimed: &ExecutionView,
        state: &ExtensionActivationState,
        commands: &Arc<Vec<CommandMessage>>,
        extension_state: &[u8],
        resolved_cursor: u32,
        outcome: WorkflowExecutionOutcome,
    ) -> Result<(), CoreError> {
        match outcome {
            WorkflowExecutionOutcome::Completed { output } => {
                self.persist_extension_completion(
                    node_context,
                    job,
                    node,
                    planner,
                    claimed,
                    &state.owner_key,
                    commands,
                    &state.notifications,
                    state.initial_notification_count,
                    extension_state,
                    resolved_cursor,
                    &state.state,
                    output,
                )
                .await
            }
            WorkflowExecutionOutcome::Failed { failure } => {
                self.persist_extension_failure(
                    node_context,
                    job,
                    node,
                    planner,
                    claimed,
                    state,
                    commands,
                    extension_state,
                    resolved_cursor,
                    failure,
                )
                .await
            }
            WorkflowExecutionOutcome::Running | WorkflowExecutionOutcome::Suspended { .. } => {
                unreachable!("non-terminal batches are committed as suspensions above")
            }
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "Persisting an extension failure carries explicit execution, job, state, retry, and failure metadata."
    )]
    async fn persist_extension_failure(
        &self,
        node_context: &NodeContext,
        job: &Job,
        node: &NodeDefinition,
        planner: &Planner,
        claimed: &ExecutionView,
        state: &ExtensionActivationState,
        commands: &Arc<Vec<CommandMessage>>,
        extension_state: &[u8],
        resolved_cursor: u32,
        failure: WorkflowExecutionFailure,
    ) -> Result<(), CoreError> {
        let error = failure.message.clone();
        let patch = extension_state_patch(ExtensionStatePatchInput {
            owner_key: &state.owner_key,
            commands_append: commands,
            notifications: &state.notifications,
            notifications_before: state.initial_notification_count,
            opaque_state: extension_state,
            observed_cursor: resolved_cursor,
            state: &state.state,
            pending_sleep: None,
            pending_calls: &[],
            pending_promises: &[],
        })?;
        let mut attempt = extension_attempt(claimed, &job.node.id);
        attempt.failure = extension_failure_resolution(&failure);
        self.persist_run_outcome(
            RunJob {
                context: node_context,
                job,
            },
            node,
            planner,
            claimed,
            RunOutcome::Complete(Output {
                extension_state: patch,
                ..Output::default()
            }),
            RunAttempt {
                run_err: Some(&error),
                attempt,
                expression_function_results: Vec::new(),
            },
        )
        .await
    }

    async fn acknowledge_awakeable_deliveries(
        &self,
        context: &NodeContext,
        keys: &[AwakeableTokenDeliveryKey],
    ) -> Result<(), CoreError> {
        if keys.is_empty() {
            return Ok(());
        }
        let promises =
            self.durable_ports()?
                .promises()
                .ok_or_else(|| CoreError::AdapterNotConfigured {
                    adapter: "DurablePromisePort".into(),
                })?;
        for key in keys {
            promises
                .acknowledge_awakeable_delivery(context, key)
                .await?;
        }
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    async fn start_extension_child(
        &self,
        context: &NodeContext,
        parent: &ExecutionView,
        owner_key: &str,
        command_index: u32,
        target: &ServiceInvocationTarget,
        payload: &[u8],
        content_type: &str,
        send_idempotency_key: Option<&str>,
    ) -> Result<ExecutionRef, CoreError> {
        let registration = self
            .resolve_extension_child_registration(parent, target)
            .await?;
        let event = Self::parse_extension_child_event(payload, content_type)?;
        let (workflow_context, options) = Self::extension_child_options(
            parent,
            owner_key,
            command_index,
            target,
            &registration,
            send_idempotency_key,
        )?;
        let receipt = self
            .start_registered_workflow(context, registration, event, workflow_context, options)
            .await?;
        Ok(receipt.execution)
    }

    async fn resolve_extension_child_registration(
        &self,
        parent: &ExecutionView,
        target: &ServiceInvocationTarget,
    ) -> Result<WorkflowRegistration, CoreError> {
        if target.handler != "run" {
            return Err(CoreError::UnsupportedTarget {
                target: format!("{}:{}", "<redacted>", target.handler),
            });
        }
        if target.namespace.trim().is_empty() || target.workflow.trim().is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "workflow command target requires namespace and workflow".into(),
            });
        }
        if target.environment.as_ref().is_some_and(|environment| {
            environment.trim().is_empty() || environment.trim() != environment
        }) {
            return Err(CoreError::InvalidCommand {
                reason: "workflow command target environment must be non-empty and trimmed".into(),
            });
        }
        let selector = Self::extension_child_version_selector(target)?;
        let scope = ProductScope::new(
            parent.metadata.scope.organization_id.clone(),
            target.namespace.clone(),
            target
                .environment
                .as_deref()
                .unwrap_or(&parent.metadata.scope.environment),
        )?;
        let record = self
            .store
            .lookup_workflow_for_start(&scope, &target.workflow, selector)
            .await?
            .ok_or_else(|| CoreError::InvalidCommand {
                reason: format!(
                    "workflow {} is not registered in scope {}",
                    "<redacted>",
                    scope.canonical_key()
                ),
            })?;
        record.validate().map_err(|error| CoreError::Store {
            reason: error.to_string(),
        })?;
        let registration = record.registration;
        if registration.scope != scope || registration.definition_id != target.workflow {
            return Err(CoreError::Store {
                reason: format!(
                    "workflow target resolved to registration {}@{} in scope {}",
                    registration.definition_id,
                    registration.version,
                    registration.scope.canonical_key()
                ),
            });
        }
        Ok(registration)
    }

    fn extension_child_version_selector(
        target: &ServiceInvocationTarget,
    ) -> Result<VersionSelector, CoreError> {
        match (target.version.trim(), target.version_tag.as_deref()) {
            (version, None) if !version.is_empty() => Ok(VersionSelector::Version(
                version
                    .parse::<Version>()
                    .map_err(|error| CoreError::InvalidCommand {
                        reason: error.to_string(),
                    })?,
            )),
            ("", Some(tag)) if !tag.trim().is_empty() => Ok(VersionSelector::Tag(tag.into())),
            (version, Some(_)) if !version.is_empty() => Err(CoreError::InvalidCommand {
                reason: "workflow target must specify either version or versionTag".into(),
            }),
            _ => Err(CoreError::InvalidCommand {
                reason: "workflow target requires version or versionTag".into(),
            }),
        }
    }

    fn parse_extension_child_event(
        payload: &[u8],
        content_type: &str,
    ) -> Result<JsonMap, CoreError> {
        let event_value = match content_type {
            "application/json" | "application/vnd.flektor+json" => {
                serde_json::from_slice::<Value>(payload).map_err(|_error| {
                    CoreError::InvalidCommand {
                        reason: format!(
                            "workflow call input is invalid JSON: {error}",
                            error = "<redacted>"
                        ),
                    }
                })?
            }
            _other => {
                return Err(CoreError::InvalidCommand {
                    reason: format!(
                        "workflow calls require JSON input, received {other}",
                        other = "<redacted>"
                    ),
                });
            }
        };
        Ok(match event_value {
            Value::Object(event) => event,
            value => JsonMap::from_iter([("value".into(), value)]),
        })
    }

    #[allow(clippy::too_many_arguments)]
    fn extension_child_options(
        parent: &ExecutionView,
        owner_key: &str,
        command_index: u32,
        target: &ServiceInvocationTarget,
        registration: &WorkflowRegistration,
        send_idempotency_key: Option<&str>,
    ) -> Result<(JsonMap, StartOptions), CoreError> {
        let parent_ref = parent.execution.clone();
        let child_depth = parent.metadata.workflow_call_depth.saturating_add(1);
        if child_depth > MAX_WORKFLOW_CALL_DEPTH {
            return Err(CoreError::WorkflowCallDepthExceeded {
                depth: child_depth,
                limit: MAX_WORKFLOW_CALL_DEPTH,
            });
        }
        let idempotency_material = format!(
            "{}|{}|{}|{}|{}|{}|{}|{}",
            parent_ref.execution_id,
            parent_ref.run_id,
            owner_key,
            command_index,
            registration.scope.canonical_key(),
            registration.definition_id,
            registration.version,
            send_idempotency_key.unwrap_or(&target.key),
        );
        let digest = Sha256::digest(idempotency_material.as_bytes());
        let idempotency_key =
            IdempotencyKey::new(format!("extension-child/{}", hex::encode(digest))).map_err(
                |error| CoreError::InvalidCommand {
                    reason: error.to_string(),
                },
            )?;
        let mut metadata = parent.metadata.clone();
        metadata.execution = ExecutionContext::default().execution;
        metadata.invocation_id = format!(
            "extension:{}:{}:{}",
            owner_key, parent_ref.execution_id, command_index
        );
        metadata.workflow_id.clone_from(&registration.definition_id);
        metadata.version = registration.version.to_string();
        metadata.scope = registration.scope.clone();
        metadata
            .namespace
            .clone_from(&registration.scope.project_id);
        metadata
            .environment
            .clone_from(&registration.scope.environment);
        metadata.root_execution = metadata
            .root_execution
            .clone()
            .or_else(|| Some(parent_ref.clone()));
        metadata.parent_execution = Some(parent_ref.clone());
        metadata.workflow_call_depth = child_depth;
        metadata.visibility_attributes.clear();
        metadata.idempotency_key = idempotency_key.as_str().into();
        let workflow_context = JsonMap::from_iter([
            (
                "parentExecutionId".into(),
                Value::String(parent_ref.execution_id.to_string()),
            ),
            (
                "parentRunId".into(),
                Value::String(parent_ref.run_id.to_string()),
            ),
            ("commandIndex".into(), Value::from(command_index)),
            ("owner".into(), Value::String(owner_key.into())),
        ]);
        let options = StartOptions {
            target: Some(InvocationTarget::WorkflowRun {
                workflow_id: registration.definition_id.clone(),
                version: registration.version,
                scope: None,
            }),
            metadata,
            idempotency: Idempotency::Key(idempotency_key),
            feature_decision_catalog_digest: parent.feature_decision_catalog_digest.clone(),
            feature_decision_snapshot: parent.feature_decision_snapshot.clone(),
            ..StartOptions::default()
        };
        Ok((workflow_context, options))
    }

    #[allow(clippy::too_many_arguments)]
    async fn persist_extension_completion(
        &self,
        context: &NodeContext,
        job: &Job,
        node: &NodeDefinition,
        planner: &Planner,
        claimed: &ExecutionView,
        owner_key: &str,
        commands_append: &Arc<Vec<CommandMessage>>,
        notifications: &AppendOnlyHistory<NotificationMessage>,
        notifications_before: usize,
        opaque_state: &[u8],
        observed_cursor: u32,
        state: &JsonMap,
        output: Value,
    ) -> Result<(), CoreError> {
        let output = match output {
            Value::Object(output) => output,
            Value::Null => Default::default(),
            value => JsonMap::from_iter([("value".into(), value)]),
        };
        let extension_state = extension_state_patch(ExtensionStatePatchInput {
            owner_key,
            commands_append,
            notifications,
            notifications_before,
            opaque_state,
            observed_cursor,
            state,
            pending_sleep: None,
            pending_calls: &[],
            pending_promises: &[],
        })?;
        self.persist_run_outcome(
            RunJob { context, job },
            node,
            planner,
            claimed,
            RunOutcome::Complete(Output {
                values: output,
                extension_state,
                ..Output::default()
            }),
            RunAttempt {
                run_err: None,
                attempt: extension_attempt(claimed, &job.node.id),
                expression_function_results: Vec::new(),
            },
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn persist_extension_suspension(
        &self,
        context: &NodeContext,
        job: &Job,
        node: &NodeDefinition,
        planner: &Planner,
        claimed: &ExecutionView,
        owner_key: &str,
        commands_append: &Arc<Vec<CommandMessage>>,
        notifications: &AppendOnlyHistory<NotificationMessage>,
        notifications_before: usize,
        opaque_state: &[u8],
        observed_cursor: u32,
        state: &JsonMap,
        pending_sleep: Option<ExtensionPendingSleep>,
        pending_calls: &[ExtensionPendingCall],
        pending_promises: &[ExtensionPendingPromise],
        duration: Duration,
    ) -> Result<(), CoreError> {
        let request = extension_suspend_request(
            pending_sleep.as_ref(),
            pending_calls,
            pending_promises,
            self.clock.now(),
            duration,
        );
        let extension_state = extension_state_patch(ExtensionStatePatchInput {
            owner_key,
            commands_append,
            notifications,
            notifications_before,
            opaque_state,
            observed_cursor,
            state,
            pending_sleep,
            pending_calls,
            pending_promises,
        })?;
        self.persist_run_outcome(
            RunJob { context, job },
            node,
            planner,
            claimed,
            RunOutcome::SuspendWithExtensionState {
                request,
                state_patch: extension_state,
            },
            RunAttempt {
                run_err: None,
                attempt: extension_attempt(claimed, &job.node.id),
                expression_function_results: Vec::new(),
            },
        )
        .await
    }
}
