use std::panic::AssertUnwindSafe as PanicAssertUnwindSafe;
use std::panic::catch_unwind as PanicCatchUnwind;
use std::slice::from_ref as SliceFromRef;
use std::cell::Cell;

/// Deterministic execution context exposed to one Code workflow invocation.
pub struct CodeContext {
    pub(super) vm: CoreVm,
    log_sink: Option<CodeLogSink>,
    sensitive_data: Vec<String>,
    invocation_identity: Option<CodeInvocationIdentity>,
    boundary_history: BTreeMap<String, CodeBoundaryOutcome>,
    boundary_outcomes: Vec<CodeBoundaryOutcome>,
    version_history: BTreeMap<String, CodeVersionDecision>,
    version_decisions: Vec<CodeVersionDecision>,
    suspension_requested: Cell<bool>,
}

impl CodeContext {
    /// Wraps a VM with the state and replay metadata needed by Code workflows.
    pub fn new(vm: CoreVm) -> Self {
        Self {
            vm,
            log_sink: None,
            sensitive_data: Vec::new(),
            invocation_identity: None,
            boundary_history: BTreeMap::new(),
            boundary_outcomes: Vec::new(),
            version_history: BTreeMap::new(),
            version_decisions: Vec::new(),
            suspension_requested: Cell::new(false),
        }
    }

    /// Routes diagnostic records emitted by this context to a callback.
    pub fn with_log_sink(mut self, sink: CodeLogSink) -> Self {
        self.log_sink = Some(sink);
        self
    }

    /// Marks workflow data fields that must be removed from diagnostic records.
    pub fn with_sensitive_data(mut self, fields: impl IntoIterator<Item = String>) -> Self {
        self.sensitive_data = fields.into_iter().collect();
        self
    }

    /// Creates a workflow client for the supplied workflow identity and version.
    pub fn workflow<'a>(
        &'a mut self,
        workflow: impl Into<String>,
        version: impl Into<String>,
    ) -> WorkflowClient<'a> {
        WorkflowClient {
            context: self,
            target: WorkflowRef::new(workflow, version),
        }
    }

    /// Creates a workflow client for a previously validated workflow reference.
    pub fn workflow_ref<'a>(&'a mut self, target: WorkflowRef) -> WorkflowClient<'a> {
        WorkflowClient {
            context: self,
            target,
        }
    }

    /// Emits a structured diagnostic record unless replay policy suppresses it.
    pub fn log(
        &self,
        level: LogLevel,
        message: impl Into<String>,
        fields: JsonMap,
        on_replay: bool,
    ) {
        let replaying = matches!(self.vm.phase(), InvocationPhase::Replaying);
        if replaying && !on_replay {
            return;
        }
        let Some(sink) = self.log_sink.as_ref() else {
            return;
        };
        let fields = redact_for_log(
            &serde_json::Value::Object(fields),
            &serde_json::json!({
                "workflow": {"sensitive_data": self.sensitive_data}
            })
            .as_object()
            .cloned()
            .unwrap_or_default(),
        )
        .as_object()
        .cloned()
        .unwrap_or_default();
        let record = CodeLogRecord {
            level,
            message: message.into(),
            fields,
            invocation_id: self.vm.start().map(|start| start.invocation_id.clone()),
            emitted_during_replay: replaying,
        };
        let _ = PanicCatchUnwind(PanicAssertUnwindSafe(|| sink(record)));
    }

    /// Consumes the context and returns its underlying virtual machine.
    pub fn into_vm(self) -> CoreVm {
        self.vm
    }

    /// Adds validated durable-boundary outcomes from a prior invocation.
    pub fn with_boundary_history(
        mut self,
        identity: CodeInvocationIdentity,
        history: impl IntoIterator<Item = CodeBoundaryOutcome>,
    ) -> Result<Self, CodeError> {
        identity
            .validate()
            .map_err(|error| CodeError::Vm(VmError::ProtocolViolation(error.to_string())))?;
        let mut boundary_history = BTreeMap::new();
        for outcome in history {
            outcome
                .validate()
                .map_err(|error| CodeError::Vm(VmError::ProtocolViolation(error.to_string())))?;
            if boundary_history
                .insert(outcome.boundary_id.clone(), outcome)
                .is_some()
            {
                return Err(CodeError::Vm(VmError::ProtocolViolation(
                    "duplicate code boundary history".into(),
                )));
            }
        }
        self.invocation_identity = Some(identity);
        self.boundary_history = boundary_history;
        Ok(self)
    }

    /// Adds version decisions recorded by a prior invocation.
    pub fn with_version_history(
        mut self,
        history: impl IntoIterator<Item = CodeVersionDecision>,
    ) -> Result<Self, CodeError> {
        let mut version_history = BTreeMap::new();
        for decision in history {
            decision
                .validate()
                .map_err(|error| CodeError::Vm(VmError::ProtocolViolation(error.to_string())))?;
            if version_history
                .insert(decision.change_id.clone(), decision)
                .is_some()
            {
                return Err(CodeError::Vm(VmError::ProtocolViolation(
                    "duplicate code version history".into(),
                )));
            }
        }
        self.version_history = version_history;
        Ok(self)
    }

    /// Selects a replay-safe version for one Code change ID.
    ///
    /// Decisions do not consume a common command or completion handle. The extension persists
    /// them in its opaque state so Core remains unaware of Code-specific versioning.
    /// Selects and records a replay-safe version for a change identifier.
    pub async fn version(
        &mut self,
        change_id: impl Into<String>,
        min_supported: u32,
        max_supported: u32,
    ) -> Result<u32, CodeError> {
        let change_id = change_id.into();
        if change_id.trim().is_empty()
            || change_id.trim() != change_id
            || change_id.len() > CODE_VERSION_CHANGE_ID_MAX_BYTES
            || min_supported > max_supported
        {
            return Err(CodeError::Vm(VmError::ProtocolViolation(
                "Code version marker has an invalid ID or supported range".into(),
            )));
        }
        let version = if let Some(decision) = self.version_history.get(&change_id) {
            decision.version
        } else {
            let command_index = self.vm.command_index();
            let version = if (command_index as usize) < self.vm.journal_len() {
                min_supported
            } else {
                max_supported
            };
            let decision = CodeVersionDecision {
                change_id: change_id.clone(),
                version,
                command_index,
            };
            decision
                .validate()
                .map_err(|error| CodeError::Vm(VmError::ProtocolViolation(error.to_string())))?;
            self.version_history
                .insert(change_id.clone(), decision.clone());
            self.version_decisions.push(decision);
            version
        };
        if !(min_supported..=max_supported).contains(&version) {
            return Err(CodeError::VersionUnsupported {
                change_id,
                journaled: version,
                min_supported,
                max_supported,
            });
        }
        Ok(version)
    }

    /// Executes a durable boundary once and reuses its result during replay.
    pub async fn boundary<F, Fut>(
        &mut self,
        name: impl Into<String>,
        input: serde_json::Value,
        handler: F,
    ) -> Result<serde_json::Value, CodeError>
    where
        F: FnOnce(serde_json::Value) -> Fut,
        Fut: Future<Output = Result<serde_json::Value, CodeError>>,
    {
        let name = name.into();
        let _ = self.step(name.clone())?;
        let identity = self.invocation_identity.as_ref().ok_or_else(|| {
            CodeError::Vm(VmError::ProtocolViolation(
                "code boundary requires an invocation identity".into(),
            ))
        })?;
        let invocation_id = identity
            .boundary_id(&name)
            .map_err(|error| CodeError::Vm(VmError::ProtocolViolation(error.to_string())))?;
        if let Some(outcome) = self.boundary_history.get(&name) {
            if outcome.invocation_id != invocation_id {
                return Err(CodeError::Vm(VmError::ProtocolViolation(
                    "code boundary invocation identity changed during replay".into(),
                )));
            }
            if let Some(result) = &outcome.result {
                return result
                    .inline_value()
                    .map_err(|error| CodeError::Vm(VmError::ProtocolViolation(error.to_string())));
            }
            return Err(CodeError::Vm(VmError::ProtocolViolation(
                "replayed code boundary contains a failure".into(),
            )));
        }
        let value = handler(input).await?;
        let payload = CodePayload::inline_json(&value)
            .map_err(|error| CodeError::Vm(VmError::ProtocolViolation(error.to_string())))?;
        let outcome = CodeBoundaryOutcome::success(name, invocation_id, payload)
            .map_err(|error| CodeError::Vm(VmError::ProtocolViolation(error.to_string())))?;
        self.boundary_outcomes.push(outcome);
        Ok(value)
    }

    /// Converts VM output and Code-specific history into a worker command batch.
    pub fn into_command_batch(
        self,
        base_command_index: u32,
        observed_cursor: u32,
        progress: CodeProgress,
    ) -> Result<CodeCommandBatch, CodeError> {
        let mut vm = self.vm;
        let codec = FrameCodec::new(ServiceLimits::default());
        let mut commands = Vec::new();
        while let TakeOutput::Buffer(frame) = vm.take_output() {
            let decoded = codec
                .decode(&frame)
                .map_err(|error| CodeError::Vm(VmError::Decoder(error.to_string())))?;
            let ServiceFrame::Command(message) = decoded else {
                continue;
            };
            commands.push(CodeCommand {
                index: base_command_index.saturating_add(commands.len() as u32),
                name: message.command.name().into(),
                boundary_id: None,
                payload: serde_json::to_value(message.command).map_err(|_error| {
                    CodeError::Vm(VmError::ProtocolViolation(format!(
                        "code command encode failed: {error}",
                        error = "<redacted>"
                    )))
                })?,
                required_capabilities: BTreeSet::new(),
            });
        }
        CodeCommandBatch::new_with_version_decisions(
            base_command_index,
            commands,
            self.boundary_outcomes,
            self.version_decisions,
            progress,
            observed_cursor,
        )
        .map_err(|error| CodeError::Vm(VmError::ProtocolViolation(error.to_string())))
    }

    /// Returns the workflow clock value supplied by the virtual machine.
    pub fn now(&self) -> chrono::DateTime<chrono::Utc> {
        self.vm.now()
    }

    /// Returns VM progress relative to an optional durable future.
    pub fn progress(&mut self, awaiting: Option<&DurableFuture>) -> Result<Progress, VmError> {
        self.vm.progress(awaiting)
    }

    /// Resolves the completions already delivered for a durable future.
    ///
    /// Missing notifications remain pending. This lets a replayed workflow inspect the results
    /// of previously committed commands without issuing those commands again.
    /// Resolves a durable future from completions already delivered to this invocation.
    pub fn resolve(&self, future: &CodeFuture) -> Result<Vec<ValueOrFailure>, ResolveError> {
        let mut ids = BTreeSet::new();
        collect_completion_ids(&future.tree, &mut ids);
        let mut completions = BTreeMap::new();
        for id in ids {
            if let Ok(Some(result)) = self.vm.completion(NotificationHandle(id)) {
                completions.insert(id, result.clone());
            }
        }
        let resolved = resolve(future, &completions);
        if matches!(resolved, Err(ResolveError::Pending)) {
            self.suspension_requested.set(true);
        }
        resolved
    }

    pub(super) fn suspension_requested(&self) -> bool {
        self.suspension_requested.get()
    }

    pub(super) fn next_command_index(&self) -> u32 {
        self.vm.command_index()
    }

    /// Starts or resumes a named durable VM operation.
    pub fn run(&mut self, name: &str) -> Result<CodeFuture, VmError> {
        Ok(CodeFuture::completion(self.vm.run(name.to_string())?.0))
    }

    /// Starts a named durable step after validating its stable identifier.
    pub fn step(&mut self, name: impl Into<String>) -> Result<CodeFuture, CodeError> {
        let name = name.into();
        if name.trim().is_empty() || name.trim() != name {
            return Err(CodeError::Vm(VmError::ProtocolViolation(
                "durable step name must be a non-empty trimmed string".into(),
            )));
        }
        self.run(&name).map_err(CodeError::Vm)
    }

    /// Schedules a timer and returns a future that completes when it elapses.
    pub fn sleep(&mut self, duration_ms: u64, name: Option<&str>) -> Result<CodeFuture, VmError> {
        Ok(CodeFuture::completion(
            self.vm.sleep(duration_ms, name.map(str::to_string))?.0,
        ))
    }

    /// Calls a service target with an encoded payload and content type.
    pub fn call(
        &mut self,
        target: ServiceInvocationTarget,
        payload: Vec<u8>,
        content_type: String,
    ) -> Result<CodeFuture, VmError> {
        Ok(CodeFuture::completion(
            self.vm.call(target, payload, content_type)?.0,
        ))
    }

    /// Reads a durable workflow state value by key.
    pub fn state_get(&mut self, key: Vec<u8>) -> Result<CodeFuture, VmError> {
        Ok(CodeFuture::completion(self.vm.state_get(key)?.0))
    }

    /// Writes an encoded value to durable workflow state.
    pub fn state_set(
        &mut self,
        key: Vec<u8>,
        value: Vec<u8>,
        content_type: String,
    ) -> Result<(), VmError> {
        self.vm.state_set(key, value, content_type)
    }

    /// Removes a durable workflow state value by key.
    pub fn state_clear(&mut self, key: Vec<u8>) -> Result<(), VmError> {
        self.vm.state_clear(key)
    }

    /// Sends an idempotent message to a service target.
    pub fn send(
        &mut self,
        target: ServiceInvocationTarget,
        payload: Vec<u8>,
        content_type: String,
        idempotency_key: String,
    ) -> Result<(), VmError> {
        self.vm.send(target, payload, content_type, idempotency_key)
    }

    /// Gets the durable completion handle for a named promise.
    pub fn promise_get(&mut self, name: String) -> Result<CodeFuture, VmError> {
        Ok(CodeFuture::completion(self.vm.get_promise(name)?.0))
    }

    /// Creates or retrieves a named promise that can wake a suspended workflow.
    pub fn promise_create_awakeable(
        &mut self,
        name: String,
        ttl_ms: Option<u64>,
    ) -> Result<CodeFuture, VmError> {
        Ok(CodeFuture::completion(
            self.vm.create_awakeable(name, ttl_ms)?.0,
        ))
    }

    /// Completes a named promise with a value or failure.
    pub fn promise_complete(&mut self, name: String, value: ValueOrFailure) -> Result<(), VmError> {
        self.vm.complete_promise(name, value)
    }

    /// Attaches the workflow to a referenced execution.
    pub fn attach(&mut self, execution: ExecutionRef) -> Result<CodeFuture, VmError> {
        Ok(CodeFuture::completion(self.vm.attach(execution)?.0))
    }

    /// Requests the output value of another execution.
    pub fn output_of(&mut self, execution: ExecutionRef) -> Result<CodeFuture, VmError> {
        Ok(CodeFuture::completion(self.vm.get_output(execution)?.0))
    }

    /// Sets the output value for the current execution.
    pub fn output(&mut self, value: ValueOrFailure) -> Result<(), VmError> {
        self.vm.output(value)
    }

    /// Ends the current execution successfully.
    pub fn end(&mut self) -> Result<(), VmError> {
        self.vm.end()
    }

    /// Cancels the current execution with a reason.
    pub fn cancel(&mut self, reason: String) -> Result<(), VmError> {
        self.vm.cancel(reason)
    }

    /// Completes after every child future succeeds.
    pub fn all(&self, futures: &[CodeFuture]) -> Result<CodeFuture, CombinatorError> {
        require_children(futures)?;
        let tree = DurableFuture::All {
            children: futures.iter().map(|future| future.tree.clone()).collect(),
        };
        check_depth(&tree, 0)?;
        Ok(CodeFuture {
            deadlines: futures
                .iter()
                .flat_map(|future| future.deadlines.iter().copied())
                .collect(),
            tree,
        })
    }

    /// Completes after both child futures succeed.
    pub fn all2(&self, a: &CodeFuture, b: &CodeFuture) -> Result<CodeFuture, CombinatorError> {
        self.all(
            SliceFromRef(a)
                .iter()
                .chain(SliceFromRef(b))
                .cloned()
                .collect::<Vec<_>>()
                .as_slice(),
        )
    }

    /// Completes after all three child futures succeed.
    pub fn all3(
        &self,
        a: &CodeFuture,
        b: &CodeFuture,
        c: &CodeFuture,
    ) -> Result<CodeFuture, CombinatorError> {
        self.all(&[a.clone(), b.clone(), c.clone()])
    }

    /// Completes after the first child future succeeds.
    pub fn any(&self, futures: &[CodeFuture]) -> Result<CodeFuture, CombinatorError> {
        require_children(futures)?;
        let tree = DurableFuture::FirstSucceeded {
            children: futures.iter().map(|future| future.tree.clone()).collect(),
        };
        check_depth(&tree, 0)?;
        Ok(CodeFuture {
            deadlines: futures
                .iter()
                .flat_map(|future| future.deadlines.iter().copied())
                .collect(),
            tree,
        })
    }

    /// Completes when the first child future completes, successfully or with failure.
    pub fn race(&self, futures: &[CodeFuture]) -> Result<CodeFuture, CombinatorError> {
        require_children(futures)?;
        let tree = DurableFuture::FirstCompleted {
            children: futures.iter().map(|future| future.tree.clone()).collect(),
        };
        check_depth(&tree, 0)?;
        Ok(CodeFuture {
            deadlines: futures
                .iter()
                .flat_map(|future| future.deadlines.iter().copied())
                .collect(),
            tree,
        })
    }

    /// Completes after the required number of child futures succeed.
    pub fn quorum(
        &self,
        required: u32,
        futures: &[CodeFuture],
    ) -> Result<CodeFuture, CombinatorError> {
        require_children(futures)?;
        if required == 0 || required as usize > futures.len() {
            return Err(CombinatorError::InvalidQuorum {
                required,
                children: futures.len(),
            });
        }
        let tree = DurableFuture::Quorum {
            required,
            children: futures.iter().map(|future| future.tree.clone()).collect(),
        };
        check_depth(&tree, 0)?;
        Ok(CodeFuture {
            deadlines: futures
                .iter()
                .flat_map(|future| future.deadlines.iter().copied())
                .collect(),
            tree,
        })
    }

    /// Completes when a future settles or a timer for the timeout expires.
    pub fn timeout(
        &mut self,
        future: &CodeFuture,
        duration_ms: u64,
    ) -> Result<CodeFuture, CodeError> {
        let sleep = self.sleep(duration_ms, None)?;
        let tree = DurableFuture::FirstCompleted {
            children: vec![future.tree.clone(), sleep.tree.clone()],
        };
        check_depth(&tree, 0)?;
        let mut deadlines = future.deadlines.clone();
        let DurableFuture::Completion { id } = sleep.tree else {
            return Err(CodeError::Combinator(CombinatorError::EmptyCombinator));
        };
        deadlines.push(id);
        Ok(CodeFuture { deadlines, tree })
    }
}

fn collect_completion_ids(future: &DurableFuture, ids: &mut BTreeSet<u32>) {
    match future {
        DurableFuture::Completion { id } => {
            ids.insert(*id);
        }
        DurableFuture::Signal { .. } => {}
        DurableFuture::All { children }
        | DurableFuture::FirstCompleted { children }
        | DurableFuture::FirstSucceeded { children }
        | DurableFuture::Quorum { children, .. } => {
            for child in children {
                collect_completion_ids(child, ids);
            }
        }
    }
}

fn require_children(futures: &[CodeFuture]) -> Result<(), CombinatorError> {
    if futures.is_empty() {
        Err(CombinatorError::EmptyCombinator)
    } else {
        Ok(())
    }
}

fn check_depth(tree: &DurableFuture, depth: usize) -> Result<(), CombinatorError> {
    if depth > MAX_FUTURE_DEPTH {
        return Err(CombinatorError::FutureDepthExceeded {
            depth,
            max: MAX_FUTURE_DEPTH,
        });
    }
    match tree {
        DurableFuture::Completion { .. } | DurableFuture::Signal { .. } => Ok(()),
        DurableFuture::All { children }
        | DurableFuture::FirstCompleted { children }
        | DurableFuture::FirstSucceeded { children }
        | DurableFuture::Quorum { children, .. } => {
            for child in children {
                check_depth(child, depth + 1)?;
            }
            Ok(())
        }
    }
}
