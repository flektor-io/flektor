/// Code runtime client for scheduling and observing workflow invocations.
pub struct WorkflowClient<'a> {
    pub(super) context: &'a mut CodeContext,
    pub(super) target: WorkflowRef,
}

impl WorkflowClient<'_> {
    fn invocation_target(&self) -> ServiceInvocationTarget {
        ServiceInvocationTarget {
            namespace: self.target.namespace.clone(),
            environment: Some(self.target.environment.clone()),
            workflow: self.target.workflow_id.clone(),
            version: self.target.version.clone().unwrap_or_default(),
            version_tag: self.target.version_tag.clone(),
            key: String::new(),
            handler: "run".into(),
        }
    }

    /// Starts the selected workflow and returns a future for its completion.
    pub fn run(
        &mut self,
        payload: Vec<u8>,
        content_type: impl Into<String>,
    ) -> Result<CodeFuture, VmError> {
        self.context
            .call(self.invocation_target(), payload, content_type.into())
    }

    /// Sends a workflow invocation without waiting for its result.
    pub fn call_async(
        &mut self,
        payload: Vec<u8>,
        content_type: impl Into<String>,
        idempotency_key: impl Into<String>,
    ) -> Result<(), VmError> {
        let idempotency_key = idempotency_key.into();
        let idempotency_key = if idempotency_key.is_empty() {
            let invocation_id = self
                .context
                .vm
                .start()
                .map(|start| start.invocation_id.as_str())
                .unwrap_or_default();
            format!(
                "workflow-call/{invocation_id}/{}/{}",
                self.target.workflow_id,
                self.target
                    .version
                    .as_deref()
                    .or(self.target.version_tag.as_deref())
                    .unwrap_or_default()
            )
        } else {
            idempotency_key
        };
        self.context.send(
            self.invocation_target(),
            payload,
            content_type.into(),
            idempotency_key,
        )
    }

    /// Attaches to an existing execution and returns its completion future.
    pub fn attach(&mut self, execution: ExecutionRef) -> Result<CodeFuture, VmError> {
        self.context.attach(execution)
    }

    /// Reads the output of an existing execution through a durable future.
    pub fn output(&mut self, execution: ExecutionRef) -> Result<CodeFuture, VmError> {
        self.context.output_of(execution)
    }
}
