use super::*;

#[cfg(feature = "protocol")]
impl NodeTestHandle {
    /// Returns the identifier of the node test execution.
    pub fn id(&self) -> &str {
        &self.execution_id
    }

    /// Returns the execution and run identifiers for this node test.
    pub fn execution(&self) -> ExecutionRef {
        ExecutionRef::new(self.execution_id.clone(), self.run_id.clone())
    }

    /// Reads the latest node test execution status.
    pub async fn status(&self) -> Result<ExecutionStatus, FlektorError> {
        Ok(self.worker.get_execution(self.execution()).await?.status)
    }

    /// Requests cancellation of this node test.
    pub async fn cancel(&self, reason: impl Into<String>) -> Result<ControlReceipt, FlektorError> {
        self.worker
            .control_typed(
                self.execution(),
                ControlAction::Cancel,
                reason,
                format!("flektor-node-test-cancel-{}", uuid::Uuid::new_v4()),
                0,
            )
            .await
    }

    /// Consumes the terminal node-test result once. Failed node outcomes are returned as results;
    /// transport and protocol failures remain SDK errors.
    pub async fn result(&self) -> Result<NodeTestResult, FlektorError> {
        let terminal = self.result_task.consume(ResultKind::NodeTest).await?;
        node_test_result_from_terminal(&terminal)
    }

    /// Discards this node test's local result delivery without cancelling the node test; a second
    /// call is a no-op.
    pub async fn close(&self) -> Result<(), FlektorError> {
        self.result_task.close().await;
        Ok(())
    }
}

#[cfg(feature = "protocol")]
pub(super) fn node_test_result_from_terminal(
    terminal: &Value,
) -> Result<NodeTestResult, FlektorError> {
    let terminal_status = terminal
        .get("__flektorStatus")
        .and_then(Value::as_str)
        .ok_or(FlektorError::MissingResponse("node-test terminal status"))?;
    if !matches!(
        terminal_status.to_ascii_lowercase().as_str(),
        "succeeded" | "failed" | "cancelled" | "timed_out"
    ) {
        return Err(FlektorError::MissingResponse(
            "node-test result has a terminal status",
        ));
    }
    let encoded = terminal
        .get("__flektorResultJson")
        .and_then(Value::as_str)
        .ok_or(FlektorError::MissingResponse("node-test result JSON"))?;
    let bytes = STANDARD
        .decode(encoded)
        .map_err(|_| FlektorError::MissingResponse("valid node-test result encoding"))?;
    let result: NodeTestResult = serde_json::from_slice(&bytes)?;
    if !result.status.eq_ignore_ascii_case(terminal_status) {
        return Err(FlektorError::MissingResponse(
            "node-test result status matching terminal delivery",
        ));
    }
    Ok(result)
}

#[cfg(feature = "protocol")]
pub(super) fn is_terminal_status(status: &str) -> bool {
    matches!(
        status.to_ascii_lowercase().as_str(),
        "completed"
            | "succeeded"
            | "failed"
            | "cancelled"
            | "terminated"
            | "compensated"
            | "short_circuited"
    )
}

#[cfg(feature = "protocol")]
pub(super) fn require_terminal_status(status: Option<&str>) -> Result<&str, FlektorError> {
    let status = status.ok_or(FlektorError::MissingResponse("terminal status"))?;
    if is_terminal_status(status) || ExecutionStatus::from(status) == ExecutionStatus::Unknown {
        Ok(status)
    } else {
        Err(invalid_engine_response(
            "engine returned a nonterminal execution result",
        ))
    }
}
