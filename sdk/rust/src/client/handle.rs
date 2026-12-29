use super::*;
#[cfg(feature = "protocol")]
use flektor_contracts::domain::error;
#[cfg(feature = "protocol")]
use flektor_contracts::domain::error::ErrorPhase;
use tokio::time::sleep as TimeSleep;
#[cfg(feature = "protocol")]
use uuid::Uuid;

#[cfg(feature = "protocol")]
fn control_action_json(action: &str) -> Value {
    let mut fields = serde_json::Map::new();
    fields.insert(action.to_owned(), json!({}));
    Value::Object(fields)
}

#[cfg(feature = "protocol")]
impl ExecutionHandle {
    /// Returns the identifier of the execution represented by this handle.
    pub fn id(&self) -> &str {
        &self.execution_id
    }

    /// Returns the request identifier used to start this execution.
    pub fn request_id(&self) -> &str {
        &self.request_id
    }

    /// Returns the idempotency key used when the execution was started.
    pub fn idempotency_key(&self) -> &str {
        &self.idempotency_key
    }

    /// Fetches the latest execution snapshot as JSON.
    pub async fn snapshot(&self) -> Result<Value, FlektorError> {
        self.state.ensure_open()?;
        let request = json!({
            "scope": self.scope,
            "execution": {"executionId": self.execution_id, "runId": self.run_id},
        });
        let response = with_optional_bearer_auth(
            self.state.http.post(format!(
                "{}/flektor.control.v1.ControlService/GetExecution",
                self.state.endpoint
            )),
            self.state.current_token().as_deref(),
        )
        .header("content-type", "application/json")
        .json(&request);
        let response = self
            .state
            .send(response)
            .await
            .map_err(|source| contextual_transport_error(source, &request))?;
        if let Some(error) = http_semantic_error(&response) {
            return Err(error);
        }
        let status = response.status();
        let body = BoundedBody::new(self.state.limits)
            .read(response)
            .await
            .map_err(|error| error.into_flektor_error(&request))?;
        if !status.is_success() {
            return Err(http_status_error(status.as_u16(), body));
        }
        let bytes = body.into_bytes();
        serde_json::from_slice(&bytes).map_err(|source| contextual_json_error(source, &request))
    }

    /// Fetches the latest execution status.
    pub async fn status(&self) -> Result<ExecutionStatus, FlektorError> {
        let snapshot = self.snapshot().await?;
        Ok(ExecutionStatus::from(
            snapshot
                .pointer("/summary/status")
                .and_then(Value::as_str)
                .or_else(|| snapshot.get("status").and_then(Value::as_str))
                .unwrap_or("unknown"),
        ))
    }

    /// Fetches the latest execution snapshot as typed SDK data.
    pub async fn snapshot_typed(&self) -> Result<ExecutionSnapshot, FlektorError> {
        snapshot_from_value(
            self.snapshot().await?,
            ExecutionRef::new(self.execution_id.clone(), self.run_id.clone()),
        )
    }

    /// Consumes the terminal result once, releasing the delivery, its raw response and trace.
    ///
    /// Dropping the returned future aborts the wait; a later call reports a missing response.
    pub async fn result(&self) -> Result<ExecutionResult, FlektorError> {
        let response = self.result_task.consume(ResultKind::Execution).await?;
        let terminal = TerminalResult::from_response(&response)?;
        let trace = terminal.trace;
        let mut error = parse_terminal_error_envelope(
            terminal.error.as_ref(),
            terminal.error_envelope_json.as_ref(),
        )?;
        if error.is_none()
            && !matches!(
                terminal.status.as_str(),
                "succeeded" | "completed" | "short_circuited"
            )
        {
            error = Some(error::FlektorError::scoped(
                "engine",
                "WORKFLOW_FAILED",
                ErrorPhase::NodeRun,
                terminal
                    .error_message
                    .as_ref()
                    .and_then(Value::as_str)
                    .unwrap_or("workflow reached a terminal failure"),
            ));
        }
        if let Some(error) = error.as_ref()
            && error.scope == "sdk"
        {
            return Err(FlektorError::Structured {
                error: Box::new(error.clone()),
                transport_status: None,
            });
        }
        if matches!(
            terminal.status.as_str(),
            "succeeded" | "completed" | "short_circuited"
        ) && terminal.output.is_none()
        {
            return Err(FlektorError::MissingResponse("result"));
        }
        Ok(ExecutionResult {
            execution_id: self.execution_id.clone(),
            run_id: self.run_id.clone(),
            workflow_id: self.workflow_id.clone(),
            workflow_version: self.workflow_version.clone(),
            revision: response
                .get("revision")
                .and_then(|value| value.as_i64().or_else(|| value.as_str()?.parse().ok())),
            request_id: self.request_id.clone(),
            idempotency_key: self.idempotency_key.clone(),
            status: ExecutionStatus::from(terminal.status.as_str()),
            output: terminal.output,
            error,
            trace,
        })
    }

    /// Discards this handle's local result delivery: the wait is cancelled, its transport aborted
    /// and any retained response released. The workflow keeps running; a second call is a no-op.
    pub async fn close(&self) -> Result<(), FlektorError> {
        self.result_task.close().await;
        Ok(())
    }

    /// Observe execution events until the execution reaches a terminal state.
    pub fn events(&self) -> impl Stream<Item = Result<Value, FlektorError>> {
        self.events_with_options(ExecutionEventOptions::default())
    }

    /// Observe filtered execution events, resuming after the last delivered cursor.
    ///
    /// The first event is the Host's snapshot of the execution, at the cursor the stream starts
    /// from. A Host error ends the stream with its own code. A stateless Host retains no execution
    /// history, so there the snapshot is followed by `HISTORY_NOT_RETAINED`.
    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: stream response was opened."
    )]
    pub fn events_with_options(
        &self,
        options: ExecutionEventOptions,
    ) -> impl Stream<Item = Result<Value, FlektorError>> {
        let cursor = options.after_cursor.unwrap_or_default();
        stream::unfold(
            ExecutionEventStreamState {
                handle: self.clone(),
                options,
                cursor,
                response: None,
                buffer: Vec::new(),
                reconnect_attempts: 0,
                last_error: None,
                delivered: false,
                done: false,
            },
            |mut state| async move {
                loop {
                    if state.done {
                        return None;
                    }
                    if let Some(frame) = take_sse_frame(&mut state.buffer, false) {
                        if frame.len() > MAX_EVENT_FRAME_BYTES {
                            state.done = true;
                            let error = invalid_engine_response(
                                "event stream frame exceeded the size limit",
                            );
                            return Some((Err(error), state));
                        }
                        match parse_execution_event(&frame, &state.handle) {
                            Ok(None) => continue,
                            Ok(Some((event, cursor, terminal))) => {
                                if !state.is_new_event(&event, cursor) {
                                    continue;
                                }
                                state.delivered = true;
                                state.cursor = cursor;
                                state.reconnect_attempts = 0;
                                state.last_error = None;
                                state.done = terminal;
                                return Some((Ok(event), state));
                            }
                            Err(error) => {
                                state.done = true;
                                return Some((Err(error), state));
                            }
                        }
                    }
                    if state.buffer.len() > MAX_EVENT_FRAME_BYTES {
                        state.done = true;
                        let error =
                            invalid_engine_response("event stream frame exceeded the size limit");
                        return Some((Err(error), state));
                    }
                    if state.response.is_none() {
                        if state.reconnect_attempts > 3 {
                            state.done = true;
                            let error = state.last_error.take().unwrap_or_else(|| {
                                event_stream_error(
                                    &state.handle,
                                    "event stream ended before a terminal event",
                                )
                            });
                            return Some((Err(error), state));
                        }
                        if state.reconnect_attempts > 0 {
                            let backoff_ms = 25_u64 << (state.reconnect_attempts - 1);
                            TimeSleep(Duration::from_millis(backoff_ms)).await;
                        }
                        match state
                            .handle
                            .open_event_stream(&state.options, state.cursor)
                            .await
                        {
                            Ok(response) => state.response = Some(response),
                            Err(error) => {
                                if !is_stream_transport_error(&error) {
                                    state.done = true;
                                    return Some((Err(error), state));
                                }
                                state.reconnect_attempts += 1;
                                state.last_error = Some(error);
                                continue;
                            }
                        }
                    }
                    let response = state.response.as_mut().expect("stream response was opened");
                    match response.chunk().await {
                        Ok(Some(chunk)) => state.buffer.extend_from_slice(&chunk),
                        Ok(None) => {
                            state.response = None;
                            if let Some(frame) = take_sse_frame(&mut state.buffer, true) {
                                if frame.len() > MAX_EVENT_FRAME_BYTES {
                                    state.done = true;
                                    let error = invalid_engine_response(
                                        "event stream frame exceeded the size limit",
                                    );
                                    return Some((Err(error), state));
                                }
                                match parse_execution_event(&frame, &state.handle) {
                                    Ok(Some((event, cursor, terminal)))
                                        if state.is_new_event(&event, cursor) =>
                                    {
                                        state.delivered = true;
                                        state.cursor = cursor;
                                        state.reconnect_attempts = 0;
                                        state.last_error = None;
                                        state.done = terminal;
                                        return Some((Ok(event), state));
                                    }
                                    Ok(_) => {}
                                    Err(error) => {
                                        state.done = true;
                                        return Some((Err(error), state));
                                    }
                                }
                            }
                            state.reconnect_attempts += 1;
                            state.last_error = Some(event_stream_error(
                                &state.handle,
                                "event stream ended before a terminal event",
                            ));
                        }
                        Err(source) => {
                            state.response = None;
                            state.reconnect_attempts += 1;
                            let request =
                                event_stream_request(&state.handle, &state.options, state.cursor);
                            state.last_error = Some(contextual_transport_error(source, &request));
                        }
                    }
                }
            },
        )
    }

    async fn open_event_stream(
        &self,
        options: &ExecutionEventOptions,
        cursor: u64,
    ) -> Result<reqwest::Response, FlektorError> {
        self.state.ensure_open()?;
        let request = event_stream_request(self, options, cursor);
        let mut url =
            Url::parse(&format!("{}/control/v1/watch", self.state.endpoint)).map_err(|source| {
                FlektorError::Structured {
                    error: Box::new(sdk_boundary_envelope(
                        "REQUEST_BUILD_FAILED",
                        "event stream request could not be built",
                        &request,
                        Some("not_sent"),
                        source,
                    )),
                    transport_status: None,
                }
            })?;
        url.path_segments_mut()
            .map_err(|_| {
                FlektorError::Host("event stream URL cannot contain path segments".into())
            })?
            .push(&self.execution_id)
            .push(&self.run_id);
        {
            let mut query = url.query_pairs_mut();
            query
                .append_pair("organization", &self.scope.organization)
                .append_pair("project", &self.scope.project)
                .append_pair("environment", &self.scope.environment);
            for node_id in &options.node_ids {
                query.append_pair("node_ids", node_id);
            }
            for event_kind in &options.event_kinds {
                query.append_pair("event_kinds", event_kind);
            }
        }
        let mut builder = self
            .state
            .result_http
            .get(url)
            .header("accept", "text/event-stream");
        if cursor > 0 {
            builder = builder.header("last-event-id", cursor.to_string());
        }
        if let Some(token) = self.state.current_token() {
            builder = builder.bearer_auth(token);
        }
        let response = self
            .state
            .send(builder)
            .await
            .map_err(|source| contextual_transport_error(source, &request))?;
        if let Some(error) = http_semantic_error(&response) {
            return Err(error);
        }
        if !response.status().is_success() {
            let status = response.status().as_u16();
            let body = BoundedBody::new(self.state.limits)
                .read(response)
                .await
                .map_err(|error| error.into_flektor_error(&request))?;
            return Err(http_status_error(status, body));
        }
        Ok(response)
    }

    /// Sends a named control action to this execution.
    pub async fn control(
        &self,
        action: &str,
        reason: impl Into<String>,
    ) -> Result<Value, FlektorError> {
        let snapshot = self.snapshot().await?;
        let revision = snapshot
            .pointer("/summary/revision")
            .and_then(Value::as_i64)
            .unwrap_or_default();
        self.state.ensure_open()?;
        let request = json!({
            "scope": self.scope,
            "execution": {"executionId": self.execution_id, "runId": self.run_id},
            "commandId": format!("flektor-rust-sdk-{action}-{}", Uuid::new_v4()),
            "expectedRevision": revision,
            "reason": reason.into(),
            "action": control_action_json(action),
        });
        let response = with_optional_bearer_auth(
            self.state.http.post(format!(
                "{}/flektor.control.v1.ControlService/SubmitControl",
                self.state.endpoint
            )),
            self.state.current_token().as_deref(),
        )
        .header("content-type", "application/json")
        .json(&request);
        let response = self
            .state
            .send(response)
            .await
            .map_err(|source| contextual_transport_error(source, &request))?;
        if let Some(error) = http_semantic_error(&response) {
            return Err(error);
        }
        let status = response.status();
        let body = BoundedBody::new(self.state.limits)
            .read(response)
            .await
            .map_err(|error| error.into_flektor_error(&request))?;
        if !status.is_success() {
            return Err(http_status_error(status.as_u16(), body));
        }
        let bytes = body.into_bytes();
        serde_json::from_slice(&bytes).map_err(|source| contextual_json_error(source, &request))
    }

    /// Requests that the execution pause after active work reaches a safe boundary.
    pub async fn pause(&self, reason: impl Into<String>) -> Result<Value, FlektorError> {
        self.control("pause", reason).await
    }

    /// Resumes an execution that is paused.
    pub async fn resume(&self, reason: impl Into<String>) -> Result<Value, FlektorError> {
        self.control("resume", reason).await
    }

    /// Requests cancellation of the execution and its pending work.
    pub async fn cancel(&self, reason: impl Into<String>) -> Result<Value, FlektorError> {
        self.control("cancel", reason).await
    }

    /// Requests immediate termination of the execution.
    pub async fn terminate(&self, reason: impl Into<String>) -> Result<Value, FlektorError> {
        self.control("terminate", reason).await
    }
}

#[cfg(all(test, feature = "protocol"))]
mod tests {
    use super::control_action_json;
    use serde_json::json;

    #[test]
    fn execution_control_uses_the_proto3_oneof_json_mapping() {
        assert_eq!(control_action_json("cancel"), json!({"cancel": {}}));
    }
}

#[cfg(feature = "protocol")]
fn event_stream_request(
    handle: &ExecutionHandle,
    options: &ExecutionEventOptions,
    cursor: u64,
) -> Value {
    json!({
        "scope": handle.scope,
        "executionId": handle.execution_id,
        "runId": handle.run_id,
        "afterCursor": cursor,
        "nodeIds": options.node_ids,
        "eventKinds": options.event_kinds,
    })
}

#[cfg(feature = "protocol")]
fn is_stream_transport_error(error: &FlektorError) -> bool {
    matches!(
        error,
        FlektorError::Transport(_) | FlektorError::ContextualTransport { .. }
    )
}

#[cfg(feature = "protocol")]
fn event_stream_error(handle: &ExecutionHandle, message: &str) -> FlektorError {
    let request = event_stream_request(handle, &ExecutionEventOptions::default(), 0);
    FlektorError::Structured {
        error: Box::new(sdk_boundary_envelope(
            "EVENT_STREAM_FAILED",
            message,
            &request,
            Some("outcome_unknown"),
            "WatchExecution stream failed",
        )),
        transport_status: None,
    }
}

#[cfg(feature = "protocol")]
impl ExecutionHandle {
    /// Returns the Host's own error envelope, or `EVENT_STREAM_FAILED` when the frame carries none.
    fn host_stream_error(&self, data: &str) -> FlektorError {
        let Ok(mut envelope) = serde_json::from_str::<error::FlektorError>(data) else {
            return event_stream_error(self, "ControlService WatchExecution returned an error");
        };
        envelope.sanitize_for_boundary();
        FlektorError::Structured {
            error: Box::new(envelope),
            transport_status: None,
        }
    }
}

#[cfg(feature = "protocol")]
fn take_sse_frame(buffer: &mut Vec<u8>, at_eof: bool) -> Option<Vec<u8>> {
    let mut delimiter = None;
    for (index, pair) in buffer.windows(2).enumerate() {
        if pair == b"\n\n" {
            delimiter = Some((index, 2));
            break;
        }
    }
    if delimiter.is_none() {
        for (index, triple) in buffer.windows(3).enumerate() {
            if triple == b"\n\r\n" {
                delimiter = Some((index, 3));
                break;
            }
        }
    }
    let (frame_end, delimiter_len) = match delimiter {
        Some(value) => value,
        None if at_eof && !buffer.is_empty() => (buffer.len(), 0),
        None => return None,
    };
    let frame = buffer[..frame_end].to_vec();
    buffer.drain(..frame_end + delimiter_len);
    Some(frame)
}

#[cfg(feature = "protocol")]
fn parse_execution_event(
    frame: &[u8],
    handle: &ExecutionHandle,
) -> Result<Option<(Value, u64, bool)>, FlektorError> {
    let frame = String::from_utf8_lossy(frame);
    let mut event_name = "message";
    let mut event_id = None;
    let mut data = Vec::new();
    for line in frame.split('\n') {
        let line = line.trim_end_matches('\r');
        if line.is_empty() || line.starts_with(':') {
            continue;
        }
        let (field, value) = line.split_once(':').unwrap_or((line, ""));
        let value = value.strip_prefix(' ').unwrap_or(value);
        match field {
            "event" => event_name = value,
            "id" => event_id = Some(value),
            "data" => data.push(value),
            _ => {}
        }
    }
    if data.is_empty() {
        return Ok(None);
    }
    if event_name == "error" {
        return Err(handle.host_stream_error(&data.join("\n")));
    }
    let request = event_stream_request(handle, &ExecutionEventOptions::default(), 0);
    let mut event: Value = serde_json::from_str(&data.join("\n"))
        .map_err(|source| contextual_json_error(source, &request))?;
    let Some(object) = event.as_object_mut() else {
        return Err(invalid_engine_response(
            "event stream returned a non-object event",
        ));
    };
    let cursor = object
        .get("cursor")
        .and_then(Value::as_u64)
        .or_else(|| {
            object
                .get("cursor")
                .and_then(Value::as_str)
                .and_then(|value| value.parse().ok())
        })
        .or_else(|| event_id.and_then(|value| value.parse().ok()))
        .ok_or_else(|| invalid_engine_response("event stream omitted a valid cursor"))?;
    let terminal_status = object
        .get("terminal")
        .and_then(|terminal| terminal.get("status"))
        .and_then(Value::as_str)
        .or_else(|| object.get("status").and_then(Value::as_str));
    let terminal = terminal_status.is_some_and(is_terminal_status);
    Ok(Some((event, cursor, terminal)))
}
