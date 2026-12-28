use async_trait::async_trait;
use futures::StreamExt;
use serde_json::{Value, json};

use crate::contracts::ports::{RemoteOperatorPort, RemoteOperatorRequest};
use crate::contracts::tls;
use crate::engine_core::internal::{CoreError, JsonMap, NodeContext};

const DEFAULT_MAX_RESPONSE_BYTES: usize = 16 * 1024 * 1024;

#[derive(Clone)]
pub struct RemoteOperatorClient {
    client: reqwest::Client,
    max_response_bytes: usize,
}

impl Default for RemoteOperatorClient {
    fn default() -> Self {
        let _ = tls::initialize_tls_provider();
        Self {
            client: reqwest::Client::new(),
            max_response_bytes: DEFAULT_MAX_RESPONSE_BYTES,
        }
    }
}

impl RemoteOperatorClient {
    pub fn with_client(client: reqwest::Client) -> Self {
        Self {
            client,
            ..Self::default()
        }
    }

    pub fn with_max_response_bytes(mut self, max_response_bytes: usize) -> Self {
        self.max_response_bytes = max_response_bytes.max(1);
        self
    }
}

#[async_trait]
impl RemoteOperatorPort for RemoteOperatorClient {
    async fn execute(
        &self,
        context: &NodeContext,
        request: RemoteOperatorRequest,
    ) -> Result<JsonMap, CoreError> {
        if context.is_cancelled() {
            return Err(CoreError::Message {
                message: "remote operator invocation cancelled".into(),
            });
        }

        let endpoint = remote_operator_endpoint(&request.endpoint)?;
        let bearer = request.token.clone();
        let body = json!({
            "protocol": "flektor.operator.v1",
            "protocolVersion": 1,
            "operatorKind": request.kind,
            "operatorVersion": request.version,
            "executionId": request.execution_id,
            "runId": request.run_id,
            "invocationId": request.invocation_id,
            "nodeId": request.node_id,
            "attempt": request.attempt,
            "idempotencyKey": request.idempotency_key,
            "input": request.input,
            "context": request.context,
            "authToken": request.token,
        });
        let mut call = self.client.post(endpoint).json(&body);
        if let Some(token) = bearer {
            call = call.bearer_auth(token);
        }
        let response = tokio::select! {
            _ = context.cancellation.cancelled() => {
                return Err(CoreError::Message { message: "remote operator invocation cancelled".into() });
            }
            response = call.send() => response
        }
        .map_err(|_error| {
            CoreError::Message { message: format!(
                "remote operator request failed: {error}",
                error = "<redacted>"
            ) }
        })?;
        let status = response.status();
        if response
            .content_length()
            .is_some_and(|length| length > self.max_response_bytes as u64)
        {
            return Err(CoreError::Message {
                message: "remote operator response exceeds the 16 MiB limit".into(),
            });
        }
        let mut stream = response.bytes_stream();
        let mut bytes = Vec::new();
        while let Some(chunk) = tokio::select! {
            _ = context.cancellation.cancelled() => {
                return Err(CoreError::Message { message: "remote operator invocation cancelled".into() });
            }
            chunk = stream.next() => chunk
        } {
            let chunk = chunk.map_err(|_error| CoreError::Message {
                message: format!(
                    "read remote operator response: {error}",
                    error = "<redacted>"
                ),
            })?;
            if bytes.len().saturating_add(chunk.len()) > self.max_response_bytes {
                return Err(CoreError::Message {
                    message: "remote operator response exceeds the 16 MiB limit".into(),
                });
            }
            bytes.extend_from_slice(&chunk);
        }
        let value: Value = serde_json::from_slice(&bytes).map_err(|_error| CoreError::Message {
            message: format!(
                "decode remote operator response: {error}",
                error = "<redacted>"
            ),
        })?;
        if !status.is_success() {
            return Err(CoreError::Message {
                message: remote_operator_error(&value, status.as_u16()),
            });
        }
        if let Some(error) = value.get("error") {
            return Err(CoreError::Message {
                message: remote_operator_error_value(error),
            });
        }
        let output = value.get("output").cloned().unwrap_or(value);
        match output {
            Value::Object(values) => Ok(values),
            other => Ok(JsonMap::from_iter([("value".into(), other)])),
        }
    }
}

fn remote_operator_endpoint(endpoint: &str) -> Result<String, CoreError> {
    let mut url = reqwest::Url::parse(endpoint).map_err(|_error| CoreError::Message {
        message: format!(
            "invalid remote operator endpoint: {error}",
            error = "<redacted>"
        ),
    })?;
    if url.path().is_empty() || url.path() == "/" {
        url.set_path("/flektor.operator.v1/OperatorService/Execute");
    }
    Ok(url.to_string())
}

fn remote_operator_error(value: &Value, status: u16) -> String {
    format!(
        "remote operator returned HTTP {status}: {}",
        remote_operator_error_value(value)
    )
}

fn remote_operator_error_value(value: &Value) -> String {
    let code = value
        .get("code")
        .and_then(Value::as_str)
        .unwrap_or("REMOTE_OPERATOR_FAILED");
    let message = value
        .get("message")
        .and_then(Value::as_str)
        .or_else(|| value.get("error").and_then(Value::as_str))
        .unwrap_or("remote operator failed");
    format!("{code}: {message}")
}
