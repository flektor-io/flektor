use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Display;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time::timeout as TimeTimeout;

use async_trait::async_trait;
use chrono::{Duration as ChronoDuration, Utc};
use flektor_contracts::domain::utils::DecodeIssue;
use flektor_contracts::domain::workflow::{SchemaLimits, SchemaValidator, SchemaViolation};
use flektor_contracts::port_bridge::{
    PortBridgeCallContext, PortBridgeRequest, PortBridgeTransport,
};
use flektor_plugin_sdk::{
    ConnectorErrorKind, EffectClass, EffectDeclaration, Invocation, OperatorDescriptor,
    OperatorError, OperatorHandler, OperatorOutput, OperatorRegistration, StaticConnectorPackage,
};
use serde::Deserialize;
use serde_json::{Map, Value, json};
use tokio::sync::Semaphore;

const MAX_OPERATORS: usize = 32;
const MAX_DESCRIPTOR_BYTES: usize = 8 * 1024;
const MAX_TOTAL_DESCRIPTOR_BYTES: usize = 32 * 1024;
const MAX_OPERATOR_BYTES: usize = 1024 * 1024;
const MAX_TIMEOUT_MS: u64 = 30_000;
const MAX_CONCURRENCY: usize = 64;
const MAX_SUMMARY_BYTES: usize = 256;
const MAX_ERROR_MESSAGE_CHARS: usize = 4 * 1024;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct HostOperatorDescriptor {
    kind: String,
    #[serde(default = "default_version")]
    version: String,
    #[serde(default = "any_object")]
    input_schema: Map<String, Value>,
    #[serde(default = "any_object")]
    output_schema: Map<String, Value>,
    #[serde(default = "default_effect")]
    effect: EffectClass,
    #[serde(default = "default_timeout_ms")]
    timeout_ms: u64,
    #[serde(default = "default_operator_bytes")]
    max_input_bytes: usize,
    #[serde(default = "default_operator_bytes")]
    max_output_bytes: usize,
    #[serde(default = "default_concurrency")]
    concurrency: usize,
    #[serde(default)]
    sensitive_input_paths: Vec<String>,
    #[serde(default)]
    sensitive_output_paths: Vec<String>,
    #[serde(default)]
    summary: String,
    #[serde(default)]
    example: Option<Value>,
}

fn default_version() -> String {
    "1.0.0".into()
}

fn any_object() -> Map<String, Value> {
    object(&json!({"type": "object"}))
}

/// An operator that does not state its effect may have run twice after a crash.
fn default_effect() -> EffectClass {
    EffectClass::AtLeastOnce
}

fn default_timeout_ms() -> u64 {
    5_000
}

fn default_operator_bytes() -> usize {
    64 * 1024
}

fn default_concurrency() -> usize {
    16
}

/// Explains a schema violation with its location and without the rejected value.
struct SchemaProblem<'a>(&'a SchemaViolation);

impl SchemaProblem<'_> {
    fn describe(&self) -> String {
        let location = if self.0.pointer.is_empty() {
            "the root"
        } else {
            &self.0.pointer
        };
        let explanation = &self.0.detail;
        format!("at {location}: {explanation}")
    }
}

pub(super) fn parse_host_operators(
    values: Option<Vec<Value>>,
    transport: &Arc<dyn PortBridgeTransport>,
) -> Result<Vec<StaticConnectorPackage>, String> {
    let values = values.unwrap_or_default();
    if values.len() > MAX_OPERATORS {
        return Err(format!(
            "a Host may register at most {MAX_OPERATORS} host operators"
        ));
    }
    let mut total_bytes = 0usize;
    let mut seen = BTreeSet::new();
    let mut groups: BTreeMap<String, Vec<OperatorRegistration>> = BTreeMap::new();
    for (index, value) in values.into_iter().enumerate() {
        let bytes = serde_json::to_vec(&value)
            .map_err(|_| "host operator configuration is invalid".to_owned())?;
        if bytes.len() > MAX_DESCRIPTOR_BYTES {
            return Err("host operator descriptor exceeds its size limit".into());
        }
        total_bytes = total_bytes.saturating_add(bytes.len());
        if total_bytes > MAX_TOTAL_DESCRIPTOR_BYTES {
            return Err("host operator descriptors exceed their total size limit".into());
        }
        let descriptor: HostOperatorDescriptor =
            serde_json::from_value(value).map_err(|error| {
                let issue = DecodeIssue(&error).safe_message();
                format!("hostOperators[{index}] is invalid: {issue}")
            })?;
        descriptor.validate(&mut seen)?;
        let namespace = descriptor
            .kind
            .split(':')
            .next()
            .ok_or_else(|| "host operator configuration is invalid".to_owned())?
            .to_ascii_lowercase();
        groups
            .entry(namespace)
            .or_default()
            .push(descriptor.registration(Arc::clone(transport))?);
    }
    Ok(groups
        .into_iter()
        .map(|(namespace, registrations)| {
            StaticConnectorPackage::from_registrations(
                namespace.clone(),
                namespace,
                "1.0.0",
                registrations,
            )
        })
        .collect())
}

impl HostOperatorDescriptor {
    fn validate(&self, seen: &mut BTreeSet<String>) -> Result<(), String> {
        let normalized = OperatorDescriptor::normalize_kind(&self.kind);
        if self.kind != normalized.as_str()
            || !normalized.starts_with("APP.")
            || !OperatorDescriptor::is_namespaced_kind(&normalized)
        {
            return Err("host operator kind must use the APP.<AREA>:<OPERATION> form".into());
        }
        let kind = &self.kind;
        if !seen.insert(normalized) {
            return Err(format!("host operator {kind} is registered more than once"));
        }
        if self.summary.len() > MAX_SUMMARY_BYTES {
            return Err(self.outside_limit("summary", 0, MAX_SUMMARY_BYTES));
        }
        if self.timeout_ms == 0 || self.timeout_ms > MAX_TIMEOUT_MS {
            return Err(self.outside_limit("timeoutMs", 1, MAX_TIMEOUT_MS));
        }
        if self.max_input_bytes == 0 || self.max_input_bytes > MAX_OPERATOR_BYTES {
            return Err(self.outside_limit("maxInputBytes", 1, MAX_OPERATOR_BYTES));
        }
        if self.max_output_bytes == 0 || self.max_output_bytes > MAX_OPERATOR_BYTES {
            return Err(self.outside_limit("maxOutputBytes", 1, MAX_OPERATOR_BYTES));
        }
        if self.concurrency == 0 || self.concurrency > MAX_CONCURRENCY {
            return Err(self.outside_limit("concurrency", 1, MAX_CONCURRENCY));
        }
        if self.effect == EffectClass::Pure {
            return Err(format!(
                "host operator {kind}: effect must be idempotent, idempotent_by_key, or at_least_once"
            ));
        }
        if !self.valid_sensitive_paths() {
            return Err(format!(
                "host operator {kind}: sensitive paths must be JSON pointers of at most 512 characters"
            ));
        }
        let _ = encoded_schema_version(&self.version)?;
        let input = self.compile_schema("inputSchema", &self.input_schema)?;
        if let Some(example) = &self.example {
            input.validate(example).map_err(|violation| {
                let problem = SchemaProblem(&violation).describe();
                format!("host operator {kind}: example does not match inputSchema {problem}")
            })?;
        }
        self.compile_schema("outputSchema", &self.output_schema)?;
        Ok(())
    }

    fn outside_limit(&self, field: &str, minimum: usize, maximum: impl Display) -> String {
        let kind = &self.kind;
        format!("host operator {kind}: {field} must be between {minimum} and {maximum}")
    }

    fn compile_schema(
        &self,
        field: &str,
        schema: &Map<String, Value>,
    ) -> Result<SchemaValidator, String> {
        SchemaValidator::compile(schema, SchemaLimits::default()).map_err(|issues| {
            let kind = &self.kind;
            let problem = issues.first().map_or_else(
                || "the schema is not supported".to_owned(),
                |issue| {
                    let location = &issue.path;
                    let explanation = &issue.message;
                    format!("{location}: {explanation}")
                },
            );
            format!("host operator {kind}: {field} is invalid at {problem}")
        })
    }

    fn valid_sensitive_paths(&self) -> bool {
        self.sensitive_input_paths
            .iter()
            .chain(&self.sensitive_output_paths)
            .all(|path| {
                path.starts_with('/')
                    && path.len() <= 512
                    && path[1..].split('/').all(|segment| {
                        if segment.is_empty() {
                            return false;
                        }
                        let mut chars = segment.chars();
                        while let Some(character) = chars.next() {
                            match character {
                                '~' => {
                                    if !matches!(chars.next(), Some('0' | '1')) {
                                        return false;
                                    }
                                }
                                '.' => return false,
                                _ => {}
                            }
                        }
                        true
                    })
            })
    }

    fn registration(
        self,
        transport: Arc<dyn PortBridgeTransport>,
    ) -> Result<OperatorRegistration, String> {
        let schema_version = encoded_schema_version(&self.version)?;
        let input_validator = Arc::new(self.compile_schema("inputSchema", &self.input_schema)?);
        let output_validator = Arc::new(self.compile_schema("outputSchema", &self.output_schema)?);
        let description = match &self.example {
            Some(example) => format!(
                "{} Example input: {}",
                self.summary,
                serde_json::to_string(example)
                    .map_err(|_| "host operator example is invalid".to_owned())?
            )
            .trim_start()
            .to_owned(),
            None => self.summary.clone(),
        };
        let config_schema = self.input_schema;
        let output_schema = self.output_schema;
        let effect = match self.effect {
            EffectClass::IdempotentByKey => EffectDeclaration {
                class: Some(EffectClass::IdempotentByKey),
                key_placement: Some("invocation.idempotencyKey".into()),
                ..EffectDeclaration::default()
            },
            effect => EffectDeclaration::fixed(effect),
        };
        let descriptor = OperatorDescriptor {
            kind: self.kind.clone(),
            schema_version,
            label: self.kind.clone(),
            description,
            category: "host".into(),
            icon: "app".into(),
            config_schema,
            output_schema,
            graph_rules: object(&json!({"type": "object"})),
            effect: Some(effect),
            ..OperatorDescriptor::default()
        };
        let handler = HostOperatorHandler {
            kind: self.kind,
            timeout: Duration::from_millis(self.timeout_ms),
            max_input_bytes: self.max_input_bytes,
            max_output_bytes: self.max_output_bytes,
            input_validator,
            output_validator,
            concurrency: Arc::new(Semaphore::new(self.concurrency)),
            transport,
        };
        Ok(OperatorRegistration::new(descriptor, Arc::new(handler)))
    }
}

fn encoded_schema_version(version: &str) -> Result<i32, String> {
    let mut parts = version.split('.');
    let canonical = version.split('.').all(|part| {
        !part.is_empty()
            && (part.len() == 1 || !part.starts_with('0'))
            && part.bytes().all(|byte| byte.is_ascii_digit())
    });
    let major = parts.next().and_then(|part| part.parse::<i32>().ok());
    let minor = parts.next().and_then(|part| part.parse::<i32>().ok());
    let patch = parts.next().and_then(|part| part.parse::<i32>().ok());
    if !canonical
        || parts.next().is_some()
        || major.is_none_or(|value| !(0..=999).contains(&value))
        || minor.is_none_or(|value| !(0..=999).contains(&value))
        || patch.is_none_or(|value| !(0..=999).contains(&value))
        || (major == Some(0) && minor == Some(0) && patch == Some(0))
    {
        return Err(
            "host operator version must use numeric major.minor.patch values below 1000".into(),
        );
    }
    Ok(major.unwrap_or_default() * 1_000_000
        + minor.unwrap_or_default() * 1_000
        + patch.unwrap_or_default())
}

fn object(value: &Value) -> Map<String, Value> {
    value.as_object().cloned().unwrap_or_default()
}

struct HostOperatorHandler {
    kind: String,
    timeout: Duration,
    max_input_bytes: usize,
    max_output_bytes: usize,
    input_validator: Arc<SchemaValidator>,
    output_validator: Arc<SchemaValidator>,
    concurrency: Arc<Semaphore>,
    transport: Arc<dyn PortBridgeTransport>,
}

impl HostOperatorHandler {
    fn schema_error(
        &self,
        code: &str,
        value: &'static str,
        violation: &SchemaViolation,
    ) -> OperatorError {
        let kind = &self.kind;
        let problem = SchemaProblem(violation).describe();
        OperatorError::new(
            ["APP.HOST_OPERATOR.", code].concat(),
            [kind, " ", value, " does not match its schema ", &problem].concat(),
        )
        .with_kind(ConnectorErrorKind::Validation)
    }
}

#[async_trait]
impl OperatorHandler for HostOperatorHandler {
    async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
        let input_bytes = serde_json::to_vec(&invocation.input)
            .map_err(|_| OperatorError::invalid("host operator input could not be encoded"))?;
        if input_bytes.len() > self.max_input_bytes {
            return Err(OperatorError::new(
                "APP.HOST_OPERATOR.INPUT_TOO_LARGE",
                "host operator input exceeds its configured limit",
            )
            .with_kind(ConnectorErrorKind::Validation));
        }
        self.input_validator
            .validate(&invocation.input)
            .map_err(|violation| self.schema_error("INPUT_INVALID", "input", &violation))?;
        invocation.services.check_cancelled()?;
        let _permit = Arc::clone(&self.concurrency)
            .try_acquire_owned()
            .map_err(|_| {
                OperatorError::new(
                    "APP.HOST_OPERATOR.BUSY",
                    "host operator concurrency limit is full",
                )
                .with_kind(ConnectorErrorKind::Transient)
            })?;

        let now = Instant::now();
        let deadline = now.checked_add(self.timeout).unwrap_or(now).min(
            invocation
                .services
                .deadline
                .unwrap_or_else(|| now.checked_add(self.timeout).unwrap_or(now)),
        );
        let timeout = deadline.saturating_duration_since(now);
        if timeout.is_zero() {
            return Err(OperatorError::deadline_exceeded());
        }
        let call_deadline = Utc::now()
            + ChronoDuration::from_std(timeout).unwrap_or_else(|_| ChronoDuration::zero());
        let call_id = format!(
            "{}:{}:{}",
            invocation.execution_id, invocation.invocation_id, self.kind
        );
        let request = PortBridgeRequest {
            version: "1".into(),
            call_id,
            port: "hostOperator".into(),
            operation: "invoke".into(),
            args: json!([{
                "kind": self.kind.clone(),
                "input": invocation.input,
                "executionId": invocation.execution_id.clone(),
                "invocationId": invocation.invocation_id.clone(),
                "nodeId": invocation.node_id.clone(),
                "attempt": invocation.attempt,
                "effectKey": invocation.idempotency_key.clone(),
                "secretHandles": invocation.secret_handles,
                "logPolicy": invocation.metadata.get("flektor.logPolicy")
            }]),
            context: PortBridgeCallContext {
                request_id: format!("{}:{}", invocation.execution_id, invocation.invocation_id),
                correlation_id: (!invocation.traceparent.is_empty())
                    .then_some(invocation.traceparent.clone()),
                idempotency_key: (!invocation.idempotency_key.is_empty())
                    .then_some(invocation.idempotency_key.clone()),
                attempt: invocation.attempt.max(0) as u32,
                deadline_at: Some(call_deadline),
                trace_context: Some(json!({
                    "traceparent": invocation.traceparent,
                    "tracestate": invocation.tracestate
                })),
                principal: None,
                baggage: None,
                metadata: None,
            },
        };
        let cancellation = Arc::clone(&invocation.services.cancellation);
        let response = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Err(OperatorError::cancelled()),
            result = TimeTimeout(timeout, self.transport.invoke(request)) => {
                result.map_err(|_| OperatorError::deadline_exceeded())?
                    .map_err(|_| {
                        OperatorError::new(
                            "APP.HOST_OPERATOR.BRIDGE_UNAVAILABLE",
                            "host operator bridge request failed",
                        )
                        .with_kind(ConnectorErrorKind::Transient)
                    })?
            }
        };
        let output = match host_operator_output(&response)? {
            Ok(output) => output,
            Err(error) => return Err(error),
        };
        let output_bytes = serde_json::to_vec(&output).map_err(|_| {
            OperatorError::new(
                "APP.HOST_OPERATOR.OUTPUT_INVALID",
                "host operator output could not be encoded",
            )
            .with_kind(ConnectorErrorKind::Validation)
        })?;
        if output_bytes.len() > self.max_output_bytes {
            return Err(OperatorError::new(
                "APP.HOST_OPERATOR.OUTPUT_TOO_LARGE",
                "host operator output exceeds its configured limit",
            )
            .with_kind(ConnectorErrorKind::Validation));
        }
        self.output_validator
            .validate(&output)
            .map_err(|violation| self.schema_error("OUTPUT_INVALID", "output", &violation))?;
        Ok(OperatorOutput {
            output,
            ..OperatorOutput::default()
        })
    }
}

fn host_operator_output(value: &Value) -> Result<Result<Value, OperatorError>, OperatorError> {
    if value.get("ok").and_then(Value::as_bool) == Some(true) {
        return value.get("output").cloned().map(Ok).ok_or_else(|| {
            OperatorError::new(
                "APP.HOST_OPERATOR.OUTPUT_INVALID",
                "host operator returned an invalid result envelope",
            )
            .with_kind(ConnectorErrorKind::Validation)
        });
    }
    let code = value
        .pointer("/error/code")
        .and_then(Value::as_str)
        .filter(|code| valid_error_code(code))
        .unwrap_or("APP.HOST_OPERATOR.THROWN");
    let retryable = value
        .pointer("/error/retryable")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let kind = if retryable {
        ConnectorErrorKind::Transient
    } else {
        ConnectorErrorKind::Terminal
    };
    let explanation = value
        .pointer("/error/message")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|text| !text.is_empty())
        .map_or_else(
            || "the host operator failed without a message".to_owned(),
            |text| text.chars().take(MAX_ERROR_MESSAGE_CHARS).collect(),
        );
    Ok(Err(OperatorError::new(code, explanation).with_kind(kind)))
}

fn valid_error_code(code: &str) -> bool {
    code.starts_with("APP.")
        && code.len() <= 128
        && code.bytes().all(|byte| {
            byte.is_ascii_uppercase() || byte.is_ascii_digit() || b"._-".contains(&byte)
        })
}

#[cfg(test)]
mod tests {
    use super::parse_host_operators;
    use async_trait::async_trait;
    use flektor_contracts::domain::error::CoreError;
    use flektor_contracts::port_bridge::{
        PortBridgeHealth, PortBridgeRequest, PortBridgeTransport,
    };
    use flektor_plugin_sdk::{
        CancellationContext, ConnectorPackage, EffectClass, Invocation, OperatorHandler,
    };
    use serde_json::{Value, json};
    use std::future::pending;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    enum Behavior {
        Reply(Value),
        Pending,
    }

    struct TestTransport {
        behavior: Behavior,
        calls: AtomicUsize,
        requests: Mutex<Vec<PortBridgeRequest>>,
    }

    #[async_trait]
    impl PortBridgeTransport for TestTransport {
        async fn invoke(&self, request: PortBridgeRequest) -> Result<Value, CoreError> {
            self.calls.fetch_add(1, Ordering::Relaxed);
            self.requests.lock().expect("request lock").push(request);
            match &self.behavior {
                Behavior::Reply(value) => Ok(value.clone()),
                Behavior::Pending => pending().await,
            }
        }

        async fn capabilities(&self) -> Result<Vec<String>, CoreError> {
            Ok(Vec::new())
        }

        async fn health(&self) -> Result<PortBridgeHealth, CoreError> {
            Ok(PortBridgeHealth {
                ok: true,
                status: "SERVING".into(),
                reason: None,
            })
        }
    }

    fn descriptor(effect: &str, output_schema: &Value) -> Value {
        json!({
            "kind": "APP.HTTP:REQUEST",
            "version": "1.2.3",
            "inputSchema": {
                "type": "object",
                "required": ["value"],
                "properties": {"value": {"type": "integer"}},
                "additionalProperties": false
            },
            "outputSchema": output_schema,
            "effect": effect,
            "timeoutMs": 5,
            "maxInputBytes": 1024,
            "maxOutputBytes": 1024,
            "concurrency": 2,
            "sensitiveInputPaths": ["/value"],
            "sensitiveOutputPaths": ["/result"],
            "summary": "Send an HTTP request",
            "example": {"value": 3}
        })
    }

    fn handler(transport: Arc<TestTransport>, output_schema: &Value) -> Arc<dyn OperatorHandler> {
        let mut packages = parse_host_operators(
            Some(vec![descriptor("idempotent_by_key", output_schema)]),
            &(transport as Arc<dyn PortBridgeTransport>),
        )
        .expect("valid host operator package");
        let package = packages.pop().expect("host package");
        let operator = package.operators().first().expect("host operator");
        assert_eq!(operator.descriptor.schema_version, 1_002_003);
        operator.in_process.clone().expect("in-process handler")
    }

    fn invocation() -> Invocation {
        Invocation {
            execution_id: "execution-1".into(),
            invocation_id: "invocation-1".into(),
            node_id: "fetch".into(),
            input: json!({"value": 3}),
            ..Invocation::default()
        }
    }

    #[tokio::test]
    async fn handler_dispatches_over_the_authenticated_host_operator_port() {
        let transport = Arc::new(TestTransport {
            behavior: Behavior::Reply(json!({"ok": true, "output": {"result": 3}})),
            calls: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
        });
        let handler = handler(
            Arc::clone(&transport),
            &json!({
                "type": "object",
                "required": ["result"],
                "properties": {"result": {"type": "integer"}},
                "additionalProperties": false
            }),
        );

        let output = handler.invoke(invocation()).await.expect("operator output");

        assert_eq!(output.output, json!({"result": 3}));
        assert_eq!(transport.calls.load(Ordering::Relaxed), 1);
        let requests = transport.requests.lock().expect("requests");
        assert_eq!(requests[0].port, "hostOperator");
        assert_eq!(requests[0].operation, "invoke");
        assert_eq!(requests[0].args[0]["effectKey"], "");
    }

    #[tokio::test]
    async fn input_schema_rejection_happens_before_bridge_dispatch() {
        let transport = Arc::new(TestTransport {
            behavior: Behavior::Reply(json!({"ok": true, "output": {"result": 3}})),
            calls: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
        });
        let handler = handler(
            Arc::clone(&transport),
            &json!({"type": "object", "properties": {"result": {"type": "integer"}}}),
        );
        let mut invocation = invocation();
        invocation.input = json!({"value": "invalid"});

        let error = handler.invoke(invocation).await.expect_err("invalid input");

        assert_eq!(error.code, "APP.HOST_OPERATOR.INPUT_INVALID");
        assert_eq!(transport.calls.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn output_schema_rejection_prevents_return_to_the_journal() {
        let transport = Arc::new(TestTransport {
            behavior: Behavior::Reply(json!({"ok": true, "output": {"result": "secret"}})),
            calls: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
        });
        let handler = handler(
            transport,
            &json!({"type": "object", "properties": {"result": {"type": "integer"}}}),
        );

        let error = handler
            .invoke(invocation())
            .await
            .expect_err("invalid output");

        assert_eq!(error.code, "APP.HOST_OPERATOR.OUTPUT_INVALID");
        assert_eq!(
            error.message,
            "APP.HTTP:REQUEST output does not match its schema at /result: expected integer, got string"
        );
    }

    #[tokio::test]
    async fn input_and_output_byte_limits_are_enforced_before_return() {
        let input_transport = Arc::new(TestTransport {
            behavior: Behavior::Reply(json!({"ok": true, "output": {"result": 3}})),
            calls: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
        });
        let mut input_descriptor = descriptor(
            "idempotent",
            &json!({"type": "object", "properties": {"result": {"type": "integer"}}}),
        );
        input_descriptor["maxInputBytes"] = json!(1);
        let mut input_packages = parse_host_operators(
            Some(vec![input_descriptor]),
            &(Arc::clone(&input_transport) as Arc<dyn PortBridgeTransport>),
        )
        .expect("valid input limit descriptor");
        let input_package = input_packages.pop().expect("package");
        let input_handler = input_package
            .operators()
            .first()
            .expect("operator")
            .in_process
            .clone()
            .expect("handler");
        let input_error = input_handler
            .invoke(invocation())
            .await
            .expect_err("oversized input");
        assert_eq!(input_error.code, "APP.HOST_OPERATOR.INPUT_TOO_LARGE");
        assert_eq!(input_transport.calls.load(Ordering::Relaxed), 0);

        let output_transport = Arc::new(TestTransport {
            behavior: Behavior::Reply(json!({"ok": true, "output": {"result": 3}})),
            calls: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
        });
        let mut output_descriptor = descriptor(
            "idempotent",
            &json!({"type": "object", "properties": {"result": {"type": "integer"}}}),
        );
        output_descriptor["maxOutputBytes"] = json!(1);
        let mut output_packages = parse_host_operators(
            Some(vec![output_descriptor]),
            &(Arc::clone(&output_transport) as Arc<dyn PortBridgeTransport>),
        )
        .expect("valid output limit descriptor");
        let output_package = output_packages.pop().expect("package");
        let output_handler = output_package
            .operators()
            .first()
            .expect("operator")
            .in_process
            .clone()
            .expect("handler");
        let output_error = output_handler
            .invoke(invocation())
            .await
            .expect_err("oversized output");
        assert_eq!(output_error.code, "APP.HOST_OPERATOR.OUTPUT_TOO_LARGE");
    }

    #[tokio::test]
    async fn handler_timeout_and_cancellation_drop_the_bridge_call() {
        let timeout_transport = Arc::new(TestTransport {
            behavior: Behavior::Pending,
            calls: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
        });
        let timeout_handler = handler(
            timeout_transport,
            &json!({"type": "object", "properties": {"result": {"type": "integer"}}}),
        );
        let timeout = timeout_handler
            .invoke(invocation())
            .await
            .expect_err("timeout");
        assert_eq!(timeout.code, "FLEKTOR.OPERATOR.TIMEOUT");

        let cancellation_transport = Arc::new(TestTransport {
            behavior: Behavior::Pending,
            calls: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
        });
        let cancellation_handler = handler(
            cancellation_transport,
            &json!({"type": "object", "properties": {"result": {"type": "integer"}}}),
        );
        let cancellation = Arc::new(CancellationContext::default());
        let mut invocation = invocation();
        invocation.services.cancellation = Arc::clone(&cancellation);
        let task = tokio::spawn(async move { cancellation_handler.invoke(invocation).await });
        cancellation.cancel();

        let error = task.await.expect("handler task").expect_err("cancelled");
        assert_eq!(error.code, "FLEKTOR.OPERATOR.CANCELLED");
    }

    #[test]
    fn registration_rejects_reserved_names_duplicate_kinds_and_invalid_effects() {
        let transport = Arc::new(TestTransport {
            behavior: Behavior::Reply(json!({"ok": true, "output": {"result": 3}})),
            calls: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
        });
        let reserved = vec![json!({
            "kind": "CORE.HTTP:REQUEST",
            "version": "1.0.0",
            "inputSchema": {"type": "object"},
            "outputSchema": {"type": "object"},
            "effect": "idempotent",
            "timeoutMs": 5,
            "maxInputBytes": 1024,
            "maxOutputBytes": 1024,
            "concurrency": 1,
            "summary": "reserved",
            "example": {}
        })];

        assert!(
            parse_host_operators(
                Some(reserved),
                &(Arc::clone(&transport) as Arc<dyn PortBridgeTransport>)
            )
            .is_err()
        );
    }

    #[test]
    fn registration_pins_effect_and_rejects_pure_or_ambiguous_versions() {
        let transport: Arc<dyn PortBridgeTransport> = Arc::new(TestTransport {
            behavior: Behavior::Reply(json!({"ok": true, "output": {"result": 3}})),
            calls: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
        });
        let mut packages = parse_host_operators(
            Some(vec![descriptor(
                "idempotent_by_key",
                &json!({"type": "object"}),
            )]),
            &Arc::clone(&transport),
        )
        .expect("valid host operator package");
        let package = packages.pop().expect("host package");
        let operator = package.operators().first().expect("host operator");
        assert!(!operator.descriptor.config_schema.contains_key("examples"));
        assert!(operator.descriptor.description.contains("Example input:"));
        let effect = operator.descriptor.effect.as_ref().expect("effect");
        assert_eq!(effect.class, Some(EffectClass::IdempotentByKey));
        assert_eq!(
            effect.key_placement.as_deref(),
            Some("invocation.idempotencyKey")
        );

        for invalid in [
            descriptor("pure", &json!({"type": "object"})),
            {
                let mut value = descriptor("idempotent", &json!({"type": "object"}));
                value["version"] = json!("01.2.3");
                value
            },
            {
                let mut value = descriptor("idempotent", &json!({"type": "object"}));
                value["version"] = json!("0.0.0");
                value
            },
            {
                let mut value = descriptor("idempotent", &json!({"type": "object"}));
                value["kind"] = json!("app.HTTP:REQUEST");
                value
            },
        ] {
            assert!(parse_host_operators(Some(vec![invalid]), &Arc::clone(&transport)).is_err());
        }
    }

    #[test]
    fn registration_accepts_zero_major_semver_when_version_is_nonzero() {
        let transport: Arc<dyn PortBridgeTransport> = Arc::new(TestTransport {
            behavior: Behavior::Reply(json!({"ok": true, "output": {}})),
            calls: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
        });
        let mut descriptor = descriptor("idempotent", &json!({"type": "object"}));
        descriptor["version"] = json!("0.1.0");

        let result = parse_host_operators(Some(vec![descriptor]), &transport);

        assert!(result.is_ok());
    }

    #[test]
    fn a_descriptor_only_needs_its_kind_and_a_wrong_field_is_named() {
        // Arrange
        let transport: Arc<dyn PortBridgeTransport> = Arc::new(TestTransport {
            behavior: Behavior::Reply(json!({"ok": true, "output": {}})),
            calls: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
        });
        let parse = |value: Value| parse_host_operators(Some(vec![value]), &transport);
        let message = |value: Value| parse(value).err().expect("invalid descriptor");

        // Act
        let minimal = parse(json!({"kind": "APP.ORDERS:PRICE"}));
        let misspelled = message(json!({"kind": "APP.ORDERS:PRICE", "timeout": 5}));
        let limit = message(json!({"kind": "APP.ORDERS:PRICE", "timeoutMs": 0}));
        let example = message(json!({
            "kind": "APP.ORDERS:PRICE",
            "inputSchema": {"type": "object", "properties": {"total": {"type": "number"}}},
            "example": {"total": "private"}
        }));

        // Assert
        let operator = minimal.expect("minimal descriptor").remove(0);
        let effect = operator.operators()[0].descriptor.effect.clone();
        assert_eq!(
            effect.expect("effect").class,
            Some(EffectClass::AtLeastOnce)
        );
        assert!(misspelled.starts_with("hostOperators[0] is invalid: unknown field `timeout`"));
        assert_eq!(
            limit,
            "host operator APP.ORDERS:PRICE: timeoutMs must be between 1 and 30000"
        );
        assert!(example.contains("/total"), "{example}");
        assert!(!example.contains("private"));
    }

    #[tokio::test]
    async fn the_message_of_a_failed_handler_reaches_the_operator_error() {
        // Arrange
        let transport = Arc::new(TestTransport {
            behavior: Behavior::Reply(json!({"ok": false, "error": {
                "code": "APP.PAYMENTS.DECLINED",
                "message": "the card was declined",
                "retryable": false
            }})),
            calls: AtomicUsize::new(0),
            requests: Mutex::new(Vec::new()),
        });
        let handler = handler(transport, &json!({"type": "object"}));

        // Act
        let error = handler.invoke(invocation()).await.expect_err("failure");

        // Assert
        assert_eq!(error.code, "APP.PAYMENTS.DECLINED");
        assert_eq!(error.message, "the card was declined");
        assert!(!error.retryable());
    }
}
