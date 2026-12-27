use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use flektor_plugin_sdk::{
    CAPABILITY_INVALID, CancellationContext, CapabilityInvocationRequest, CapabilityInvoker,
    CapabilityRequirement, OperatorError, capability_schema_digests,
};
use serde_json::Value;
use tokio::time::sleep;

pub struct ProviderLifecycle {
    ready: AtomicBool,
}

impl Default for ProviderLifecycle {
    fn default() -> Self {
        Self::new()
    }
}

impl ProviderLifecycle {
    pub fn new() -> Self {
        Self {
            ready: AtomicBool::new(false),
        }
    }

    pub fn mark_ready(&self) {
        self.ready.store(true, Ordering::Release);
    }

    pub fn is_ready(&self) -> bool {
        self.ready.load(Ordering::Acquire)
    }

    pub async fn wait_ready(&self, bound: Duration) -> Result<(), OperatorError> {
        let deadline = Instant::now() + bound;
        loop {
            if self.is_ready() {
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(OperatorError::capability_provider_failed(
                    "required provider did not become ready before the startup deadline",
                ));
            }
            sleep(
                Duration::from_millis(10).min(deadline.saturating_duration_since(Instant::now())),
            )
            .await;
        }
    }
}

pub struct CapabilityBridge {
    providers: BTreeMap<String, Arc<dyn CapabilityInvoker>>,
    authorized: AtomicBool,
    lifecycle: ProviderLifecycle,
    cancellation: CancellationContext,
}

impl Default for CapabilityBridge {
    fn default() -> Self {
        Self::new()
    }
}

impl CapabilityBridge {
    pub fn new() -> Self {
        Self {
            providers: BTreeMap::new(),
            authorized: AtomicBool::new(false),
            lifecycle: ProviderLifecycle::new(),
            cancellation: CancellationContext::default(),
        }
    }

    /// Registers a provider while preserving the first provider for each capability name.
    ///
    /// Duplicate names are rejected without replacing the provider already installed. Call
    /// [`try_register`](Self::try_register) when the caller needs to handle duplicate registration
    /// as a typed error.
    pub fn register(
        mut self,
        name: impl Into<String>,
        provider: Arc<dyn CapabilityInvoker>,
    ) -> Self {
        self.providers.entry(name.into()).or_insert(provider);
        self
    }

    /// Registers a provider, returning an error when the capability is already registered.
    ///
    /// Unlike the compatibility-preserving [`register`](Self::register) builder, this method
    /// lets composition roots fail startup on duplicate capability names.
    pub fn try_register(
        mut self,
        name: impl Into<String>,
        provider: Arc<dyn CapabilityInvoker>,
    ) -> Result<Self, OperatorError> {
        let name = name.into();
        if self.providers.contains_key(&name) {
            return Err(OperatorError::new(
                CAPABILITY_INVALID,
                format!("capability provider is already registered: {name}"),
            ));
        }
        self.providers.insert(name, provider);
        Ok(self)
    }

    pub fn authorize(&self) {
        self.authorized.store(true, Ordering::Release);
    }

    pub fn mark_ready(&self) {
        self.lifecycle.mark_ready();
    }

    pub fn lifecycle(&self) -> &ProviderLifecycle {
        &self.lifecycle
    }

    pub fn cancellation(&self) -> &CancellationContext {
        &self.cancellation
    }

    /// Invokes a capability requirement with the per-call invocation context.
    ///
    /// [`CapabilityInvocationRequest::context`] is preserved unchanged across retries. A retryable
    /// provider error is retried once only when that context contains a non-empty stable
    /// idempotency key; without one, the error is returned without another provider call.
    ///
    /// # Errors
    ///
    /// Returns [`OperatorError`] when the requirement is invalid, its capability name or schema
    /// digests do not match the request, authorization is missing, or the provider fails.
    pub async fn invoke_required_with_context(
        &self,
        requirement: &CapabilityRequirement,
        request: CapabilityInvocationRequest,
    ) -> Result<Value, OperatorError> {
        requirement
            .validate()
            .map_err(|error| OperatorError::new(CAPABILITY_INVALID, error.to_string()))?;
        self.dispatch(request, Some(requirement)).await
    }

    async fn dispatch(
        &self,
        request: CapabilityInvocationRequest,
        requirement: Option<&CapabilityRequirement>,
    ) -> Result<Value, OperatorError> {
        let capability = request.capability.as_str();
        if self.cancellation.is_cancelled() {
            return Err(OperatorError::cancelled());
        }
        if !self.authorized.load(Ordering::Acquire) {
            return Err(OperatorError::capability_unauthorized(capability));
        }
        if let Some(requirement) = requirement {
            requirement.validate_catalog_digest()?;
            if request.capability != requirement.name
                || request.request_schema_digest != requirement.request_schema_digest
                || request.response_schema_digest != requirement.response_schema_digest
            {
                return Err(OperatorError::new(
                    CAPABILITY_INVALID,
                    "invocation request does not match its capability requirement",
                ));
            }
        } else if let Some((request, response)) = capability_schema_digests(capability) {
            CapabilityRequirement::new(capability, request, response).validate_catalog_digest()?;
        }
        let provider = self
            .providers
            .get(capability)
            .ok_or_else(|| OperatorError::capability_missing(capability))?;
        let mut attempt = 0;
        loop {
            attempt += 1;
            if self.cancellation.is_cancelled() {
                return Err(OperatorError::cancelled());
            }
            // Keep request context intact over retry so the provider can deduplicate the effect
            // with the same key. Cancellation drops the in-flight provider future immediately.
            let invocation = provider.invoke_with_context(request.clone());
            let result = tokio::select! {
                biased;
                _ = self.cancellation.cancelled() => return Err(OperatorError::cancelled()),
                result = invocation => result,
            };
            match result {
                Ok(output) => return Ok(output),
                Err(error)
                    if error.retryable()
                        && attempt == 1
                        && !request.context.idempotency_key.trim().is_empty() =>
                {
                    // Retry only when the invocation carries a stable key; the cloned request
                    // preserves that exact identity for provider-side deduplication.
                    continue;
                }
                Err(error) => return Err(error),
            }
        }
    }
}

#[async_trait]
impl CapabilityInvoker for CapabilityBridge {
    async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
        self.dispatch(
            CapabilityInvocationRequest {
                capability: capability.to_owned(),
                operation: String::new(),
                descriptor_digest: String::new(),
                request_schema_digest: String::new(),
                response_schema_digest: String::new(),
                input,
                context: Default::default(),
            },
            None,
        )
        .await
    }

    async fn invoke_with_context(
        &self,
        request: CapabilityInvocationRequest,
    ) -> Result<Value, OperatorError> {
        self.dispatch(request, None).await
    }

    async fn invoke_required(
        &self,
        requirement: &CapabilityRequirement,
        input: Value,
    ) -> Result<Value, OperatorError> {
        self.invoke_required_with_context(
            requirement,
            CapabilityInvocationRequest {
                capability: requirement.name.clone(),
                operation: String::new(),
                descriptor_digest: String::new(),
                request_schema_digest: requirement.request_schema_digest.clone(),
                response_schema_digest: requirement.response_schema_digest.clone(),
                input,
                context: Default::default(),
            },
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use crate::host_support::capability_bridge::{CapabilityBridge, ProviderLifecycle};
    use async_trait::async_trait;
    use flektor_plugin_sdk::{
        CAPABILITY_INVALID, CAPABILITY_MISSING, CAPABILITY_REQUEST_SCHEMA_DIGEST,
        CAPABILITY_RESPONSE_SCHEMA_DIGEST, CAPABILITY_SCHEMA_INCOMPATIBLE, CAPABILITY_UNAUTHORIZED,
        CapabilityInvocationRequest, CapabilityInvoker, CapabilityRequirement, ConnectorErrorKind,
        HTTP_REQUEST_CAPABILITY, HTTP_REQUEST_REQUEST_SCHEMA_DIGEST,
        HTTP_REQUEST_RESPONSE_SCHEMA_DIGEST, OperatorError, S3_TRANSFER_CAPABILITY,
    };
    use serde_json::{Value, json};
    use std::future::pending as FuturePending;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;
    use tokio::sync::Notify;

    struct SequenceProvider {
        calls: Arc<AtomicUsize>,
        fail_first: bool,
        idempotency_keys: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl CapabilityInvoker for SequenceProvider {
        async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
            let attempt = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
            if self.fail_first && attempt == 1 {
                return Err(OperatorError::capability_provider_failed(format!(
                    "{capability} transient"
                )));
            }
            Ok(json!({"attempt": attempt, "input": input}))
        }

        async fn invoke_with_context(
            &self,
            request: CapabilityInvocationRequest,
        ) -> Result<Value, OperatorError> {
            self.idempotency_keys
                .lock()
                .expect("key lock")
                .push(request.context.idempotency_key);
            self.invoke(&request.capability, request.input).await
        }
    }

    #[tokio::test]
    async fn missing_unauthorized_and_schema_errors_are_distinct() {
        // Arrange
        let provider = Arc::new(SequenceProvider {
            calls: Arc::new(AtomicUsize::new(0)),
            fail_first: false,
            idempotency_keys: Arc::default(),
        });
        let bridge = CapabilityBridge::new().register(HTTP_REQUEST_CAPABILITY, provider);
        let mismatched = CapabilityRequirement::new(
            HTTP_REQUEST_CAPABILITY,
            CAPABILITY_REQUEST_SCHEMA_DIGEST,
            CAPABILITY_RESPONSE_SCHEMA_DIGEST,
        );

        // Act
        let unauthorized = bridge
            .invoke(
                HTTP_REQUEST_CAPABILITY,
                json!({"url": "https://allowed.test", "method": "GET"}),
            )
            .await
            .expect_err("unauthorized");
        bridge.authorize();
        let missing = bridge
            .invoke(S3_TRANSFER_CAPABILITY, json!({}))
            .await
            .expect_err("missing");
        let incompatible = bridge
            .invoke_required(
                &mismatched,
                json!({"url": "https://allowed.test", "method": "GET"}),
            )
            .await
            .expect_err("schema");

        // Assert
        assert_eq!(unauthorized.code, CAPABILITY_UNAUTHORIZED);
        assert_eq!(missing.code, CAPABILITY_MISSING);
        assert_eq!(incompatible.code, CAPABILITY_SCHEMA_INCOMPATIBLE);
    }

    #[tokio::test]
    async fn retry_preserves_the_invocation_idempotency_key() {
        // Arrange
        let calls = Arc::new(AtomicUsize::new(0));
        let provider = Arc::new(SequenceProvider {
            calls: Arc::clone(&calls),
            fail_first: true,
            idempotency_keys: Arc::default(),
        });
        let bridge = CapabilityBridge::new().register(HTTP_REQUEST_CAPABILITY, provider.clone());
        bridge.authorize();
        let mut request = CapabilityInvocationRequest {
            capability: HTTP_REQUEST_CAPABILITY.into(),
            operation: "invoke".into(),
            descriptor_digest: String::new(),
            request_schema_digest: String::new(),
            response_schema_digest: String::new(),
            input: json!({"request": true}),
            context: Default::default(),
        };
        request.context.idempotency_key = "fx:v1:bridge".into();

        // Act
        let output = bridge.invoke_with_context(request).await.expect("retry");

        // Assert
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(output["attempt"], 2);
        assert_eq!(
            *provider.idempotency_keys.lock().expect("key lock"),
            ["fx:v1:bridge", "fx:v1:bridge"]
        );
    }

    #[tokio::test]
    async fn retry_uses_key_from_invocation_context() {
        let calls = Arc::new(AtomicUsize::new(0));
        let provider = Arc::new(SequenceProvider {
            calls: Arc::clone(&calls),
            fail_first: true,
            idempotency_keys: Arc::default(),
        });
        let bridge = CapabilityBridge::new().register(HTTP_REQUEST_CAPABILITY, provider.clone());
        bridge.authorize();
        let mut request = CapabilityInvocationRequest {
            capability: HTTP_REQUEST_CAPABILITY.into(),
            operation: "invoke".into(),
            descriptor_digest: String::new(),
            request_schema_digest: HTTP_REQUEST_REQUEST_SCHEMA_DIGEST.into(),
            response_schema_digest: HTTP_REQUEST_RESPONSE_SCHEMA_DIGEST.into(),
            input: json!({"request": true}),
            context: Default::default(),
        };
        request.context.idempotency_key = "execution/step/attempt".into();
        let requirement = CapabilityRequirement::new(
            HTTP_REQUEST_CAPABILITY,
            HTTP_REQUEST_REQUEST_SCHEMA_DIGEST,
            HTTP_REQUEST_RESPONSE_SCHEMA_DIGEST,
        );

        bridge
            .invoke_required_with_context(&requirement, request)
            .await
            .expect("retry succeeds");

        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert_eq!(
            *provider.idempotency_keys.lock().expect("key lock"),
            ["execution/step/attempt", "execution/step/attempt"]
        );
    }

    #[tokio::test]
    async fn cancelled_invocations_stop_before_provider_io() {
        // Arrange
        let provider = Arc::new(SequenceProvider {
            calls: Arc::new(AtomicUsize::new(0)),
            fail_first: false,
            idempotency_keys: Arc::default(),
        });
        let bridge = CapabilityBridge::new().register(HTTP_REQUEST_CAPABILITY, provider);
        bridge.authorize();
        bridge.cancellation().cancel();

        // Act
        let error = bridge
            .invoke(
                HTTP_REQUEST_CAPABILITY,
                json!({"url": "https://allowed.test"}),
            )
            .await
            .expect_err("cancelled");

        // Assert
        assert_eq!(error.code, "FLEKTOR.OPERATOR.CANCELLED");
    }

    struct PendingProvider {
        entered: Arc<Notify>,
    }

    #[async_trait]
    impl CapabilityInvoker for PendingProvider {
        async fn invoke(&self, _capability: &str, _input: Value) -> Result<Value, OperatorError> {
            unreachable!("context invocation is expected")
        }

        async fn invoke_with_context(
            &self,
            _request: CapabilityInvocationRequest,
        ) -> Result<Value, OperatorError> {
            self.entered.notify_one();
            FuturePending().await
        }
    }

    #[tokio::test]
    async fn cancellation_interrupts_an_in_flight_provider_call() {
        let entered = Arc::new(Notify::new());
        let bridge = Arc::new(CapabilityBridge::new().register(
            HTTP_REQUEST_CAPABILITY,
            Arc::new(PendingProvider {
                entered: entered.clone(),
            }),
        ));
        bridge.authorize();
        let call = {
            let bridge = bridge.clone();
            tokio::spawn(async move { bridge.invoke(HTTP_REQUEST_CAPABILITY, Value::Null).await })
        };

        entered.notified().await;
        bridge.cancellation().cancel();
        let error = call.await.expect("task").expect_err("cancelled");

        assert_eq!(error.code, "FLEKTOR.OPERATOR.CANCELLED");
    }

    #[tokio::test]
    async fn duplicate_provider_registration_is_rejected_without_replacing_the_first_provider() {
        let first_calls = Arc::new(AtomicUsize::new(0));
        let second_calls = Arc::new(AtomicUsize::new(0));
        let first = Arc::new(SequenceProvider {
            calls: first_calls.clone(),
            fail_first: false,
            idempotency_keys: Arc::default(),
        });
        let second = Arc::new(SequenceProvider {
            calls: second_calls.clone(),
            fail_first: false,
            idempotency_keys: Arc::default(),
        });
        let bridge = CapabilityBridge::new().register(HTTP_REQUEST_CAPABILITY, first.clone());
        let result = bridge.try_register(HTTP_REQUEST_CAPABILITY, second.clone());
        let error = match result {
            Err(error) => error,
            Ok(_) => panic!("duplicate registration must be rejected"),
        };

        let legacy_bridge = CapabilityBridge::new()
            .register(HTTP_REQUEST_CAPABILITY, first)
            .register(HTTP_REQUEST_CAPABILITY, second);
        legacy_bridge.authorize();
        legacy_bridge
            .invoke(HTTP_REQUEST_CAPABILITY, Value::Null)
            .await
            .expect("first provider remains registered");

        assert_eq!(error.code, CAPABILITY_INVALID);
        assert_eq!(first_calls.load(Ordering::SeqCst), 1);
        assert_eq!(second_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn bounded_startup_fails_closed_when_the_provider_is_not_ready() {
        // Arrange
        let lifecycle = ProviderLifecycle::new();

        // Act
        let missing = lifecycle
            .wait_ready(Duration::from_millis(30))
            .await
            .expect_err("not ready");
        lifecycle.mark_ready();
        let ready = lifecycle.wait_ready(Duration::from_millis(30)).await;

        // Assert
        assert_eq!(missing.kind, ConnectorErrorKind::Transient);
        assert!(ready.is_ok());
    }
}
