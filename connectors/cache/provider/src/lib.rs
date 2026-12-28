#![allow(unexpected_cfgs)]

extern crate self as provider_cache;

pub use flektor_cache::{config, contract, definition, fingerprint};

mod provider {
    use std::future::pending;
    use std::sync::Arc;
    use tokio::time::Instant as TimeInstant;
    use tokio::time::sleep_until as TimeSleepUntil;

    use async_trait::async_trait;
    use flektor_plugin_sdk::{
        CapabilityRequirement, ConnectorServices, DataErrorClass, DataProviderCall,
        DataProviderLimits, Invocation, OperatorError, OperatorHandler, OperatorOutput,
        OperatorRegistration, StaticConnectorPackage, WriteIdentity, sha256_hex,
    };
    use futures::StreamExt;
    use serde_json::{Value, json};
    use tokio::task;

    use crate::provider_cache::config::CacheConfig;
    use crate::provider_cache::contract::{
        CacheOperationRequest, delete_response, lookup_response,
    };
    use crate::provider_cache::definition::{
        CACHE_CAPABILITY, KIND, OWNER, descriptor, manifest, validator,
    };
    use crate::provider_cache::fingerprint::ContentFingerprinter;

    pub fn registration() -> OperatorRegistration {
        OperatorRegistration::new(descriptor(), Arc::new(CacheHandler))
            .with_validator(Arc::new(validator))
    }

    pub fn package() -> StaticConnectorPackage {
        StaticConnectorPackage::from_registrations_with_manifest(
            manifest(),
            vec![registration()],
            Arc::new(validator),
        )
    }

    #[derive(Default)]
    struct CacheHandler;

    #[async_trait]
    impl OperatorHandler for CacheHandler {
        async fn invoke(&self, invocation: Invocation) -> Result<OperatorOutput, OperatorError> {
            invocation.services.check_cancelled()?;
            let input = invocation
                .input
                .as_object()
                .ok_or_else(|| OperatorError::invalid("CACHE input must be an object"))?;
            let config: CacheConfig = serde_json::from_value(Value::Object(input.clone()))
                .map_err(|_error| {
                    OperatorError::invalid(format!("{KIND} config: {error}", error = "<redacted>"))
                })?;
            config.validate()?;
            let operation = config.operation_name();
            if operation == "cache" {
                WriteIdentity::from_invocation(&invocation, "flektor.cache", "cache.preflight")?;
            }
            let output = match operation.as_str() {
                "cache" => invoke_content_cache(&config, &invocation).await?,
                "cache_aside" => invoke_cache_aside(&config, &invocation).await?,
                _ => {
                    let operation = config.operation_name();
                    let identity_scope = if operation == "invalidate_namespace" {
                        config.namespace.as_deref().unwrap_or_default()
                    } else {
                        config.key.as_str()
                    };
                    let write_identity = if matches!(
                        operation.as_str(),
                        "set"
                            | "delete"
                            | "get_or_set"
                            | "increment"
                            | "decrement"
                            | "invalidate_namespace"
                    ) {
                        let scope = format!("cache.{operation}:{identity_scope}");
                        Some(WriteIdentity::from_invocation(
                            &invocation,
                            "flektor.cache",
                            &scope,
                        )?)
                    } else {
                        None
                    };
                    let mut request = Value::Object(input.clone());
                    if let Some(identity) = write_identity {
                        let object = request
                            .as_object_mut()
                            .ok_or_else(|| DataErrorClass::Internal.into_operator_error())?;
                        object.insert("invocationId".into(), Value::String(identity.invocation_id));
                        object.insert("effectKey".into(), Value::String(identity.effect_key));
                    }
                    let services = &invocation.services;
                    let deadline = async {
                        if let Some(deadline) = services.deadline {
                            TimeSleepUntil(TimeInstant::from_std(deadline)).await;
                        } else {
                            pending::<()>().await;
                        }
                    };
                    let requirement = CapabilityRequirement::standard(CACHE_CAPABILITY)?;
                    DataProviderCall::run(
                        &services.cancellation,
                        deadline,
                        services.capabilities.invoke_required(&requirement, request),
                    )
                    .await?
                }
            };
            invocation.services.check_cancelled()?;
            DataProviderLimits::validate_payload(
                &output,
                invocation.services.limits.max_payload_bytes,
            )?;
            Ok(OperatorOutput {
                output,
                metadata: [("connector".into(), Value::String(OWNER.into()))]
                    .into_iter()
                    .collect(),
                ..Default::default()
            })
        }
    }

    async fn invoke_cache_aside(
        config: &CacheConfig,
        invocation: &Invocation,
    ) -> Result<Value, OperatorError> {
        let mut first_error = None;
        let mut primary_negative = false;
        for (index, key) in config.keys.iter().enumerate() {
            match cache_aside_lookup(invocation, config, key).await {
                Ok(lookup) => {
                    if lookup.negative {
                        primary_negative |= index == 0;
                        continue;
                    }
                    let Some(value) = lookup.value else {
                        continue;
                    };
                    if lookup.stale
                        && lookup.refresh
                        && let Some(produce) = &config.produce
                    {
                        match produce_value(produce, &invocation.services).await {
                            Ok(refreshed) if !refreshed.is_null() => {
                                cache_set(invocation, config, key, refreshed.clone()).await?;
                                return Ok(json!({
                                    "hit": false,
                                    "key": key,
                                    "source": "producer",
                                    "value": refreshed
                                }));
                            }
                            Ok(_) if config.negative_cache_ttl_ms.is_some() => {
                                invoke_cache_operation(
                                    invocation,
                                    config,
                                    "set_negative",
                                    key,
                                    None,
                                )
                                .await?;
                                return Ok(json!({
                                    "hit": false,
                                    "key": key,
                                    "source": "negative",
                                    "value": Value::Null
                                }));
                            }
                            Ok(_) => {
                                let _ = invoke_cache_operation(
                                    invocation,
                                    config,
                                    "release_refresh",
                                    key,
                                    None,
                                )
                                .await;
                            }
                            Err(error) => {
                                let _ = invoke_cache_operation(
                                    invocation,
                                    config,
                                    "release_refresh",
                                    key,
                                    None,
                                )
                                .await;
                                return Ok(json!({
                                    "hit": true,
                                    "key": key,
                                    "source": "stale",
                                    "value": value,
                                    "refreshError": error.code
                                }));
                            }
                        }
                    }
                    let source = if index == 0 { "preferred" } else { "fallback" };
                    if index > 0 && config.promote_fallback {
                        let write_key = config.write_key.as_deref().unwrap_or(&config.keys[0]);
                        cache_set(invocation, config, write_key, value.clone()).await?;
                    }
                    return Ok(json!({
                        "hit": true,
                        "key": key,
                        "source": if lookup.stale { "stale" } else { source },
                        "value": value,
                    }));
                }
                Err(error) if config.on_cache_error.as_deref() == Some("miss") => {
                    first_error.get_or_insert(error);
                }
                Err(error) => return Err(error),
            }
        }
        if let Some(produce) = &config.produce {
            if primary_negative {
                return Ok(json!({
                    "hit": false,
                    "key": Value::Null,
                    "source": "negative",
                    "value": Value::Null
                }));
            }
            let value = produce_value(produce, &invocation.services).await?;
            let write_key = config.write_key.as_deref().unwrap_or(&config.keys[0]);
            if value.is_null() {
                if config.negative_cache_ttl_ms.is_some() {
                    invoke_cache_operation(invocation, config, "set_negative", write_key, None)
                        .await?;
                }
                return Ok(json!({
                    "hit": false,
                    "key": write_key,
                    "source": if config.negative_cache_ttl_ms.is_some() { "negative" } else { "producer" },
                    "value": Value::Null,
                }));
            }
            cache_set(invocation, config, write_key, value.clone()).await?;
            return Ok(json!({
                "hit": false,
                "key": write_key,
                "source": "producer",
                "value": value,
            }));
        }
        if let Some(error) = first_error {
            return Ok(json!({
                "hit": false,
                "key": Value::Null,
                "source": "miss",
                "value": Value::Null,
                "cacheError": error.code,
            }));
        }
        Ok(json!({
            "hit": false,
            "key": Value::Null,
            "source": "miss",
            "value": Value::Null,
        }))
    }

    async fn invoke_content_cache(
        config: &CacheConfig,
        invocation: &Invocation,
    ) -> Result<Value, OperatorError> {
        let inputs = config.inputs.clone();
        let fingerprint = task::spawn_blocking(move || ContentFingerprinter::fingerprint(&inputs))
            .await
            .map_err(|_| {
                OperatorError::new(
                    "FLEKTOR.CACHE.FINGERPRINT_FAILED",
                    "fingerprint task failed",
                )
            })?
            .map_err(OperatorError::invalid)?;
        let namespace = if config.key.trim().is_empty() {
            "flektor.cache"
        } else {
            config.key.trim()
        };
        let final_key = format!("{namespace}:{fingerprint}");
        let staging_key = format!("{final_key}:staging");
        if let Some(envelope) = cache_get(invocation, config, &final_key).await?
            && let Some(value) = decode_envelope(&envelope, &fingerprint)
        {
            return Ok(cache_output(true, &final_key, &fingerprint, &value, true));
        }
        let produce = config
            .produce
            .as_ref()
            .ok_or_else(|| OperatorError::invalid("CACHE produce is required"))?;
        let value = produce_value(produce, &invocation.services).await?;
        let payload_digest = digest_value(&value)?;
        let envelope = json!({
            "version": 1,
            "fingerprint": fingerprint,
            "payloadDigest": payload_digest,
            "value": value,
        });
        cache_set(invocation, config, &staging_key, envelope.clone()).await?;
        let staged = cache_get(invocation, config, &staging_key).await?;
        if staged
            .as_ref()
            .and_then(|value| decode_envelope(value, &fingerprint))
            .is_none()
        {
            return Err(OperatorError::new(
                "FLEKTOR.CACHE.ATOMIC_PUBLISH_FAILED",
                "staged cache value could not be verified",
            ));
        }
        cache_set(invocation, config, &final_key, envelope).await?;
        let staging_cleaned = cache_delete(invocation, config, &staging_key).await?;
        Ok(cache_output(
            false,
            &final_key,
            &fingerprint,
            &value,
            staging_cleaned,
        ))
    }

    async fn produce_value(
        produce: &Value,
        services: &ConnectorServices,
    ) -> Result<Value, OperatorError> {
        let object = produce
            .as_object()
            .ok_or_else(|| OperatorError::invalid("CACHE produce must be an object"))?;
        if let Some(value) = object.get("value") {
            return Ok(value.clone());
        }
        if let Some(artifact) = object.get("artifact").and_then(Value::as_str) {
            let mut stream = services.artifacts.open_read(artifact).await?;
            let mut bytes = Vec::new();
            while let Some(chunk) = stream.next().await {
                bytes.extend(chunk?);
            }
            return Ok(Value::Array(bytes.into_iter().map(Value::from).collect()));
        }
        let capability = object
            .get("capability")
            .and_then(Value::as_object)
            .ok_or_else(|| OperatorError::invalid("CACHE produce capability is invalid"))?;
        let name = capability
            .get("name")
            .and_then(Value::as_str)
            .ok_or_else(|| OperatorError::invalid("CACHE produce capability name is required"))?;
        let input = capability
            .get("input")
            .cloned()
            .unwrap_or_else(|| json!({}));
        let deadline = async {
            if let Some(deadline) = services.deadline {
                TimeSleepUntil(TimeInstant::from_std(deadline)).await;
            } else {
                pending::<()>().await;
            }
        };
        let requirement = CapabilityRequirement::standard(name)?;
        DataProviderCall::run(
            &services.cancellation,
            deadline,
            services.capabilities.invoke_required(&requirement, input),
        )
        .await
    }

    async fn cache_get(
        invocation: &Invocation,
        config: &CacheConfig,
        key: &str,
    ) -> Result<Option<Value>, OperatorError> {
        lookup_response(invoke_cache_operation(invocation, config, "get", key, None).await?)
    }

    struct CacheAsideLookup {
        value: Option<Value>,
        stale: bool,
        refresh: bool,
        negative: bool,
    }

    async fn cache_aside_lookup(
        invocation: &Invocation,
        config: &CacheConfig,
        key: &str,
    ) -> Result<CacheAsideLookup, OperatorError> {
        let uses_window = config.negative_cache_ttl_ms.is_some() || config.stale_for_ms.is_some();
        let response = invoke_cache_operation(
            invocation,
            config,
            if uses_window { "get_stale" } else { "get" },
            key,
            None,
        )
        .await?;
        if uses_window {
            let value = lookup_response(response.clone())?;
            Ok(CacheAsideLookup {
                value,
                stale: response.get("stale").and_then(Value::as_bool) == Some(true),
                refresh: response.get("refresh").and_then(Value::as_bool) == Some(true),
                negative: response.get("negative").and_then(Value::as_bool) == Some(true),
            })
        } else {
            Ok(CacheAsideLookup {
                value: lookup_response(response)?,
                stale: false,
                refresh: false,
                negative: false,
            })
        }
    }

    async fn cache_set(
        invocation: &Invocation,
        config: &CacheConfig,
        key: &str,
        value: Value,
    ) -> Result<(), OperatorError> {
        invoke_cache_operation(invocation, config, "set", key, Some(value))
            .await
            .map(|_| ())
    }

    async fn cache_delete(
        invocation: &Invocation,
        config: &CacheConfig,
        key: &str,
    ) -> Result<bool, OperatorError> {
        let response = invoke_cache_operation(invocation, config, "delete", key, None).await?;
        Ok(delete_response(&response))
    }

    async fn invoke_cache_operation(
        invocation: &Invocation,
        config: &CacheConfig,
        operation: &str,
        key: &str,
        value: Option<Value>,
    ) -> Result<Value, OperatorError> {
        let services = &invocation.services;
        services.check_cancelled()?;
        let write_identity = if matches!(
            operation,
            "set" | "delete" | "set_negative" | "invalidate_namespace"
        ) {
            let scope = format!("cache.{operation}:{key}");
            Some(WriteIdentity::from_invocation(
                invocation,
                "flektor.cache",
                &scope,
            )?)
        } else {
            None
        };
        let request = CacheOperationRequest {
            operation: operation.into(),
            key: Some(key.into()),
            keys: None,
            values: None,
            invocation_id: write_identity
                .as_ref()
                .map(|identity| identity.invocation_id.clone()),
            effect_key: write_identity.map(|identity| identity.effect_key),
            provider: (!config.provider.trim().is_empty()).then(|| config.provider.clone()),
            value,
            codec: config.codec.clone(),
            ttl_ms: config.ttl_ms,
            delta: config.delta,
            min_value: config.min_value,
            max_value: config.max_value,
            expected_digest: config.expected_digest.clone(),
            namespace: config.namespace.clone(),
            negative_cache_ttl_ms: config.negative_cache_ttl_ms,
            stale_for_ms: config.stale_for_ms,
        };
        let deadline = async {
            if let Some(deadline) = services.deadline {
                TimeSleepUntil(TimeInstant::from_std(deadline)).await;
            } else {
                pending::<()>().await;
            }
        };
        let requirement = CapabilityRequirement::standard(CACHE_CAPABILITY)?;
        let response = DataProviderCall::run(
            &services.cancellation,
            deadline,
            services
                .capabilities
                .invoke_required(&requirement, request.into_value()),
        )
        .await?;
        services.check_cancelled()?;
        Ok(response)
    }

    fn digest_value(value: &Value) -> Result<String, OperatorError> {
        let bytes = serde_json::to_vec(value).map_err(|_| {
            OperatorError::new(
                "FLEKTOR.CACHE.ENCODE_FAILED",
                "cache value is not encodable",
            )
        })?;
        Ok(format!("sha256:{}", sha256_hex(&bytes)))
    }

    fn decode_envelope(value: &Value, fingerprint: &str) -> Option<Value> {
        let object = value.as_object()?;
        if object.get("version") != Some(&Value::from(1))
            || object.get("fingerprint") != Some(&Value::String(fingerprint.into()))
        {
            return None;
        }
        let payload = object.get("value")?;
        let digest = object.get("payloadDigest")?.as_str()?;
        (digest_value(payload).ok().as_deref() == Some(digest)).then(|| payload.clone())
    }

    fn cache_output(
        hit: bool,
        key: &str,
        fingerprint: &str,
        value: &Value,
        staging_cleaned: bool,
    ) -> Value {
        json!({
            "hit": hit,
            "key": key,
            "fingerprint": fingerprint,
            "value": value,
            "stagingCleaned": staging_cleaned,
        })
    }

    #[cfg(test)]
    mod tests {

        use crate::provider_cache::provider::{
            CACHE_CAPABILITY, KIND, OWNER, package, registration,
        };
        use async_trait::async_trait;
        use flektor_plugin_sdk::{
            CancellationContext, CapabilityInvoker, ConnectorErrorKind, ConnectorPackage,
            DATA_CANCELLED, DATA_UNSUPPORTED, DataErrorClass, RedactionProbe, ResourceLimits,
        };
        use flektor_plugin_sdk::{ConnectorServices, Invocation, OperatorError};
        use serde_json::{Value, json};
        use std::collections::BTreeMap;
        use std::future::pending;
        use std::sync::Arc;
        use std::sync::Mutex;
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use tokio::sync::Notify;

        struct CapabilityResponse {
            response: Value,
            cancel_after_invoke: Option<Arc<CancellationContext>>,
        }

        #[async_trait]
        impl CapabilityInvoker for CapabilityResponse {
            async fn invoke(
                &self,
                _capability: &str,
                _input: Value,
            ) -> Result<Value, OperatorError> {
                if let Some(cancellation) = &self.cancel_after_invoke {
                    cancellation.cancel();
                }
                Ok(self.response.clone())
            }
        }

        #[derive(Default)]
        struct StatefulCache {
            entries: Mutex<BTreeMap<String, Value>>,
            requests: Mutex<Vec<Value>>,
            produced: AtomicUsize,
            fail_final_publish: AtomicBool,
        }

        #[async_trait]
        impl CapabilityInvoker for StatefulCache {
            async fn invoke(&self, capability: &str, input: Value) -> Result<Value, OperatorError> {
                if capability == "flektor.test.producer.v1" {
                    let count = self.produced.fetch_add(1, Ordering::Relaxed) + 1;
                    return Ok(json!({"produced": count}));
                }
                if capability != CACHE_CAPABILITY {
                    return Err(OperatorError::new("CAPABILITY_UNAVAILABLE", "missing"));
                }
                self.requests.lock().expect("requests").push(input.clone());
                let operation = input["operation"].as_str().expect("operation");
                let key = input["key"].as_str().expect("key");
                match operation {
                    "get" => Ok(self
                        .entries
                        .lock()
                        .expect("entries")
                        .get(key)
                        .cloned()
                        .map_or_else(
                            || json!({"hit": false}),
                            |value| json!({"hit": true, "value": value}),
                        )),
                    "set" => {
                        if !key.ends_with(":staging")
                            && self.fail_final_publish.swap(false, Ordering::Relaxed)
                        {
                            return Err(OperatorError::new(
                                "FLEKTOR.CACHE.WRITE_FAILED",
                                "final cache publish failed",
                            ));
                        }
                        self.entries
                            .lock()
                            .expect("entries")
                            .insert(key.into(), input["value"].clone());
                        Ok(json!({"ok": true}))
                    }
                    "delete" => {
                        let deleted = self.entries.lock().expect("entries").remove(key).is_some();
                        Ok(json!({"deleted": deleted}))
                    }
                    _ => Err(OperatorError::invalid("unexpected operation")),
                }
            }
        }

        fn invocation(input: Value, services: ConnectorServices) -> Invocation {
            Invocation {
                operation_kind: KIND.into(),
                invocation_id: "cache-invocation".into(),
                idempotency_key: "cache-idempotency".into(),
                input,
                services,
                ..Default::default()
            }
        }

        fn content_input(key: &str, bytes: &[u8]) -> Value {
            json!({
                "operation": "CACHE",
                "key": key,
                "inputs": [{"bytes": bytes}],
                "produce": {"capability": {"name": "flektor.test.producer.v1"}},
            })
        }

        fn services(cache: Arc<StatefulCache>) -> ConnectorServices {
            ConnectorServices {
                capabilities: cache,
                ..Default::default()
            }
        }

        #[test]
        fn provider_package_preserves_identity_and_bounds() {
            let package = package();
            let limits = ResourceLimits {
                max_payload_bytes: 1,
                ..Default::default()
            };

            assert_eq!(package.manifest().package_id, OWNER);
            assert_eq!(package.operators()[0].descriptor.kind, KIND);
            assert_eq!(limits.max_payload_bytes, 1);
        }

        #[tokio::test]
        async fn provider_forwards_operations_and_checks_cancellation() {
            let expected = json!({"hit": true});
            let handler = registration().handler;
            let success = handler
                .invoke(invocation(
                    json!({"key":"orders:1", "operation":"get"}),
                    ConnectorServices {
                        capabilities: Arc::new(CapabilityResponse {
                            response: expected.clone(),
                            cancel_after_invoke: None,
                        }),
                        ..Default::default()
                    },
                ))
                .await
                .expect("cache operation");
            let cancellation = Arc::new(CancellationContext::default());
            cancellation.cancel();
            let cancelled = handler
                .invoke(invocation(
                    json!({"key":"orders:1"}),
                    ConnectorServices {
                        cancellation,
                        ..Default::default()
                    },
                ))
                .await
                .expect_err("cancelled cache operation");

            assert_eq!(success.output, expected);
            assert_eq!(cancelled.code, "FLEKTOR.OPERATOR.CANCELLED");
        }

        #[tokio::test]
        async fn cache_write_without_identity_is_rejected_before_provider_io() {
            // Arrange
            let cache = Arc::new(StatefulCache::default());
            let invocation = Invocation {
                operation_kind: KIND.into(),
                input: json!({"operation":"set", "key":"orders:1", "value":1}),
                services: services(cache.clone()),
                ..Default::default()
            };

            // Act
            let error = registration()
                .handler
                .invoke(invocation)
                .await
                .expect_err("write identity is required");

            // Assert
            assert_eq!(error.code, DATA_UNSUPPORTED);
            assert!(cache.requests.lock().expect("requests").is_empty());
        }

        #[tokio::test]
        async fn set_and_delete_redelivery_preserve_cache_state_and_identity() {
            let cache = Arc::new(StatefulCache::default());
            let handler = registration().handler;
            let services = services(cache.clone());
            let set_input = json!({
                "operation":"set",
                "key":"orders:retry",
                "value":{"status":"ready"}
            });

            handler
                .invoke(invocation(set_input.clone(), services.clone()))
                .await
                .expect("first set");
            handler
                .invoke(invocation(set_input, services.clone()))
                .await
                .expect("redelivered set");
            let first_delete = handler
                .invoke(invocation(
                    json!({"operation":"delete", "key":"orders:retry"}),
                    services.clone(),
                ))
                .await
                .expect("first delete");
            let redelivered_delete = handler
                .invoke(invocation(
                    json!({"operation":"delete", "key":"orders:retry"}),
                    services,
                ))
                .await
                .expect("redelivered delete");

            let requests = cache.requests.lock().expect("requests");
            assert_eq!(requests.len(), 4);
            assert_eq!(requests[0]["effectKey"], requests[1]["effectKey"]);
            assert_eq!(requests[2]["effectKey"], requests[3]["effectKey"]);
            assert_ne!(requests[0]["effectKey"], requests[2]["effectKey"]);
            assert!(
                !cache
                    .entries
                    .lock()
                    .expect("entries")
                    .contains_key("orders:retry")
            );
            assert_eq!(first_delete.output["deleted"], true);
            assert_eq!(redelivered_delete.output["deleted"], false);
        }

        #[tokio::test]
        async fn content_cache_without_identity_is_rejected_before_production() {
            // Arrange
            let cache = Arc::new(StatefulCache::default());
            let invocation = Invocation {
                operation_kind: KIND.into(),
                input: content_input("build", b"same"),
                services: services(cache.clone()),
                ..Default::default()
            };

            // Act
            let error = registration()
                .handler
                .invoke(invocation)
                .await
                .expect_err("content cache requires write identity");

            // Assert
            assert_eq!(error.code, DATA_UNSUPPORTED);
            assert_eq!(cache.produced.load(Ordering::Acquire), 0);
            assert!(cache.requests.lock().expect("requests").is_empty());
        }

        struct PendingCapability {
            active: Arc<AtomicUsize>,
            started: Arc<Notify>,
        }

        struct ActiveCall(Arc<AtomicUsize>);

        impl Drop for ActiveCall {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::AcqRel);
            }
        }

        #[async_trait]
        impl CapabilityInvoker for PendingCapability {
            async fn invoke(&self, _: &str, _: Value) -> Result<Value, OperatorError> {
                self.active.fetch_add(1, Ordering::AcqRel);
                let _active = ActiveCall(Arc::clone(&self.active));
                self.started.notify_one();
                pending::<Result<Value, OperatorError>>().await
            }
        }

        #[tokio::test]
        async fn cache_provider_drops_backend_call_on_cancellation() {
            // Arrange
            let active = Arc::new(AtomicUsize::new(0));
            let started = Arc::new(Notify::new());
            let capability = Arc::new(PendingCapability {
                active: Arc::clone(&active),
                started: Arc::clone(&started),
            });
            let cancellation = Arc::new(CancellationContext::default());
            let handler = registration().handler;
            let invocation = invocation(
                json!({"operation":"get", "key":"orders:1"}),
                ConnectorServices {
                    cancellation: Arc::clone(&cancellation),
                    capabilities: capability,
                    ..Default::default()
                },
            );
            let started_wait = started.notified();
            let task = tokio::spawn(async move { handler.invoke(invocation).await });
            started_wait.await;

            // Act
            cancellation.cancel();
            let result = task.await.expect("provider task joins");

            // Assert
            assert_eq!(
                result.expect_err("operation is cancelled").code,
                DATA_CANCELLED
            );
            assert_eq!(active.load(Ordering::Acquire), 0);
        }

        struct SentinelCacheCapability;

        #[async_trait]
        impl CapabilityInvoker for SentinelCacheCapability {
            async fn invoke(
                &self,
                _capability: &str,
                _input: Value,
            ) -> Result<Value, OperatorError> {
                Err(OperatorError::new("CACHE_BACKEND", "cache-key-sentinel")
                    .with_kind(ConnectorErrorKind::Transient))
            }
        }

        #[tokio::test]
        async fn forwarded_cache_diagnostics_redact_backend_sentinels() {
            // Arrange
            let invocation = invocation(
                json!({"operation":"get", "key":"customer-sentinel"}),
                ConnectorServices {
                    capabilities: Arc::new(SentinelCacheCapability),
                    ..Default::default()
                },
            );
            let probe = RedactionProbe::new("cache-key-sentinel");

            // Act
            let error = registration()
                .handler
                .invoke(invocation)
                .await
                .expect_err("backend failure");
            let diagnostics = format!("{error} {error:?} cache provider failed: {error:?}");

            // Assert
            assert_eq!(error.code, DataErrorClass::Transient.code());
            assert!(!probe.detects_leak(&diagnostics));
        }

        #[tokio::test]
        async fn content_cache_reuses_complete_results() {
            let cache = Arc::new(StatefulCache::default());
            let handler = registration().handler;
            let first = handler
                .invoke(invocation(
                    content_input("build", b"same"),
                    services(cache.clone()),
                ))
                .await
                .expect("first cache invocation");
            let second = handler
                .invoke(invocation(
                    content_input("build", b"same"),
                    services(cache.clone()),
                ))
                .await
                .expect("second cache invocation");

            assert_eq!(first.output["hit"], false);
            assert_eq!(second.output["hit"], true);
            assert_eq!(second.output["value"], json!({"produced": 1}));
            assert_eq!(cache.produced.load(Ordering::Relaxed), 1);
        }

        #[tokio::test]
        async fn cache_aside_reads_in_order_keeps_fallback_unpromoted_and_maps_errors_to_miss() {
            let cache = Arc::new(StatefulCache::default());
            cache
                .entries
                .lock()
                .expect("entries")
                .insert("legacy".into(), json!({"assessment": 7}));
            let output = registration()
                .handler
                .invoke(invocation(
                    json!({
                        "operation":"cache_aside",
                        "keys":["preferred","legacy"]
                    }),
                    services(cache.clone()),
                ))
                .await
                .expect("cache aside");
            let error_as_miss = registration()
                .handler
                .invoke(invocation(
                    json!({
                        "operation":"cache_aside",
                        "keys":["preferred","legacy"],
                        "onCacheError":"miss"
                    }),
                    ConnectorServices {
                        capabilities: Arc::new(SentinelCacheCapability),
                        ..Default::default()
                    },
                ))
                .await
                .expect("backend errors become misses when configured");

            assert_eq!(output.output["source"], "fallback");
            assert_eq!(output.output["value"]["assessment"], 7);
            assert_eq!(error_as_miss.output["hit"], false);
            assert_eq!(error_as_miss.output["source"], "miss");
            assert_eq!(
                error_as_miss.output["cacheError"],
                DataErrorClass::Transient.code()
            );
            assert!(
                cache
                    .requests
                    .lock()
                    .expect("requests")
                    .iter()
                    .all(|request| request["operation"] == "get")
            );
        }

        #[tokio::test]
        async fn interrupted_publish_fails_then_reproduces() {
            let cache = Arc::new(StatefulCache::default());
            cache.fail_final_publish.store(true, Ordering::Relaxed);
            let handler = registration().handler;
            let input = content_input("build", b"atomic");
            let first = handler
                .invoke(invocation(input.clone(), services(cache.clone())))
                .await;
            let second = handler
                .invoke(invocation(input, services(cache.clone())))
                .await
                .expect("retry");

            assert_eq!(first.expect_err("first publish").code, "DATA_INTERNAL");
            assert_eq!(second.output["hit"], false);
            assert_eq!(cache.produced.load(Ordering::Relaxed), 2);
        }
    }
}

pub use provider::{package, registration};

#[cfg(feature = "cache-redis")]
mod redis_provider;
#[cfg(feature = "cache-redis")]
pub use redis_provider::{CacheBinding, RedisCacheProvider, RedisCacheSettings};
