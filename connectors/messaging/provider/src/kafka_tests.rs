use super::*;
use flektor_contracts::ports::{
    EgressError, EgressPolicy, EgressResolver, OriginRule, PolicyEgressAuthorizer,
};
use flektor_plugin_sdk::{
    INLINE_MAX_BYTES, MESSAGING_ACK_REQUEST_SCHEMA_DIGEST, MESSAGING_ACK_RESPONSE_SCHEMA_DIGEST,
    MESSAGING_CONSUME_REQUEST_SCHEMA_DIGEST, MESSAGING_CONSUME_RESPONSE_SCHEMA_DIGEST,
    MESSAGING_PUBLISH_BATCH_REQUEST_SCHEMA_DIGEST, MESSAGING_PUBLISH_BATCH_RESPONSE_SCHEMA_DIGEST,
    MESSAGING_PUBLISH_REQUEST_SCHEMA_DIGEST, MESSAGING_PUBLISH_RESPONSE_SCHEMA_DIGEST,
    RedactionProbe, UploadSession,
};
use futures::stream::iter as StreamIter;
use std::sync::Mutex as StdMutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use tokio::sync::oneshot::channel as SyncOneshotChannel;
use tokio::task::yield_now;
use tokio::time::Instant as TimeInstant;
use tokio::time::sleep as TimeSleep;

struct HandleSecrets(Arc<AtomicUsize>);

impl SecretHandleResolver for HandleSecrets {
    fn resolve(&self, _handle: &str) -> Result<Vec<u8>, OperatorError> {
        self.0.fetch_add(1, Ordering::Relaxed);
        Ok(b"fixture-secret".to_vec())
    }
}

struct ReadableArtifacts {
    chunks: Vec<Vec<u8>>,
}

struct WritableArtifacts {
    uploaded: Arc<StdMutex<Vec<u8>>>,
}

#[async_trait]
impl StreamingArtifactStore for ReadableArtifacts {
    async fn begin_upload(
        &self,
        _media_type: Option<String>,
        _size_hint: Option<u64>,
    ) -> Result<UploadSession, OperatorError> {
        Err(KafkaMessagingError::invalid_request())
    }

    async fn write_part(
        &self,
        _session: &UploadSession,
        _chunk: &[u8],
    ) -> Result<(), OperatorError> {
        Err(KafkaMessagingError::invalid_request())
    }

    async fn finish_upload(
        &self,
        _session: &UploadSession,
        _expected_digest: Option<&str>,
    ) -> Result<PayloadRef, OperatorError> {
        Err(KafkaMessagingError::invalid_request())
    }

    async fn abort_upload(&self, _session: &UploadSession) -> Result<(), OperatorError> {
        Err(KafkaMessagingError::invalid_request())
    }

    async fn open_read(&self, _reference: &str) -> Result<ArtifactReadStream, OperatorError> {
        let chunks = self.chunks.clone();
        Ok(Box::pin(StreamIter(chunks.into_iter().map(Ok))))
    }
}

#[async_trait]
impl StreamingArtifactStore for WritableArtifacts {
    async fn begin_upload(
        &self,
        media_type: Option<String>,
        size_hint: Option<u64>,
    ) -> Result<UploadSession, OperatorError> {
        self.uploaded.lock().expect("artifact bytes").clear();
        Ok(UploadSession {
            id: "messaging-test-upload".into(),
            media_type,
            size_hint,
            offset_bytes: 0,
            resume_token: None,
        })
    }

    async fn write_part(
        &self,
        _session: &UploadSession,
        chunk: &[u8],
    ) -> Result<(), OperatorError> {
        self.uploaded
            .lock()
            .expect("artifact bytes")
            .extend_from_slice(chunk);
        Ok(())
    }

    async fn finish_upload(
        &self,
        session: &UploadSession,
        expected_digest: Option<&str>,
    ) -> Result<PayloadRef, OperatorError> {
        let uploaded = self.uploaded.lock().expect("artifact bytes");
        Ok(PayloadRef::Artifact {
            reference: session.id.clone(),
            digest: expected_digest.unwrap_or_default().into(),
            size_bytes: uploaded.len() as u64,
            media_type: session.media_type.clone(),
        })
    }

    async fn abort_upload(&self, _session: &UploadSession) -> Result<(), OperatorError> {
        self.uploaded.lock().expect("artifact bytes").clear();
        Ok(())
    }

    async fn open_read(&self, _reference: &str) -> Result<ArtifactReadStream, OperatorError> {
        let bytes = self.uploaded.lock().expect("artifact bytes").clone();
        Ok(Box::pin(StreamIter(vec![Ok(bytes)])))
    }
}

struct IpResolver;

#[async_trait]
impl EgressResolver for IpResolver {
    async fn resolve(&self, host: &str, _port: u16) -> Result<Vec<IpAddr>, EgressError> {
        host.parse()
            .map(|address| vec![address])
            .map_err(|_| EgressError::MissingHost)
    }
}

struct DnsResolver(IpAddr);

#[async_trait]
impl EgressResolver for DnsResolver {
    async fn resolve(&self, host: &str, _port: u16) -> Result<Vec<IpAddr>, EgressError> {
        if host.eq_ignore_ascii_case("kafka.example.test") {
            Ok(vec![self.0])
        } else {
            Err(EgressError::MissingHost)
        }
    }
}

#[test]
fn binding_limits_and_remote_plaintext_are_rejected() {
    // Arrange
    let settings = KafkaMessagingSettings {
        bindings: [(
            "orders".into(),
            KafkaBinding {
                bootstrap_servers: vec!["192.0.2.1:9092".into()],
                ..KafkaBinding::default()
            },
        )]
        .into(),
    };

    // Act
    let error = settings.validate().expect_err("remote plaintext");

    // Assert
    assert_eq!(error.code, "MESSAGING_AUTH_FAILED");

    let dns_plaintext = KafkaMessagingSettings::from_value(json!({
        "bindings": {
            "orders": {"bootstrapServers": ["kafka.example.test:9092"]}
        }
    }))
    .expect_err("DNS bootstrap requires TLS");
    assert_eq!(dns_plaintext.code, "MESSAGING_AUTH_FAILED");
}

#[test]
fn claim_check_is_configured_per_kafka_topic() {
    let settings = KafkaMessagingSettings::from_value(json!({
        "bindings": {
            "orders": {
                "bootstrapServers": ["127.0.0.1:9092"],
                "claimChecks": {
                    "orders.created": {
                        "thresholdBytes": 512,
                        "store": {
                            "bucket": "workflow-objects",
                            "keyPrefix": "claims",
                            "region": "us-east-1",
                            "awsCredentials": {
                                "accessKeyIdHandle": "@secret.S3_ACCESS",
                                "secretAccessKeyHandle": "@secret.S3_SECRET"
                            }
                        }
                    }
                }
            }
        }
    }))
    .expect("Kafka claim-check binding");

    assert_eq!(
        settings.bindings["orders"].claim_checks["orders.created"].threshold_bytes,
        512
    );
}

#[test]
fn settings_reject_malformed_bootstrap_servers() {
    // Arrange
    let value = json!({
        "bindings": {
            "orders": {
                "bootstrapServers": ["kafka.example.test:9092/path"],
                "security": {"mode": "tls"}
            }
        }
    });

    // Act
    let error = KafkaMessagingSettings::from_value(value).expect_err("malformed bootstrap");

    // Assert
    assert_eq!(error.code, "MESSAGING_CONFIG_INVALID");
}

#[tokio::test]
async fn dns_bootstrap_is_authorized_and_pinned_without_replacing_tls_hostname() {
    // Arrange
    let mut policy = EgressPolicy {
        allow_private_networks: true,
        ..EgressPolicy::default()
    };
    policy
        .allowed_origins
        .insert(OriginRule::new("kafka", "kafka.example.test", Some(9092)));
    let egress = Arc::new(PolicyEgressAuthorizer::new(
        policy,
        DnsResolver("203.0.113.42".parse().expect("fixture address")),
    ));
    let provider = KafkaMessagingProvider::configured(
        json!({
            "bindings": {
                "orders": {
                    "bootstrapServers": ["kafka.example.test:9092"],
                    "security": {"mode": "tls"}
                }
            }
        }),
        Arc::new(HandleSecrets(Arc::new(AtomicUsize::new(0)))),
        egress,
        None,
    )
    .expect("DNS TLS binding");
    let binding = provider.settings.bindings.get("orders").expect("binding");
    let context = KafkaClientContext::default();

    // Act
    let config = provider
        .client_config(binding, provider.egress.as_ref(), &context)
        .await
        .expect("authorized client config");

    // Assert
    assert_eq!(
        config.get("bootstrap.servers"),
        Some("kafka.example.test:9092")
    );
    assert_eq!(
        context.resolve_addresses("KAFKA.EXAMPLE.TEST", "9092"),
        Some(vec!["203.0.113.42".parse().expect("fixture address")])
    );
    assert_eq!(
        context.resolve_addresses("unapproved.example.test", "9092"),
        Some(Vec::new())
    );
    assert_eq!(
        context.resolve_addresses("kafka.example.test", "invalid"),
        Some(Vec::new())
    );
}

fn broker_egress(address: &str) -> PolicyEgressAuthorizer<IpResolver> {
    let mut policy = EgressPolicy {
        allow_private_networks: true,
        ..EgressPolicy::default()
    };
    policy
        .allowed_origins
        .insert(OriginRule::new("kafka", address, Some(9092)));
    PolicyEgressAuthorizer::new(policy, IpResolver)
}

/// Answers like a cluster that only an advertised broker can describe.
async fn metadata_from_advertised_broker(context: KafkaClientContext, address: &str) -> IpAddr {
    loop {
        let resolved = context.resolve_addresses(address, "9092");
        if let Some(address) = resolved.and_then(|addresses| addresses.first().copied()) {
            return address;
        }
        yield_now().await;
    }
}

#[tokio::test]
async fn an_advertised_broker_is_authorized_while_the_metadata_request_waits_for_it() {
    // Arrange
    let egress = broker_egress("203.0.113.7");
    let context = KafkaClientContext::default();
    let metadata = metadata_from_advertised_broker(context.clone(), "203.0.113.7");

    // Act
    let address = TimeTimeout(
        Duration::from_secs(5),
        KafkaMessagingProvider::authorize_requested_until(&egress, &context, metadata),
    )
    .await
    .expect("the request finishes")
    .expect("authorized broker");

    // Assert
    assert_eq!(address.to_string(), "203.0.113.7");
}

#[tokio::test]
async fn an_advertised_broker_outside_the_egress_policy_fails_the_metadata_request() {
    // Arrange
    let egress = broker_egress("203.0.113.7");
    let context = KafkaClientContext::default();
    let metadata = metadata_from_advertised_broker(context.clone(), "203.0.113.8");

    // Act
    let error = TimeTimeout(
        Duration::from_secs(5),
        KafkaMessagingProvider::authorize_requested_until(&egress, &context, metadata),
    )
    .await
    .expect("the request finishes")
    .expect_err("denied broker");

    // Assert
    assert_eq!(error.code, KafkaMessagingError::egress().code);
    assert_eq!(
        context.resolve_addresses("203.0.113.8", "9092"),
        Some(Vec::new())
    );
}

struct ResolveRecorder {
    inner: KafkaClientContext,
    requested: Arc<StdMutex<Vec<String>>>,
}

impl ClientContext for ResolveRecorder {
    fn resolve_addresses(&self, node: &str, service: &str) -> Option<Vec<IpAddr>> {
        self.requested
            .lock()
            .expect("recorder lock")
            .push(node.to_owned());
        self.inner.resolve_addresses(node, service)
    }
}

#[tokio::test]
async fn dns_bootstrap_resolution_reaches_librdkafka_through_the_authorized_context() {
    // Arrange
    let mut policy = EgressPolicy {
        allow_private_networks: true,
        ..EgressPolicy::default()
    };
    policy
        .allowed_origins
        .insert(OriginRule::new("kafka", "kafka.example.test", Some(59092)));
    let egress = Arc::new(PolicyEgressAuthorizer::new(
        policy,
        DnsResolver("127.0.0.1".parse().expect("fixture address")),
    ));
    let provider = KafkaMessagingProvider::configured(
        json!({
            "bindings": {
                "orders": {
                    "bootstrapServers": ["kafka.example.test:59092"],
                    "security": {"mode": "tls"}
                }
            }
        }),
        Arc::new(HandleSecrets(Arc::new(AtomicUsize::new(0)))),
        egress,
        None,
    )
    .expect("DNS TLS binding");
    let binding = provider.settings.bindings.get("orders").expect("binding");
    let inner = KafkaClientContext::default();
    let requested = Arc::new(StdMutex::new(Vec::new()));
    let recorder = ResolveRecorder {
        inner: inner.clone(),
        requested: Arc::clone(&requested),
    };
    let config = provider
        .client_config(binding, provider.egress.as_ref(), &inner)
        .await
        .expect("authorized client config");

    // Act
    let _producer: FutureProducer<ResolveRecorder> = config
        .create_with_context(recorder)
        .expect("producer with recording context");
    let deadline = TimeInstant::now() + Duration::from_secs(10);
    while requested.lock().expect("recorder lock").is_empty() && TimeInstant::now() < deadline {
        TimeSleep(Duration::from_millis(20)).await;
    }

    // Assert
    assert!(
        requested
            .lock()
            .expect("recorder lock")
            .iter()
            .any(|node| node == "kafka.example.test")
    );
}

#[tokio::test]
async fn dns_bootstrap_is_rejected_when_egress_denies_a_resolved_address() {
    // Arrange
    let mut policy = EgressPolicy::default();
    policy
        .allowed_origins
        .insert(OriginRule::new("kafka", "kafka.example.test", Some(9092)));
    let egress = Arc::new(PolicyEgressAuthorizer::new(
        policy,
        DnsResolver("127.0.0.1".parse().expect("fixture address")),
    ));
    let provider = KafkaMessagingProvider::configured(
        json!({
            "bindings": {
                "orders": {
                    "bootstrapServers": ["kafka.example.test:9092"],
                    "security": {"mode": "tls"}
                }
            }
        }),
        Arc::new(HandleSecrets(Arc::new(AtomicUsize::new(0)))),
        egress,
        None,
    )
    .expect("DNS TLS binding");
    let binding = provider.settings.bindings.get("orders").expect("binding");

    // Act
    let error = provider
        .client_config(
            binding,
            provider.egress.as_ref(),
            &KafkaClientContext::default(),
        )
        .await
        .expect_err("private DNS answer is denied");

    // Assert
    assert_eq!(error.code, "FLEKTOR.EGRESS.DENIED");
}

#[test]
fn subscription_names_map_to_host_owned_topics_and_unique_consumer_groups() {
    // Arrange
    let valid = KafkaMessagingSettings::from_value(json!({
        "bindings": {
            "orders-cluster": {
                "bootstrapServers": ["127.0.0.1:9092"],
                "subscriptions": {
                    "orders-worker": {
                        "topic": "orders.created",
                        "groupId": "flektor-orders-workers"
                    }
                }
            }
        }
    }));
    let duplicate_group = KafkaMessagingSettings::from_value(json!({
        "bindings": {
            "orders-cluster": {
                "bootstrapServers": ["127.0.0.1:9092"],
                "subscriptions": {
                    "orders-worker": {
                        "topic": "orders.created",
                        "groupId": "flektor-orders-workers"
                    },
                    "orders-audit": {
                        "topic": "orders.audit",
                        "groupId": "flektor-orders-workers"
                    }
                }
            }
        }
    }));

    // Act
    let mapping = valid.as_ref().expect("subscription mapping").bindings["orders-cluster"]
        .subscriptions
        .get("orders-worker");

    // Assert
    assert_eq!(
        mapping.map(|item| item.topic.as_str()),
        Some("orders.created")
    );
    assert_eq!(
        mapping.map(|item| item.group_id.as_str()),
        Some("flektor-orders-workers")
    );
    assert_eq!(
        duplicate_group
            .expect_err("a group id is exclusive to one subscription")
            .code,
        "MESSAGING_CONFIG_INVALID"
    );
}

#[test]
fn subscription_mapping_rejects_invalid_topic_and_duplicate_names() {
    // Arrange
    let invalid_topic = KafkaMessagingSettings::from_value(json!({
        "bindings": {
            "orders-cluster": {
                "bootstrapServers": ["127.0.0.1:9092"],
                "subscriptions": {
                    "orders-worker": {"topic": "../escape", "groupId": "group-a"}
                }
            }
        }
    }));
    let duplicate_name = KafkaMessagingSettings::from_value(json!({
        "bindings": {
            "orders-cluster": {
                "bootstrapServers": ["127.0.0.1:9092"],
                "subscriptions": {
                    "orders-worker": {"topic": "orders.created", "groupId": "group-a"}
                }
            },
            "audit-cluster": {
                "bootstrapServers": ["127.0.0.1:9092"],
                "subscriptions": {
                    "orders-worker": {"topic": "orders.audit", "groupId": "group-b"}
                }
            }
        }
    }));

    // Act
    let topic_error = invalid_topic.expect_err("invalid topic");
    let name_error = duplicate_name.expect_err("duplicate subscription name");

    // Assert
    assert_eq!(topic_error.code, "MESSAGING_CONFIG_INVALID");
    assert_eq!(name_error.code, "MESSAGING_CONFIG_INVALID");
}

#[tokio::test]
async fn security_credentials_resolve_only_from_secret_handles() {
    // Arrange
    let resolutions = Arc::new(AtomicUsize::new(0));
    let secrets = Arc::new(HandleSecrets(Arc::clone(&resolutions)));
    let mut policy = EgressPolicy {
        allow_private_networks: true,
        ..EgressPolicy::default()
    };
    policy
        .allowed_origins
        .insert(OriginRule::new("kafka", "127.0.0.1", Some(9092)));
    let egress = Arc::new(PolicyEgressAuthorizer::new(policy, IpResolver));
    let provider = KafkaMessagingProvider::configured(
        json!({
            "bindings": {
                "orders": {
                    "bootstrapServers": ["127.0.0.1:9092"],
                    "security": {
                        "mode": "sasl_tls",
                        "mechanism": "SCRAM_SHA256",
                        "usernameHandle": "@secret.KAFKA_USER",
                        "passwordHandle": "@secret.KAFKA_PASSWORD",
                        "caPemHandle": "@secret.KAFKA_CA"
                    }
                }
            }
        }),
        secrets,
        egress,
        None,
    )
    .expect("valid handle-backed binding");
    let binding = provider.settings.bindings.get("orders").expect("binding");

    // Act
    let result = provider
        .client_config(
            binding,
            provider.egress.as_ref(),
            &KafkaClientContext::default(),
        )
        .await;

    // Assert
    let config = result.expect("TLS/SASL client configuration");
    assert_eq!(config.get("security.protocol"), Some("sasl_ssl"));
    assert_eq!(
        config.get("ssl.endpoint.identification.algorithm"),
        Some("https")
    );
    assert_eq!(config.get("sasl.mechanism"), Some("SCRAM-SHA-256"));
    assert!(config.get("sasl.username").is_some());
    assert!(config.get("sasl.password").is_some());
    assert!(config.get("ssl.ca.pem").is_some());
    assert_eq!(resolutions.load(Ordering::Relaxed), 3);
}

#[tokio::test]
async fn tls_client_config_resolves_the_ca_only_from_a_secret_handle() {
    // Arrange
    let resolutions = Arc::new(AtomicUsize::new(0));
    let secrets = Arc::new(HandleSecrets(Arc::clone(&resolutions)));
    let mut policy = EgressPolicy {
        allow_private_networks: true,
        ..EgressPolicy::default()
    };
    policy
        .allowed_origins
        .insert(OriginRule::new("kafka", "127.0.0.1", Some(9092)));
    let egress = Arc::new(PolicyEgressAuthorizer::new(policy, IpResolver));
    let provider = KafkaMessagingProvider::configured(
        json!({
            "bindings": {
                "orders": {
                    "bootstrapServers": ["127.0.0.1:9092"],
                    "security": {
                        "mode": "tls",
                        "caPemHandle": "@secret.KAFKA_CA"
                    }
                }
            }
        }),
        secrets,
        egress,
        None,
    )
    .expect("TLS binding");
    let binding = provider.settings.bindings.get("orders").expect("binding");

    // Act
    let config = provider
        .client_config(
            binding,
            provider.egress.as_ref(),
            &KafkaClientContext::default(),
        )
        .await
        .expect("TLS client configuration");

    // Assert
    assert_eq!(config.get("security.protocol"), Some("ssl"));
    assert_eq!(
        config.get("ssl.endpoint.identification.algorithm"),
        Some("https")
    );
    assert!(config.get("ssl.ca.pem").is_some());
    assert_eq!(resolutions.load(Ordering::Relaxed), 1);
}

#[test]
fn request_rejects_reserved_headers_and_invalid_topics() {
    // Arrange
    let mut request: PublishRequest = serde_json::from_value(json!({
        "resource":"orders", "destination":"orders.created", "headers":{},
        "payload":{"kind":"inline","value":{"id":1}},
        "effect_key":format!("fx:v1:{}", "a".repeat(52))
    }))
    .expect("request");

    // Act
    let valid = request.validate();
    assert!(request.validate().is_ok());
    request.headers.insert("flektor-custom".into(), "x".into());
    let reserved_header = request.validate();
    request.headers.clear();
    request.destination = "../escape".into();
    let invalid_topic = request.validate();

    // Assert
    assert!(valid.is_ok());
    assert!(reserved_header.is_err());
    assert!(invalid_topic.is_err());
}

#[test]
fn effect_key_requires_base32_identity() {
    // Arrange
    let valid = format!("fx:v1:{}", "a".repeat(52));
    let invalid = format!("fx:v1:{}", "0".repeat(52));

    // Act
    let accepts_valid = PublishRequest::valid_effect_key(&valid);
    let accepts_invalid = PublishRequest::valid_effect_key(&invalid);

    // Assert
    assert!(accepts_valid);
    assert!(!accepts_invalid);
}

#[test]
fn messaging_capabilities_match_the_versioned_catalog() {
    // Arrange
    let catalog = capability_catalog().expect("capability catalog");
    let descriptor = catalog
        .capability(CAPABILITY)
        .expect("messaging publish descriptor");
    let fixture: Value = serde_json::from_str(include_str!(
        "../../tests/fixtures/capability-messaging-publish.response.json"
    ))
    .expect("receipt fixture");

    // Act
    let fixture_receipt = &fixture["capabilityResponse"];
    let output_receipt = &fixture["operatorOutput"];

    // Assert
    assert_eq!(catalog.capabilities.len(), 4);
    assert_eq!(
        descriptor.request_schema_digest,
        MESSAGING_PUBLISH_REQUEST_SCHEMA_DIGEST
    );
    assert_eq!(
        descriptor.response_schema_digest,
        MESSAGING_PUBLISH_RESPONSE_SCHEMA_DIGEST
    );
    let publish_batch = catalog
        .capability(PUBLISH_BATCH_CAPABILITY)
        .expect("messaging batch publish descriptor");
    assert_eq!(
        publish_batch.request_schema_digest,
        MESSAGING_PUBLISH_BATCH_REQUEST_SCHEMA_DIGEST
    );
    assert_eq!(
        publish_batch.response_schema_digest,
        MESSAGING_PUBLISH_BATCH_RESPONSE_SCHEMA_DIGEST
    );
    let consume = catalog
        .capability(CONSUME_CAPABILITY)
        .expect("messaging consume descriptor");
    assert_eq!(
        consume.request_schema_digest,
        MESSAGING_CONSUME_REQUEST_SCHEMA_DIGEST
    );
    assert_eq!(
        consume.response_schema_digest,
        MESSAGING_CONSUME_RESPONSE_SCHEMA_DIGEST
    );
    let ack = catalog
        .capability(ACK_CAPABILITY)
        .expect("messaging ACK descriptor");
    assert_eq!(
        ack.request_schema_digest,
        MESSAGING_ACK_REQUEST_SCHEMA_DIGEST
    );
    assert_eq!(
        ack.response_schema_digest,
        MESSAGING_ACK_RESPONSE_SCHEMA_DIGEST
    );
    assert_eq!(fixture_receipt, output_receipt);
    assert_eq!(fixture_receipt["topic"], "orders.created");
    assert_eq!(
        fixture_receipt["effectKey"],
        format!("fx:v1:{}", "a".repeat(52))
    );
}

#[test]
fn inline_payload_size_stops_at_the_binding_limit() {
    // Arrange
    let payload = json!({"value": "x".repeat(1024)});

    // Act
    let error =
        KafkaMessagingProvider::inline_payload_size(&payload, 32).expect_err("oversized payload");

    // Assert
    assert_eq!(error.code, "MESSAGING_PAYLOAD_TOO_LARGE");
}

#[tokio::test]
async fn artifact_payload_is_streamed_and_checked_against_its_digest() {
    // Arrange
    let payload = b"order-event".to_vec();
    let digest = format!("sha256:{}", hex::encode(Sha256::digest(&payload)));
    let artifacts = Arc::new(ReadableArtifacts {
        chunks: vec![payload.clone()],
    });
    let provider = KafkaMessagingProvider::configured(
        json!({
            "bindings": {
                "orders": {"bootstrapServers": ["127.0.0.1:9092"]}
            }
        }),
        Arc::new(HandleSecrets(Arc::new(AtomicUsize::new(0)))),
        Arc::new(PolicyEgressAuthorizer::new(
            EgressPolicy::default(),
            IpResolver,
        )),
        Some(artifacts),
    )
    .expect("provider with artifact store");
    let artifact = PayloadRef::Artifact {
        reference: "artifact://orders/one".into(),
        digest,
        size_bytes: payload.len() as u64,
        media_type: None,
    };

    // Act
    let result = provider.payload_bytes(&artifact, 128).await;

    // Assert
    assert_eq!(result.expect("verified artifact bytes"), payload);
}

#[tokio::test]
async fn large_consumed_payloads_are_uploaded_as_digest_bound_artifacts() {
    // Arrange
    let payload = vec![b'x'; INLINE_MAX_BYTES + 1];
    let uploaded = Arc::new(StdMutex::new(Vec::new()));
    let artifacts = Arc::new(WritableArtifacts {
        uploaded: Arc::clone(&uploaded),
    });
    let provider = KafkaMessagingProvider::configured(
        json!({
            "bindings": {
                "orders": {"bootstrapServers": ["127.0.0.1:9092"]}
            }
        }),
        Arc::new(HandleSecrets(Arc::new(AtomicUsize::new(0)))),
        Arc::new(PolicyEgressAuthorizer::new(
            EgressPolicy::default(),
            IpResolver,
        )),
        Some(artifacts),
    )
    .expect("provider with upload artifact store");

    // Act
    let result = provider
        .message_payload(&payload, payload.len())
        .await
        .expect("large consume payload artifact");

    // Assert
    let PayloadRef::Artifact {
        digest,
        size_bytes,
        media_type,
        ..
    } = result
    else {
        panic!("large payload must be an artifact");
    };
    assert_eq!(
        digest,
        format!("sha256:{}", hex::encode(Sha256::digest(&payload)))
    );
    assert_eq!(size_bytes, payload.len() as u64);
    assert_eq!(media_type.as_deref(), Some("application/octet-stream"));
    assert_eq!(*uploaded.lock().expect("uploaded bytes"), payload);
}

#[tokio::test]
async fn artifact_payload_rejects_a_digest_mismatch() {
    // Arrange
    let provider = KafkaMessagingProvider::configured(
        json!({
            "bindings": {
                "orders": {"bootstrapServers": ["127.0.0.1:9092"]}
            }
        }),
        Arc::new(HandleSecrets(Arc::new(AtomicUsize::new(0)))),
        Arc::new(PolicyEgressAuthorizer::new(
            EgressPolicy::default(),
            IpResolver,
        )),
        Some(Arc::new(ReadableArtifacts {
            chunks: vec![b"different-event".to_vec()],
        })),
    )
    .expect("provider with artifact store");
    let artifact = PayloadRef::Artifact {
        reference: "artifact://orders/one".into(),
        digest: format!("sha256:{}", "0".repeat(64)),
        size_bytes: 15,
        media_type: None,
    };

    // Act
    let error = provider
        .payload_bytes(&artifact, 128)
        .await
        .expect_err("digest mismatch");

    // Assert
    assert_eq!(error.code, "MESSAGING_PAYLOAD_INTEGRITY");
}

#[test]
fn producer_capacity_exhaustion_is_retryable_backpressure() {
    // Arrange
    let capacity = Arc::new(Semaphore::new(1));
    let held = capacity
        .clone()
        .try_acquire_owned()
        .expect("initial producer slot");

    // Act
    let result = capacity.try_acquire_owned();
    let error = KafkaMessagingError::backpressure();

    // Assert
    assert!(result.is_err());
    assert_eq!(error.code, "MESSAGING_BACKPRESSURE");
    assert!(error.retryable());
    drop(held);
}

#[test]
fn broker_errors_keep_distinct_retry_and_uncertainty_classes() {
    // Arrange
    let queue_full = KafkaError::MessageProduction(RDKafkaErrorCode::QueueFull);
    let missing_topic = KafkaError::MessageProduction(RDKafkaErrorCode::UnknownTopicOrPartition);
    let oversized = KafkaError::MessageProduction(RDKafkaErrorCode::MessageSizeTooLarge);
    let timeout = KafkaError::MessageProduction(RDKafkaErrorCode::MessageTimedOut);
    let broker_down = KafkaError::MetadataFetch(RDKafkaErrorCode::BrokerTransportFailure);
    let effect_key = format!("fx:v1:{}", "a".repeat(52));

    // Act
    let backpressure = KafkaMessagingError::map_enqueue(&queue_full);
    let not_found = KafkaMessagingError::map_delivery(&missing_topic, &effect_key);
    let uncertain = KafkaMessagingError::map_delivery(&timeout, &effect_key);
    let payload_too_large = KafkaMessagingError::map_delivery(&oversized, &effect_key);
    let unavailable = KafkaMessagingError::map_connect(&broker_down);

    // Assert
    assert_eq!(backpressure.code, "MESSAGING_BACKPRESSURE");
    assert!(backpressure.retryable());
    assert_eq!(not_found.code, "MESSAGING_DESTINATION_NOT_FOUND");
    assert!(!not_found.retryable());
    assert_eq!(payload_too_large.code, "MESSAGING_PAYLOAD_TOO_LARGE");
    assert_eq!(uncertain.code, "MESSAGING_OUTCOME_UNCERTAIN");
    assert!(!uncertain.retryable());
    assert_eq!(uncertain.details["effectKey"], effect_key);
    assert_eq!(unavailable.code, "MESSAGING_TIMEOUT");
    assert!(unavailable.retryable());
}

#[test]
fn consumer_authentication_failure_is_distinct_from_broker_transport_failure() {
    // Arrange
    let authentication = KafkaError::MessageConsumption(RDKafkaErrorCode::Authentication);
    let transport = KafkaError::MessageConsumption(RDKafkaErrorCode::BrokerTransportFailure);

    // Act
    let authentication_failed = KafkaMessagingError::is_authentication_failure(&authentication);
    let transport_failed = KafkaMessagingError::is_authentication_failure(&transport);

    // Assert
    assert!(authentication_failed);
    assert!(!transport_failed);
}

#[test]
fn broker_acl_and_authentication_failures_are_typed() {
    // Arrange
    let acl = KafkaError::MessageProduction(RDKafkaErrorCode::TopicAuthorizationFailed);
    let authentication = KafkaError::MessageProduction(RDKafkaErrorCode::SaslAuthenticationFailed);

    // Act
    let denied = KafkaMessagingError::map_delivery(&acl, "fx:v1:identity");
    let rejected = KafkaMessagingError::map_delivery(&authentication, "fx:v1:identity");

    // Assert
    assert_eq!(denied.code, "MESSAGING_AUTHORIZATION_DENIED");
    assert_eq!(rejected.code, "MESSAGING_AUTH_FAILED");
}

#[test]
fn consumer_errors_preserve_authorization_rebalance_lease_and_uncertain_classes() {
    // Arrange
    let group_acl = KafkaError::ConsumerCommit(RDKafkaErrorCode::GroupAuthorizationFailed);
    let rebalance = KafkaError::Rebalance(RDKafkaErrorCode::IllegalGeneration);

    // Act
    let denied = KafkaMessagingError::map_commit(&group_acl);
    let moved = KafkaMessagingError::map_consume(rebalance);
    let expired = KafkaMessagingError::map_lease(LeaseError::Expired);
    let unknown = KafkaMessagingError::map_lease(LeaseError::Unknown);
    let uncertain = KafkaMessagingError::uncertain_ack();

    // Assert
    assert_eq!(denied.code, "MESSAGING_AUTHORIZATION_DENIED");
    assert_eq!(moved.code, "MESSAGING_REBALANCED");
    assert_eq!(expired.code, "MESSAGING_LEASE_EXPIRED");
    assert_eq!(unknown.code, "MESSAGING_LEASE_UNKNOWN");
    assert_eq!(uncertain.code, "MESSAGING_OUTCOME_UNCERTAIN");
}

#[test]
fn mapped_provider_diagnostics_pass_the_redaction_probe() {
    // Arrange
    let errors = [
        KafkaMessagingError::auth(),
        KafkaMessagingError::authorization(),
        KafkaMessagingError::destination_not_found(),
        KafkaMessagingError::payload_too_large(),
        KafkaMessagingError::timeout(),
        KafkaMessagingError::operator(
            "MESSAGING_CANCELLED",
            "Kafka operation was cancelled",
            ConnectorErrorKind::Cancelled,
        ),
        KafkaMessagingError::lease_expired(),
        KafkaMessagingError::lease_unknown(),
        KafkaMessagingError::rebalanced(),
        KafkaMessagingError::uncertain_ack(),
    ];
    let secret_probe = RedactionProbe::new("KAFKA_SECRET_SENTINEL");
    let payload_probe = RedactionProbe::new("MESSAGE_PAYLOAD_SENTINEL");

    // Act
    let diagnostics = errors
        .iter()
        .map(|error| format!("{error} | {error:?}"))
        .collect::<Vec<_>>();

    // Assert
    for diagnostic in diagnostics {
        assert!(!secret_probe.detects_leak(&diagnostic));
        assert!(!payload_probe.detects_leak(&diagnostic));
    }
}

#[tokio::test]
async fn a_receipt_from_a_previous_provider_process_is_unknown() {
    // Arrange
    let provider = KafkaMessagingProvider::configured(
        json!({
            "bindings": {
                "orders": {"bootstrapServers": ["127.0.0.1:9092"]}
            }
        }),
        Arc::new(HandleSecrets(Arc::new(AtomicUsize::new(0)))),
        Arc::new(PolicyEgressAuthorizer::new(
            EgressPolicy::default(),
            IpResolver,
        )),
        None,
    )
    .expect("provider configuration");

    // Act
    let error = match provider
        .session_for_receipt("previous-process:previous-session:receipt")
        .await
    {
        Ok(_) => panic!("previous process receipt must not resolve to a session"),
        Err(error) => error,
    };

    // Assert
    assert_eq!(error.code, "MESSAGING_LEASE_UNKNOWN");
}

#[tokio::test]
async fn mass_cancellation_keeps_delivery_capacity_until_broker_completion() {
    // Arrange
    let in_flight = Arc::new(Semaphore::new(MAX_IN_FLIGHT));
    let queued_bytes = Arc::new(Semaphore::new(MAX_IN_FLIGHT));
    let mut completions = Vec::with_capacity(MAX_IN_FLIGHT);
    for _ in 0..MAX_IN_FLIGHT {
        let in_flight_permit = in_flight
            .clone()
            .acquire_owned()
            .await
            .expect("in-flight permit");
        let byte_permit = queued_bytes
            .clone()
            .acquire_owned()
            .await
            .expect("byte permit");
        let (complete, delivery) = SyncOneshotChannel();
        let waiter = ProducerPool::supervise_delivery(
            async move {
                let _ = delivery.await;
            },
            None,
            in_flight_permit,
            byte_permit,
        );
        drop(waiter);
        completions.push(complete);
    }

    // Act
    assert_eq!(in_flight.available_permits(), 0);
    assert_eq!(queued_bytes.available_permits(), 0);
    for complete in completions {
        complete
            .send(())
            .expect("supervised delivery is still pending");
    }
    let in_flight_recovered = in_flight
        .clone()
        .acquire_many_owned(MAX_IN_FLIGHT as u32)
        .await
        .expect("all in-flight permits returned");
    let bytes_recovered = queued_bytes
        .clone()
        .acquire_many_owned(MAX_IN_FLIGHT as u32)
        .await
        .expect("all queued-byte permits returned");

    // Assert
    assert_eq!(in_flight.available_permits(), 0);
    assert_eq!(queued_bytes.available_permits(), 0);
    drop(in_flight_recovered);
    drop(bytes_recovered);
}
