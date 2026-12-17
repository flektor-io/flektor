#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use quick_xml::de::from_str as DeFromStr;
#[cfg(feature = "messaging-sqs")]
use std::collections::BTreeMap;
use std::env::var;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;

use async_trait::async_trait;
use flektor_connector_messaging_provider::KafkaMessagingProvider;
use flektor_contracts::ports::{
    EgressError, EgressPolicy, EgressResolver, OriginRule, PolicyEgressAuthorizer,
};
use flektor_hosting_testkit::RedactionProbe;
#[cfg(feature = "messaging-sqs")]
use flektor_plugin_sdk::sha256_hex;
use flektor_plugin_sdk::{CapabilityInvoker, OperatorError, SecretHandleResolver};
#[allow(
    deprecated,
    reason = "Use the established ring provider for test HTTP clients when feature unification makes provider inference ambiguous."
)]
use rustls::crypto::ring::default_provider as CryptoRingDefaultProvider;
use serde_json::json;
use testcontainers_modules::{
    kafka::apache::{KAFKA_PORT, Kafka},
    testcontainers::{ImageExt, runners::AsyncRunner},
};

#[cfg(feature = "messaging-sqs")]
use chrono::Utc;
#[cfg(feature = "messaging-amqp")]
use flektor_connector_messaging_provider::AmqpMessagingProvider;
#[cfg(feature = "messaging-sqs")]
use flektor_connector_messaging_provider::SqsMessagingProvider;
#[cfg(feature = "messaging-sqs")]
use flektor_plugin_sdk::sign_aws_sigv4;
#[cfg(feature = "messaging-amqp")]
use lapin::{Connection, ConnectionProperties, options::QueueDeclareOptions, types::FieldTable};
#[cfg(feature = "messaging-sqs")]
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, HeaderMap, HeaderValue};
#[cfg(feature = "messaging-sqs")]
use serde::Deserialize;
#[cfg(feature = "messaging-sqs")]
use testcontainers_modules::elasticmq::ElasticMq;
#[cfg(feature = "messaging-sqs")]
use testcontainers_modules::localstack::LocalStack;
#[cfg(feature = "messaging-amqp")]
use testcontainers_modules::rabbitmq::RabbitMq;
#[cfg(feature = "messaging-amqp")]
use tokio_executor_trait::Tokio as TokioExecutor;
#[cfg(feature = "messaging-amqp")]
use tokio_reactor_trait::Tokio as TokioReactor;
#[cfg(feature = "messaging-sqs")]
use url::Url;

const CONSUME_CAPABILITY: &str = "flektor.messaging.consume.v1";
#[cfg(any(feature = "messaging-amqp", feature = "messaging-sqs"))]
const PUBLISH_BATCH_CAPABILITY: &str = "flektor.messaging.publish_batch.v1";
#[cfg(any(feature = "messaging-amqp", feature = "messaging-sqs"))]
const ACK_CAPABILITY: &str = "flektor.messaging.ack.v1";

#[expect(
    deprecated,
    reason = "Select ring explicitly because workspace reqwest uses rustls-no-provider."
)]
fn initialize_test_crypto_provider() {
    let _ = CryptoRingDefaultProvider().install_default();
}

struct KafkaSaslTestSecrets;

impl SecretHandleResolver for KafkaSaslTestSecrets {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        match handle {
            "@secret.KAFKA_USER" => Ok(b"unrecognized-user".to_vec()),
            "@secret.KAFKA_PASSWORD" => Ok(b"incorrect-password".to_vec()),
            "@secret.KAFKA_CA" => Ok(include_bytes!("fixtures/kafka-auth/ca-cert.pem").to_vec()),
            _ => Err(OperatorError::new(
                "test.secret_not_configured",
                "the Kafka authentication fixture secret is not configured",
            )),
        }
    }
}

#[cfg(any(feature = "messaging-amqp", feature = "messaging-sqs"))]
struct ProviderTestSecrets;

#[cfg(any(feature = "messaging-amqp", feature = "messaging-sqs"))]
impl SecretHandleResolver for ProviderTestSecrets {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        match handle {
            "@secret.AMQP_USER" => Ok(b"flektor-test".to_vec()),
            "@secret.AMQP_PASSWORD" => Ok(b"flektor-test-password".to_vec()),
            "@secret.SQS_ACCESS_KEY" => Ok(b"test-access-key".to_vec()),
            "@secret.SQS_SECRET_KEY" => Ok(b"test-secret-key".to_vec()),
            "@secret.S3_ACCESS" => Ok(b"test-access-key".to_vec()),
            "@secret.S3_SECRET" => Ok(b"test-secret-key".to_vec()),
            _ => Err(OperatorError::new(
                "test.secret_not_configured",
                "the messaging promotion fixture secret is not configured",
            )),
        }
    }
}

struct LoopbackResolver;

#[async_trait]
impl EgressResolver for LoopbackResolver {
    async fn resolve(&self, host: &str, _port: u16) -> Result<Vec<IpAddr>, EgressError> {
        if host == "127.0.0.1" {
            Ok(vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        } else {
            Err(EgressError::MissingHost)
        }
    }
}

#[tokio::test]
async fn kafka_authentication_denial_is_typed_and_redacted_by_the_promotion_kit() {
    // Arrange
    if var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!(
            "SKIP Kafka promotion conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return;
    }
    let kafka = Kafka::default()
        .with_copy_to(
            "/tmp/flektor-messaging-promotion-keystore.p12",
            include_bytes!("fixtures/kafka-auth/server-keystore.p12").to_vec(),
        )
        .with_env_var(
            "KAFKA_LISTENER_SECURITY_PROTOCOL_MAP",
            "PLAINTEXT:SASL_SSL,BROKER:PLAINTEXT,CONTROLLER:PLAINTEXT",
        )
        .with_env_var("KAFKA_SASL_ENABLED_MECHANISMS", "PLAIN")
        .with_env_var(
            "KAFKA_LISTENER_NAME_PLAINTEXT_PLAIN_SASL_JAAS_CONFIG",
            r#"org.apache.kafka.common.security.plain.PlainLoginModule required user_flektor="correct-password";"#,
        )
        .with_env_var("KAFKA_LISTENER_NAME_PLAINTEXT_SSL_KEYSTORE_TYPE", "PKCS12")
        .with_env_var(
            "KAFKA_LISTENER_NAME_PLAINTEXT_SSL_KEYSTORE_LOCATION",
            "/tmp/flektor-messaging-promotion-keystore.p12",
        )
        .with_env_var(
            "KAFKA_LISTENER_NAME_PLAINTEXT_SSL_KEYSTORE_PASSWORD",
            "flektor-test-only",
        )
        .start()
        .await
        .expect("start SASL/TLS Kafka promotion fixture");
    let port = kafka
        .get_host_port_ipv4(KAFKA_PORT)
        .await
        .expect("mapped Kafka port");
    let bootstrap = format!("127.0.0.1:{port}");
    let mut policy = EgressPolicy {
        allow_private_networks: true,
        ..EgressPolicy::default()
    };
    policy
        .allowed_origins
        .insert(OriginRule::new("kafka", "127.0.0.1", Some(port)));
    let provider = KafkaMessagingProvider::configured(
        json!({
            "bindings": {
                "orders": {
                    "bootstrapServers": [bootstrap],
                    "security": {
                        "mode": "sasl_tls",
                        "mechanism": "PLAIN",
                        "usernameHandle": "@secret.KAFKA_USER",
                        "passwordHandle": "@secret.KAFKA_PASSWORD",
                        "caPemHandle": "@secret.KAFKA_CA"
                    },
                    "subscriptions": {
                        "orders-worker": {
                            "topic": "flektor.messaging.promotion-auth-denied",
                            "groupId": "flektor-messaging-promotion-auth-denied"
                        }
                    },
                    "maxBytes": 65536,
                    "maxConsumeBytes": 65536,
                    "maxInFlight": 1,
                    "maxInFlightBytes": 131072,
                    "deliveryTimeoutMs": 3000
                }
            }
        }),
        Arc::new(KafkaSaslTestSecrets),
        Arc::new(PolicyEgressAuthorizer::new(policy, LoopbackResolver)),
        None,
    )
    .expect("configure SASL/TLS Kafka provider");
    let probe = RedactionProbe::new(["unrecognized-user", "incorrect-password"]);

    // Act
    let error = CapabilityInvoker::invoke(
        &provider,
        CONSUME_CAPABILITY,
        json!({
            "subscription": "orders-worker",
            "max_messages": 1,
            "max_bytes": 1024,
            "max_wait_ms": 1000,
            "lease_ms": 1000,
            "ack_mode": "explicit"
        }),
    )
    .await
    .expect_err("Kafka rejects an unrecognized SASL user");
    let redaction = probe.assert_absent(&error);

    // Assert
    assert_eq!(error.code, "MESSAGING_AUTH_FAILED");
    assert!(redaction.is_ok());
}

#[cfg(feature = "messaging-amqp")]
#[tokio::test]
async fn amqp_batch_publish_returns_confirmed_receipts_and_acks_consumed_messages() {
    if var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!(
            "SKIP AMQP promotion conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return;
    }
    let localstack = LocalStack::default()
        .with_tag("3.8.1")
        .with_env_var("SERVICES", "s3")
        .start()
        .await
        .expect("start LocalStack S3");
    let object_port = localstack
        .get_host_port_ipv4(4566)
        .await
        .expect("mapped LocalStack port");
    let object_endpoint = format!("http://127.0.0.1:{object_port}");
    create_localstack_bucket(&object_endpoint, "flektor-messaging-claims").await;
    let rabbit = RabbitMq::default()
        .with_env_var("RABBITMQ_DEFAULT_USER", "flektor-test")
        .with_env_var("RABBITMQ_DEFAULT_PASS", "flektor-test-password")
        .start()
        .await
        .expect("start RabbitMQ");
    let port = rabbit
        .get_host_port_ipv4(5672)
        .await
        .expect("mapped RabbitMQ port");
    let queue = "flektor.messaging.promotion";
    let direct = Connection::connect(
        &format!("amqp://flektor-test:flektor-test-password@127.0.0.1:{port}/%2f"),
        ConnectionProperties::default()
            .with_executor(TokioExecutor::current())
            .with_reactor(TokioReactor::current()),
    )
    .await
    .expect("connect to RabbitMQ for queue setup");
    direct
        .create_channel()
        .await
        .expect("create RabbitMQ setup channel")
        .queue_declare(queue, QueueDeclareOptions::default(), FieldTable::default())
        .await
        .expect("declare promotion queue");

    let mut policy = EgressPolicy {
        allow_private_networks: true,
        ..EgressPolicy::default()
    };
    policy
        .allowed_origins
        .insert(OriginRule::new("amqp", "127.0.0.1", Some(port)));
    policy
        .allowed_origins
        .insert(OriginRule::new("http", "127.0.0.1", Some(object_port)));
    let provider = AmqpMessagingProvider::configured(
        json!({
            "bindings": {
                "orders": {
                    "endpoint": format!("amqp://127.0.0.1:{port}/%2f"),
                    "usernameHandle": "@secret.AMQP_USER",
                    "passwordHandle": "@secret.AMQP_PASSWORD",
                    "subscriptions": {"orders-worker": {"queue": queue}},
                    "claimChecks": {
                        "flektor.messaging.promotion": {
                            "thresholdBytes": 8,
                            "store": {
                                "bucket": "flektor-messaging-claims",
                                "keyPrefix": "claims",
                                "endpoint": object_endpoint,
                                "region": "us-east-1",
                                "awsCredentials": {
                                    "accessKeyIdHandle": "@secret.S3_ACCESS",
                                    "secretAccessKeyHandle": "@secret.S3_SECRET"
                                }
                            }
                        }
                    },
                    "maxBytes": 65536,
                    "maxInFlight": 8,
                    "timeoutMs": 10000
                }
            }
        }),
        Arc::new(ProviderTestSecrets),
        Arc::new(PolicyEgressAuthorizer::new(policy, LoopbackResolver)),
        None,
    )
    .expect("configure AMQP provider");

    let published = CapabilityInvoker::invoke(
        &provider,
        PUBLISH_BATCH_CAPABILITY,
        json!({
            "resource": "orders",
            "messages": [
                {
                    "destination": queue,
                    "headers": {"source": "promotion"},
                    "payload": {"kind": "inline", "value": {"id": 1, "snapshot": "large-decision-payload"}},
                    "effect_key": "fx:v1:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                },
                {
                    "destination": queue,
                    "payload": {"kind": "inline", "value": {"id": 2, "snapshot": "large-decision-payload"}},
                    "effect_key": "fx:v1:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                }
            ]
        }),
    )
    .await
    .expect("confirmed AMQP batch");
    assert_eq!(
        published["results"]
            .as_array()
            .expect("batch results")
            .len(),
        2
    );
    assert_eq!(
        published["results"][0]["receipt"]["effectKey"],
        "fx:v1:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
    );

    let consumed = CapabilityInvoker::invoke(
        &provider,
        CONSUME_CAPABILITY,
        json!({
            "subscription": "orders-worker",
            "max_messages": 2,
            "max_bytes": 4096,
            "max_wait_ms": 10000,
            "lease_ms": 30000,
            "ack_mode": "explicit"
        }),
    )
    .await
    .expect("consume AMQP batch");
    assert_eq!(consumed.as_array().expect("consumed messages").len(), 2);
    assert_eq!(consumed[0]["headers"]["source"], "promotion");
    assert_eq!(
        consumed[0]["payload"]["value"]["snapshot"],
        "large-decision-payload"
    );
    let receipts = consumed
        .as_array()
        .expect("consumed messages")
        .iter()
        .map(|message| message["receipt"].clone())
        .collect::<Vec<_>>();
    let ack = CapabilityInvoker::invoke(&provider, ACK_CAPABILITY, json!({"receipts": receipts}))
        .await
        .expect("acknowledge AMQP receipts");
    assert_eq!(ack["acknowledged"], 2);
}

#[cfg(feature = "messaging-sqs")]
#[tokio::test]
async fn sqs_batch_publish_consume_and_ack_work_with_elasticmq() {
    if var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!(
            "SKIP SQS promotion conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return;
    }
    let service = ElasticMq::default().start().await.expect("start ElasticMQ");
    let port = service
        .get_host_port_ipv4(9324)
        .await
        .expect("mapped ElasticMQ port");
    let endpoint = format!("http://127.0.0.1:{port}");
    let queue_url = create_elasticmq_queue(&endpoint, "orders").await;
    let mut policy = EgressPolicy {
        allow_private_networks: true,
        ..EgressPolicy::default()
    };
    policy
        .allowed_origins
        .insert(OriginRule::new("http", "127.0.0.1", Some(port)));
    let provider = SqsMessagingProvider::configured(
        json!({
            "bindings": {
                "orders": {
                    "endpoint": endpoint,
                    "region": "us-east-1",
                    "accessKeyIdHandle": "@secret.SQS_ACCESS_KEY",
                    "secretAccessKeyHandle": "@secret.SQS_SECRET_KEY",
                    "queues": {"orders.created": queue_url},
                    "subscriptions": {"orders-worker": "orders.created"},
                    "maxBytes": 65536,
                    "maxInFlight": 8,
                    "timeoutMs": 10000
                }
            }
        }),
        Arc::new(ProviderTestSecrets),
        Arc::new(PolicyEgressAuthorizer::new(policy, LoopbackResolver)),
        None,
    )
    .expect("configure SQS provider");

    let published = CapabilityInvoker::invoke(
        &provider,
        PUBLISH_BATCH_CAPABILITY,
        json!({
            "resource": "orders",
            "messages": [
                {
                    "destination": "orders.created",
                    "headers": {"source": "promotion"},
                    "payload": {"kind": "inline", "value": {"id": 1}},
                    "effect_key": "fx:v1:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                },
                {
                    "destination": "orders.created",
                    "payload": {"kind": "inline", "value": {"id": 2}},
                    "effect_key": "fx:v1:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
                }
            ]
        }),
    )
    .await
    .expect("publish SQS batch");
    assert_eq!(
        published["results"]
            .as_array()
            .expect("batch results")
            .len(),
        2
    );

    let consumed = CapabilityInvoker::invoke(
        &provider,
        CONSUME_CAPABILITY,
        json!({
            "subscription": "orders-worker",
            "max_messages": 2,
            "max_bytes": 4096,
            "max_wait_ms": 10000,
            "lease_ms": 30000,
            "ack_mode": "explicit"
        }),
    )
    .await
    .expect("consume SQS batch");
    assert_eq!(consumed.as_array().expect("consumed messages").len(), 2);
    assert_eq!(consumed[0]["headers"]["source"], "promotion");
    let receipts = consumed
        .as_array()
        .expect("consumed messages")
        .iter()
        .map(|message| message["receipt"].clone())
        .collect::<Vec<_>>();
    let ack = CapabilityInvoker::invoke(&provider, ACK_CAPABILITY, json!({"receipts": receipts}))
        .await
        .expect("acknowledge SQS receipts");
    assert_eq!(ack["acknowledged"], 2);
}

#[cfg(feature = "messaging-sqs")]
#[tokio::test]
async fn sqs_claim_check_round_trips_and_rejects_invalid_references_with_localstack() {
    if var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!(
            "SKIP SQS claim-check LocalStack conformance: set FLEKTOR_TEST_SERVICES=1 to run container-backed service tests"
        );
        return;
    }
    let service = match LocalStack::default()
        .with_tag("3.8.1")
        .with_env_var("SERVICES", "s3,sqs")
        .start()
        .await
    {
        Ok(service) => service,
        Err(error) => {
            eprintln!(
                "SKIP SQS claim-check LocalStack conformance: LocalStack container runtime is unavailable: {error}"
            );
            return;
        }
    };
    let port = service
        .get_host_port_ipv4(4566)
        .await
        .expect("mapped LocalStack port");
    let endpoint = format!("http://127.0.0.1:{port}");
    let bucket = "flektor-messaging-claims";
    create_localstack_bucket(&endpoint, bucket).await;

    let destinations = [
        "claim-happy",
        "claim-digest",
        "claim-missing",
        "claim-oversize",
    ];
    let mut queues = BTreeMap::new();
    let mut subscriptions = BTreeMap::new();
    let mut claim_checks = BTreeMap::new();
    for destination in destinations {
        let queue_url = create_elasticmq_queue(&endpoint, destination).await;
        queues.insert(destination.to_owned(), queue_url);
        subscriptions.insert(format!("{destination}-worker"), destination.to_owned());
        claim_checks.insert(
            destination.to_owned(),
            json!({
                "thresholdBytes": 8,
                "maxResolvedBytes": if destination == "claim-oversize" { 4 } else { 1024 },
                "store": {
                    "bucket": bucket,
                    "keyPrefix": "claims",
                    "endpoint": endpoint,
                    "region": "us-east-1",
                    "awsCredentials": {
                        "accessKeyIdHandle": "@secret.SQS_ACCESS_KEY",
                        "secretAccessKeyHandle": "@secret.SQS_SECRET_KEY"
                    }
                }
            }),
        );
    }
    let mut policy = EgressPolicy {
        allow_private_networks: true,
        ..EgressPolicy::default()
    };
    policy
        .allowed_origins
        .insert(OriginRule::new("http", "127.0.0.1", Some(port)));
    let provider = SqsMessagingProvider::configured(
        json!({
            "bindings": {
                "orders": {
                    "endpoint": endpoint,
                    "region": "us-east-1",
                    "accessKeyIdHandle": "@secret.SQS_ACCESS_KEY",
                    "secretAccessKeyHandle": "@secret.SQS_SECRET_KEY",
                    "queues": queues,
                    "subscriptions": subscriptions,
                    "claimChecks": claim_checks,
                    "maxBytes": 65536,
                    "maxInFlight": 8,
                    "timeoutMs": 10000
                }
            }
        }),
        Arc::new(ProviderTestSecrets),
        Arc::new(PolicyEgressAuthorizer::new(policy, LoopbackResolver)),
        None,
    )
    .expect("configure SQS claim-check provider");

    let expected_payload = json!({"decision": "claim-check payload exceeds the inline threshold"});
    CapabilityInvoker::invoke(
        &provider,
        "flektor.messaging.publish.v1",
        json!({
            "resource": "orders",
            "destination": "claim-happy",
            "payload": {"kind": "inline", "value": expected_payload},
            "effect_key": "fx:v1:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        }),
    )
    .await
    .expect("publish SQS claim-check payload");
    let consumed = CapabilityInvoker::invoke(
        &provider,
        CONSUME_CAPABILITY,
        json!({
            "subscription": "claim-happy-worker",
            "max_messages": 1,
            "max_bytes": 4096,
            "max_wait_ms": 10000,
            "lease_ms": 30000,
            "ack_mode": "explicit"
        }),
    )
    .await
    .expect("resolve SQS claim-check payload");
    assert_eq!(consumed[0]["payload"]["value"], expected_payload);
    assert_eq!(consumed[0]["headers"], json!({}));

    let digest_key = "claims/claim-digest/tampered";
    put_localstack_object(&endpoint, bucket, digest_key, b"tampered").await;
    send_claim_check_pointer(
        &queues["claim-digest"],
        bucket,
        digest_key,
        8,
        &sha256_hex(b"expected"),
    )
    .await;
    let digest_error = consume_claim_check_error(&provider, "claim-digest-worker").await;
    assert_eq!(digest_error.code, "FLEKTOR.MESSAGING.CLAIM_CHECK_DIGEST");

    send_claim_check_pointer(
        &queues["claim-missing"],
        bucket,
        "claims/claim-missing/not-present",
        4,
        &sha256_hex(b"gone"),
    )
    .await;
    let missing_error = consume_claim_check_error(&provider, "claim-missing-worker").await;
    assert_eq!(
        missing_error.code,
        "FLEKTOR.MESSAGING.CLAIM_CHECK_UNRESOLVED"
    );

    send_claim_check_pointer(
        &queues["claim-oversize"],
        bucket,
        "claims/claim-oversize/too-large",
        16,
        &"0".repeat(64),
    )
    .await;
    let oversize_error = consume_claim_check_error(&provider, "claim-oversize-worker").await;
    assert_eq!(
        oversize_error.code,
        "FLEKTOR.MESSAGING.CLAIM_CHECK_TOO_LARGE"
    );
}

#[cfg(feature = "messaging-sqs")]
async fn consume_claim_check_error(
    provider: &SqsMessagingProvider,
    subscription: &str,
) -> OperatorError {
    CapabilityInvoker::invoke(
        provider,
        CONSUME_CAPABILITY,
        json!({
            "subscription": subscription,
            "max_messages": 1,
            "max_bytes": 4096,
            "max_wait_ms": 10000,
            "lease_ms": 30000,
            "ack_mode": "explicit"
        }),
    )
    .await
    .expect_err("claim-check reference must be rejected")
}

#[cfg(feature = "messaging-sqs")]
async fn create_localstack_bucket(endpoint: &str, bucket: &str) {
    let url = s3_object_url(endpoint, bucket, None);
    let response = signed_s3_request(&url, "PUT", b"").await;
    assert!(
        response.status().is_success(),
        "create S3 bucket: {response:?}"
    );
}

#[cfg(feature = "messaging-sqs")]
async fn put_localstack_object(endpoint: &str, bucket: &str, key: &str, payload: &[u8]) {
    let url = s3_object_url(endpoint, bucket, Some(key));
    let response = signed_s3_request(&url, "PUT", payload).await;
    assert!(
        response.status().is_success(),
        "put S3 object: {response:?}"
    );
}

#[cfg(feature = "messaging-sqs")]
fn s3_object_url(endpoint: &str, bucket: &str, key: Option<&str>) -> Url {
    let mut url = Url::parse(endpoint).expect("LocalStack endpoint URL");
    let mut segments = url.path_segments_mut().expect("LocalStack path segments");
    segments.push(bucket);
    if let Some(key) = key {
        for segment in key.split('/') {
            segments.push(segment);
        }
    }
    drop(segments);
    url
}

#[cfg(feature = "messaging-sqs")]
async fn signed_s3_request(url: &Url, method: &str, payload: &[u8]) -> reqwest::Response {
    let host = url.host_str().expect("S3 endpoint host");
    let port = url.port().expect("mapped LocalStack port");
    let host_header = format!("{host}:{port}");
    let date = Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
    let signature = sign_aws_sigv4(
        method,
        &host_header,
        url.path(),
        "",
        "us-east-1",
        "s3",
        "test-access-key",
        "test-secret-key",
        payload,
        &date,
    )
    .expect("sign LocalStack S3 request");
    let mut headers = HeaderMap::new();
    headers.insert(
        "host",
        HeaderValue::from_str(&host_header).expect("host header"),
    );
    headers.insert(
        "x-amz-date",
        HeaderValue::from_str(&signature.amz_date).expect("AWS date header"),
    );
    headers.insert(
        "x-amz-content-sha256",
        HeaderValue::from_str(&signature.payload_hash).expect("AWS digest header"),
    );
    headers.insert(
        AUTHORIZATION,
        HeaderValue::from_str(&signature.authorization).expect("AWS authorization header"),
    );
    initialize_test_crypto_provider();
    reqwest::Client::new()
        .request(method.parse().expect("HTTP method"), url.clone())
        .headers(headers)
        .body(payload.to_vec())
        .send()
        .await
        .expect("send LocalStack S3 request")
}

#[cfg(feature = "messaging-sqs")]
async fn send_claim_check_pointer(
    queue_url: &str,
    bucket: &str,
    key: &str,
    size_bytes: u64,
    digest: &str,
) {
    let envelope = json!({
        "flektor.claimCheck.v1": {
            "bucket": bucket,
            "key": key,
            "sizeBytes": size_bytes,
            "sha256": digest,
            "contentType": "application/octet-stream"
        }
    })
    .to_string();
    let metadata = json!({"headers": {}, "effectKey": "test-effect", "key": null}).to_string();
    let fields = [
        ("Action", "SendMessage"),
        ("Version", "2012-11-05"),
        ("MessageBody", envelope.as_str()),
        ("MessageAttribute.1.Name", "flektor-claim-check"),
        ("MessageAttribute.1.Value.DataType", "String"),
        ("MessageAttribute.1.Value.StringValue", "v1"),
        ("MessageAttribute.2.Name", "FlektorMessageMetadata"),
        ("MessageAttribute.2.Value.DataType", "String"),
        ("MessageAttribute.2.Value.StringValue", metadata.as_str()),
    ];
    let mut form = url::form_urlencoded::Serializer::new(String::new());
    for (name, value) in fields {
        form.append_pair(name, value);
    }
    let body = form.finish();
    let url = Url::parse(queue_url).expect("SQS queue URL");
    let host = url.host_str().expect("SQS endpoint host");
    let port = url.port().expect("mapped LocalStack port");
    let host_header = format!("{host}:{port}");
    let date = Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
    let signature = sign_aws_sigv4(
        "POST",
        &host_header,
        url.path(),
        "",
        "us-east-1",
        "sqs",
        "test-access-key",
        "test-secret-key",
        body.as_bytes(),
        &date,
    )
    .expect("sign LocalStack SQS request");
    let mut headers = HeaderMap::new();
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static("application/x-www-form-urlencoded; charset=utf-8"),
    );
    headers.insert(
        "host",
        HeaderValue::from_str(&host_header).expect("host header"),
    );
    headers.insert(
        "x-amz-date",
        HeaderValue::from_str(&signature.amz_date).expect("AWS date header"),
    );
    headers.insert(
        "x-amz-content-sha256",
        HeaderValue::from_str(&signature.payload_hash).expect("AWS digest header"),
    );
    headers.insert(
        AUTHORIZATION,
        HeaderValue::from_str(&signature.authorization).expect("AWS authorization header"),
    );
    initialize_test_crypto_provider();
    reqwest::Client::new()
        .post(url)
        .headers(headers)
        .body(body)
        .send()
        .await
        .expect("send LocalStack SQS message")
        .error_for_status()
        .expect("LocalStack SQS accepted claim-check pointer");
}

#[cfg(feature = "messaging-sqs")]
async fn create_elasticmq_queue(endpoint: &str, queue_name: &str) -> String {
    #[derive(Deserialize)]
    #[serde(rename_all = "PascalCase")]
    struct CreateQueueResponse {
        create_queue_result: CreateQueueResult,
    }
    #[derive(Deserialize)]
    #[serde(rename_all = "PascalCase")]
    struct CreateQueueResult {
        queue_url: String,
    }

    let url = Url::parse(endpoint).expect("ElasticMQ endpoint URL");
    let host = url.host_str().expect("ElasticMQ endpoint host");
    let port = url.port().expect("ElasticMQ endpoint port");
    let host_header = format!("{host}:{port}");
    let fields = [
        ("Action".to_owned(), "CreateQueue".to_owned()),
        ("Version".to_owned(), "2012-11-05".to_owned()),
        ("QueueName".to_owned(), queue_name.to_owned()),
    ];
    let mut form = url::form_urlencoded::Serializer::new(String::new());
    for (key, value) in &fields {
        form.append_pair(key, value);
    }
    let body = form.finish();
    let date = Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
    let signature = sign_aws_sigv4(
        "POST",
        &host_header,
        url.path(),
        "",
        "us-east-1",
        "sqs",
        "test-access-key",
        "test-secret-key",
        body.as_bytes(),
        &date,
    )
    .expect("sign ElasticMQ queue creation");
    let mut headers = HeaderMap::new();
    headers.insert(
        CONTENT_TYPE,
        HeaderValue::from_static("application/x-www-form-urlencoded; charset=utf-8"),
    );
    headers.insert(
        "host",
        HeaderValue::from_str(&host_header).expect("host header"),
    );
    headers.insert(
        "x-amz-date",
        HeaderValue::from_str(&signature.amz_date).expect("AWS date header"),
    );
    headers.insert(
        "x-amz-content-sha256",
        HeaderValue::from_str(&signature.payload_hash).expect("AWS digest header"),
    );
    headers.insert(
        AUTHORIZATION,
        HeaderValue::from_str(&signature.authorization).expect("AWS authorization header"),
    );
    initialize_test_crypto_provider();
    let response = reqwest::Client::new()
        .post(url)
        .headers(headers)
        .body(body)
        .send()
        .await
        .expect("create ElasticMQ queue")
        .error_for_status()
        .expect("successful ElasticMQ queue creation")
        .text()
        .await
        .expect("read ElasticMQ queue response");
    let mut queue_url = Url::parse(
        &DeFromStr::<CreateQueueResponse>(&response)
            .expect("parse SQS-compatible queue response")
            .create_queue_result
            .queue_url,
    )
    .expect("parse SQS-compatible queue URL");
    let endpoint = Url::parse(endpoint).expect("SQS fixture endpoint URL");
    // Local containers advertise their internal hostname; providers connect through the mapped
    // endpoint and require every queue URL to stay on that same authorized origin.
    queue_url
        .set_scheme(endpoint.scheme())
        .expect("set queue URL scheme");
    queue_url
        .set_host(endpoint.host_str())
        .expect("set queue URL host");
    queue_url
        .set_port(endpoint.port())
        .expect("set queue URL port");
    queue_url.to_string()
}
