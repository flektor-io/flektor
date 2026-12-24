#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::collections::BTreeSet as CollectionsBTreeSet;
use std::env::var;
use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::spawn as tokio_spawn;
use tokio::task::spawn_blocking as TaskSpawnBlocking;
use tokio::task::yield_now as TaskYieldNow;
use tokio::time::Instant as TimeInstant;

use async_trait::async_trait;
use chrono::Utc;
use flektor_connector_messaging_provider::KafkaMessagingProvider;
use flektor_contracts::ports::{
    EgressError, EgressPolicy, EgressResolver, OriginRule, PolicyEgressAuthorizer,
};
use flektor_messaging::AckConfig;
use flektor_plugin_sdk::{CapabilityInvoker, OperatorError, SecretHandleResolver, sign_aws_sigv4};
use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::consumer::{Consumer, StreamConsumer};
use rdkafka::message::{Headers, Message};
use rdkafka::producer::{FutureProducer, FutureRecord};
use rdkafka::topic_partition_list::{Offset, TopicPartitionList};
use reqwest::header::{AUTHORIZATION, HeaderMap, HeaderValue};
#[allow(
    deprecated,
    reason = "Select ring explicitly because workspace reqwest uses rustls-no-provider."
)]
use rustls::crypto::ring::default_provider as CryptoRingDefaultProvider;
use serde_json::json;
use testcontainers_modules::{
    kafka::apache::{KAFKA_PORT, Kafka},
    testcontainers::{ImageExt, runners::AsyncRunner},
};
use tokio::time::timeout;
use url::Url;

#[path = "support/localstack.rs"]
mod localstack;
use localstack::start_localstack;

/// Deadline where delivery must succeed; a new broker can take over ten seconds on a loaded runner.
const DELIVERY_DEADLINE_MS: u64 = 30_000;
const EFFECT_KEY: &str = "fx:v1:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const EFFECT_HEADER: &str = "flektor-effect-key";
const PUBLISH_CAPABILITY: &str = "flektor.messaging.publish.v1";
const PUBLISH_BATCH_CAPABILITY: &str = "flektor.messaging.publish_batch.v1";
const CONSUME_CAPABILITY: &str = "flektor.messaging.consume.v1";
const ACK_CAPABILITY: &str = "flektor.messaging.ack.v1";

fn kafka_provider(
    bootstrap: &str,
    port: u16,
    topic: &str,
    group: &str,
    max_in_flight: usize,
) -> KafkaMessagingProvider {
    let mut policy = EgressPolicy {
        allow_private_networks: true,
        ..EgressPolicy::default()
    };
    policy
        .allowed_origins
        .insert(OriginRule::new("kafka", "127.0.0.1", Some(port)));
    KafkaMessagingProvider::configured(
        json!({
            "bindings": {
                "orders": {
                    "bootstrapServers": [bootstrap],
                    "security": {"mode": "plaintext"},
                    "subscriptions": {
                        "orders-worker": {"topic": topic, "groupId": group}
                    },
                    "maxBytes": 65536,
                    "maxConsumeBytes": 65536,
                    "maxInFlight": max_in_flight,
                    "maxInFlightBytes": 262144,
                    "deliveryTimeoutMs": DELIVERY_DEADLINE_MS
                }
            }
        }),
        Arc::new(TestSecrets),
        Arc::new(PolicyEgressAuthorizer::new(policy, LoopbackResolver)),
        None,
    )
    .expect("configure Kafka provider")
}

fn kafka_group_observer(bootstrap: &str) -> Arc<StreamConsumer> {
    Arc::new(
        ClientConfig::new()
            .set("bootstrap.servers", bootstrap)
            .set("group.id", "flektor-messaging-group-observer")
            .set("client.id", "flektor-messaging-group-observer")
            .create()
            .expect("create Kafka group observer"),
    )
}

async fn wait_for_group_members(
    observer: Arc<StreamConsumer>,
    group_id: &str,
    expected_members: usize,
) {
    let group_id = group_id.to_owned();
    let mut last_membership = None;
    let last_membership_ref = &mut last_membership;
    let result = timeout(Duration::from_secs(15), async move {
        loop {
            let observer = Arc::clone(&observer);
            let observed_group = group_id.clone();
            let membership = TaskSpawnBlocking(move || {
                let groups = observer
                    .fetch_group_list(Some(&observed_group), Duration::from_secs(1))
                    .ok()?;
                let group = groups
                    .groups()
                    .iter()
                    .find(|group| group.name() == observed_group)?;
                Some((group.members().len(), group.state() == "Stable"))
            })
            .await
            .expect("Kafka group observer task completes");
            *last_membership_ref = membership;
            if membership.is_some_and(|(members, stable)| members >= expected_members && stable) {
                return;
            }
            TaskYieldNow().await;
        }
    })
    .await;
    assert!(
        result.is_ok(),
        "Kafka consumer group reaches {expected_members} stable members; last observation: {last_membership:?}"
    );
}

struct TestSecrets;

impl SecretHandleResolver for TestSecrets {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        match handle {
            "@secret.S3_ACCESS" => Ok(b"test-access-key".to_vec()),
            "@secret.S3_SECRET" => Ok(b"test-secret-key".to_vec()),
            _ => Err(OperatorError::new(
                "test.secret_not_configured",
                "the Kafka conformance fixture secret is not configured",
            )),
        }
    }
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

struct DnsKafkaTestSecrets;

impl SecretHandleResolver for DnsKafkaTestSecrets {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        match handle {
            "@secret.KAFKA_USER" => Ok(b"flektor".to_vec()),
            "@secret.KAFKA_PASSWORD" => Ok(b"correct-password".to_vec()),
            "@secret.KAFKA_CA" => {
                Ok(include_bytes!("fixtures/kafka-auth-dns/ca-cert.pem").to_vec())
            }
            _ => Err(OperatorError::new(
                "test.secret_not_configured",
                "the Kafka DNS fixture secret is not configured",
            )),
        }
    }
}

struct LoopbackResolver;

#[async_trait]
impl EgressResolver for LoopbackResolver {
    async fn resolve(&self, host: &str, _port: u16) -> Result<Vec<IpAddr>, EgressError> {
        if matches!(host, "127.0.0.1" | "kafka.example.test") {
            Ok(vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        } else {
            Err(EgressError::MissingHost)
        }
    }
}

/// Forwards connections to `broker_port` after it closes the first one, as a restarting broker does.
async fn interrupted_proxy(broker_port: u16) -> u16 {
    let listener = TcpListener::bind(("127.0.0.1", 0))
        .await
        .expect("bind Kafka proxy");
    let port = listener.local_addr().expect("proxy address").port();
    tokio_spawn(async move {
        drop(listener.accept().await);
        while let Ok((mut client, _)) = listener.accept().await {
            tokio_spawn(async move {
                if let Ok(mut broker) = TcpStream::connect(("127.0.0.1", broker_port)).await {
                    let _ = copy_bidirectional(&mut client, &mut broker).await;
                }
            });
        }
    });
    port
}

#[tokio::test]
async fn real_kafka_consume_rejects_invalid_sasl_credentials() {
    // Arrange
    if var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!(
            "SKIP Kafka authentication conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return;
    }
    let kafka = Kafka::default()
        .with_copy_to(
            "/tmp/flektor-messaging-server-keystore.p12",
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
            "/tmp/flektor-messaging-server-keystore.p12",
        )
        .with_env_var(
            "KAFKA_LISTENER_NAME_PLAINTEXT_SSL_KEYSTORE_PASSWORD",
            "flektor-test-only",
        )
        .start()
        .await
        .expect("start SASL/TLS Kafka");
    let port = kafka
        .get_host_port_ipv4(KAFKA_PORT)
        .await
        .expect("mapped Kafka port");
    let port = interrupted_proxy(port).await;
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
                            "topic": "flektor.messaging.auth-denied",
                            "groupId": "flektor-messaging-auth-denied"
                        }
                    },
                    "maxBytes": 65536,
                    "maxConsumeBytes": 65536,
                    "maxInFlight": 1,
                    "maxInFlightBytes": 131072,
                    "deliveryTimeoutMs": 10000
                }
            }
        }),
        Arc::new(KafkaSaslTestSecrets),
        Arc::new(PolicyEgressAuthorizer::new(policy, LoopbackResolver)),
        None,
    )
    .expect("configure SASL/TLS Kafka provider");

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
    .expect_err("Kafka must reject an unrecognized SASL user");

    // Assert
    assert_eq!(error.code, "MESSAGING_AUTH_FAILED");
    assert!(!error.message.contains("unrecognized-user"));
    assert!(!error.message.contains("incorrect-password"));
}

#[tokio::test]
async fn real_kafka_dns_bootstrap_uses_egress_pins_and_verifies_the_original_hostname() {
    if var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP Kafka DNS conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests");
        return;
    }
    let kafka = Kafka::default()
        .with_copy_to(
            "/tmp/flektor-messaging-dns-keystore.p12",
            include_bytes!("fixtures/kafka-auth-dns/server-keystore.p12").to_vec(),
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
            "/tmp/flektor-messaging-dns-keystore.p12",
        )
        .with_env_var(
            "KAFKA_LISTENER_NAME_PLAINTEXT_SSL_KEYSTORE_PASSWORD",
            "flektor-dns-test-only",
        )
        .start()
        .await
        .expect("start DNS/TLS Kafka");
    let port = kafka
        .get_host_port_ipv4(KAFKA_PORT)
        .await
        .expect("mapped Kafka port");
    let ip_bootstrap = format!("127.0.0.1:{port}");
    let dns_bootstrap = format!("kafka.example.test:{port}");
    let topic = "flektor.messaging.dns-pinned";
    let admin: AdminClient<_> = ClientConfig::new()
        .set("bootstrap.servers", &ip_bootstrap)
        .set("security.protocol", "sasl_ssl")
        .set("sasl.mechanism", "PLAIN")
        .set("sasl.username", "flektor")
        .set("sasl.password", "correct-password")
        .set(
            "ssl.ca.pem",
            include_str!("fixtures/kafka-auth-dns/ca-cert.pem"),
        )
        .set("ssl.endpoint.identification.algorithm", "https")
        .create()
        .expect("create authenticated Kafka admin client");
    let created = admin
        .create_topics(
            &[NewTopic::new(topic, 1, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await
        .expect("create DNS conformance topic");
    assert!(created[0].as_ref().is_ok());

    let mut policy = EgressPolicy {
        allow_private_networks: true,
        ..EgressPolicy::default()
    };
    policy
        .allowed_origins
        .insert(OriginRule::new("kafka", "kafka.example.test", Some(port)));
    policy
        .allowed_origins
        .insert(OriginRule::new("kafka", "127.0.0.1", Some(port)));
    let provider = KafkaMessagingProvider::configured(
        json!({
            "bindings": {
                "orders": {
                    "bootstrapServers": [dns_bootstrap],
                    "security": {
                        "mode": "sasl_tls",
                        "mechanism": "PLAIN",
                        "usernameHandle": "@secret.KAFKA_USER",
                        "passwordHandle": "@secret.KAFKA_PASSWORD",
                        "caPemHandle": "@secret.KAFKA_CA"
                    },
                    "maxBytes": 65536,
                    "maxInFlight": 4,
                    "maxInFlightBytes": 262144,
                    "deliveryTimeoutMs": DELIVERY_DEADLINE_MS
                }
            }
        }),
        Arc::new(DnsKafkaTestSecrets),
        Arc::new(PolicyEgressAuthorizer::new(policy, LoopbackResolver)),
        None,
    )
    .expect("configure DNS/TLS Kafka provider");

    let receipt = CapabilityInvoker::invoke(
        &provider,
        PUBLISH_CAPABILITY,
        json!({
            "resource": "orders",
            "destination": topic,
            "headers": {"source": "dns-promotion"},
            "payload": {"kind": "inline", "value": {"orderId": 9}},
            "effect_key": EFFECT_KEY
        }),
    )
    .await
    .expect("publish through DNS-pinned TLS bootstrap");

    assert_eq!(receipt["topic"], topic);
    assert_eq!(receipt["effectKey"], EFFECT_KEY);
}

#[tokio::test]
async fn real_kafka_publish_returns_broker_receipt_and_effect_header() {
    // Arrange
    if var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!(
            "SKIP Kafka messaging conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return;
    }
    let kafka = Kafka::default().start().await.expect("start Kafka");
    let port = kafka
        .get_host_port_ipv4(KAFKA_PORT)
        .await
        .expect("mapped Kafka port");
    let bootstrap = format!("127.0.0.1:{port}");
    let topic = "flektor.messaging.receipts";
    let admin: AdminClient<_> = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .create()
        .expect("create admin client");
    let topic_config = NewTopic::new(topic, 1, TopicReplication::Fixed(1));
    let created = admin
        .create_topics(&[topic_config], &AdminOptions::new())
        .await
        .expect("create fixture topic");
    assert!(created[0].as_ref().is_ok());

    let mut policy = EgressPolicy {
        allow_private_networks: true,
        ..EgressPolicy::default()
    };
    policy
        .allowed_origins
        .insert(OriginRule::new("kafka", "127.0.0.1", Some(port)));
    let egress = Arc::new(PolicyEgressAuthorizer::new(policy, LoopbackResolver));
    let settings = json!({
        "bindings": {
            "orders": {
                "bootstrapServers": [bootstrap],
                "security": {"mode": "plaintext"},
                "maxBytes": 65536,
                "maxInFlight": 4,
                "maxInFlightBytes": 262144,
                "deliveryTimeoutMs": DELIVERY_DEADLINE_MS
            }
        }
    });
    let provider =
        KafkaMessagingProvider::configured(settings, Arc::new(TestSecrets), egress, None)
            .expect("configure Kafka provider");
    let input = json!({
        "resource": "orders",
        "destination": topic,
        "key": null,
        "headers": {"source": "receipt"},
        "payload": {"kind": "inline", "value": {"orderId": 7}},
        "effect_key": EFFECT_KEY
    });

    // Act
    let receipt = CapabilityInvoker::invoke(&provider, PUBLISH_CAPABILITY, input)
        .await
        .expect("confirmed publish");
    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .set("group.id", "flektor-receipt-test")
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .create()
        .expect("create consumer");
    consumer.subscribe(&[topic]).expect("subscribe");
    let message = timeout(Duration::from_secs(10), consumer.recv())
        .await
        .expect("message delivery timeout")
        .expect("receive message");
    let headers = message.headers().expect("headers");
    let effect_header = (0..headers.count())
        .map(|index| headers.get(index))
        .find(|header| header.key == EFFECT_HEADER)
        .map(|header| header.value)
        .expect("effect key header");

    // Assert
    assert_eq!(receipt["topic"], topic);
    assert!(
        receipt["partition"]
            .as_i64()
            .is_some_and(|value| value >= 0)
    );
    assert!(receipt["offset"].as_i64().is_some_and(|value| value >= 0));
    assert!(
        receipt["timestampMs"]
            .as_i64()
            .is_some_and(|value| value >= 0)
    );
    assert_eq!(receipt["effectKey"], EFFECT_KEY);
    assert_eq!(effect_header, Some(EFFECT_KEY.as_bytes()));
}

#[tokio::test]
async fn real_kafka_claim_check_round_trips_through_localstack_s3() {
    if var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!(
            "SKIP Kafka claim-check conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return;
    }
    let (_localstack, object_port) = start_localstack("s3").await.expect("start LocalStack S3");
    let object_endpoint = format!("http://127.0.0.1:{object_port}");
    create_localstack_bucket(&object_endpoint, "flektor-kafka-claims").await;

    let kafka = Kafka::default().start().await.expect("start Kafka");
    let port = kafka
        .get_host_port_ipv4(KAFKA_PORT)
        .await
        .expect("mapped Kafka port");
    let bootstrap = format!("127.0.0.1:{port}");
    let topic = "flektor.messaging.claim-check";
    let admin: AdminClient<_> = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .create()
        .expect("create Kafka admin client");
    let created = admin
        .create_topics(
            &[NewTopic::new(topic, 1, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await
        .expect("create claim-check topic");
    assert!(created[0].as_ref().is_ok());

    let mut policy = EgressPolicy {
        allow_private_networks: true,
        ..EgressPolicy::default()
    };
    policy
        .allowed_origins
        .insert(OriginRule::new("kafka", "127.0.0.1", Some(port)));
    policy
        .allowed_origins
        .insert(OriginRule::new("http", "127.0.0.1", Some(object_port)));
    let provider = KafkaMessagingProvider::configured(
        json!({
            "bindings": {
                "orders": {
                    "bootstrapServers": [bootstrap],
                    "security": {"mode": "plaintext"},
                    "subscriptions": {
                        "orders-worker": {"topic": topic, "groupId": "flektor-kafka-claim-check"}
                    },
                    "claimChecks": {
                        "flektor.messaging.claim-check": {
                            "thresholdBytes": 8,
                            "maxResolvedBytes": 1024,
                            "store": {
                                "bucket": "flektor-kafka-claims",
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
                    "maxConsumeBytes": 65536,
                    "maxInFlight": 4,
                    "maxInFlightBytes": 262144,
                    "deliveryTimeoutMs": DELIVERY_DEADLINE_MS
                }
            }
        }),
        Arc::new(TestSecrets),
        Arc::new(PolicyEgressAuthorizer::new(policy, LoopbackResolver)),
        None,
    )
    .expect("configure Kafka claim-check provider");
    let expected_payload = json!({"snapshot": "large decision payload for Kafka"});
    CapabilityInvoker::invoke(
        &provider,
        PUBLISH_CAPABILITY,
        json!({
            "resource": "orders",
            "destination": topic,
            "headers": {"source": "claim-check"},
            "payload": {"kind": "inline", "value": expected_payload},
            "effect_key": EFFECT_KEY
        }),
    )
    .await
    .expect("publish Kafka claim-check payload");
    let consumed = CapabilityInvoker::invoke(
        &provider,
        CONSUME_CAPABILITY,
        json!({
            "subscription": "orders-worker",
            "max_messages": 1,
            "max_bytes": 4096,
            "max_wait_ms": 10000,
            "lease_ms": 30000,
            "ack_mode": "explicit"
        }),
    )
    .await
    .expect("resolve Kafka claim-check payload");
    assert_eq!(
        consumed["messages"][0]["payload"]["value"],
        expected_payload
    );
    assert_eq!(consumed["messages"][0]["headers"]["source"], "claim-check");
    CapabilityInvoker::invoke(
        &provider,
        ACK_CAPABILITY,
        json!({"receipts": [consumed["messages"][0]["receipt"]]}),
    )
    .await
    .expect("acknowledge Kafka claim-check payload");
}

#[expect(
    deprecated,
    reason = "Select ring explicitly because workspace reqwest uses rustls-no-provider."
)]
fn initialize_test_crypto_provider() {
    let _ = CryptoRingDefaultProvider().install_default();
}

async fn create_localstack_bucket(endpoint: &str, bucket: &str) {
    let mut url = Url::parse(endpoint).expect("LocalStack endpoint URL");
    let mut segments = url.path_segments_mut().expect("LocalStack path segments");
    segments.push(bucket);
    drop(segments);
    let host = url.host_str().expect("LocalStack endpoint host");
    let port = url.port().expect("mapped LocalStack port");
    let host_header = format!("{host}:{port}");
    let date = Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
    let signature = sign_aws_sigv4(
        "PUT",
        &host_header,
        url.path(),
        "",
        "us-east-1",
        "s3",
        "test-access-key",
        "test-secret-key",
        b"",
        &date,
    )
    .expect("sign LocalStack bucket creation");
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
        .put(url)
        .headers(headers)
        .body(Vec::new())
        .send()
        .await
        .expect("create LocalStack S3 bucket")
        .error_for_status()
        .expect("LocalStack accepted bucket creation");
}

#[tokio::test]
async fn real_kafka_batch_returns_ordered_partial_results_and_honors_explicit_partitions() {
    if var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP Kafka batch conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests");
        return;
    }
    let kafka = Kafka::default().start().await.expect("start Kafka");
    let port = kafka
        .get_host_port_ipv4(KAFKA_PORT)
        .await
        .expect("mapped Kafka port");
    let bootstrap = format!("127.0.0.1:{port}");
    let topic = "flektor.messaging.batch-partial";
    let admin: AdminClient<_> = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .create()
        .expect("create Kafka admin client");
    let created = admin
        .create_topics(
            &[NewTopic::new(topic, 2, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await
        .expect("create batch topic");
    assert!(created[0].as_ref().is_ok());

    let provider = kafka_provider(
        &bootstrap,
        port,
        topic,
        "flektor-messaging-batch-partial",
        4,
    );
    let output = CapabilityInvoker::invoke(
        &provider,
        PUBLISH_BATCH_CAPABILITY,
        json!({
            "resource": "orders",
            "messages": [
                {
                    "destination": topic,
                    "key": "order-7",
                    "headers": {"x-trace-id": "trace-7"},
                    "partitioner": "explicit",
                    "partition": 1,
                    "payload": {"kind": "inline", "value": {"orderId": 7}},
                    "effect_key": EFFECT_KEY
                },
                {
                    "destination": "flektor.messaging.batch-missing",
                    "payload": {"kind": "inline", "value": {"orderId": 8}},
                    "effect_key": format!("fx:v1:{}", "b".repeat(52))
                }
            ]
        }),
    )
    .await
    .expect("batch returns per-message results");
    let results = output["results"].as_array().expect("ordered results");
    assert_eq!(results.len(), 2);
    assert_eq!(results[0]["index"], 0);
    assert_eq!(results[0]["receipt"]["partition"], 1);
    assert_eq!(results[1]["index"], 1);
    assert_eq!(
        results[1]["error"]["code"],
        "MESSAGING_DESTINATION_NOT_FOUND"
    );

    let consumer: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .set("group.id", "flektor-messaging-batch-reader")
        .set("auto.offset.reset", "earliest")
        .set("enable.auto.commit", "false")
        .create()
        .expect("create batch observer");
    consumer
        .subscribe(&[topic])
        .expect("subscribe to batch topic");
    let message = timeout(Duration::from_secs(10), consumer.recv())
        .await
        .expect("batch message delivery timeout")
        .expect("receive batch message");
    let headers = message.headers().expect("batch message headers");
    let trace_header = (0..headers.count())
        .map(|index| headers.get(index))
        .find(|header| header.key == "x-trace-id")
        .and_then(|header| header.value);
    assert_eq!(trace_header, Some(b"trace-7".as_slice()));
}

#[tokio::test]
async fn real_kafka_rejects_missing_topics_without_auto_creation() {
    // Arrange
    if var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!(
            "SKIP Kafka destination conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return;
    }
    let kafka = Kafka::default().start().await.expect("start Kafka");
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
                    "security": {"mode": "plaintext"},
                    "maxBytes": 65536,
                    "maxInFlight": 2,
                    "maxInFlightBytes": 131072,
                    "deliveryTimeoutMs": DELIVERY_DEADLINE_MS
                }
            }
        }),
        Arc::new(TestSecrets),
        Arc::new(PolicyEgressAuthorizer::new(policy, LoopbackResolver)),
        None,
    )
    .expect("configure Kafka provider");

    // Act
    let error = CapabilityInvoker::invoke(
        &provider,
        PUBLISH_CAPABILITY,
        json!({
            "resource": "orders",
            "destination": "flektor.messaging.missing-topic",
            "key": null,
            "headers": {},
            "payload": {"kind": "inline", "value": "never-created"},
            "effect_key": EFFECT_KEY
        }),
    )
    .await
    .expect_err("missing topic");

    // Assert
    assert_eq!(error.code, "MESSAGING_DESTINATION_NOT_FOUND");
}

#[tokio::test]
async fn real_kafka_rejects_payload_larger_than_binding_limit() {
    // Arrange
    if var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!(
            "SKIP Kafka payload-limit conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return;
    }
    let kafka = Kafka::default().start().await.expect("start Kafka");
    let port = kafka
        .get_host_port_ipv4(KAFKA_PORT)
        .await
        .expect("mapped Kafka port");
    let bootstrap = format!("127.0.0.1:{port}");
    let topic = "flektor.messaging.payload-limit";
    let admin: AdminClient<_> = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .create()
        .expect("create admin client");
    let topic_config = NewTopic::new(topic, 1, TopicReplication::Fixed(1));
    let created = admin
        .create_topics(&[topic_config], &AdminOptions::new())
        .await
        .expect("create fixture topic");
    assert!(created[0].as_ref().is_ok());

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
                    "security": {"mode": "plaintext"},
                    "maxBytes": 32,
                    "maxInFlight": 2,
                    "maxInFlightBytes": 64,
                    "deliveryTimeoutMs": DELIVERY_DEADLINE_MS
                }
            }
        }),
        Arc::new(TestSecrets),
        Arc::new(PolicyEgressAuthorizer::new(policy, LoopbackResolver)),
        None,
    )
    .expect("configure Kafka provider");

    // Act
    let error = CapabilityInvoker::invoke(
        &provider,
        PUBLISH_CAPABILITY,
        json!({
            "resource": "orders",
            "destination": topic,
            "key": null,
            "headers": {},
            "payload": {"kind": "inline", "value": "x".repeat(128)},
            "effect_key": EFFECT_KEY
        }),
    )
    .await
    .expect_err("payload exceeds binding limit");

    // Assert
    assert_eq!(error.code, "MESSAGING_PAYLOAD_TOO_LARGE");
}

#[tokio::test]
async fn real_kafka_returns_retryable_timeout_when_broker_is_down() {
    // Arrange
    if var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!(
            "SKIP Kafka broker-outage conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return;
    }
    let kafka = Kafka::default().start().await.expect("start Kafka");
    let port = kafka
        .get_host_port_ipv4(KAFKA_PORT)
        .await
        .expect("mapped Kafka port");
    kafka.stop().await.expect("stop Kafka");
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
                    "security": {"mode": "plaintext"},
                    "maxBytes": 65536,
                    "maxInFlight": 2,
                    "maxInFlightBytes": 131072,
                    "deliveryTimeoutMs": 1000
                }
            }
        }),
        Arc::new(TestSecrets),
        Arc::new(PolicyEgressAuthorizer::new(policy, LoopbackResolver)),
        None,
    )
    .expect("configure Kafka provider");

    // Act
    let error = CapabilityInvoker::invoke(
        &provider,
        PUBLISH_CAPABILITY,
        json!({
            "resource": "orders",
            "destination": "flektor.messaging.broker-down",
            "key": null,
            "headers": {},
            "payload": {"kind": "inline", "value": "unavailable"},
            "effect_key": EFFECT_KEY
        }),
    )
    .await
    .expect_err("stopped broker");

    // Assert
    assert_eq!(error.code, "MESSAGING_TIMEOUT");
    assert!(error.retryable());
}

#[tokio::test]
async fn real_kafka_consumes_finite_windows_and_commits_only_after_ack() {
    // Arrange
    if var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!(
            "SKIP Kafka consume/ACK conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return;
    }
    let kafka = Kafka::default().start().await.expect("start Kafka");
    let port = kafka
        .get_host_port_ipv4(KAFKA_PORT)
        .await
        .expect("mapped Kafka port");
    let bootstrap = format!("127.0.0.1:{port}");
    let topic = "flektor.messaging.finite-window";
    let group = "flektor-messaging-finite-window";
    let admin: AdminClient<_> = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .create()
        .expect("create admin client");
    let topic_config = NewTopic::new(topic, 1, TopicReplication::Fixed(1));
    let created = admin
        .create_topics(&[topic_config], &AdminOptions::new())
        .await
        .expect("create fixture topic");
    assert!(created[0].as_ref().is_ok());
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
                    "security": {"mode": "plaintext"},
                    "subscriptions": {
                        "orders-worker": {"topic": topic, "groupId": group}
                    },
                    "maxBytes": 65536,
                    "maxConsumeBytes": 65536,
                    "maxInFlight": 1,
                    "maxInFlightBytes": 262144,
                    "deliveryTimeoutMs": DELIVERY_DEADLINE_MS
                }
            }
        }),
        Arc::new(TestSecrets),
        Arc::new(PolicyEgressAuthorizer::new(policy, LoopbackResolver)),
        None,
    )
    .expect("configure Kafka provider");
    for payload in [
        json!({"id": 1}),
        json!({"id": "second"}),
        json!({"id": "weak"}),
    ] {
        CapabilityInvoker::invoke(
            &provider,
            PUBLISH_CAPABILITY,
            json!({
                "resource": "orders",
                "destination": topic,
                "key": null,
                "headers": {},
                "payload": {"kind": "inline", "value": payload},
                "effect_key": EFFECT_KEY
            }),
        )
        .await
        .expect("publish conformance message");
    }
    let probe: StreamConsumer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .set("group.id", group)
        .set("enable.auto.commit", "false")
        .create()
        .expect("create offset probe");
    let mut partition = TopicPartitionList::new();
    partition.add_partition(topic, 0);

    // Act
    let first_window = CapabilityInvoker::invoke(
        &provider,
        CONSUME_CAPABILITY,
        json!({
            "subscription": "orders-worker",
            "max_messages": 1,
            "max_bytes": 20,
            "max_wait_ms": 20000,
            "lease_ms": 10000,
            "ack_mode": "explicit"
        }),
    )
    .await
    .expect("first finite window");
    assert_eq!(first_window["messages"].as_array().map(Vec::len), Some(1));
    let first = &first_window["messages"][0];
    let first_receipt = first["receipt"].clone();
    let backpressure = CapabilityInvoker::invoke(
        &provider,
        CONSUME_CAPABILITY,
        json!({
            "subscription": "orders-worker",
            "max_messages": 1,
            "max_bytes": 20,
            "max_wait_ms": 20000,
            "lease_ms": 10000,
            "ack_mode": "explicit"
        }),
    )
    .await
    .expect_err("in-flight limit pauses the subscription");
    let committed_before_ack = probe
        .committed_offsets(partition.clone(), Duration::from_secs(5))
        .expect("read group offset before ACK")
        .find_partition(topic, 0)
        .expect("topic partition offset")
        .offset();
    let first_report = CapabilityInvoker::invoke(
        &provider,
        ACK_CAPABILITY,
        json!({"receipts": [first_receipt]}),
    )
    .await
    .expect("ACK first delivery");
    let committed_after_first_ack = probe
        .committed_offsets(partition.clone(), Duration::from_secs(5))
        .expect("read group offset after first ACK")
        .find_partition(topic, 0)
        .expect("topic partition offset")
        .offset();
    let second_window = CapabilityInvoker::invoke(
        &provider,
        CONSUME_CAPABILITY,
        json!({
            "subscription": "orders-worker",
            "max_messages": 10,
            "max_bytes": 20,
            "max_wait_ms": 20000,
            "lease_ms": 10000,
            "ack_mode": "explicit"
        }),
    )
    .await
    .expect("second finite window retains the over-window record");
    let second_receipt = second_window["messages"][0]["receipt"].clone();
    let second_report = CapabilityInvoker::invoke(
        &provider,
        ACK_CAPABILITY,
        json!({"receipts": [second_receipt]}),
    )
    .await
    .expect("ACK second delivery");
    let committed_after_second_ack = probe
        .committed_offsets(partition.clone(), Duration::from_secs(5))
        .expect("read group offset after second ACK")
        .find_partition(topic, 0)
        .expect("topic partition offset")
        .offset();
    let weak_window = CapabilityInvoker::invoke(
        &provider,
        CONSUME_CAPABILITY,
        json!({
            "subscription": "orders-worker",
            "max_messages": 10,
            "max_bytes": 20,
            "max_wait_ms": 20000,
            "lease_ms": 10000,
            "ack_mode": "on_success"
        }),
    )
    .await
    .expect("stateless weak-ACK window");
    let weak_offset = weak_window["messages"][0]["receipt"]["offset"]
        .as_i64()
        .expect("weak message offset");
    let committed_after_weak_ack = probe
        .committed_offsets(partition, Duration::from_secs(5))
        .expect("read group offset after weak ACK")
        .find_partition(topic, 0)
        .expect("topic partition offset")
        .offset();
    CapabilityInvoker::invoke(
        &provider,
        PUBLISH_CAPABILITY,
        json!({
            "resource": "orders",
            "destination": topic,
            "key": null,
            "headers": {},
            "payload": {"kind": "inline", "value": {"id": "lease"}},
            "effect_key": EFFECT_KEY
        }),
    )
    .await
    .expect("publish lease-expiry message");
    let expired_window = CapabilityInvoker::invoke(
        &provider,
        CONSUME_CAPABILITY,
        json!({
            "subscription": "orders-worker",
            "max_messages": 1,
            "max_bytes": 20,
            "max_wait_ms": 20000,
            "lease_ms": 1,
            "ack_mode": "explicit"
        }),
    )
    .await
    .expect("short lease window");
    let expired_receipt = expired_window["messages"][0]["receipt"].clone();
    CapabilityInvoker::invoke(
        &provider,
        PUBLISH_CAPABILITY,
        json!({
            "resource": "orders",
            "destination": topic,
            "key": null,
            "headers": {},
            "payload": {"kind": "inline", "value": {"id": "lease-clock-progress"}},
            "effect_key": EFFECT_KEY
        }),
    )
    .await
    .expect("advance Kafka interaction beyond the short lease");
    let redelivered_window = CapabilityInvoker::invoke(
        &provider,
        CONSUME_CAPABILITY,
        json!({
            "subscription": "orders-worker",
            "max_messages": 1,
            "max_bytes": 20,
            "max_wait_ms": 20000,
            "lease_ms": 10000,
            "ack_mode": "explicit"
        }),
    )
    .await
    .expect("expired message redelivery");
    let redelivered_receipt = redelivered_window["messages"][0]["receipt"].clone();
    let late_ack = CapabilityInvoker::invoke(
        &provider,
        ACK_CAPABILITY,
        json!({"receipts": [expired_receipt.clone()]}),
    )
    .await
    .expect_err("late ACK must be fenced by the expired lease");
    let redelivery_ack = CapabilityInvoker::invoke(
        &provider,
        ACK_CAPABILITY,
        json!({"receipts": [redelivered_receipt.clone()]}),
    )
    .await
    .expect("ACK redelivered lease");
    let sentinel_window = CapabilityInvoker::invoke(
        &provider,
        CONSUME_CAPABILITY,
        json!({
            "subscription": "orders-worker",
            "max_messages": 1,
            "max_bytes": 256,
            "max_wait_ms": 20000,
            "lease_ms": 10000,
            "ack_mode": "explicit"
        }),
    )
    .await
    .expect("consume the record after the redelivered lease");
    let sentinel_ack = CapabilityInvoker::invoke(
        &provider,
        ACK_CAPABILITY,
        json!({"receipts": [sentinel_window["messages"][0]["receipt"].clone()]}),
    )
    .await
    .expect("ACK trailing record");
    let empty_window_started = TimeInstant::now();
    let empty_window = CapabilityInvoker::invoke(
        &provider,
        CONSUME_CAPABILITY,
        json!({
            "subscription": "orders-worker",
            "max_messages": 1,
            "max_bytes": 256,
            "max_wait_ms": 100,
            "lease_ms": 10000,
            "ack_mode": "explicit"
        }),
    )
    .await
    .expect("empty bounded window");
    let empty_window_elapsed = empty_window_started.elapsed();

    // Assert
    assert_eq!(first_window["messages"].as_array().map(Vec::len), Some(1));
    assert_eq!(first["payload"]["value"]["id"], 1);
    assert_eq!(backpressure.code, "MESSAGING_BACKPRESSURE");
    assert!(matches!(committed_before_ack, Offset::Invalid));
    let first_offset = first["receipt"]["offset"]
        .as_i64()
        .expect("first message offset");
    assert_eq!(committed_after_first_ack, Offset::Offset(first_offset + 1));
    assert_eq!(first_report["acknowledged"], 1);
    assert_eq!(second_window["messages"].as_array().map(Vec::len), Some(1));
    assert_eq!(
        second_window["messages"][0]["payload"]["value"]["id"],
        "second"
    );
    let second_offset = second_window["messages"][0]["receipt"]["offset"]
        .as_i64()
        .expect("second message offset");
    assert_eq!(
        committed_after_second_ack,
        Offset::Offset(second_offset + 1)
    );
    assert_eq!(second_report["acknowledged"], 1);
    assert_eq!(weak_window["messages"].as_array().map(Vec::len), Some(1));
    assert_eq!(weak_window["messages"][0]["receipt"]["ack"], "weak");
    assert_eq!(committed_after_weak_ack, Offset::Offset(weak_offset + 1));
    assert_eq!(late_ack.code, "MESSAGING_LEASE_EXPIRED");
    assert_eq!(
        expired_receipt["deliveryId"],
        redelivered_receipt["deliveryId"]
    );
    assert_eq!(expired_receipt["attempt"], 1);
    assert_eq!(redelivered_receipt["attempt"], 2);
    assert_eq!(redelivery_ack["acknowledged"], 1);
    assert_eq!(
        sentinel_window["messages"].as_array().map(Vec::len),
        Some(1)
    );
    assert_eq!(sentinel_ack["acknowledged"], 1);
    assert!(
        empty_window["messages"]
            .as_array()
            .is_some_and(Vec::is_empty)
    );
    assert!(empty_window_elapsed < Duration::from_secs(2));
}

#[tokio::test]
async fn real_kafka_restart_rejects_old_receipts_and_redelivers_without_loss() {
    // Arrange
    if var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!(
            "SKIP Kafka restart conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return;
    }
    let kafka = Kafka::default().start().await.expect("start Kafka");
    let port = kafka
        .get_host_port_ipv4(KAFKA_PORT)
        .await
        .expect("mapped Kafka port");
    let bootstrap = format!("127.0.0.1:{port}");
    let topic = "flektor.messaging.host-restart";
    let group = "flektor-messaging-host-restart";
    let admin: AdminClient<_> = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .create()
        .expect("create admin client");
    let created = admin
        .create_topics(
            &[NewTopic::new(topic, 1, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await
        .expect("create fixture topic");
    assert!(created[0].as_ref().is_ok());
    let mut policy = EgressPolicy {
        allow_private_networks: true,
        ..EgressPolicy::default()
    };
    policy
        .allowed_origins
        .insert(OriginRule::new("kafka", "127.0.0.1", Some(port)));
    let provider_settings = json!({
        "bindings": {
            "orders": {
                "bootstrapServers": [bootstrap],
                "security": {"mode": "plaintext"},
                "subscriptions": {
                    "orders-worker": {"topic": topic, "groupId": group}
                },
                "maxBytes": 65536,
                "maxConsumeBytes": 65536,
                "maxInFlight": 4,
                "maxInFlightBytes": 262144,
                "deliveryTimeoutMs": DELIVERY_DEADLINE_MS
            }
        }
    });
    let new_provider = || {
        KafkaMessagingProvider::configured(
            provider_settings.clone(),
            Arc::new(TestSecrets),
            Arc::new(PolicyEgressAuthorizer::new(
                policy.clone(),
                LoopbackResolver,
            )),
            None,
        )
        .expect("configure Kafka provider")
    };
    let first_provider = new_provider();
    CapabilityInvoker::invoke(
        &first_provider,
        PUBLISH_CAPABILITY,
        json!({
            "resource": "orders",
            "destination": topic,
            "key": null,
            "headers": {},
            "payload": {"kind": "inline", "value": {"restart": "redeliver"}},
            "effect_key": EFFECT_KEY
        }),
    )
    .await
    .expect("publish restart fixture");
    let original_window = CapabilityInvoker::invoke(
        &first_provider,
        CONSUME_CAPABILITY,
        json!({
            "subscription": "orders-worker",
            "max_messages": 1,
            "max_bytes": 1024,
            "max_wait_ms": 20000,
            "lease_ms": 10000,
            "ack_mode": "explicit"
        }),
    )
    .await
    .expect("consume before restart");
    let original_receipt = original_window["messages"][0]["receipt"].clone();
    let original_delivery_id = original_receipt["deliveryId"].clone();

    // Act
    drop(first_provider);
    let restarted_provider = new_provider();
    let stale_ack = CapabilityInvoker::invoke(
        &restarted_provider,
        ACK_CAPABILITY,
        json!({"receipts": [original_receipt]}),
    )
    .await
    .expect_err("receipt from the old Host process is unknown");
    let redelivered_window = CapabilityInvoker::invoke(
        &restarted_provider,
        CONSUME_CAPABILITY,
        json!({
            "subscription": "orders-worker",
            "max_messages": 1,
            "max_bytes": 1024,
            "max_wait_ms": 20000,
            "lease_ms": 10000,
            "ack_mode": "explicit"
        }),
    )
    .await
    .expect("redeliver uncommitted message after restart");
    let redelivered_receipt = redelivered_window["messages"][0]["receipt"].clone();
    let ack = CapabilityInvoker::invoke(
        &restarted_provider,
        ACK_CAPABILITY,
        json!({"receipts": [redelivered_receipt.clone()]}),
    )
    .await
    .expect("ACK redelivered message");

    // Assert
    assert_eq!(stale_ack.code, "MESSAGING_LEASE_UNKNOWN");
    assert_eq!(redelivered_receipt["deliveryId"], original_delivery_id);
    assert_eq!(
        redelivered_window["messages"][0]["payload"]["value"]["restart"],
        "redeliver"
    );
    assert_eq!(ack["acknowledged"], 1);
}

#[tokio::test]
async fn real_kafka_rebalance_redelivers_uncommitted_partition_to_second_host() {
    // Arrange
    if var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!(
            "SKIP Kafka rebalance conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return;
    }
    let kafka = Kafka::default().start().await.expect("start Kafka");
    let port = kafka
        .get_host_port_ipv4(KAFKA_PORT)
        .await
        .expect("mapped Kafka port");
    let bootstrap = format!("127.0.0.1:{port}");
    let topic = "flektor.messaging.host-rebalance";
    let group = "flektor-messaging-host-rebalance";
    let admin: AdminClient<_> = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .create()
        .expect("create admin client");
    let created = admin
        .create_topics(
            &[NewTopic::new(topic, 2, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await
        .expect("create two-partition fixture topic");
    assert!(created[0].as_ref().is_ok());
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .create()
        .expect("create fixture producer");
    for partition in 0..2 {
        for index in 0..2 {
            let payload = format!(r#"{{"partition":{partition},"index":{index}}}"#);
            let key = format!("key-{partition}-{index}");
            producer
                .send(
                    FutureRecord::to(topic)
                        .partition(partition)
                        .key(&key)
                        .payload(&payload),
                    Duration::from_secs(5),
                )
                .await
                .expect("publish partition fixture");
        }
    }
    let first_host = Arc::new(kafka_provider(&bootstrap, port, topic, group, 8));
    let second_host = Arc::new(kafka_provider(&bootstrap, port, topic, group, 8));
    let group_observer = kafka_group_observer(&bootstrap);
    let first_window = CapabilityInvoker::invoke(
        first_host.as_ref(),
        CONSUME_CAPABILITY,
        json!({
            "subscription": "orders-worker",
            "max_messages": 4,
            "max_bytes": 4096,
            "max_wait_ms": 20000,
            "lease_ms": 30000,
            "ack_mode": "explicit"
        }),
    )
    .await
    .expect("first Host consumes both partitions before rebalance");
    let first_receipts = first_window["messages"]
        .as_array()
        .expect("first messages")
        .iter()
        .map(|message| message["receipt"].clone())
        .collect::<Vec<_>>();
    assert_eq!(first_receipts.len(), 4);
    assert_eq!(
        first_receipts
            .iter()
            .map(|receipt| receipt["partition"].as_i64().expect("partition"))
            .collect::<CollectionsBTreeSet<_>>()
            .len(),
        2
    );

    // Act
    let second_host_for_consume = Arc::clone(&second_host);
    let second_consume = tokio::spawn(async move {
        CapabilityInvoker::invoke(
            second_host_for_consume.as_ref(),
            CONSUME_CAPABILITY,
            json!({
                "subscription": "orders-worker",
                "max_messages": 1,
                "max_bytes": 4096,
                "max_wait_ms": 30000,
                "lease_ms": 30000,
                "ack_mode": "explicit"
            }),
        )
        .await
    });
    let first_host_for_poll = Arc::clone(&first_host);
    let first_rebalance_poll = tokio::spawn(async move {
        CapabilityInvoker::invoke(
            first_host_for_poll.as_ref(),
            CONSUME_CAPABILITY,
            json!({
                "subscription": "orders-worker",
                "max_messages": 1,
                "max_bytes": 4096,
                "max_wait_ms": 20000,
                "lease_ms": 30000,
                "ack_mode": "explicit"
            }),
        )
        .await
    });
    wait_for_group_members(Arc::clone(&group_observer), group, 2).await;
    let first_rebalance_poll = first_rebalance_poll
        .await
        .expect("first Host rebalance poll task");
    if let Err(error) = first_rebalance_poll {
        assert_eq!(error.code, "MESSAGING_REBALANCED");
    }
    let second_window = second_consume
        .await
        .expect("second Host consume task")
        .expect("second Host joins group and receives the reassigned partition");
    assert!(
        !second_window["messages"]
            .as_array()
            .is_none_or(Vec::is_empty)
    );
    let redelivered_receipt = second_window["messages"][0]["receipt"].clone();
    let ack_config: AckConfig = serde_json::from_value(json!({
        "receipts": [redelivered_receipt.clone()]
    }))
    .expect("redelivered receipt matches the ACK contract");
    ack_config
        .validate()
        .expect("redelivered receipt satisfies ACK bounds");
    let redelivery_ack = CapabilityInvoker::invoke(
        second_host.as_ref(),
        ACK_CAPABILITY,
        serde_json::to_value(ack_config).expect("serialize validated ACK"),
    )
    .await
    .expect("second Host commits its redelivery");
    let prior_owner_receipt = first_receipts
        .iter()
        .find(|receipt| receipt["deliveryId"] == redelivered_receipt["deliveryId"])
        .expect("the redelivered message had an unacknowledged first owner")
        .clone();
    let duplicate_owner_ack = CapabilityInvoker::invoke(
        first_host.as_ref(),
        ACK_CAPABILITY,
        json!({"receipts": [prior_owner_receipt]}),
    )
    .await
    .expect("duplicate ACK of the same durable offset is idempotent");

    // Assert
    assert!(
        first_receipts
            .iter()
            .any(|receipt| receipt["deliveryId"] == redelivered_receipt["deliveryId"])
    );
    assert_eq!(redelivery_ack["acknowledged"], 1);
    assert_eq!(duplicate_owner_ack["acknowledged"], 1);
    assert_eq!(
        duplicate_owner_ack["committedOffsets"][0]["nextOffset"],
        redelivery_ack["committedOffsets"][0]["nextOffset"]
    );
}

#[tokio::test]
async fn real_kafka_cancelled_partial_window_rewinds_for_redelivery() {
    // Arrange
    if var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!(
            "SKIP Kafka consume-cancellation conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return;
    }
    let kafka = Kafka::default().start().await.expect("start Kafka");
    let port = kafka
        .get_host_port_ipv4(KAFKA_PORT)
        .await
        .expect("mapped Kafka port");
    let bootstrap = format!("127.0.0.1:{port}");
    let topic = "flektor.messaging.consume-cancellation";
    let group = "flektor-messaging-consume-cancellation";
    let admin: AdminClient<_> = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .create()
        .expect("create admin client");
    let created = admin
        .create_topics(
            &[NewTopic::new(topic, 1, TopicReplication::Fixed(1))],
            &AdminOptions::new(),
        )
        .await
        .expect("create fixture topic");
    assert!(created[0].as_ref().is_ok());
    let producer: FutureProducer = ClientConfig::new()
        .set("bootstrap.servers", &bootstrap)
        .create()
        .expect("create fixture producer");
    producer
        .send(
            FutureRecord::to(topic)
                .key("cancel-retry")
                .payload(r#"{"afterCancellation":true}"#),
            Duration::from_secs(5),
        )
        .await
        .expect("publish cancellation fixture");
    let provider = Arc::new(kafka_provider(&bootstrap, port, topic, group, 4));
    let group_observer = kafka_group_observer(&bootstrap);
    let pending_provider = Arc::clone(&provider);
    let pending_window = tokio::spawn(async move {
        CapabilityInvoker::invoke(
            pending_provider.as_ref(),
            CONSUME_CAPABILITY,
            json!({
                "subscription": "orders-worker",
                "max_messages": 2,
                "max_bytes": 4096,
                "max_wait_ms": 30000,
                "lease_ms": 30000,
                "ack_mode": "explicit"
            }),
        )
        .await
    });

    // Act
    wait_for_group_members(group_observer, group, 1).await;
    TaskYieldNow().await;
    pending_window.abort();
    assert!(
        pending_window
            .await
            .expect_err("partial consume was aborted")
            .is_cancelled()
    );
    let redelivery = CapabilityInvoker::invoke(
        provider.as_ref(),
        CONSUME_CAPABILITY,
        json!({
            "subscription": "orders-worker",
            "max_messages": 1,
            "max_bytes": 4096,
            "max_wait_ms": 10000,
            "lease_ms": 10000,
            "ack_mode": "explicit"
        }),
    )
    .await
    .expect("canceled window releases its read resources");
    let receipt = redelivery["messages"][0]["receipt"].clone();
    let ack = CapabilityInvoker::invoke(
        provider.as_ref(),
        ACK_CAPABILITY,
        json!({"receipts": [receipt]}),
    )
    .await
    .expect("ACK cancellation redelivery");

    // Assert
    assert_eq!(redelivery["messages"].as_array().map(Vec::len), Some(1));
    assert_eq!(
        redelivery["messages"][0]["payload"]["value"]["afterCancellation"],
        true
    );
    assert_eq!(ack["acknowledged"], 1);
}

#[tokio::test]
async fn real_kafka_consume_rejects_a_broker_denied_by_host_egress() {
    // Arrange
    if var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!(
            "SKIP Kafka egress-denial conformance: set FLEKTOR_TEST_SERVICES=1 to run service tests"
        );
        return;
    }
    let kafka = Kafka::default().start().await.expect("start Kafka");
    let port = kafka
        .get_host_port_ipv4(KAFKA_PORT)
        .await
        .expect("mapped Kafka port");
    let bootstrap = format!("127.0.0.1:{port}");
    let provider = KafkaMessagingProvider::configured(
        json!({
            "bindings": {
                "orders": {
                    "bootstrapServers": [bootstrap],
                    "security": {"mode": "plaintext"},
                    "subscriptions": {
                        "orders-worker": {
                            "topic": "flektor.messaging.egress-denied",
                            "groupId": "flektor-messaging-egress-denied"
                        }
                    },
                    "maxBytes": 65536,
                    "maxConsumeBytes": 65536,
                    "maxInFlight": 4,
                    "maxInFlightBytes": 262144,
                    "deliveryTimeoutMs": 5000
                }
            }
        }),
        Arc::new(TestSecrets),
        Arc::new(PolicyEgressAuthorizer::new(
            EgressPolicy::default(),
            LoopbackResolver,
        )),
        None,
    )
    .expect("configure provider with default-deny egress");

    // Act
    let error = CapabilityInvoker::invoke(
        &provider,
        CONSUME_CAPABILITY,
        json!({
            "subscription": "orders-worker",
            "max_messages": 1,
            "max_bytes": 4096,
            "max_wait_ms": 1000,
            "lease_ms": 10000,
            "ack_mode": "explicit"
        }),
    )
    .await
    .expect_err("Host egress policy denies the Kafka broker");

    // Assert
    assert_eq!(error.code, "FLEKTOR.EGRESS.DENIED");
}
