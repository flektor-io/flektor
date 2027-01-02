//! External-consumer coverage for the Rust Host construction API.
#![cfg(feature = "runtime")]

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;

use chrono::{Duration, Utc};
use flektor_contracts::domain::context::Principal;
use flektor_contracts::ports::SecretRef;
use flektor_sdk::host::{
    HostAdapterSections, HostAuditProducerOptions, HostAuditQueryOptions, HostBusinessAuditOptions,
    HostCallerOptions, HostConfigError, HostCoordinationComponent, HostCoordinationOptions,
    HostDurabilityOptions, HostEventSourceOptions, HostEventSourceScope, HostExecutionOptions,
    HostGitHubEvent, HostGitHubIdentity, HostGitHubInstallation, HostHttpIngressLimits,
    HostHttpIngressOptions, HostHttpIngressProfile, HostHttpIngressRoute, HostHttpIngressScope,
    HostHttpIngressSecret, HostHttpIngressSecrets, HostIdentityOptions, HostJobQueueOptions,
    HostKafkaFlowControl, HostKafkaSaslMechanism, HostKafkaSecurity, HostKafkaTopology,
    HostObjectStorageComponent, HostObjectStorageOptions, HostS3Addressing, HostS3Encryption,
    HostS3ObjectStorageOptions, HostSecretsOptions, HostStorageBase, HostStorageModule,
    HostVaultAuthentication, HostVisibilityOptions, HostVisibilityScope, HostWorkerOptions,
};
use flektor_sdk::{HostOptions, StorageOptions};
use serde_json::json;

fn postgres_literal() -> HostDurabilityOptions {
    HostDurabilityOptions::Postgres {
        connection: SecretRef::new("postgres/test-dsn"),
        schema: None,
        base: None,
        modules: Vec::new(),
        promise_escrow_key: None,
    }
}

#[test]
fn rfc020_13a_rejects_passwordless_redis_before_connecting() {
    let sections: HostAdapterSections = serde_json::from_value(json!({
        "coordination": {
            "backend": "redis",
            "endpoint": "redis://127.0.0.1:1",
            "namespace": "orders",
            "username": "worker"
        }
    }))
    .expect("passwordless Redis section deserializes");
    let storage = StorageOptions::default()
        .with_durability(
            postgres_literal(),
            HostWorkerOptions::default(),
            HostExecutionOptions::default(),
        )
        .with_adapter_sections(sections);

    let error = HostOptions::builder()
        .storage(storage)
        .build()
        .expect_err("Redis ACL user without password is invalid");

    assert!(matches!(&error, HostConfigError::InvalidValue { .. }));
    assert_eq!(error.field(), "hostConfig.coordination.password");
}

#[test]
fn rfc020_13a_public_constructors_build_and_round_trip_sections() {
    let redis = HostCoordinationOptions::redis("rediss://cache.example:6380", "orders")
        .expect("valid Redis endpoint")
        .with_username("worker")
        .with_password(SecretRef::new("vault:redis/password"))
        .with_components(BTreeSet::from([HostCoordinationComponent::Cache]))
        .with_pool_size(16)
        .with_connect_timeout_ms(250)
        .with_command_timeout_ms(500);
    let topology = HostKafkaTopology::new(3, 2, 86_400_000).expect("valid topic topology");
    let security = HostKafkaSecurity::tls(None).expect("TLS without a custom CA");
    let sasl = HostKafkaSecurity::sasl_tls(
        HostKafkaSaslMechanism::ScramSha256,
        SecretRef::new("vault:kafka/username"),
        SecretRef::new("vault:kafka/password"),
        None,
    )
    .expect("valid SASL TLS credentials");
    let jobs = HostJobQueueOptions::kafka("broker.example:9093", "jobs", "workers")
        .expect("complete Kafka job queue")
        .with_security(security.clone())
        .with_topology(topology)
        .with_max_message_bytes(1_048_576)
        .with_max_in_flight(32)
        .with_max_in_flight_bytes(4_194_304);
    let _flow_control = HostKafkaFlowControl::default()
        .with_max_message_bytes(1_048_576)
        .with_max_in_flight(32)
        .with_max_in_flight_bytes(4_194_304);
    let _sasl_queue = HostJobQueueOptions::kafka("broker.example:9093", "secure-jobs", "workers")
        .expect("complete Kafka queue")
        .with_security(sasl);
    let scope =
        HostEventSourceScope::new("acme", "checkout", "production").expect("valid event scope");
    let event_source = HostEventSourceOptions::kafka(
        "github",
        "broker.example:9093",
        "github-events",
        "flektor-github",
        scope,
    )
    .expect("complete event source")
    .with_security(security)
    .with_binding_id("github-events")
    .with_topology(topology)
    .with_max_message_bytes(524_288);

    let caller_grants = serde_json::from_value(json!([
        {"organization": "acme", "role": "workflow_user"}
    ]))
    .expect("valid caller grants");
    let caller =
        HostCallerOptions::new("orders-service", caller_grants).expect("valid identity caller");
    let identity = HostIdentityOptions::new(
        "https://issuer.example",
        "https://issuer.example/jwks",
        vec![caller],
    )
    .expect("valid OIDC settings")
    .with_ca_file("/etc/ssl/custom-ca.pem");

    let now = Utc::now();
    let current = HostHttpIngressSecret::new(
        SecretRef::new("vault:ingress/current"),
        now - Duration::minutes(1),
        now + Duration::hours(1),
    )
    .expect("valid current secret window");
    let next = HostHttpIngressSecret::new(
        SecretRef::new("vault:ingress/next"),
        now + Duration::minutes(5),
        now + Duration::hours(1),
    )
    .expect("valid next secret window");
    let secrets = HostHttpIngressSecrets::new(current)
        .expect("valid active secret window")
        .with_next(next);
    let event = HostGitHubEvent::new(BTreeSet::from(["/repository/id".into()]))
        .expect("valid GitHub event shape")
        .with_identity(HostGitHubIdentity::DeliveryGuid);
    let installation =
        HostGitHubInstallation::new("/installation/id", BTreeSet::from(["1234".into()]))
            .expect("valid installation allowlist");
    let profile = HostHttpIngressProfile::github(
        secrets,
        "https://github.com/acme/orders",
        BTreeMap::from([("push".into(), event)]),
    )
    .expect("valid GitHub profile")
    .with_installation(installation)
    .expect("installation applies to a GitHub profile");
    let http_scope =
        HostHttpIngressScope::new("acme", "checkout", "production").expect("valid ingress scope");
    let route = HostHttpIngressRoute::builder(
        "/hooks/github",
        http_scope,
        "github-events",
        Principal::anonymous(),
        profile,
    )
    .with_limits(HostHttpIngressLimits::default().with_max_body_bytes(1_048_576))
    .build()
    .expect("valid HTTP ingress route");
    let ingress = HostHttpIngressOptions::new(
        "127.0.0.1:8080"
            .parse::<SocketAddr>()
            .expect("socket address"),
        vec![route],
    )
    .expect("valid HTTP listener")
    .with_global_concurrency(32)
    .with_max_connections(128);

    let producer = HostAuditProducerOptions::new(
        "payments",
        json!({"type": "object", "properties": {}, "additionalProperties": false}),
    )
    .expect("valid business-audit schema");
    let audit = HostBusinessAuditOptions::postgres(
        SecretRef::new("vault:audit/cursor-key"),
        vec![producer],
    )
    .expect("valid business-audit settings")
    .with_query(HostAuditQueryOptions::new(true));
    let visibility_scope =
        HostVisibilityScope::new("acme", "checkout", "production").expect("valid visibility scope");
    let visibility = HostVisibilityOptions::new(
        SecretRef::new("vault:visibility/cursor-key"),
        vec![visibility_scope],
    )
    .expect("valid visibility settings")
    .with_previous_cursor_key(SecretRef::new("vault:visibility/previous-cursor-key"));
    let vault = HostSecretsOptions::vault(
        "https://vault.example",
        HostVaultAuthentication::token(SecretRef::new("env:VAULT_TOKEN"))
            .expect("valid token secret reference"),
    )
    .with_mount("flektor")
    .with_request_timeout_ms(5_000)
    .with_refresh_before_expiry_ms(30_000)
    .with_max_retries(2);
    let _app_role = HostVaultAuthentication::app_role(
        SecretRef::new("env:VAULT_ROLE_ID"),
        SecretRef::new("env:VAULT_SECRET_ID"),
    )
    .expect("valid AppRole references");
    let _kubernetes = HostVaultAuthentication::kubernetes(
        "flektor",
        SecretRef::new("file:/var/run/secrets/kubernetes.io/serviceaccount/token"),
    )
    .expect("valid Kubernetes references");
    let s3 = HostObjectStorageOptions::s3(
        HostS3ObjectStorageOptions::new("https://objects.example", "us-east-1", "flektor-data")
            .with_prefix("flektor/v1")
            .with_addressing(HostS3Addressing::Path)
            .with_access_key(SecretRef::new("vault:s3/access-key"))
            .with_secret_key(SecretRef::new("vault:s3/secret-key"))
            .with_session_token(SecretRef::new("vault:s3/session-token"))
            .with_sts_endpoint("https://sts.example")
            .with_server_side_encryption(HostS3Encryption::Aes256)
            .with_components(vec![HostObjectStorageComponent::Blobs])
            .with_timeout_ms(10_000)
            .with_max_retries(2),
    );
    let sections = HostAdapterSections::default()
        .with_secrets(vault)
        .with_coordination(redis)
        .with_job_queue(jobs)
        .with_event_sources(vec![event_source])
        .with_object_storage(s3)
        .with_http_ingress(ingress)
        .with_business_audit(audit)
        .with_visibility(visibility)
        .with_identity(identity);

    let encoded = serde_json::to_value(&sections).expect("serialize Host sections");
    let decoded: HostAdapterSections =
        serde_json::from_value(encoded).expect("deserialize Host sections");

    assert_eq!(decoded, sections);
}

#[test]
fn rfc020_13a_postgres_literal_and_constructor_keep_defaults() {
    let literal = postgres_literal();
    let constructor = HostDurabilityOptions::postgres(SecretRef::new("postgres/test-dsn"));
    let encoded_literal = serde_json::to_value(&literal).expect("serialize old literal");
    let encoded_constructor = serde_json::to_value(&constructor).expect("serialize constructor");
    let round_trip: HostDurabilityOptions =
        serde_json::from_value(encoded_literal.clone()).expect("round trip old literal");

    assert_eq!(literal, constructor);
    assert_eq!(round_trip, literal);
    assert_eq!(encoded_literal, encoded_constructor);

    let configured = HostDurabilityOptions::postgres(SecretRef::new("postgres/test-dsn"))
        .with_schema("tenant_a")
        .with_base(HostStorageBase::Minimal)
        .with_modules(vec![HostStorageModule::Audit])
        .expect("PostgreSQL module setter")
        .with_promise_escrow_key(SecretRef::new("vault:promises/key"))
        .expect("PostgreSQL escrow setter");
    assert_eq!(
        serde_json::to_value(configured).expect("serialize configured durability"),
        json!({
            "backend": "postgres",
            "connection": {"type": "secret_ref", "ref": "postgres/test-dsn"},
            "schema": "tenant_a",
            "base": "minimal",
            "modules": ["audit"],
            "promiseEscrowKey": {"type": "secret_ref", "ref": "vault:promises/key"}
        })
    );
}

#[test]
fn rfc020_13a_business_audit_requires_its_durability_module() {
    let producer = HostAuditProducerOptions::new(
        "payments",
        json!({"type": "object", "properties": {}, "additionalProperties": false}),
    )
    .expect("valid audit producer");
    let audit = HostBusinessAuditOptions::postgres(
        SecretRef::new("vault:audit/cursor-key"),
        vec![producer],
    )
    .expect("valid audit configuration");
    let storage = StorageOptions::default()
        .with_durability(
            HostDurabilityOptions::postgres(SecretRef::new("postgres/test-dsn")),
            HostWorkerOptions::default(),
            HostExecutionOptions::default(),
        )
        .with_adapter_sections(HostAdapterSections::default().with_business_audit(audit));

    let error = HostOptions::builder()
        .storage(storage)
        .build()
        .expect_err("business audit requires the audit module");

    assert_eq!(error.field(), "hostConfig.businessAudit");

    let producer = HostAuditProducerOptions::new(
        "payments",
        json!({"type": "object", "properties": {}, "additionalProperties": false}),
    )
    .expect("valid audit producer");
    let audit = HostBusinessAuditOptions::postgres(
        SecretRef::new("vault:audit/cursor-key"),
        vec![producer],
    )
    .expect("valid audit configuration");
    let durability = HostDurabilityOptions::postgres(SecretRef::new("postgres/test-dsn"))
        .with_modules(vec![HostStorageModule::Audit])
        .expect("select the audit module");
    let storage = StorageOptions::default()
        .with_durability(
            durability,
            HostWorkerOptions::default(),
            HostExecutionOptions::default(),
        )
        .with_adapter_sections(HostAdapterSections::default().with_business_audit(audit));
    HostOptions::builder()
        .storage(storage)
        .build()
        .expect("business audit builds when its module is selected");
}

#[test]
fn rfc020_13a_durability_module_setters_reject_stateless() {
    let modules = HostDurabilityOptions::Stateless
        .with_modules(vec![HostStorageModule::Audit])
        .expect_err("stateless durability has no module list");
    let escrow = HostDurabilityOptions::Stateless
        .with_promise_escrow_key(SecretRef::new("vault:promises/key"))
        .expect_err("stateless durability has no promise key");

    assert_eq!(modules.field(), "hostConfig.durability.modules");
    assert_eq!(escrow.field(), "hostConfig.durability.promiseEscrowKey");
}

#[test]
fn rfc020_13a_invalid_constructor_inputs_are_rejected() {
    assert!(HostKafkaTopology::new(0, 1, 1).is_err());
    assert!(HostCoordinationOptions::redis("redis://cache.example:6379", "orders").is_err());
    assert!(HostJobQueueOptions::kafka("bad host:9092", "jobs", "workers").is_err());
    assert!(HostJobQueueOptions::kafka("broker.example:9092", "bad topic", "workers").is_err());
    assert!(HostEventSourceScope::new("acme", "", "production").is_err());
    assert!(HostHttpIngressScope::new("acme", "", "production").is_err());
    assert!(
        HostIdentityOptions::new(
            "https://issuer.example",
            "http://issuer.example/jwks",
            Vec::new()
        )
        .is_err()
    );
    assert!(
        HostIdentityOptions::new(
            "https://issuer.example",
            "https://user:password@issuer.example/jwks",
            Vec::new()
        )
        .is_err()
    );
    assert!(HostAuditProducerOptions::new("payments", json!({"type": "string"})).is_err());
}

#[test]
fn rfc020_13a_rejects_duplicate_event_sources_and_internal_topics() {
    let source = || {
        HostEventSourceOptions::kafka(
            "orders",
            "127.0.0.1:9092",
            "orders-events",
            "flektor-orders",
            HostEventSourceScope::new("acme", "orders", "production").expect("valid event scope"),
        )
        .expect("valid event source")
    };
    let duplicate_sources = StorageOptions::default()
        .with_durability(
            postgres_literal(),
            HostWorkerOptions::default(),
            HostExecutionOptions::default(),
        )
        .with_adapter_sections(
            HostAdapterSections::default().with_event_sources(vec![source(), source()]),
        );
    let duplicate_error = HostOptions::builder()
        .storage(duplicate_sources)
        .build()
        .expect_err("source names must be unique");
    assert_eq!(duplicate_error.field(), "hostConfig.eventSources[1].name");

    let queue = HostJobQueueOptions::kafka("127.0.0.1:9092", "orders-events", "workers")
        .expect("valid internal queue");
    let conflicting = StorageOptions::default()
        .with_durability(
            postgres_literal(),
            HostWorkerOptions::default(),
            HostExecutionOptions::default(),
        )
        .with_adapter_sections(
            HostAdapterSections::default()
                .with_job_queue(queue)
                .with_event_sources(vec![source()]),
        );
    let topic_error = HostOptions::builder()
        .storage(conflicting)
        .build()
        .expect_err("event sources cannot consume the internal job topic");
    assert_eq!(topic_error.field(), "hostConfig.eventSources[0].topic");

    let binding = |name: &str| {
        HostEventSourceOptions::kafka(
            name,
            "127.0.0.1:9092",
            "orders-events",
            "flektor-orders",
            HostEventSourceScope::new("acme", "orders", "production").expect("valid event scope"),
        )
        .expect("valid event source")
        .with_binding_id("shared-binding")
    };
    let duplicate_binding = StorageOptions::default()
        .with_durability(
            postgres_literal(),
            HostWorkerOptions::default(),
            HostExecutionOptions::default(),
        )
        .with_adapter_sections(
            HostAdapterSections::default()
                .with_event_sources(vec![binding("orders-a"), binding("orders-b")]),
        );
    let binding_error = HostOptions::builder()
        .storage(duplicate_binding)
        .build()
        .expect_err("one scope and binding must have one event source");
    assert_eq!(
        binding_error.field(),
        "hostConfig.eventSources[1].bindingId"
    );
}

#[test]
fn rfc020_13a_event_sources_require_quarantine_before_provider_startup() {
    let source = HostEventSourceOptions::kafka(
        "orders",
        "127.0.0.1:9092",
        "orders-events",
        "flektor-orders",
        HostEventSourceScope::new("acme", "orders", "production").expect("valid event scope"),
    )
    .expect("valid event source");
    let storage = StorageOptions::default()
        .with_durability(
            postgres_literal(),
            HostWorkerOptions::default(),
            HostExecutionOptions::default(),
        )
        .with_adapter_sections(HostAdapterSections::default().with_event_sources(vec![source]));

    let error = HostOptions::builder()
        .storage(storage)
        .build()
        .expect_err("event source quarantine is checked before provider startup");

    assert_eq!(error.field(), "hostConfig.eventSources");
}

#[test]
fn rfc020_13a_http_ingress_rejects_duplicate_routes() {
    let route = || {
        HostHttpIngressRoute::builder(
            "/hooks/orders",
            HostHttpIngressScope::new("acme", "orders", "production").expect("valid ingress scope"),
            "orders-events",
            Principal::anonymous(),
            HostHttpIngressProfile::cloud_events(),
        )
        .build()
        .expect("valid ingress route")
    };
    let error = HostHttpIngressOptions::new(
        "127.0.0.1:8080".parse().expect("socket address"),
        vec![route(), route()],
    )
    .expect_err("route paths and binding pairs must be unique");

    assert_eq!(error.field(), "hostConfig.httpIngress.routes");
}

#[test]
fn rfc020_13a_rejects_external_plaintext_and_accepts_tls() {
    let make_storage = |queue| {
        StorageOptions::default()
            .with_durability(
                postgres_literal(),
                HostWorkerOptions::default(),
                HostExecutionOptions::default(),
            )
            .with_adapter_sections(HostAdapterSections::default().with_job_queue(queue))
    };
    let plaintext = HostJobQueueOptions::kafka("broker.example:9092", "jobs", "workers")
        .expect("required job queue fields are valid");
    let error = HostOptions::builder()
        .storage(make_storage(plaintext))
        .build()
        .expect_err("external Kafka brokers require TLS");
    assert_eq!(error.field(), "hostConfig.jobQueue.security");

    let tls = HostKafkaSecurity::tls(None).expect("valid TLS selection");
    let secure = HostJobQueueOptions::kafka("broker.example:9093", "jobs", "workers")
        .expect("required job queue fields are valid")
        .with_security(tls);
    HostOptions::builder()
        .storage(make_storage(secure))
        .build()
        .expect("TLS allows an external broker");
}

#[test]
fn rfc020_13a_object_storage_requires_artifacts_module() {
    let object_storage = HostObjectStorageOptions::s3(HostS3ObjectStorageOptions::new(
        "https://objects.example",
        "us-east-1",
        "flektor-data",
    ));
    let without_module = StorageOptions::default()
        .with_durability(
            HostDurabilityOptions::postgres(SecretRef::new("postgres/test-dsn")),
            HostWorkerOptions::default(),
            HostExecutionOptions::default(),
        )
        .with_adapter_sections(
            HostAdapterSections::default().with_object_storage(object_storage.clone()),
        );
    let error = HostOptions::builder()
        .storage(without_module)
        .build()
        .expect_err("S3 object storage requires the artifacts module");
    assert_eq!(error.field(), "hostConfig.objectStorage");

    let insecure_sts = HostObjectStorageOptions::s3(
        HostS3ObjectStorageOptions::new("https://objects.example", "us-east-1", "flektor-data")
            .with_components(vec![HostObjectStorageComponent::Blobs])
            .with_sts_endpoint("http://sts.example"),
    );
    let storage = StorageOptions::default()
        .with_durability(
            HostDurabilityOptions::postgres(SecretRef::new("postgres/test-dsn")),
            HostWorkerOptions::default(),
            HostExecutionOptions::default(),
        )
        .with_adapter_sections(HostAdapterSections::default().with_object_storage(insecure_sts));
    let error = HostOptions::builder()
        .storage(storage)
        .build()
        .expect_err("external STS endpoints require HTTPS");
    assert_eq!(error.field(), "hostConfig.objectStorage");

    let durability = HostDurabilityOptions::postgres(SecretRef::new("postgres/test-dsn"))
        .with_modules(vec![HostStorageModule::Artifacts])
        .expect("select the artifacts module");
    let with_module = StorageOptions::default()
        .with_durability(
            durability,
            HostWorkerOptions::default(),
            HostExecutionOptions::default(),
        )
        .with_adapter_sections(HostAdapterSections::default().with_object_storage(object_storage));
    HostOptions::builder()
        .storage(with_module)
        .build()
        .expect("S3 object storage builds when its module is selected");

    let blob_storage = HostObjectStorageOptions::s3(
        HostS3ObjectStorageOptions::new("https://objects.example", "us-east-1", "flektor-data")
            .with_components(vec![HostObjectStorageComponent::Blobs]),
    );
    let blobs_only = StorageOptions::default()
        .with_durability(
            HostDurabilityOptions::postgres(SecretRef::new("postgres/test-dsn")),
            HostWorkerOptions::default(),
            HostExecutionOptions::default(),
        )
        .with_adapter_sections(HostAdapterSections::default().with_object_storage(blob_storage));
    HostOptions::builder()
        .storage(blobs_only)
        .build()
        .expect("S3 blob storage does not require artifact manifests");
}
