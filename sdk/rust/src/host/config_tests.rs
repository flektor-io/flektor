use std::collections::BTreeMap as CollectionsBTreeMap;
use std::fs::read_to_string;
use std::time::Duration;

use serde::Deserialize;
use serde_json::{Value, from_value, json, to_value};

use crate::client::{HostOptions, LimitOptions};
use crate::host::{HostProfile, HostProfileSelection};
use flektor_contracts::domain::error::{CoreError, ErrorPhase, FlektorError};
use flektor_contracts::domain::workflow::{DEFAULT_MAX_TIMER_MS, LimitSet, MAX_TIMER_MS};
use flektor_contracts::ports::ScopeGrant;
use flektor_runtime::internal::{
    DefaultSource, EngineRuntimeConfig, KeyKind, RuntimeConfigRegistry,
};

use super::{
    AdapterDeclaration, AdminRole, CredentialIdentity, DEFAULT_MANAGED_RETAINED_PAYLOAD_BYTES,
    HostAdminOptions, HostAdminPolicy, HostConfigEnvelope, HostConfigError, HostConfigInputs,
    HostConfigNormalizer, HostDurabilityOptions, HostStorageBase, HostStorageModule,
    ObservabilityOptions, OperatorBinding, OperatorVersion, OtlpExportProfile, PortBridgeEndpoint,
    PortBridgeProtocol, RemoteAdapterConfig, ScopeCredentialOptions, SecurityOptions,
    effective_host_memory_limit_bytes, managed_retained_payload_default,
    parse_cgroup_v2_memory_limit,
};
use crate::runtime::{RegistryEviction, RuntimeProfile, WorkflowRegistryLimits};
use flektor_host::protocol_impl::ServerTransportLimits;
#[cfg(feature = "postgres")]
use flektor_host::storage_postgres_implementation::PostgresModule;

#[test]
fn redis_tls_origin_requires_the_redis_profile() {
    let envelope = HostConfigEnvelope::parse_managed(&json!({})).expect("parse Host options");
    let inputs = HostConfigInputs {
        egress_origins: vec!["rediss://127.0.0.1:6379".into()],
        allow_private_networks: true,
        ..HostConfigInputs::default()
    };
    let result = HostConfigNormalizer::normalize(envelope, inputs);
    assert!(result.is_err());
    for origin in [
        "redis://127.0.0.1:6379",
        "rediss://user@127.0.0.1:6379",
        "rediss://127.0.0.1:6379/other",
    ] {
        let envelope = HostConfigEnvelope::parse_managed(&json!({})).expect("parse Host options");
        let inputs = HostConfigInputs {
            egress_origins: vec![origin.into()],
            allow_private_networks: true,
            ..HostConfigInputs::default()
        };
        assert!(HostConfigNormalizer::normalize(envelope, inputs).is_err());
    }
}

#[test]
fn rejects_otlp_options_without_a_configured_exporter() {
    let input = json!({"observability": {"otlp": {
        "endpoint": "http://127.0.0.1:4318",
        "headers": {"authorization": {"type": "secret_ref", "ref": "COLLECTOR_TOKEN"}},
        "serviceName": "flektor-test",
        "exportTimeoutMs": 1000,
        "signals": ["traces"]
    }}});
    let envelope = HostConfigEnvelope::parse_managed(&input).expect("parse collector options");
    let result = HostConfigNormalizer::normalize(envelope, HostConfigInputs::default());
    assert_eq!(
        result.expect_err("unsupported collector").field(),
        "hostConfig.observability.otlp"
    );
}

#[test]
fn redis_tls_origin_is_accepted_when_the_composition_ships_redis() {
    // Arrange
    let envelope = HostConfigEnvelope::parse_managed(&json!({})).expect("parse Host options");
    let inputs = HostConfigInputs {
        egress_origins: vec!["rediss://127.0.0.1:6379".into()],
        allow_private_networks: true,
        redis_tls_egress: true,
        ..HostConfigInputs::default()
    };

    // Act
    let result = HostConfigNormalizer::normalize(envelope, inputs);

    // Assert
    assert!(result.is_ok());
}

#[test]
fn otlp_options_are_accepted_when_the_composition_installs_an_exporter() {
    // Arrange
    let input = json!({"observability": {"otlp": {
        "endpoint": "http://127.0.0.1:4318",
        "serviceName": "flektor-test",
        "signals": ["traces"],
        "exportProfile": "summary",
        "maxEventRecordBytes": 512,
        "gzip": true
    }}});
    let envelope = HostConfigEnvelope::parse_managed(&input).expect("parse collector options");
    let inputs = HostConfigInputs {
        managed_otlp: true,
        ..HostConfigInputs::default()
    };

    // Act
    let normalized = HostConfigNormalizer::normalize(envelope, inputs).expect("normalize");

    // Assert
    let otlp = normalized.otlp.expect("normalized OTLP options");
    assert_eq!(otlp.endpoint, "http://127.0.0.1:4318");
    assert_eq!(otlp.export_profile, Some(OtlpExportProfile::Summary));
    assert_eq!(otlp.max_event_record_bytes, Some(512));
    assert_eq!(otlp.gzip, Some(true));
}

#[test]
fn otlp_event_record_limit_is_bounded() {
    // Arrange
    let input = json!({"observability": {"otlp": {
        "endpoint": "http://127.0.0.1:4318",
        "maxEventRecordBytes": 511
    }}});
    let envelope = HostConfigEnvelope::parse_managed(&input).expect("parse collector options");
    let inputs = HostConfigInputs {
        managed_otlp: true,
        ..HostConfigInputs::default()
    };

    // Act
    let error = HostConfigNormalizer::normalize(envelope, inputs)
        .expect_err("record limit falls below its minimum");

    // Assert
    assert_eq!(
        error.field(),
        "hostConfig.observability.otlp.maxEventRecordBytes"
    );
}

#[test]
fn composition_capabilities_cannot_be_enabled_by_serialized_inputs() {
    // Arrange
    let input = json!({"managedOtlp": true, "redisTlsEgress": true});

    // Act
    let result = from_value::<HostConfigInputs>(input);

    // Assert
    assert!(result.is_err());
}

#[test]
fn host_configuration_debug_views_redact_credentials() {
    let secret = "configuration-token-secret";
    let remote_adapter = RemoteAdapterConfig::new("https://adapter.example").with_token(secret);
    let operator = OperatorBinding::new("https://operator.example").with_token(secret);
    let inputs = HostConfigInputs {
        port_bridge_token: Some(secret.into()),
        ..HostConfigInputs::default()
    };
    let endpoint = PortBridgeEndpoint {
        endpoint: "http://127.0.0.1:50052".into(),
        token: Some(secret.into()),
        protocol: PortBridgeProtocol::Connect,
    };
    let envelope = HostConfigEnvelope::parse(&json!({
        "adapters": {"remote": {"remote": {
            "endpoint": "https://adapter.example",
            "token": secret
        }}},
        "operators": {"remote": {"endpoint": "https://operator.example", "token": secret}}
    }))
    .expect("host config");
    let admin_policy = HostAdminPolicy {
        token: secret.into(),
        roles: CollectionsBTreeMap::from([("host".into(), AdminRole::HostAdministrator)]),
    };

    for debug in [
        format!("{remote_adapter:?}"),
        format!("{operator:?}"),
        format!("{inputs:?}"),
        format!("{endpoint:?}"),
        format!("{envelope:?}"),
        format!("{admin_policy:?}"),
    ] {
        assert!(!debug.contains(secret), "credential leaked in {debug}");
    }
}

#[test]
fn durability_defaults_to_stateless_and_accepts_postgres() {
    // Arrange
    let omitted = HostConfigEnvelope::parse(&json!({})).expect("default durability");
    let sqlite = HostConfigEnvelope::parse(&json!({
        "durability": { "backend": "sqlite", "path": "./state/flektor.sqlite" }
    }));
    let postgres = HostConfigEnvelope::parse(&json!({
        "durability": {
            "backend": "postgres",
            "connection": { "type": "secret_ref", "ref": "env:FLEKTOR_DATABASE_URL" },
            "schema": "tenant_one"
        }
    }))
    .expect("postgres durability");

    // Act
    let omitted = HostConfigNormalizer::normalize(omitted, HostConfigInputs::default())
        .expect("normalize defaults");
    let postgres = HostConfigNormalizer::normalize(postgres, HostConfigInputs::default())
        .expect("normalize postgres");

    // Assert
    assert_eq!(omitted.durability, HostDurabilityOptions::Stateless);
    assert!(sqlite.is_err());
    assert!(
        sqlite
            .expect_err("SQLite is no longer a supported backend")
            .to_string()
            .contains("sqlite")
    );
    assert!(matches!(
        postgres.durability,
        HostDurabilityOptions::Postgres { .. }
    ));
}

#[test]
fn timer_ceiling_follows_host_durability_and_can_be_lowered() {
    let stateless = HostConfigNormalizer::normalize(
        HostConfigEnvelope::parse(&json!({})).expect("stateless envelope"),
        HostConfigInputs::default(),
    )
    .expect("stateless config");
    let durable_envelope = json!({
        "durability": {
            "backend": "postgres",
            "connection": { "type": "secret_ref", "ref": "env:FLEKTOR_DATABASE_URL" }
        }
    });
    let durable = HostConfigNormalizer::normalize(
        HostConfigEnvelope::parse(&durable_envelope).expect("durable envelope"),
        HostConfigInputs::default(),
    )
    .expect("durable config");
    let mut partial_limits = to_value(LimitSet::default()).expect("default limits");
    partial_limits
        .as_object_mut()
        .expect("serialized limits object")
        .remove("maxTimerMs");
    let durable_with_partial_limits = HostConfigNormalizer::normalize(
        HostConfigEnvelope::parse(&json!({
            "durability": {
                "backend": "postgres",
                "connection": { "type": "secret_ref", "ref": "env:FLEKTOR_DATABASE_URL" }
            },
            "limits": partial_limits
        }))
        .expect("durable envelope with partial limits"),
        HostConfigInputs::default(),
    )
    .expect("durable config with partial limits");
    let mut lowered_limits = to_value(LimitSet::default()).expect("default limits");
    lowered_limits["maxTimerMs"] = json!(60_000);
    let lowered = HostConfigNormalizer::normalize(
        HostConfigEnvelope::parse(&json!({
            "durability": {
                "backend": "postgres",
                "connection": { "type": "secret_ref", "ref": "env:FLEKTOR_DATABASE_URL" }
            },
            "limits": lowered_limits
        }))
        .expect("lowered durable envelope"),
        HostConfigInputs::default(),
    )
    .expect("lowered durable config");
    let mut one_day_limits = to_value(LimitSet::default()).expect("default limits");
    one_day_limits["maxTimerMs"] = json!(86_400_000);
    let explicitly_one_day = HostConfigNormalizer::normalize(
        HostConfigEnvelope::parse(&json!({
            "durability": {
                "backend": "postgres",
                "connection": { "type": "secret_ref", "ref": "env:FLEKTOR_DATABASE_URL" }
            },
            "limits": one_day_limits
        }))
        .expect("one-day durable envelope"),
        HostConfigInputs::default(),
    )
    .expect("one-day durable config");
    let mut excessive_limits = to_value(LimitSet::default()).expect("default limits");
    excessive_limits["maxTimerMs"] = json!(86_400_001);
    let invalid_stateless = HostConfigNormalizer::normalize(
        HostConfigEnvelope::parse(&json!({
            "limits": excessive_limits
        }))
        .expect("invalid stateless envelope shape"),
        HostConfigInputs::default(),
    );

    assert_eq!(
        stateless.engine_runtime.limits.max_timer_ms,
        DEFAULT_MAX_TIMER_MS
    );
    assert_eq!(durable.engine_runtime.limits.max_timer_ms, MAX_TIMER_MS);
    assert_eq!(
        durable_with_partial_limits
            .engine_runtime
            .limits
            .max_timer_ms,
        MAX_TIMER_MS
    );
    assert_eq!(durable.engine_runtime.promises.max_ttl_ms, MAX_TIMER_MS);
    assert_eq!(
        durable
            .runtime
            .host
            .limits
            .as_ref()
            .map(|limits| limits.max_timer_ms),
        Some(MAX_TIMER_MS)
    );
    assert_eq!(lowered.engine_runtime.limits.max_timer_ms, 60_000);
    assert_eq!(lowered.engine_runtime.promises.max_ttl_ms, 60_000);
    assert_eq!(
        explicitly_one_day.engine_runtime.limits.max_timer_ms,
        DEFAULT_MAX_TIMER_MS
    );
    assert!(matches!(
        invalid_stateless,
        Err(HostConfigError::InvalidValue { field })
            if field == "hostConfig.limits.maxTimerMs"
    ));
}

#[test]
fn durability_rejects_sqlite_invalid_schemas_and_port_bridge_combinations() {
    // Arrange
    let removed_sqlite = HostConfigEnvelope::parse(&json!({
        "durability": { "backend": "sqlite", "path": ":memory:" }
    }));
    let invalid_schema = HostConfigEnvelope::parse(&json!({
        "durability": {
            "backend": "postgres",
            "connection": { "type": "secret_ref", "ref": "env:FLEKTOR_DATABASE_URL" },
            "schema": "1invalid"
        }
    }))
    .expect("typed postgres config");
    let durable = HostConfigEnvelope::parse(&json!({
        "durability": {
            "backend": "postgres",
            "connection": { "type": "secret_ref", "ref": "env:FLEKTOR_DATABASE_URL" }
        }
    }))
    .expect("PostgreSQL durability config");
    let bridge = HostConfigInputs {
        port_bridge_endpoint: Some("http://127.0.0.1:4318".into()),
        ..HostConfigInputs::default()
    };

    // Act
    let schema_error = HostConfigNormalizer::normalize(invalid_schema, HostConfigInputs::default());
    let bridge_error = HostConfigNormalizer::normalize(durable, bridge);

    // Assert
    assert!(removed_sqlite.is_err());
    assert!(
        removed_sqlite
            .expect_err("SQLite is no longer supported")
            .to_string()
            .contains("sqlite")
    );
    assert_eq!(
        schema_error.expect_err("invalid schema").field(),
        "hostConfig.durability"
    );
    assert!(matches!(
        bridge_error,
        Err(HostConfigError::PolicyRejected { .. })
    ));
}

#[test]
fn durable_persistence_accepts_only_auxiliary_adapters() {
    // Arrange
    let normalize = |adapter: &str| {
        let envelope = HostConfigEnvelope::parse(&json!({
            "durability": {
                "backend": "postgres",
                "connection": { "type": "secret_ref", "ref": "env:FLEKTOR_DATABASE_URL" }
            },
            "adapters": { adapter: { "local": true } }
        }))
        .expect("PostgreSQL durability with an adapter");
        HostConfigNormalizer::normalize(
            envelope,
            HostConfigInputs {
                port_bridge_endpoint: Some("http://127.0.0.1:4318".into()),
                port_bridge_token: Some("t".repeat(64)),
                ..HostConfigInputs::default()
            },
        )
    };

    // Act
    let sink = normalize("logSink");
    let store = normalize("executionStore");

    // Assert
    assert!(sink.expect("auxiliary adapter").port_bridge.is_some());
    assert!(matches!(store, Err(HostConfigError::PolicyRejected { .. })));
}

#[test]
fn durability_selects_a_base_and_modules_and_rejects_unknown_names() {
    // Arrange
    let durability = |base: &str, module: &str| {
        HostConfigEnvelope::parse(&json!({
            "durability": {
                "backend": "postgres",
                "connection": { "type": "secret_ref", "ref": "env:FLEKTOR_DATABASE_URL" },
                "base": base,
                "modules": [module]
            }
        }))
    };

    // Act
    let selected = HostConfigNormalizer::normalize(
        durability("minimal", "human-tasks").expect("module selection"),
        HostConfigInputs::default(),
    )
    .expect("normalize module selection");
    let unknown_base = durability("tiny", "promises");
    let unknown_module = durability("standard", "promise");

    // Assert
    assert!(matches!(
        selected.durability,
        HostDurabilityOptions::Postgres {
            base: Some(HostStorageBase::Minimal),
            ref modules,
            ..
        } if *modules == [HostStorageModule::HumanTasks]
    ));
    assert!(unknown_base.is_err());
    assert!(unknown_module.is_err());
}

#[test]
fn the_promises_module_and_its_escrow_key_are_selected_together() {
    // Arrange
    let normalize = |modules: Value, key: Option<&str>| {
        let mut durability = json!({
            "backend": "postgres",
            "connection": { "type": "secret_ref", "ref": "env:FLEKTOR_DATABASE_URL" },
            "modules": modules
        });
        if let Some(reference) = key {
            durability["promiseEscrowKey"] = json!({ "type": "secret_ref", "ref": reference });
        }
        HostConfigNormalizer::normalize(
            HostConfigEnvelope::parse(&json!({ "durability": durability }))
                .expect("durability envelope"),
            HostConfigInputs::default(),
        )
    };

    // Act
    let complete = normalize(json!(["promises"]), Some("env:FLEKTOR_PROMISE_KEY"));
    let without_key = normalize(json!(["promises"]), None);
    let blank_key = normalize(json!(["promises"]), Some(" "));
    let unused_key = normalize(json!(["schedules"]), Some("env:FLEKTOR_PROMISE_KEY"));

    // Assert
    assert!(complete.is_ok());
    for rejected in [without_key, blank_key, unused_key] {
        assert!(
            rejected
                .expect_err("incomplete promise options")
                .to_string()
                .contains("promiseEscrowKey")
        );
    }
}

#[test]
fn the_options_schema_lists_every_storage_module() {
    // Arrange
    let path = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../../scripts/schemas/host-options.schema.json"
    );
    let schema: Value = serde_json::from_str(&read_to_string(path).expect("read options schema"))
        .expect("options schema");

    // Act
    let declared = schema["$defs"]["hostDurability"]["properties"]["modules"]["items"]["enum"]
        .as_array()
        .expect("module names")
        .iter()
        .filter_map(Value::as_str)
        .collect::<Vec<_>>();

    // Assert
    let expected = HostStorageModule::ALL
        .iter()
        .map(|module| module.name())
        .collect::<Vec<_>>();
    assert_eq!(declared, expected);
}

#[cfg(feature = "postgres")]
#[test]
fn storage_modules_match_the_modules_of_the_postgres_adapter() {
    // Arrange
    let adapter = PostgresModule::ALL
        .iter()
        .map(|module| module.name())
        .collect::<Vec<_>>();

    // Act
    let options = HostStorageModule::ALL
        .iter()
        .map(|module| module.name())
        .collect::<Vec<_>>();
    let selected = HostStorageBase::Minimal
        .schema_modules(&[HostStorageModule::Batch])
        .expect("known module");

    // Assert
    assert_eq!(options, adapter);
    assert!(selected.contains(PostgresModule::Visibility));
    assert!(selected.contains(PostgresModule::Retention));
}

#[test]
fn host_profile_selection_is_preserved_by_neutral_host_config() {
    // Arrange
    let selection = HostProfileSelection::new(HostProfile::DurableProduction);
    let envelope = HostConfigEnvelope::parse(&json!({
        "hostProfile": { "id": "durable-production", "version": 1 }
    }))
    .expect("host profile selection");

    // Act
    let normalized = HostConfigNormalizer::normalize(envelope, HostConfigInputs::default())
        .expect("normalized profile config");
    let removed = HostConfigEnvelope::parse(&json!({
        "hostProfile": { "id": "local-sqlite", "version": 1 }
    }));

    // Assert
    assert_eq!(normalized.host_profile, Some(selection));
    assert!(removed.is_err());
}

#[test]
fn normalizer_preserves_provider_settings_in_connector_profile() {
    // Arrange
    let profile = json!({
        "contractVersion": "1.1.0",
        "packages": [{
            "packageId": "flektor-python",
            "namespace": "flektor.python",
            "version": "1.0.0",
            "descriptorDigest": format!("sha256:{}", "a".repeat(64)),
            "kinds": ["FLEKTOR.PYTHON:RUN"]
        }],
        "providerSettings": {
            "flektor-python": {"abiVersion": "flektor.python.abi/v1"}
        }
    });
    let envelope = HostConfigEnvelope::parse(&json!({
        "connectorProfile": profile
    }))
    .expect("connector profile");

    // Act
    let normalized = HostConfigNormalizer::normalize(envelope, HostConfigInputs::default())
        .expect("normalizer preserves provider settings");

    // Assert
    assert_eq!(
        normalized
            .connector_profile
            .as_ref()
            .and_then(|profile| profile.provider_settings.get("flektor-python")),
        Some(&json!({"abiVersion": "flektor.python.abi/v1"}))
    );
    assert_eq!(
        normalized
            .connector_profile
            .as_ref()
            .map(|profile| profile.contract_version.as_str()),
        Some("1.1.0")
    );
}

#[test]
fn admin_plane_defaults_to_protected_and_requires_an_authorizer() {
    // Arrange
    let disabled = HostAdminOptions::default();
    let enabled_without_policy = HostAdminOptions {
        enabled: true,
        ..HostAdminOptions::default()
    };

    // Act
    let default_admin = disabled.normalize().expect("default admin configuration");
    let missing_policy = enabled_without_policy.normalize();

    // Assert
    assert!(default_admin.is_none());
    assert!(matches!(
        missing_policy,
        Err(HostConfigError::InvalidValue { field })
            if field == "hostConfig.admin.policy"
    ));
}

#[test]
fn empty_runtime_uses_the_development_profile() {
    // Arrange
    let envelope = HostConfigEnvelope::parse(&json!({ "runtime": {} }))
        .expect("empty runtime is the default profile");

    // Act
    let normalized = HostConfigNormalizer::normalize(envelope, HostConfigInputs::default())
        .expect("normalize default Host options");

    // Assert
    assert_eq!(normalized.runtime.profile, RuntimeProfile::Development);
}

#[test]
fn host_options_reach_the_engine_runtime_and_transport_limits() {
    // Arrange
    let envelope = HostConfigEnvelope::parse(&json!({
        "worker": {
            "concurrency": 8,
            "maxInFlightActivations": 32,
            "claimLeaseMs": 40000,
            "deliveryRetryDelayMs": 300,
            "shutdownGraceMs": 7000,
            "idleReceiveWaitMs": 25,
            "receiveBatchSize": 4,
            "maxJobWaitMs": 2500,
            "eventDispatchLimit": 12,
            "outboxSweepIntervalMs": 750
        },
        "executions": { "maxInFlight": 12 },
        "caches": {
            "workflowCompilerCapacity": 128,
            "validatedDocumentCapacity": 96,
            "redactionPlanCapacity": 512
        },
        "casRetry": {"maxAttempts": 12, "baseDelayMs": 5, "maxDelayMs": 500},
        "observability": {"spans": {"enabled": true, "sampleRateBasisPoints": 2500}},
        "server": {
            "maxConcurrentStreams": 7,
            "concurrencyPerConnection": 32,
            "http2MaxConcurrentStreams": 9,
            "maxStreamChunkBytes": 32768,
            "http2KeepaliveS": 45,
            "http2KeepaliveTimeoutS": 12,
            "tcpKeepaliveS": 90,
            "headerReadTimeoutMs": 15000,
            "bodyReadTimeoutMs": 45000
        }
    }))
    .expect("parse host options");

    // Act
    let normalized = HostConfigNormalizer::normalize(envelope, HostConfigInputs::default())
        .expect("normalize host options");

    // Assert
    assert_eq!(normalized.engine_runtime.worker.concurrency, 8);
    assert_eq!(
        normalized.engine_runtime.worker.max_in_flight_activations,
        Some(32)
    );
    assert_eq!(normalized.engine_runtime.worker.claim_lease_ms, 40_000);
    assert_eq!(
        normalized.engine_runtime.worker.delivery_retry_delay_ms,
        300
    );
    assert_eq!(normalized.engine_runtime.worker.shutdown_grace_ms, 7_000);
    assert_eq!(normalized.engine_runtime.worker.idle_receive_wait_ms, 25);
    assert_eq!(normalized.engine_runtime.worker.receive_batch_size, 4);
    assert_eq!(normalized.engine_runtime.worker.max_job_wait_ms, 2_500);
    assert_eq!(normalized.engine_runtime.worker.event_dispatch_limit, 12);
    assert_eq!(normalized.engine_runtime.executions.max_in_flight, Some(12));
    assert!(
        normalized
            .host_options_paths
            .contains(&"executions.maxInFlight")
    );
    assert_eq!(
        normalized.engine_runtime.worker.outbox_sweep_interval_ms,
        750
    );
    assert_eq!(normalized.engine_runtime.workflow_compiler_capacity, 128);
    assert_eq!(normalized.engine_runtime.validated_document_capacity, 96);
    assert_eq!(normalized.engine_runtime.redaction_plan_capacity, 512);
    assert_eq!(normalized.engine_runtime.cas_retry_policy.max_attempts, 12);
    assert_eq!(normalized.engine_runtime.cas_retry_policy.base_delay_ms, 5);
    assert_eq!(normalized.engine_runtime.cas_retry_policy.max_delay_ms, 500);
    assert!(normalized.engine_runtime.telemetry.spans.enabled);
    assert_eq!(
        normalized
            .engine_runtime
            .telemetry
            .spans
            .sample_rate_basis_points,
        2500
    );
    assert_eq!(normalized.server.max_concurrent_streams, 7);
    assert_eq!(normalized.transport_limits.concurrency_per_connection, 32);
    assert_eq!(normalized.transport_limits.http2_max_concurrent_streams, 9);
    assert_eq!(normalized.transport_limits.max_stream_chunk_bytes, 32_768);
    assert_eq!(
        normalized.transport_limits.http2_keepalive_interval,
        Duration::from_secs(45)
    );
    assert_eq!(
        normalized.transport_limits.http2_keepalive_timeout,
        Duration::from_secs(12)
    );
    assert_eq!(
        normalized.transport_limits.tcp_keepalive,
        Duration::from_secs(90)
    );
    assert_eq!(
        normalized.transport_limits.header_read_timeout,
        Duration::from_millis(15_000)
    );
    assert_eq!(
        normalized.transport_limits.body_read_timeout,
        Duration::from_millis(45_000)
    );
}

#[test]
fn host_options_normalize_workflow_registry_limits() {
    let envelope = HostConfigEnvelope::parse(&json!({
        "limits": {
            "registeredWorkflowVersions": 128,
            "registeredDefinitionBytes": 8388608,
            "registryEviction": "lru"
        }
    }))
    .expect("parse registry limits");

    let normalized = HostConfigNormalizer::normalize(envelope, HostConfigInputs::default())
        .expect("normalize registry limits");

    assert_eq!(
        normalized.workflow_registry_limits,
        WorkflowRegistryLimits {
            registered_workflow_versions: 128,
            registered_definition_bytes: 8 * 1024 * 1024,
            registry_eviction: RegistryEviction::Lru,
        }
    );
}

#[test]
fn host_queue_capacity_reaches_runtime_config_and_effective_origin() {
    // Arrange
    let mut options = HostOptions::default();
    options.storage.worker.concurrency = Some(1);
    options.storage.queue.capacity = Some(32_768);

    // Act
    let normalized = options.normalized().expect("normalize queue option");

    // Assert
    assert_eq!(normalized.engine_runtime.queue.capacity, 32_768);
    assert!(normalized.host_options_paths.contains(&"queue.capacity"));
}

#[test]
fn retained_payload_limit_defaults_only_for_managed_options() {
    let managed = HostOptions::default()
        .normalized()
        .expect("managed HostOptions normalize");
    let standalone = HostConfigEnvelope::parse(&json!({}))
        .and_then(|envelope| HostConfigNormalizer::normalize(envelope, HostConfigInputs::default()))
        .expect("standalone Host config normalizes");

    assert_eq!(
        managed.engine_runtime.limits.retained_payload_bytes,
        Some(managed_retained_payload_default(
            effective_host_memory_limit_bytes()
        ))
    );
    assert_eq!(
        managed.default_derived_config_paths,
        vec!["limits.retainedPayloadBytes"]
    );
    assert_eq!(
        standalone.engine_runtime.limits.retained_payload_bytes,
        None
    );
    assert!(standalone.default_derived_config_paths.is_empty());
}

#[test]
fn retained_payload_default_uses_a_quarter_of_memory_with_a_minimum() {
    assert_eq!(
        managed_retained_payload_default(512 * 1024 * 1024),
        DEFAULT_MANAGED_RETAINED_PAYLOAD_BYTES
    );
    assert_eq!(
        managed_retained_payload_default(8 * 1024 * 1024 * 1024),
        2 * 1024 * 1024 * 1024
    );
}

#[test]
fn cgroup_v2_memory_max_parser_ignores_unlimited_and_invalid_values() {
    assert_eq!(
        parse_cgroup_v2_memory_limit("2147483648\n"),
        Some(2_147_483_648)
    );
    assert_eq!(parse_cgroup_v2_memory_limit("max\n"), None);
    assert_eq!(parse_cgroup_v2_memory_limit("0"), None);
    assert_eq!(parse_cgroup_v2_memory_limit("invalid"), None);
}

#[test]
fn retained_payload_limit_accepts_an_explicit_managed_value() {
    let options = HostOptions::builder()
        .limits(LimitOptions::default().with_limits(Some(LimitSet {
            retained_payload_bytes: Some(4_096),
            ..LimitSet::default()
        })))
        .build()
        .expect("valid Host options");

    let normalized = options.normalized().expect("explicit limit normalizes");

    assert_eq!(
        normalized.engine_runtime.limits.retained_payload_bytes,
        Some(4_096)
    );
}

#[test]
fn host_without_capacity_sections_keeps_host_default_values() {
    // Arrange
    let envelope = HostConfigEnvelope::parse(&json!({})).expect("parse");

    // Act
    let normalized = HostConfigNormalizer::normalize(envelope, HostConfigInputs::default())
        .expect("normalize defaults");

    // Assert
    assert_eq!(
        normalized.engine_runtime,
        EngineRuntimeConfig::host_default()
    );
    assert_eq!(
        normalized.transport_limits,
        ServerTransportLimits::default()
    );
}

#[test]
fn host_worker_option_takes_precedence_over_environment_alias() {
    // Arrange
    let envelope = HostConfigEnvelope::parse(&json!({"worker": {"concurrency": 8}}))
        .expect("parse host worker option");
    let inputs = HostConfigInputs {
        worker_concurrency_environment: Some(3),
        ..HostConfigInputs::default()
    };

    // Act
    let normalized =
        HostConfigNormalizer::normalize(envelope, inputs).expect("normalize host worker option");

    // Assert
    assert_eq!(normalized.engine_runtime.worker.concurrency, 8);
    assert_eq!(normalized.worker_concurrency_host_option, Some(8));
    assert_eq!(normalized.worker_concurrency_environment, None);

    let envelope = HostConfigEnvelope::parse(&json!({})).expect("parse default worker config");
    let environment = HostConfigInputs {
        worker_concurrency_environment: Some(3),
        ..HostConfigInputs::default()
    };
    let normalized = HostConfigNormalizer::normalize(envelope, environment)
        .expect("normalize environment alias");
    assert_eq!(normalized.engine_runtime.worker.concurrency, 3);
    assert_eq!(normalized.worker_concurrency_host_option, None);
    assert_eq!(normalized.worker_concurrency_environment, Some(3));
}

#[test]
fn host_audit_options_override_runtime_audit_defaults() {
    let envelope = HostConfigEnvelope::parse(&json!({
        "audit": {
            "timeoutMs": 2500,
            "maxAttempts": 4,
            "maxInFlight": 128,
            "begin": false
        }
    }))
    .expect("parse audit options");

    let normalized = HostConfigNormalizer::normalize(envelope, HostConfigInputs::default())
        .expect("normalize audit options");

    assert_eq!(normalized.engine_runtime.audit.timeout_ms, 2500);
    assert_eq!(normalized.engine_runtime.audit.max_attempts, 4);
    assert_eq!(normalized.engine_runtime.audit.max_in_flight, 128);
    assert!(!normalized.engine_runtime.audit.begin);
    assert!(normalized.host_options_paths.contains(&"audit.timeoutMs"));
    assert!(normalized.host_options_paths.contains(&"audit.maxAttempts"));
    assert!(normalized.host_options_paths.contains(&"audit.maxInFlight"));
    assert!(normalized.host_options_paths.contains(&"audit.begin"));
}

#[test]
fn reserved_configuration_sections_are_typed_and_reject_unknown_fields() {
    // Arrange
    let security = from_value::<SecurityOptions>(json!({"token": "secret"}));
    let observability = from_value::<ObservabilityOptions>(json!({"sink": "secret"}));

    // Act
    let valid_sections = HostConfigEnvelope::parse(&json!({
        "security": {},
        "observability": {}
    }));

    // Assert
    assert!(security.is_err());
    assert!(observability.is_err());
    assert!(valid_sections.is_ok());
    assert!(format!("{security:?}").contains("unknown field"));
    assert!(!format!("{security:?}").contains("secret"));
}

#[test]
fn scoped_credentials_require_secret_references_or_mapped_identities() {
    let static_credential = from_value::<ScopeCredentialOptions>(json!({
        "token": { "type": "secret_ref", "ref": "env:ACME_TOKEN" },
        "grants": [{ "organization": "acme", "role": "workflow_user" }]
    }))
    .expect("credential reference");
    let identity_credential = from_value::<ScopeCredentialOptions>(json!({
        "identity": { "issuer": "https://issuer.example", "subject": "acme-operator" },
        "grants": [{ "organization": "acme", "role": "tenant_operator" }]
    }))
    .expect("identity mapping");
    let literal_token = from_value::<ScopeCredentialOptions>(json!({
        "token": "plain-token",
        "grants": [{ "organization": "acme", "role": "workflow_user" }]
    }));
    let invalid_wildcard = ScopeCredentialOptions {
        token: None,
        identity: Some(CredentialIdentity {
            issuer: "issuer".into(),
            subject: "subject".into(),
        }),
        grants: vec![ScopeGrant {
            organization: "*".into(),
            project: None,
            environment: None,
            role: AdminRole::TenantOperator,
        }],
    };

    assert!(static_credential.validate().is_ok());
    assert!(identity_credential.validate().is_ok());
    assert!(literal_token.is_err());
    assert!(invalid_wildcard.validate().is_err());
}

#[test]
fn host_options_server_and_session_defaults_match_registry_ranges() {
    // Arrange
    let options = HostOptions::default();
    let keys = RuntimeConfigRegistry::keys()
        .iter()
        .filter(|key| key.path.starts_with("server.") || key.path.starts_with("sessions."))
        .collect::<Vec<_>>();

    // Act
    let mismatches = keys
        .iter()
        .filter(|key| {
            let Some(value) = options
                .limits
                .server
                .integer_at(key.path)
                .or_else(|| options.limits.sessions.integer_at(key.path))
            else {
                return true;
            };
            let DefaultSource::Integer(default) = key.default_source else {
                return true;
            };
            let KeyKind::Integer(range) = key.kind else {
                return true;
            };
            value != default || !range.contains(value)
        })
        .map(|key| key.path)
        .collect::<Vec<_>>();

    // Assert
    assert_eq!(keys.len(), 25);
    assert!(
        mismatches.is_empty(),
        "section defaults differ: {mismatches:?}"
    );
}

#[test]
fn probe_endpoints_default_by_listener_and_reject_unauthorized_exposure() {
    // Arrange
    let loopback =
        HostConfigEnvelope::parse(&json!({"listener": {}})).expect("loopback host options");
    let remote = HostConfigEnvelope::parse(&json!({
        "listener": {"httpBind": "0.0.0.0:4000"}
    }))
    .expect("remote host options");
    let inconsistent = HostConfigEnvelope::parse(&json!({
        "listener": {
            "httpBind": "0.0.0.0:4000",
            "probeEndpoints": true
        }
    }))
    .expect("remote probe options");

    // Act
    let loopback = HostConfigNormalizer::normalize(loopback, HostConfigInputs::default())
        .expect("normalize loopback options");
    let remote = HostConfigNormalizer::normalize(remote, HostConfigInputs::default())
        .expect("normalize remote options");
    let inconsistent = HostConfigNormalizer::normalize(inconsistent, HostConfigInputs::default());

    // Assert
    assert_eq!(loopback.listener.probe_endpoints, Some(true));
    assert_eq!(remote.listener.probe_endpoints, Some(false));
    assert_eq!(
        inconsistent
            .expect_err("unauthorized non-loopback probes")
            .field(),
        "hostConfig.listener.probeEndpoints"
    );
}

#[test]
fn incomplete_runtime_is_rejected_with_its_field_path() {
    // Arrange
    let value = json!({ "runtime": { "misspelled": "production" } });

    // Act
    let error = HostConfigEnvelope::parse(&value).expect_err("incomplete runtime");

    // Assert
    assert_eq!(error.field(), "hostConfig.runtime");
}

#[test]
fn invalid_declarations_are_rejected_as_safe_commands() {
    // Arrange
    let invalid = [
        json!({ "unknownSection": true }),
        json!({ "adapters": { "state": {} } }),
        json!({ "adapters": { "state": { "local": false } } }),
        json!({ "runtime": { "misspelled": "production" } }),
        json!({ "security": { "token": "private-value" } }),
        json!({ "observability": { "token": "private-value" } }),
    ];

    // Act
    let results: Vec<_> = invalid
        .iter()
        .map(|value| {
            HostConfigEnvelope::parse(value).and_then(|envelope| {
                HostConfigNormalizer::normalize(envelope, HostConfigInputs::default())
            })
        })
        .collect();

    // Assert
    for result in results {
        let error = result.expect_err("invalid host configuration");
        assert!(matches!(
            error.to_core_error(),
            CoreError::InvalidCommand { .. }
        ));
        assert!(error.field().starts_with("hostConfig"));
        assert!(!error.to_string().contains("private-value"));
    }
}

#[test]
fn unknown_nested_listener_fields_are_reported_without_values() {
    // Arrange
    let value = json!({ "listener": { "typo": "secret-value" } });

    // Act
    let error = HostConfigEnvelope::parse(&value).expect_err("unknown listener option");

    // Assert
    assert!(matches!(error, HostConfigError::UnknownField { .. }));
    assert_eq!(error.field(), "hostConfig.listener.typo");
    assert!(!error.to_string().contains("secret-value"));
}

#[test]
fn operator_versions_require_a_positive_integer_or_full_semver() {
    // Arrange
    let valid = [
        OperatorVersion::integer(2),
        OperatorVersion::from_semver("3.4.5"),
    ];
    let invalid = [
        OperatorVersion::integer(0),
        OperatorVersion::from_semver("1.garbage"),
        OperatorVersion::from_semver("4294967296.0.0"),
    ];

    // Act
    let valid_majors: Vec<_> = valid
        .into_iter()
        .map(|version| version.expect("valid version").major())
        .collect();

    // Assert
    assert_eq!(valid_majors, [2, 3]);
    assert!(invalid.into_iter().all(|version| version.is_err()));
}

#[test]
fn operator_version_aliases_must_agree_after_validation() {
    // Arrange
    let matching = json!({
        "operators": {
            "acme.send": {
                "endpoint": "https://operators.example/send",
                "schemaVersion": 2,
                "version": "2.3.1"
            }
        }
    });
    let mismatched = json!({
        "operators": {
            "acme.send": {
                "endpoint": "https://operators.example/send",
                "schemaVersion": 2,
                "version": "3.0.0"
            }
        }
    });

    // Act
    let accepted = HostConfigEnvelope::parse(&matching).and_then(|envelope| {
        HostConfigNormalizer::normalize(envelope, HostConfigInputs::default())
    });
    let rejected = HostConfigEnvelope::parse(&mismatched).and_then(|envelope| {
        HostConfigNormalizer::normalize(envelope, HostConfigInputs::default())
    });

    // Assert
    assert_eq!(
        accepted.expect("matching aliases").runtime.host.operations[0].version,
        2
    );
    assert_eq!(
        rejected.expect_err("mismatched aliases").field(),
        "hostConfig.operators.acme.send.version"
    );
}

#[test]
fn nonempty_sections_replace_runtime_host_and_empty_sections_preserve_it() {
    // Arrange
    let base = json!({
        "runtime": { "profile": "production", "host": {
            "workers": [{ "capabilities": ["base"] }],
            "resources": [{ "name": "base" }],
            "connectorPorts": [{ "name": "base", "adapter": { "name": "base" } }],
            "operations": [{ "name": "base", "endpoint": "https://base.example" }]
        } }
    });
    let replacement = json!({
        "runtime": base["runtime"].clone(),
        "workers": [{ "capabilities": ["override"] }],
        "resources": [{ "name": "override" }],
        "connectors": [{ "name": "override", "adapter": { "name": "override" } }],
        "operators": { "override": { "endpoint": "https://override.example" } }
    });
    let empty_overrides = json!({
        "runtime": base["runtime"].clone(),
        "workers": [],
        "resources": null,
        "connectors": [],
        "operators": null,
        "limits": {},
        "retention": null
    });

    // Act
    let replaced = HostConfigEnvelope::parse(&replacement)
        .and_then(|envelope| HostConfigNormalizer::normalize(envelope, HostConfigInputs::default()))
        .expect("valid replacement sections");
    let preserved = HostConfigEnvelope::parse(&empty_overrides)
        .and_then(|envelope| HostConfigNormalizer::normalize(envelope, HostConfigInputs::default()))
        .expect("empty sections preserve runtime base");

    // Assert
    assert_eq!(replaced.runtime.host.workers[0].capabilities, ["override"]);
    assert_eq!(replaced.runtime.host.resources[0].name, "override");
    assert_eq!(replaced.runtime.host.connector_ports[0].name, "override");
    assert_eq!(replaced.runtime.host.operations[0].name, "override");
    assert_eq!(preserved.runtime.host.workers[0].capabilities, ["base"]);
    assert_eq!(preserved.runtime.host.resources[0].name, "base");
    assert_eq!(preserved.runtime.host.connector_ports[0].name, "base");
    assert_eq!(preserved.runtime.host.operations[0].name, "base");
}

#[test]
fn local_adapter_declaration_is_typed_and_remotes_preserve_bridge_options() {
    // Arrange
    let local = HostConfigEnvelope::parse(&json!({
        "adapters": {"state": {"local": true}}
    }))
    .expect("valid local declaration");
    let remote = HostConfigEnvelope::parse(&json!({
        "adapters": {"state": {"remote": {
            "endpoint": "https://bridge.example",
            "timeoutMs": 25,
            "failurePolicy": "useDefault"
        }}}
    }))
    .expect("valid remote declaration");

    // Act
    let local_source = local.adapters.get("state");
    let remote_source = remote.adapters.get("state");

    // Assert
    assert!(matches!(local_source, Some(AdapterDeclaration::Local)));
    assert!(matches!(remote_source, Some(AdapterDeclaration::Remote(_))));
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct HostOptionsCorpus {
    cases: Vec<HostOptionsCase>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct HostOptionsCase {
    id: String,
    host_config: Value,
    inputs: HostConfigInputs,
    expect: Value,
}

#[test]
fn shared_host_options_corpus_matches_normalized_values_and_error_fields() {
    // Arrange
    let corpus: HostOptionsCorpus = serde_json::from_str(include_str!(
        "../../../../contracts/1.0.0/fixtures/host-options-corpus.json"
    ))
    .expect("host options corpus");

    // Act
    let results: Vec<_> = corpus
        .cases
        .iter()
        .map(|case| {
            HostConfigEnvelope::parse(&case.host_config)
                .and_then(|envelope| HostConfigNormalizer::normalize(envelope, case.inputs.clone()))
        })
        .collect();

    // Assert
    assert!(!results.is_empty());
    for (case, result) in corpus.cases.iter().zip(results) {
        if let Some(expected_code) = case.expect.get("code").and_then(Value::as_str) {
            let error = result.expect_err(&format!("{} must be invalid", case.id));
            let envelope = FlektorError::from_core(&error.to_core_error(), ErrorPhase::Planning);
            assert_eq!(envelope.code.as_str(), expected_code, "{}", case.id);
            assert_eq!(
                error.field(),
                case.expect["field"].as_str().expect("expected field"),
                "{}",
                case.id
            );
            if let Some(secret) = case.expect.get("secret").and_then(Value::as_str) {
                assert!(!error.to_string().contains(secret), "{}", case.id);
            }
        } else {
            let normalized = result.unwrap_or_else(|_| panic!("{} must be valid", case.id));
            assert_eq!(
                format!("{:?}", normalized.runtime.profile).to_lowercase(),
                case.expect["profile"].as_str().expect("expected profile"),
                "{}",
                case.id
            );
            for section in ["server", "sessions"] {
                let Some(expected) = case.expect.get(section) else {
                    continue;
                };
                let actual = match section {
                    "server" => to_value(normalized.server),
                    "sessions" => to_value(normalized.sessions),
                    _ => unreachable!(),
                }
                .expect("serializable normalized limits");
                for (key, value) in expected.as_object().expect("section object") {
                    assert_eq!(actual[key], *value, "{}: {section}.{key}", case.id);
                }
            }
            if let Some(capability) = case.expect.get("workerCapability").and_then(Value::as_str) {
                assert_eq!(
                    normalized.runtime.host.workers[0].capabilities,
                    vec![capability.to_owned()],
                    "{}",
                    case.id
                );
            }
            if let Some(endpoint) = case
                .expect
                .get("portBridgeEndpoint")
                .and_then(Value::as_str)
            {
                assert_eq!(
                    normalized
                        .port_bridge
                        .as_ref()
                        .map(|bridge| bridge.endpoint.as_str()),
                    Some(endpoint),
                    "{}",
                    case.id
                );
            }
        }
    }
}

#[test]
fn host_config_accepts_the_range_extremes_for_server_and_session_keys() {
    // Arrange
    let mut limits = to_value(LimitSet::default()).expect("serialize default limits");
    limits["transportBytes"] = json!(65_536);
    let value = json!({
        "server": {"maxConcurrentStreams": 4096, "maxBatchRequests": 1, "maxRequestBytes": 65536},
        "listeners": {
            "engine": {"maxConnections": 65536},
            "worker": {"maxConnections": 65536},
            "control": {"maxConnections": 1},
            "admin": {"maxConnections": 8}
        },
        "sessions": {"maxResultSessions": 16, "watchPollIntervalMs": 5000},
        "limits": limits
    });
    let envelope = HostConfigEnvelope::parse(&value).expect("parse");

    // Act
    let normalized = HostConfigNormalizer::normalize(envelope, HostConfigInputs::default())
        .expect("extremes are accepted");

    // Assert
    assert_eq!(normalized.server.max_concurrent_streams, 4096);
    assert_eq!(normalized.server.max_batch_requests, 1);
    assert_eq!(normalized.server.max_request_bytes, 65_536);
    assert_eq!(normalized.transport_limits.max_engine_connections, 65_536);
    assert_eq!(normalized.transport_limits.max_control_connections, 1);
    assert_eq!(normalized.transport_limits.max_admin_connections, 8);
    assert!(
        normalized
            .host_options_paths
            .contains(&"server.maxEngineConnections")
    );
    assert!(
        normalized
            .host_options_paths
            .contains(&"server.maxWorkerConnections")
    );
    assert_eq!(normalized.sessions.max_result_sessions, 16);
}

#[test]
fn host_config_rejects_values_outside_the_range_naming_the_field() {
    // Arrange
    let cases = [
        (
            json!({"worker": {"concurrency": 0}}),
            "hostConfig.worker.concurrency",
        ),
        (
            json!({"worker": {"idleReceiveWaitMs": 1001}}),
            "hostConfig.worker.idleReceiveWaitMs",
        ),
        (
            json!({"caches": {"redactionPlanCapacity": 0}}),
            "hostConfig.caches.redactionPlanCapacity",
        ),
        (
            json!({"casRetry": {"baseDelayMs": 60001}}),
            "hostConfig.casRetry.baseDelayMs",
        ),
        (
            json!({"observability": {"spans": {"sampleRateBasisPoints": 10001}}}),
            "hostConfig.observability.spans.sampleRateBasisPoints",
        ),
        (
            json!({"server": {"maxConcurrentStreams": 0}}),
            "hostConfig.server.maxConcurrentStreams",
        ),
        (
            json!({"server": {"maxConcurrentStreams": 4097}}),
            "hostConfig.server.maxConcurrentStreams",
        ),
        (
            json!({"listeners": {"engine": {"maxConnections": 0}}}),
            "hostConfig.listeners.engine.maxConnections",
        ),
        (
            json!({"listeners": {"control": {"maxConnections": 65537}}}),
            "hostConfig.listeners.control.maxConnections",
        ),
        (
            json!({"listeners": {"worker": {"maxConnections": 65537}}}),
            "hostConfig.listeners.worker.maxConnections",
        ),
        (
            json!({"server": {"maxRequestBytes": 65535}}),
            "hostConfig.server.maxRequestBytes",
        ),
        (
            json!({"server": {"bodyReadTimeoutMs": 300001}}),
            "hostConfig.server.bodyReadTimeoutMs",
        ),
        (
            json!({"sessions": {"watchPollIntervalMs": 9}}),
            "hostConfig.sessions.watchPollIntervalMs",
        ),
        (
            json!({"workflowCallPollIntervalMs": 60001}),
            "hostConfig.workflowCallPollIntervalMs",
        ),
        (
            json!({"sessions": {"terminalMonitor": {"retryInitialMs": 100, "retryMaxMs": 50}}}),
            "hostConfig.sessions.terminalMonitor.retryInitialMs",
        ),
    ];

    // Act
    let fields: Vec<String> = cases
        .iter()
        .map(|(value, _)| {
            let envelope = HostConfigEnvelope::parse(value).expect("parse");
            HostConfigNormalizer::normalize(envelope, HostConfigInputs::default())
                .expect_err("out of range")
                .field()
                .to_owned()
        })
        .collect();

    // Assert
    for ((_, expected), actual) in cases.iter().zip(&fields) {
        assert_eq!(actual, expected);
    }
}

#[test]
fn workflow_call_poll_interval_is_a_configurable_host_option() {
    let omitted = HostConfigEnvelope::parse(&json!({})).expect("default Host config");
    let omitted = HostConfigNormalizer::normalize(omitted, HostConfigInputs::default())
        .expect("normalize defaults");
    let configured = HostConfigEnvelope::parse(&json!({"workflowCallPollIntervalMs": 137}))
        .expect("configured Host option");
    let configured = HostConfigNormalizer::normalize(configured, HostConfigInputs::default())
        .expect("normalize configured Host option");

    assert_eq!(omitted.engine_runtime.workflow_call_poll_interval_ms, 250);
    assert_eq!(
        configured.engine_runtime.workflow_call_poll_interval_ms,
        137
    );
    assert!(
        configured
            .host_options_paths
            .contains(&"workflowCallPollIntervalMs")
    );

    let typed_options = HostOptions::builder()
        .limits(LimitOptions::default().with_workflow_call_poll_interval_ms(Some(137)))
        .build()
        .expect("build typed Host options");
    let typed = HostConfigNormalizer::normalize_options(&typed_options)
        .expect("normalize typed Host option");
    assert_eq!(typed.engine_runtime.workflow_call_poll_interval_ms, 137);
    assert!(
        HostOptions::builder()
            .limits(LimitOptions::default().with_workflow_call_poll_interval_ms(Some(0)))
            .build()
            .is_err()
    );
}

#[test]
fn host_config_defaults_keep_the_previous_effective_limits() {
    // Arrange
    let envelope = HostConfigEnvelope::parse(&json!({})).expect("parse");

    // Act
    let normalized =
        HostConfigNormalizer::normalize(envelope, HostConfigInputs::default()).expect("defaults");

    // Assert
    assert_eq!(normalized.server.max_concurrent_streams, 64);
    assert_eq!(normalized.server.max_batch_requests, 1_024);
    assert_eq!(normalized.server.max_request_bytes, 16 * 1024 * 1024);
    assert_eq!(normalized.sessions.max_control_receipts, 4_096);
}

#[test]
fn adapter_sections_are_kept_and_need_durable_storage() {
    // Arrange
    let redis = json!({
        "backend": "redis",
        "endpoint": "redis://127.0.0.1:6379",
        "namespace": "flektor"
    });
    let durable = json!({
        "durability": {
            "backend": "postgres",
            "connection": { "type": "secret_ref", "ref": "env:FLEKTOR_DATABASE_URL" }
        },
        "coordination": redis
    });
    let stateless = json!({ "coordination": redis });
    let secrets_only = json!({ "secrets": {
        "backend": "vault",
        "address": "https://vault.internal:8200",
        "authentication": {
            "method": "token",
            "token": { "type": "secret_ref", "ref": "env:VAULT_TOKEN" }
        }
    } });

    // Act
    let normalize = |value: &Value| {
        HostConfigNormalizer::normalize(
            HostConfigEnvelope::parse(value).expect("envelope"),
            HostConfigInputs::default(),
        )
    };
    let durable = normalize(&durable).expect("durable sections");
    let stateless = normalize(&stateless);
    let secrets_only = normalize(&secrets_only).expect("secrets without storage");

    // Assert
    assert!(durable.sections.coordination.is_some());
    assert!(matches!(
        stateless,
        Err(HostConfigError::InvalidValue { field }) if field == "hostConfig.coordination"
    ));
    assert!(secrets_only.sections.secrets.is_some());
}
