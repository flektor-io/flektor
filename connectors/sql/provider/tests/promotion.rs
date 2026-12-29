#![cfg(feature = "sql-postgres")]

#[cfg(feature = "sql-mysql")]
#[path = "mysql_promotion.rs"]
mod mysql_promotion;

use std::collections::BTreeMap;
use std::env::var;
use std::net::{IpAddr, Ipv4Addr};
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use flektor_connector_sql_provider::{
    DatabaseConfig, PostgresSqlProvider, QUERY_CAPABILITY, SqlProvider,
};
use flektor_contracts::ports::{
    EgressAuthorizer, EgressError, EgressPolicy, EgressResolver, OriginRule, PolicyEgressAuthorizer,
};
use flektor_contracts::tls::initialize_tls_provider;
use flektor_hosting_testkit::{MassCancellationHarness, RedactionProbe};
use flektor_plugin_sdk::{
    ArtifactReadStream, CapabilityInvocationContext, CapabilityInvocationRequest,
    CapabilityInvoker, ConnectorErrorKind, ConnectorPackage, OperatorError, PayloadRef,
    SecretHandleResolver, StreamingArtifactStore, UploadSession, sha256_hex,
};
use futures::{StreamExt, stream};
use serde_json::{Value, json};
use sqlx::postgres::{PgPool, PgPoolOptions};
use sqlx::{Error as SqlxError, query, query_scalar};
use testcontainers_modules::testcontainers::core::{ContainerRequest, IntoContainerPort, WaitFor};
use testcontainers_modules::testcontainers::{
    ContainerAsync, CopyTargetOptions, GenericImage, ImageExt, runners::AsyncRunner,
};
use tokio::spawn;
use tokio::sync::{Semaphore, SemaphorePermit};
use tokio::task::yield_now;

const TEST_APPLICATION_NAME: &str = "flektor-sql-sql_provider";
const TEST_PASSWORD: &str = "postgres";
const TEST_SECRET_HANDLE: &str = "@secret.PG_URL";
static SQL_TEST_CONTAINER_PERMIT: Semaphore = Semaphore::const_new(1);

#[test]
fn postgres_promotion_declares_every_operational_sql_operation() {
    // Arrange
    let package = SqlProvider::package();

    // Act
    let operation_kinds = package
        .operators()
        .iter()
        .map(|operator| operator.descriptor.kind.as_str())
        .collect::<Vec<_>>();

    // Assert
    assert!(operation_kinds.contains(&"FLEKTOR.SQL:QUERY"));
    assert!(operation_kinds.contains(&"FLEKTOR.SQL:EXECUTE"));
    assert!(operation_kinds.contains(&"FLEKTOR.SQL:BATCH"));
}

struct PostgresTestFixture {
    _container: ContainerAsync<GenericImage>,
    _container_permit: SemaphorePermit<'static>,
    port: u16,
    dsn: String,
    observer: PgPool,
}

struct TestSecretResolver {
    dsn: String,
    read_dsn: Option<String>,
}

impl SecretHandleResolver for TestSecretResolver {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        match handle {
            TEST_SECRET_HANDLE => Ok(self.dsn.as_bytes().to_vec()),
            "@secret.PG_READ_URL" => self
                .read_dsn
                .as_ref()
                .map(|dsn| dsn.as_bytes().to_vec())
                .ok_or_else(|| OperatorError::new("secret.not_found", "unknown test handle")),
            _ => Err(OperatorError::new(
                "secret.not_found",
                "unknown test handle",
            )),
        }
    }
}

struct LoopbackResolver;

#[async_trait]
impl EgressResolver for LoopbackResolver {
    async fn resolve(&self, host: &str, _port: u16) -> Result<Vec<IpAddr>, EgressError> {
        if matches!(host, "127.0.0.1" | "postgres.test") {
            Ok(vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        } else {
            Err(EgressError::MissingHost)
        }
    }
}

#[derive(Default)]
struct MemoryArtifactStore {
    uploads: Mutex<BTreeMap<String, Vec<u8>>>,
    sequence: AtomicUsize,
    aborted: AtomicUsize,
}

#[async_trait]
impl StreamingArtifactStore for MemoryArtifactStore {
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    async fn begin_upload(
        &self,
        media_type: Option<String>,
        size_hint: Option<u64>,
    ) -> Result<UploadSession, OperatorError> {
        let id = format!(
            "sql-artifact-{}",
            self.sequence.fetch_add(1, Ordering::Relaxed)
        );
        self.uploads
            .lock()
            .expect("artifact uploads")
            .insert(id.clone(), Vec::new());
        Ok(UploadSession {
            id,
            media_type,
            size_hint,
            offset_bytes: 0,
            resume_token: None,
        })
    }
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    async fn write_part(&self, session: &UploadSession, chunk: &[u8]) -> Result<(), OperatorError> {
        let mut uploads = self.uploads.lock().expect("artifact uploads");
        let upload = uploads
            .get_mut(&session.id)
            .ok_or_else(|| OperatorError::invalid("artifact upload is unavailable"))?;
        upload.extend_from_slice(chunk);
        Ok(())
    }
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    async fn finish_upload(
        &self,
        session: &UploadSession,
        expected_digest: Option<&str>,
    ) -> Result<PayloadRef, OperatorError> {
        let uploads = self.uploads.lock().expect("artifact uploads");
        let bytes = uploads
            .get(&session.id)
            .ok_or_else(|| OperatorError::invalid("artifact upload is unavailable"))?;
        let digest = format!("sha256:{}", sha256_hex(bytes));
        if expected_digest.is_some_and(|expected| expected != digest) {
            return Err(OperatorError::invalid("artifact digest did not match"));
        }
        Ok(PayloadRef::Artifact {
            reference: session.id.clone(),
            digest,
            size_bytes: bytes.len() as u64,
            media_type: session.media_type.clone(),
        })
    }
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    async fn abort_upload(&self, session: &UploadSession) -> Result<(), OperatorError> {
        self.uploads
            .lock()
            .expect("artifact uploads")
            .remove(&session.id);
        self.aborted.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    async fn open_read(&self, reference: &str) -> Result<ArtifactReadStream, OperatorError> {
        let bytes = self
            .uploads
            .lock()
            .expect("artifact uploads")
            .get(reference)
            .cloned()
            .ok_or_else(|| OperatorError::invalid("artifact is unavailable"))?;
        Ok(stream::once(async move { Ok(bytes) }).boxed())
    }
}

impl PostgresTestFixture {
    async fn start() -> Option<Self> {
        let ca_path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/postgres-tls/ca-cert.pem");
        Self::start_with_tls(
            include_bytes!("fixtures/postgres-tls/server-cert.pem"),
            include_bytes!("fixtures/postgres-tls/server-key.pem"),
            &ca_path,
            "127.0.0.1",
            "verify-full",
        )
        .await
    }

    async fn start_with_dns_certificate() -> Option<Self> {
        let ca_path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/postgres-tls/ca-cert-dns.pem");
        Self::start_with_tls(
            include_bytes!("fixtures/postgres-tls/server-cert-dns.pem"),
            include_bytes!("fixtures/postgres-tls/server-key-dns.pem"),
            &ca_path,
            "postgres.test",
            "verify-ca",
        )
        .await
    }

    async fn start_with_mismatched_certificate() -> Option<Self> {
        let ca_path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("tests/fixtures/postgres-tls/ca-cert-dns.pem");
        Self::start_with_tls(
            include_bytes!("fixtures/postgres-tls/server-cert-mismatch.pem"),
            include_bytes!("fixtures/postgres-tls/server-key-mismatch.pem"),
            &ca_path,
            "postgres.test",
            "verify-ca",
        )
        .await
    }
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    async fn start_with_tls(
        certificate: &[u8],
        private_key: &[u8],
        ca_path: &Path,
        host: &str,
        observer_sslmode: &str,
    ) -> Option<Self> {
        if var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
            eprintln!("SKIP SQL provider conformance: set FLEKTOR_TEST_SERVICES=1");
            return None;
        }
        let permit = SQL_TEST_CONTAINER_PERMIT
            .acquire()
            .await
            .expect("PostgreSQL test service permit");
        if !Command::new("docker")
            .arg("info")
            .output()
            .is_ok_and(|output| output.status.success())
        {
            eprintln!("SKIP SQL provider conformance: Docker is unavailable");
            return None;
        }
        let container = Self::image(certificate, private_key)
            .start()
            .await
            .expect("start TLS PostgreSQL fixture");
        let port = container
            .get_host_port_ipv4(5432)
            .await
            .expect("mapped PostgreSQL port");
        let dsn = Self::postgres_dsn_for_host(host, port, TEST_PASSWORD, ca_path);
        let observer_dsn = Self::postgres_dsn_for_host("127.0.0.1", port, TEST_PASSWORD, ca_path)
            .replace(
                "sslmode=verify-full",
                &format!("sslmode={observer_sslmode}"),
            )
            .replace(TEST_APPLICATION_NAME, "flektor-sql-sql_provider-observer");
        initialize_tls_provider().expect("install the TLS provider");
        let observer = PgPoolOptions::new()
            .max_connections(3)
            .connect(&observer_dsn)
            .await
            .expect("connect PostgreSQL fixture observer");
        Some(Self {
            _container: container,
            _container_permit: permit,
            port,
            dsn,
            observer,
        })
    }

    fn egress_authorizer(port: u16) -> Arc<dyn EgressAuthorizer> {
        Self::egress_authorizer_for_host("127.0.0.1", port)
    }

    fn egress_authorizer_for_host(host: &str, port: u16) -> Arc<dyn EgressAuthorizer> {
        let mut policy = EgressPolicy {
            allow_private_networks: true,
            ..EgressPolicy::default()
        };
        policy
            .allowed_origins
            .insert(OriginRule::new("postgres", host, Some(port)));
        Arc::new(PolicyEgressAuthorizer::new(policy, LoopbackResolver))
    }

    fn denied_egress_authorizer(port: u16) -> Arc<dyn EgressAuthorizer> {
        let mut policy = EgressPolicy {
            allow_private_networks: true,
            ..EgressPolicy::default()
        };
        policy.allowed_origins.insert(OriginRule::new(
            "postgres",
            "127.0.0.1",
            Some(port.saturating_add(1)),
        ));
        Arc::new(PolicyEgressAuthorizer::new(policy, LoopbackResolver))
    }

    fn postgres_dsn(port: u16, password: &str) -> String {
        let certificate =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/postgres-tls/ca-cert.pem");
        Self::postgres_dsn_for_host("127.0.0.1", port, password, &certificate)
    }

    fn postgres_dsn_for_host(host: &str, port: u16, password: &str, certificate: &Path) -> String {
        format!(
            "postgres://postgres:{password}@{host}:{port}/postgres?sslmode=verify-full&sslrootcert={}&application_name={TEST_APPLICATION_NAME}",
            certificate.display()
        )
    }
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    fn configured_provider(
        dsn: String,
        authorizer: Arc<dyn EgressAuthorizer>,
        max_connections: u32,
        acquire_timeout_ms: u64,
        statement_timeout_ms: u64,
        artifacts: Option<Arc<dyn StreamingArtifactStore>>,
    ) -> PostgresSqlProvider {
        PostgresSqlProvider::configured(
            json!({
                "connectionProfiles": {
                    "orders": {
                        "dsn": TEST_SECRET_HANDLE,
                        "maxConnections": max_connections,
                        "acquireTimeoutMs": acquire_timeout_ms,
                        "idleTimeoutMs": 5000,
                        "statementTimeoutMs": statement_timeout_ms,
                    }
                }
            }),
            Arc::new(TestSecretResolver {
                dsn,
                read_dsn: None,
            }),
            authorizer,
            artifacts,
        )
        .expect("configured test PostgreSQL provider")
    }
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    fn configured_provider_with_read(
        dsn: String,
        read_dsn: String,
        authorizer: Arc<dyn EgressAuthorizer>,
    ) -> PostgresSqlProvider {
        PostgresSqlProvider::configured(
            json!({
                "connectionProfiles": {
                    "orders": {
                        "dsn": TEST_SECRET_HANDLE,
                        "readDsn": "@secret.PG_READ_URL",
                        "maxConnections": 2,
                        "acquireTimeoutMs": 500,
                        "idleTimeoutMs": 5000,
                        "statementTimeoutMs": 2000,
                    }
                }
            }),
            Arc::new(TestSecretResolver {
                dsn,
                read_dsn: Some(read_dsn),
            }),
            authorizer,
            None,
        )
        .expect("configured test PostgreSQL provider with read profile")
    }

    fn request(operation: &str, statement: &str) -> Value {
        json!({
            "connectionProfile": "orders",
            "driverProfile": "postgres",
            "operation": operation,
            "statement": statement,
            "placeholderStyle": "named_colon",
            "params": [],
            "parameterSets": [],
            "result": {"mode": "inline", "row_format": "jsonl", "max_rows": 100, "max_bytes": 1048576},
            "transaction": {"mode": "required", "isolation": "read_committed"},
            "idempotencyMode": "unsafe"
        })
    }
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    async fn create_items_table(&self) {
        query("CREATE TABLE sql_provider_items (id BIGINT PRIMARY KEY, value TEXT NOT NULL)")
            .execute(&self.observer)
            .await
            .expect("create SQL provider test table");
    }
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    async fn create_ledger_table(&self) {
        query(
            "CREATE TABLE flektor_sql_effects (effect_key TEXT PRIMARY KEY, result JSONB NOT NULL)",
        )
        .execute(&self.observer)
        .await
        .expect("create documented SQL idempotency ledger");
    }

    async fn invoke(
        provider: &PostgresSqlProvider,
        capability: &str,
        operation: &str,
        mut input: Value,
        effect_key: &str,
    ) -> Result<Value, OperatorError> {
        let object = input
            .as_object_mut()
            .ok_or_else(|| OperatorError::invalid("test capability input is not an object"))?;
        object.insert(
            "invocation_id".into(),
            Value::String("sql_provider-invocation".into()),
        );
        object.insert("effect_key".into(), Value::String(effect_key.into()));
        provider
            .invoke_with_context(CapabilityInvocationRequest {
                capability: capability.into(),
                operation: operation.into(),
                descriptor_digest: String::new(),
                request_schema_digest: String::new(),
                response_schema_digest: String::new(),
                input,
                context: CapabilityInvocationContext {
                    request_id: "sql_provider-request".into(),
                    invocation_id: "sql_provider-invocation".into(),
                    ..CapabilityInvocationContext::default()
                },
            })
            .await
    }

    fn image(certificate: &[u8], private_key: &[u8]) -> ContainerRequest<GenericImage> {
        GenericImage::new("postgres", "17-alpine")
        .with_wait_for(WaitFor::message_on_stderr(
            "database system is ready to accept connections",
        ))
        .with_entrypoint("/bin/sh")
        .with_exposed_port(5432.tcp())
        .with_env_var("POSTGRES_USER", "postgres")
        .with_env_var("POSTGRES_PASSWORD", TEST_PASSWORD)
        .with_env_var("POSTGRES_DB", "postgres")
        .with_cmd([
            "-ec",
            r#"
                mkdir -p /var/lib/postgresql/data
                chown postgres:postgres /var/lib/postgresql/data
                chmod 700 /var/lib/postgresql/data
                chown postgres:postgres /tmp/sql-server-cert.pem /tmp/sql-server-key.pem
                chmod 600 /tmp/sql-server-key.pem
                printf '%s' "$POSTGRES_PASSWORD" > /tmp/sql-pg-password
                chown postgres:postgres /tmp/sql-pg-password
                gosu postgres initdb -D /var/lib/postgresql/data --username=postgres --pwfile=/tmp/sql-pg-password --auth-host=scram-sha-256
                rm /tmp/sql-pg-password
                printf '\nhostssl all all all scram-sha-256\n' >> /var/lib/postgresql/data/pg_hba.conf
                exec gosu postgres postgres -D /var/lib/postgresql/data -c listen_addresses='*' -c ssl=on -c ssl_cert_file=/tmp/sql-server-cert.pem -c ssl_key_file=/tmp/sql-server-key.pem
            "#,
        ])
        .with_copy_to(
            CopyTargetOptions::new("/tmp/sql-server-cert.pem").with_mode(0o644),
            certificate.to_vec(),
        )
        .with_copy_to(
            CopyTargetOptions::new("/tmp/sql-server-key.pem").with_mode(0o600),
            private_key.to_vec(),
        )
    }

    async fn query_is_active(&self, fragment: &str) -> Result<bool, SqlxError> {
        query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE application_name = $1 AND query LIKE $2 AND state = 'active')",
    )
    .bind(TEST_APPLICATION_NAME)
    .bind(format!("%{fragment}%"))
    .fetch_one(&self.observer)
    .await
    }

    async fn provider_connection_count(&self) -> Result<i64, SqlxError> {
        query_scalar("SELECT count(*)::bigint FROM pg_stat_activity WHERE application_name = $1")
            .bind(TEST_APPLICATION_NAME)
            .fetch_one(&self.observer)
            .await
    }

    async fn wait_for_activity(&self, fragment: &str, expected: bool) -> Result<(), SqlxError> {
        for _ in 0..512 {
            if self.query_is_active(fragment).await? == expected {
                return Ok(());
            }
            yield_now().await;
        }
        Err(SqlxError::Protocol(
            "PostgreSQL activity did not converge".into(),
        ))
    }
}

#[test]
fn driver_must_be_declared_and_only_operational_drivers_are_accepted_in_admission() {
    // Arrange
    let missing_driver: DatabaseConfig = serde_json::from_value(json!({
        "connectionProfile": "orders",
        "statement": "SELECT 1"
    }))
    .expect("SQL config without driver parses for validation");
    let mysql_driver: DatabaseConfig = serde_json::from_value(json!({
        "connectionProfile": "orders",
        "driverProfile": "mysql",
        "statement": "SELECT 1"
    }))
    .expect("MySQL SQL driver parses for admission validation");
    let unsupported_driver: DatabaseConfig = serde_json::from_value(json!({
        "connectionProfile": "orders",
        "driverProfile": "snowflake",
        "statement": "SELECT 1"
    }))
    .expect("unsupported SQL driver parses for admission validation");

    // Act
    let missing_driver_error = missing_driver.validate().expect_err("driver is required");
    let unsupported_driver_error = unsupported_driver
        .validate()
        .expect_err("Snowflake backend is not operational");
    let mysql_result = mysql_driver.validate();

    // Assert
    assert_eq!(missing_driver_error.code, "DATA_UNSUPPORTED");
    assert_eq!(unsupported_driver_error.code, "DATA_UNSUPPORTED");
    assert!(mysql_result.is_ok());
}

#[tokio::test]
async fn invalid_postgres_tls_is_rejected_before_egress_authorization() {
    // Arrange
    let provider = PostgresTestFixture::configured_provider(
        "postgres://postgres:secret@127.0.0.1:5432/postgres?sslmode=disable".into(),
        PostgresTestFixture::denied_egress_authorizer(5432),
        1,
        100,
        2_000,
        None,
    );

    // Act
    let error = PostgresTestFixture::invoke(
        &provider,
        QUERY_CAPABILITY,
        "query",
        PostgresTestFixture::request("query", "SELECT 1 AS value"),
        "invalid-tls",
    )
    .await
    .expect_err("PostgreSQL TLS must use verify-full before egress authorization");

    // Assert
    assert_eq!(error.code, "DATA_CREDENTIAL");
    assert!(!format!("{error:?}").contains("secret"));
    assert!(provider.shutdown(Duration::from_secs(1)).await.is_ok());
}

#[tokio::test]
async fn postgres_tls_accepts_an_ip_subject_alt_name() {
    let Some(fixture) = PostgresTestFixture::start().await else {
        return;
    };
    let provider = PostgresTestFixture::configured_provider(
        fixture.dsn.clone(),
        PostgresTestFixture::egress_authorizer(fixture.port),
        1,
        500,
        2_000,
        None,
    );

    let result = PostgresTestFixture::invoke(
        &provider,
        QUERY_CAPABILITY,
        "query",
        PostgresTestFixture::request("query", "SELECT 'ip-sans' AS verified_identity"),
        "tls-ip-san",
    )
    .await
    .expect("verify-full accepts the pinned IP certificate identity");

    assert_eq!(result["rows"][0]["verified_identity"], "ip-sans");
    assert!(provider.shutdown(Duration::from_secs(1)).await.is_ok());
}

#[tokio::test]
async fn postgres_tls_uses_the_dns_identity_with_a_pinned_ip() {
    let Some(fixture) = PostgresTestFixture::start_with_dns_certificate().await else {
        return;
    };
    let provider = PostgresTestFixture::configured_provider(
        fixture.dsn.clone(),
        PostgresTestFixture::egress_authorizer_for_host("postgres.test", fixture.port),
        1,
        500,
        2_000,
        None,
    );

    let result = PostgresTestFixture::invoke(
        &provider,
        QUERY_CAPABILITY,
        "query",
        PostgresTestFixture::request("query", "SELECT 'dns-sans' AS verified_identity"),
        "tls-dns-san",
    )
    .await
    .expect("verify-full keeps the DNS hostname for TLS while connecting to the authorized IP");

    assert_eq!(result["rows"][0]["verified_identity"], "dns-sans");
    assert!(provider.shutdown(Duration::from_secs(1)).await.is_ok());
}

#[tokio::test]
async fn postgres_tls_rejects_a_certificate_with_a_different_dns_name() {
    let Some(fixture) = PostgresTestFixture::start_with_mismatched_certificate().await else {
        return;
    };
    let provider = PostgresTestFixture::configured_provider(
        fixture.dsn.clone(),
        PostgresTestFixture::egress_authorizer_for_host("postgres.test", fixture.port),
        1,
        500,
        2_000,
        None,
    );

    let error = PostgresTestFixture::invoke(
        &provider,
        QUERY_CAPABILITY,
        "query",
        PostgresTestFixture::request("query", "SELECT 1 AS value"),
        "tls-mismatched-san",
    )
    .await
    .expect_err("verify-full rejects a certificate for another hostname");

    assert_eq!(error.code, "DATA_CREDENTIAL");
    assert!(!format!("{error:?}").contains("postgres.test"));
    assert!(provider.shutdown(Duration::from_secs(1)).await.is_ok());
}

#[tokio::test]
async fn malicious_parameter_values_cannot_inject_sql() {
    // Arrange
    let Some(fixture) = PostgresTestFixture::start().await else {
        return;
    };
    fixture.create_items_table().await;
    let provider = PostgresTestFixture::configured_provider(
        fixture.dsn.clone(),
        PostgresTestFixture::egress_authorizer(fixture.port),
        2,
        500,
        2_000,
        None,
    );
    let attack = "value'; DROP TABLE sql_provider_items; --";
    let mut input = PostgresTestFixture::request("query", "SELECT :value::text AS value");
    input["params"] = json!([{"name":"value","value":{"type":"text","value":attack}}]);

    // Act
    let result = PostgresTestFixture::invoke(
        &provider,
        QUERY_CAPABILITY,
        "query",
        input,
        "query-parameter",
    )
    .await
    .expect("malicious-looking parameter remains data");
    let table_count: i64 = query_scalar("SELECT count(*) FROM sql_provider_items")
        .fetch_one(&fixture.observer)
        .await
        .expect("parameter cannot drop the table");

    // Assert
    assert_eq!(result["rows"][0]["value"], attack);
    assert_eq!(table_count, 0);
    assert!(provider.shutdown(Duration::from_secs(1)).await.is_ok());
}

#[tokio::test]
async fn query_is_read_only_and_never_returns_truncated_rows_or_artifacts() {
    // Arrange
    let Some(fixture) = PostgresTestFixture::start().await else {
        return;
    };
    fixture.create_items_table().await;
    let artifacts = Arc::new(MemoryArtifactStore::default());
    let provider = PostgresTestFixture::configured_provider(
        fixture.dsn.clone(),
        PostgresTestFixture::egress_authorizer(fixture.port),
        2,
        500,
        2_000,
        Some(artifacts.clone()),
    );
    let mut inline_query =
        PostgresTestFixture::request("query", "SELECT generate_series(1, 2)::bigint AS value");
    inline_query["result"]["max_rows"] = json!(1);
    let mut artifact_query = inline_query.clone();
    artifact_query["result"]["mode"] = json!("artifact");
    let mut write_query = PostgresTestFixture::request(
        "query",
        "INSERT INTO sql_provider_items(id, value) VALUES (:id, :value)",
    );
    write_query["params"] = json!([
        {"name":"id","value":{"type":"integer","value":"40"}},
        {"name":"value","value":{"type":"text","value":"must-not-commit"}}
    ]);

    // Act
    let inline_error = PostgresTestFixture::invoke(
        &provider,
        QUERY_CAPABILITY,
        "query",
        inline_query,
        "inline-limit",
    )
    .await
    .expect_err("inline query over its row limit fails");
    let artifact_error = PostgresTestFixture::invoke(
        &provider,
        QUERY_CAPABILITY,
        "query",
        artifact_query,
        "artifact-limit",
    )
    .await
    .expect_err("artifact query over its row limit fails");
    let read_only_error = PostgresTestFixture::invoke(
        &provider,
        QUERY_CAPABILITY,
        "query",
        write_query,
        "query-read-only",
    )
    .await
    .expect_err("query transaction rejects writes");
    let row_count: i64 = query_scalar("SELECT count(*) FROM sql_provider_items WHERE id = 40")
        .fetch_one(&fixture.observer)
        .await
        .expect("confirm read-only query did not write");

    // Assert
    assert_eq!(inline_error.code, "DATA_LIMIT_EXCEEDED");
    assert_eq!(artifact_error.code, "DATA_LIMIT_EXCEEDED");
    assert_eq!(read_only_error.code, "DATA_UNSUPPORTED");
    assert_eq!(row_count, 0);
    assert_eq!(artifacts.aborted.load(Ordering::Relaxed), 1);
    assert!(provider.shutdown(Duration::from_secs(1)).await.is_ok());
}

#[tokio::test]
async fn read_only_query_redelivery_returns_the_same_result() {
    let Some(fixture) = PostgresTestFixture::start().await else {
        return;
    };
    fixture.create_items_table().await;
    let provider = PostgresTestFixture::configured_provider(
        fixture.dsn.clone(),
        PostgresTestFixture::egress_authorizer(fixture.port),
        2,
        500,
        2_000,
        None,
    );
    let input = PostgresTestFixture::request(
        "query",
        "SELECT count(*) AS item_count FROM sql_provider_items",
    );

    let first = PostgresTestFixture::invoke(
        &provider,
        QUERY_CAPABILITY,
        "query",
        input.clone(),
        "query-redelivery",
    )
    .await
    .expect("first read-only query");
    let redelivered = PostgresTestFixture::invoke(
        &provider,
        QUERY_CAPABILITY,
        "query",
        input,
        "query-redelivery",
    )
    .await
    .expect("read-only query redelivery");

    assert_eq!(redelivered, first);
    assert_eq!(first["rows"][0]["item_count"], "0");
    assert!(provider.shutdown(Duration::from_secs(1)).await.is_ok());
}

#[tokio::test]
async fn execute_commits_and_batch_is_all_or_nothing() {
    // Arrange
    let Some(fixture) = PostgresTestFixture::start().await else {
        return;
    };
    fixture.create_items_table().await;
    let provider = PostgresTestFixture::configured_provider(
        fixture.dsn.clone(),
        PostgresTestFixture::egress_authorizer(fixture.port),
        2,
        500,
        2_000,
        None,
    );
    let mut execute = PostgresTestFixture::request(
        "execute",
        "INSERT INTO sql_provider_items(id, value) VALUES (:id, :value)",
    );
    execute["params"] = json!([
        {"name":"id","value":{"type":"integer","value":"1"}},
        {"name":"value","value":{"type":"text","value":"committed"}}
    ]);
    let mut batch = PostgresTestFixture::request(
        "batch",
        "INSERT INTO sql_provider_items(id, value) VALUES (:id, :value)",
    );
    batch["parameterSets"] = json!([
        {"id":{"type":"integer","value":"2"},"value":{"type":"text","value":"first"}},
        {"id":{"type":"integer","value":"2"},"value":{"type":"text","value":"duplicate"}}
    ]);
    let mut repeated_unsafe_write = PostgresTestFixture::request(
        "execute",
        "UPDATE sql_provider_items SET value = value || :suffix WHERE id = :id",
    );
    repeated_unsafe_write["params"] = json!([
        {"name":"suffix","value":{"type":"text","value":"!"}},
        {"name":"id","value":{"type":"integer","value":"1"}}
    ]);

    // Act
    let execute_result = PostgresTestFixture::invoke(
        &provider,
        "flektor.sql.execute.v1",
        "execute",
        execute,
        "execute-commit",
    )
    .await
    .expect("execute commits a write");
    PostgresTestFixture::invoke(
        &provider,
        "flektor.sql.execute.v1",
        "execute",
        repeated_unsafe_write.clone(),
        "unsafe-repeat",
    )
    .await
    .expect("unsafe write executes on its first attempt");
    PostgresTestFixture::invoke(
        &provider,
        "flektor.sql.execute.v1",
        "execute",
        repeated_unsafe_write,
        "unsafe-repeat",
    )
    .await
    .expect("unsafe repeat executes again without a ledger");
    let batch_error = PostgresTestFixture::invoke(
        &provider,
        "flektor.sql.batch.v1",
        "batch",
        batch,
        "batch-rollback",
    )
    .await
    .expect_err("duplicate batch statement rolls back the transaction");
    let committed: String = query_scalar("SELECT value FROM sql_provider_items WHERE id = 1")
        .fetch_one(&fixture.observer)
        .await
        .expect("read committed execute");
    let rolled_back: i64 = query_scalar("SELECT count(*) FROM sql_provider_items WHERE id = 2")
        .fetch_one(&fixture.observer)
        .await
        .expect("read rolled-back batch");

    // Assert
    assert_eq!(execute_result["affectedRows"], 1);
    assert_eq!(batch_error.code, "DATA_CONFLICT");
    assert_eq!(committed, "committed!!");
    assert_eq!(rolled_back, 0);
    assert!(provider.shutdown(Duration::from_secs(1)).await.is_ok());
}

#[tokio::test]
async fn returning_writes_and_transaction_references_preserve_atomicity() {
    // Arrange
    let Some(fixture) = PostgresTestFixture::start().await else {
        return;
    };
    fixture.create_items_table().await;
    let provider = PostgresTestFixture::configured_provider(
        fixture.dsn.clone(),
        PostgresTestFixture::egress_authorizer(fixture.port),
        2,
        500,
        2_000,
        None,
    );
    let mut insert = PostgresTestFixture::request(
        "execute",
        "INSERT INTO sql_provider_items(id, value) VALUES (:id, :value) RETURNING id, value",
    );
    insert["params"] = json!([
        {"name":"id","value":{"type":"integer","value":"1"}},
        {"name":"value","value":{"type":"text","value":"before"}}
    ]);
    let mut limited = PostgresTestFixture::request(
        "execute",
        "INSERT INTO sql_provider_items(id, value) SELECT n, 'limited' FROM generate_series(10, 11) AS n RETURNING id",
    );
    limited["result"]["max_rows"] = json!(1);
    let mut transaction = PostgresTestFixture::request("transaction", "");
    transaction
        .as_object_mut()
        .expect("transaction input")
        .remove("statement");
    transaction["statements"] = json!([
        {"statement":"SELECT id FROM sql_provider_items WHERE id = 1"},
        {
            "statement":"UPDATE sql_provider_items SET value = value || '!' WHERE id = :id RETURNING value",
            "params":[{"name":"id","value":{"type":"reference","statement_index":0,"row_index":0,"column_name":"id"}}]
        }
    ]);
    let mut rollback = PostgresTestFixture::request("transaction", "");
    rollback
        .as_object_mut()
        .expect("transaction input")
        .remove("statement");
    rollback["statements"] = json!([
        {"statement":"INSERT INTO sql_provider_items(id, value) VALUES (2, 'rolled-back')"},
        {"statement":"INSERT INTO sql_provider_items(id, value) VALUES (2, 'duplicate')"}
    ]);

    // Act
    let returned = PostgresTestFixture::invoke(
        &provider,
        "flektor.sql.execute.v1",
        "execute",
        insert,
        "returning-insert",
    )
    .await
    .expect("RETURNING returns the inserted row");
    let limit_error = PostgresTestFixture::invoke(
        &provider,
        "flektor.sql.execute.v1",
        "execute",
        limited,
        "returning-limit",
    )
    .await
    .expect_err("RETURNING row limit rolls back the statement");
    let transaction_result = PostgresTestFixture::invoke(
        &provider,
        "flektor.sql.execute.v1",
        "transaction",
        transaction,
        "transaction-reference",
    )
    .await
    .expect("transaction binds an earlier typed result");
    let rollback_error = PostgresTestFixture::invoke(
        &provider,
        "flektor.sql.execute.v1",
        "transaction",
        rollback,
        "transaction-rollback",
    )
    .await
    .expect_err("transaction failure rolls back earlier statements");
    let rolled_back: i64 =
        query_scalar("SELECT count(*) FROM sql_provider_items WHERE id IN (2, 10, 11)")
            .fetch_one(&fixture.observer)
            .await
            .expect("read rollback verification rows");

    // Assert
    assert_eq!(returned["rows"][0]["id"], "1");
    assert_eq!(returned["rows"][0]["value"], "before");
    assert_eq!(limit_error.code, "DATA_LIMIT_EXCEEDED");
    assert_eq!(
        transaction_result["results"][1]["rows"][0]["value"],
        "before!"
    );
    assert_eq!(rollback_error.code, "DATA_CONFLICT");
    assert_eq!(rolled_back, 0);
    assert!(provider.shutdown(Duration::from_secs(1)).await.is_ok());
}

#[tokio::test]
async fn extended_postgres_types_and_scalar_arrays_keep_decimal_precision() {
    // Arrange
    let Some(fixture) = PostgresTestFixture::start().await else {
        return;
    };
    let provider = PostgresTestFixture::configured_provider(
        fixture.dsn.clone(),
        PostgresTestFixture::egress_authorizer(fixture.port),
        2,
        500,
        2_000,
        None,
    );
    let input = PostgresTestFixture::request(
        "query",
        "SELECT :id AS id, :at AS at, :zoned AS zoned, :elapsed AS elapsed, :bigints AS bigints, :decimals AS decimals, :uuids AS uuids, :times AS times, :zoneds AS zoneds, :intervals AS intervals, :bytes AS binary_values, :documents AS documents",
    );
    let mut input = input;
    input["params"] = json!([
        {"name":"id","value":{"type":"uuid","value":"12345678-1234-5678-9abc-def012345678"}},
        {"name":"at","value":{"type":"time","value":"12:34:56.123456"}},
        {"name":"zoned","value":{"type":"timestamp_tz","value":"2026-11-24T12:34:56.123456+03:00"}},
        {"name":"elapsed","value":{"type":"interval","value":"P1Y2M3DT4H5M6S"}},
        {"name":"bigints","value":{"type":"array","element_type":"integer","values":[{"type":"integer","value":"9007199254740993"},{"type":"null"}]}},
        {"name":"decimals","value":{"type":"array","element_type":"decimal","values":[{"type":"decimal","value":"12345678901234567890.123400"},{"type":"null"}]}},
        {"name":"uuids","value":{"type":"array","element_type":"uuid","values":[{"type":"uuid","value":"12345678-1234-5678-9abc-def012345678"},{"type":"null"}]}},
        {"name":"times","value":{"type":"array","element_type":"time","values":[{"type":"time","value":"12:34:56.123456"},{"type":"null"}]}},
        {"name":"zoneds","value":{"type":"array","element_type":"timestamp_tz","values":[{"type":"timestamp_tz","value":"2026-11-24T12:34:56.123456+03:00"},{"type":"null"}]}},
        {"name":"intervals","value":{"type":"array","element_type":"interval","values":[{"type":"interval","value":"PT1H2M3S"},{"type":"null"}]}},
        {"name":"bytes","value":{"type":"array","element_type":"bytes","values":[{"type":"bytes","value":{"kind":"inline","value":[1,2,255]}},{"type":"null"}]}},
        {"name":"documents","value":{"type":"array","element_type":"json","values":[{"type":"json","value":{"count":3}},{"type":"null"}]}}
    ]);

    // Act
    let output =
        PostgresTestFixture::invoke(&provider, QUERY_CAPABILITY, "query", input, "typed-arrays")
            .await
            .unwrap_or_else(|error| {
                panic!(
                    "SQL type mapping failed: {} {:?}",
                    error.code, error.details
                )
            });
    let row = &output["rows"][0];

    // Assert
    assert_eq!(row["id"], "12345678-1234-5678-9abc-def012345678");
    assert_eq!(row["at"], "12:34:56.123456");
    assert!(
        row["zoned"]
            .as_str()
            .is_some_and(|value| value.ends_with("+00:00"))
    );
    assert_eq!(row["bigints"][0], "9007199254740993");
    assert_eq!(row["bigints"][1], Value::Null);
    assert_eq!(row["decimals"][0], "12345678901234567890.123400");
    assert_eq!(row["uuids"][0], "12345678-1234-5678-9abc-def012345678");
    assert_eq!(row["times"][0], "12:34:56.123456");
    assert!(
        row["zoneds"][0]
            .as_str()
            .is_some_and(|value| value.ends_with("+00:00"))
    );
    assert_eq!(row["intervals"][0], "0 mons 0 days 3723000000 microseconds");
    assert_eq!(row["binary_values"][0], "AQL/");
    assert_eq!(row["documents"][0], json!({"count": 3}));
    assert_eq!(row["documents"][1], Value::Null);
    assert!(provider.shutdown(Duration::from_secs(1)).await.is_ok());
}

#[tokio::test]
async fn queries_use_optional_read_profile_while_writes_stay_on_primary() {
    // Arrange
    let Some(fixture) = PostgresTestFixture::start().await else {
        return;
    };
    fixture.create_items_table().await;
    let primary_dsn = fixture
        .dsn
        .replace(TEST_APPLICATION_NAME, "flektor-sql-primary-route");
    let read_dsn = fixture
        .dsn
        .replace(TEST_APPLICATION_NAME, "flektor-sql-read-route");
    let provider = PostgresTestFixture::configured_provider_with_read(
        primary_dsn,
        read_dsn,
        PostgresTestFixture::egress_authorizer(fixture.port),
    );

    // Act
    let query_result = PostgresTestFixture::invoke(
        &provider,
        QUERY_CAPABILITY,
        "query",
        PostgresTestFixture::request(
            "query",
            "SELECT current_setting('application_name') AS route",
        ),
        "read-route-query",
    )
    .await
    .expect("query should use the read profile");
    let write = PostgresTestFixture::request(
        "execute",
        "INSERT INTO sql_provider_items(id, value) VALUES (1, 'primary') RETURNING current_setting('application_name') AS route",
    );
    let write_result = PostgresTestFixture::invoke(
        &provider,
        "flektor.sql.execute.v1",
        "execute",
        write,
        "primary-route-write",
    )
    .await
    .expect("write should use the primary profile");

    // Assert
    assert_eq!(query_result["rows"][0]["route"], "flektor-sql-read-route");
    assert_eq!(
        write_result["rows"][0]["route"],
        "flektor-sql-primary-route"
    );
    assert!(provider.shutdown(Duration::from_secs(1)).await.is_ok());
}

#[tokio::test]
async fn cancelling_a_transaction_rolls_back_prior_statements_and_discards_connection() {
    // Arrange
    let Some(fixture) = PostgresTestFixture::start().await else {
        return;
    };
    fixture.create_items_table().await;
    let provider = Arc::new(PostgresTestFixture::configured_provider(
        fixture.dsn.clone(),
        PostgresTestFixture::egress_authorizer(fixture.port),
        1,
        500,
        20_000,
        None,
    ));
    let mut transaction = PostgresTestFixture::request("transaction", "");
    transaction
        .as_object_mut()
        .expect("transaction input")
        .remove("statement");
    transaction["statements"] = json!([
        {"statement":"INSERT INTO sql_provider_items(id, value) VALUES (91, 'cancelled')"},
        {"statement":"SELECT pg_sleep(30)"}
    ]);
    let transaction_provider = Arc::clone(&provider);
    let transaction_task = spawn(async move {
        PostgresTestFixture::invoke(
            &transaction_provider,
            "flektor.sql.execute.v1",
            "transaction",
            transaction,
            "cancel-transaction",
        )
        .await
    });
    fixture
        .wait_for_activity("pg_sleep(30)", true)
        .await
        .expect("observe second transaction statement running");

    // Act
    transaction_task.abort();
    assert!(
        transaction_task
            .await
            .expect_err("task cancelled")
            .is_cancelled()
    );
    fixture
        .wait_for_activity("pg_sleep(30)", false)
        .await
        .expect("server-side cancellation completes");
    let rolled_back: i64 = query_scalar("SELECT count(*) FROM sql_provider_items WHERE id = 91")
        .fetch_one(&fixture.observer)
        .await
        .expect("read cancelled transaction result");
    let reconnected = PostgresTestFixture::invoke(
        &provider,
        QUERY_CAPABILITY,
        "query",
        PostgresTestFixture::request("query", "SELECT 1::bigint AS value"),
        "after-transaction-cancellation",
    )
    .await
    .expect("provider reconnects after cancelled transaction");

    // Assert
    assert_eq!(rolled_back, 0);
    assert_eq!(reconnected["rows"][0]["value"], "1");
    assert!(provider.shutdown(Duration::from_secs(1)).await.is_ok());
}

#[tokio::test]
async fn pool_exhaustion_is_retryable_and_quiesce_drains_active_work() {
    // Arrange
    let Some(fixture) = PostgresTestFixture::start().await else {
        return;
    };
    let provider = Arc::new(PostgresTestFixture::configured_provider(
        fixture.dsn.clone(),
        PostgresTestFixture::egress_authorizer(fixture.port),
        1,
        100,
        20_000,
        None,
    ));
    let mut advisory_lock = fixture.observer.begin().await.expect("begin advisory lock");
    query("SELECT pg_advisory_xact_lock(171)")
        .execute(&mut *advisory_lock)
        .await
        .expect("hold advisory lock for pool scenario");
    let query_provider = Arc::clone(&provider);
    let query_task = spawn(async move {
        PostgresTestFixture::invoke(
            &query_provider,
            QUERY_CAPABILITY,
            "query",
            PostgresTestFixture::request("query", "SELECT pg_advisory_xact_lock(171)"),
            "pool-held-query",
        )
        .await
    });
    fixture
        .wait_for_activity("pg_advisory_xact_lock(171)", true)
        .await
        .expect("observe active query holding the only provider connection");

    // Act
    let exhausted = PostgresTestFixture::invoke(
        &provider,
        QUERY_CAPABILITY,
        "query",
        PostgresTestFixture::request("query", "SELECT 1 AS value"),
        "pool-exhausted",
    )
    .await
    .expect_err("pool is exhausted");
    provider.quiesce();
    let quiescing_error = PostgresTestFixture::invoke(
        &provider,
        QUERY_CAPABILITY,
        "query",
        PostgresTestFixture::request("query", "SELECT 1 AS value"),
        "quiescing-provider",
    )
    .await
    .expect_err("quiescing provider rejects new work");
    query_task.abort();
    assert!(
        query_task
            .await
            .expect_err("query task cancelled")
            .is_cancelled()
    );
    fixture
        .wait_for_activity("pg_advisory_xact_lock(171)", false)
        .await
        .expect("cancelled query releases server resources");
    advisory_lock
        .rollback()
        .await
        .expect("release advisory lock");
    let shutdown = provider.shutdown(Duration::from_secs(1)).await;

    // Assert
    assert_eq!(exhausted.code, "DATA_LIMIT_EXCEEDED");
    assert_eq!(exhausted.kind, ConnectorErrorKind::RateLimited);
    assert_eq!(quiescing_error.code, "DATA_LIMIT_EXCEEDED");
    assert!(shutdown.is_ok());
}

#[tokio::test]
async fn cancelled_query_is_stopped_server_side_and_pool_reconnects() {
    // Arrange
    let Some(fixture) = PostgresTestFixture::start().await else {
        return;
    };
    let provider = Arc::new(PostgresTestFixture::configured_provider(
        fixture.dsn.clone(),
        PostgresTestFixture::egress_authorizer(fixture.port),
        1,
        500,
        20_000,
        None,
    ));
    let mut advisory_lock = fixture
        .observer
        .begin()
        .await
        .expect("begin cancellation lock");
    query("SELECT pg_advisory_xact_lock(173)")
        .execute(&mut *advisory_lock)
        .await
        .expect("hold advisory lock for cancellation");
    let query_provider = Arc::clone(&provider);
    let query_task = spawn(async move {
        PostgresTestFixture::invoke(
            &query_provider,
            QUERY_CAPABILITY,
            "query",
            PostgresTestFixture::request("query", "SELECT pg_advisory_xact_lock(173)"),
            "cancel-query",
        )
        .await
    });
    fixture
        .wait_for_activity("pg_advisory_xact_lock(173)", true)
        .await
        .expect("observe query blocked in PostgreSQL");
    let shared_task = Arc::new(Mutex::new(Some(query_task)));
    let cancellation_task = Arc::clone(&shared_task);
    let harness = MassCancellationHarness::new(1, 0x38_171).expect("provider cancellation harness");

    // Act
    let report = harness
        .run(move |_, cancellation| {
            let shared_task = Arc::clone(&cancellation_task);
            async move {
                let mut task = shared_task
                    .lock()
                    .expect("query task lock")
                    .take()
                    .ok_or_else(|| OperatorError::invalid("query task was already consumed"))?;
                tokio::select! {
                    _ = cancellation.cancelled() => {
                        task.abort();
                        let _ = (&mut task).await;
                        Err(OperatorError::cancelled())
                    }
                    result = &mut task => match result {
                        Ok(Ok(_)) => Ok(()),
                        Ok(Err(error)) => Err(error),
                        Err(_) => Err(OperatorError::cancelled()),
                    }
                }
            }
        })
        .await;
    fixture
        .wait_for_activity("pg_advisory_xact_lock(173)", false)
        .await
        .expect("server-side query cancellation completed");
    advisory_lock
        .rollback()
        .await
        .expect("release cancellation lock");
    let reconnected = PostgresTestFixture::invoke(
        &provider,
        QUERY_CAPABILITY,
        "query",
        PostgresTestFixture::request("query", "SELECT 1::bigint AS value"),
        "after-cancellation",
    )
    .await
    .expect("provider reconnects after cancelled query");

    // Assert
    assert_eq!(report.started, 1);
    assert_eq!(report.cancelled, 1);
    assert!(report.is_clean());
    assert_eq!(reconnected["rows"][0]["value"], "1");
    assert!(provider.shutdown(Duration::from_secs(1)).await.is_ok());
}

#[tokio::test]
async fn mass_cancellation_releases_256_postgres_invocations_and_connections() {
    // Arrange
    let Some(fixture) = PostgresTestFixture::start().await else {
        return;
    };
    let provider = Arc::new(PostgresTestFixture::configured_provider(
        fixture.dsn.clone(),
        PostgresTestFixture::egress_authorizer(fixture.port),
        32,
        5_000,
        20_000,
        None,
    ));
    let mut advisory_lock = fixture
        .observer
        .begin()
        .await
        .expect("begin mass cancellation lock");
    query("SELECT pg_advisory_xact_lock(174)")
        .execute(&mut *advisory_lock)
        .await
        .expect("hold lock for concurrent SQL queries");
    let provider_for_invocations = Arc::clone(&provider);
    let harness = MassCancellationHarness::new(256, 0x38_171_256)
        .expect("supports 256 concurrent invocations");

    // Act
    let report = harness
        .run(move |index, cancellation| {
            let provider = Arc::clone(&provider_for_invocations);
            async move {
                let effect_key = format!("mass-cancel-{index}");
                let mut task = spawn(async move {
                    PostgresTestFixture::invoke(
                        &provider,
                        QUERY_CAPABILITY,
                        "query",
                        PostgresTestFixture::request("query", "SELECT pg_advisory_xact_lock(174)"),
                        &effect_key,
                    )
                    .await
                    .map(|_| ())
                });
                tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => {
                        task.abort();
                        let _ = task.await;
                        Err(OperatorError::cancelled())
                    }
                    result = &mut task => match result {
                        Ok(result) => result,
                        Err(_) => Err(OperatorError::cancelled()),
                    }
                }
            }
        })
        .await;
    fixture
        .wait_for_activity("pg_advisory_xact_lock(174)", false)
        .await
        .expect("cancelled SQL has no active server-side queries");
    let active_connections = fixture
        .provider_connection_count()
        .await
        .expect("query provider connections");
    let shutdown = provider.shutdown(Duration::from_secs(5)).await;
    let remaining_connections = fixture
        .provider_connection_count()
        .await
        .expect("query provider connections after shutdown");
    advisory_lock
        .rollback()
        .await
        .expect("release mass cancellation lock");

    // Assert
    assert_eq!(report.started, 256);
    assert_eq!(report.cancelled, 256);
    assert!(report.is_clean());
    assert!(shutdown.is_ok());
    assert_eq!(active_connections, 0);
    assert_eq!(remaining_connections, 0);
}

#[tokio::test]
async fn statement_deadline_cancels_a_blocked_postgres_statement() {
    // Arrange
    let Some(fixture) = PostgresTestFixture::start().await else {
        return;
    };
    let provider = PostgresTestFixture::configured_provider(
        fixture.dsn.clone(),
        PostgresTestFixture::egress_authorizer(fixture.port),
        1,
        500,
        50,
        None,
    );
    let mut advisory_lock = fixture.observer.begin().await.expect("begin deadline lock");
    query("SELECT pg_advisory_xact_lock(172)")
        .execute(&mut *advisory_lock)
        .await
        .expect("hold advisory lock for deadline");

    // Act
    let error = PostgresTestFixture::invoke(
        &provider,
        QUERY_CAPABILITY,
        "query",
        PostgresTestFixture::request("query", "SELECT pg_advisory_xact_lock(172)"),
        "statement-deadline",
    )
    .await
    .expect_err("statement deadline is enforced by PostgreSQL");
    advisory_lock
        .rollback()
        .await
        .expect("release deadline lock");

    // Assert
    assert_eq!(error.code, "DATA_TIMEOUT");
    assert!(provider.shutdown(Duration::from_secs(1)).await.is_ok());
}

#[tokio::test]
async fn ledger_mode_returns_stored_result_for_duplicate_effect_key() {
    // Arrange
    let Some(fixture) = PostgresTestFixture::start().await else {
        return;
    };
    fixture.create_items_table().await;
    let provider = PostgresTestFixture::configured_provider(
        fixture.dsn.clone(),
        PostgresTestFixture::egress_authorizer(fixture.port),
        2,
        500,
        2_000,
        None,
    );
    let mut missing_ledger = PostgresTestFixture::request(
        "execute",
        "INSERT INTO sql_provider_items(id, value) VALUES (:id, :value)",
    );
    missing_ledger["idempotencyMode"] = json!("ledger");
    missing_ledger["params"] = json!([
        {"name":"id","value":{"type":"integer","value":"3"}},
        {"name":"value","value":{"type":"text","value":"once"}}
    ]);

    // Act
    let missing_ledger_error = PostgresTestFixture::invoke(
        &provider,
        "flektor.sql.execute.v1",
        "execute",
        missing_ledger.clone(),
        "effect-ledger-3",
    )
    .await
    .expect_err("ledger mode requires its documented pre-existing table");
    fixture.create_ledger_table().await;
    let first_result = PostgresTestFixture::invoke(
        &provider,
        "flektor.sql.execute.v1",
        "execute",
        missing_ledger.clone(),
        "effect-ledger-3",
    )
    .await
    .expect("first ledger write");
    missing_ledger["params"][1]["value"]["value"] = json!("must-not-run-twice");
    let duplicate_result = PostgresTestFixture::invoke(
        &provider,
        "flektor.sql.execute.v1",
        "execute",
        missing_ledger,
        "effect-ledger-3",
    )
    .await
    .expect("duplicate returns the stored result");
    let stored: String = query_scalar("SELECT value FROM sql_provider_items WHERE id = 3")
        .fetch_one(&fixture.observer)
        .await
        .expect("read exactly-once ledger write");

    // Assert
    assert_eq!(missing_ledger_error.code, "DATA_UNSUPPORTED");
    assert_eq!(duplicate_result, first_result);
    assert_eq!(stored, "once");
    assert!(provider.shutdown(Duration::from_secs(1)).await.is_ok());
}

#[tokio::test]
async fn batch_ledger_mode_returns_stored_result_for_duplicate_effect_key() {
    let Some(fixture) = PostgresTestFixture::start().await else {
        return;
    };
    fixture.create_items_table().await;
    fixture.create_ledger_table().await;
    let provider = PostgresTestFixture::configured_provider(
        fixture.dsn.clone(),
        PostgresTestFixture::egress_authorizer(fixture.port),
        2,
        500,
        2_000,
        None,
    );
    let mut first_input = PostgresTestFixture::request(
        "batch",
        "INSERT INTO sql_provider_items(id, value) VALUES (:id, :value)",
    );
    first_input["idempotencyMode"] = json!("ledger");
    first_input["parameterSets"] = json!([{
        "id": {"type":"integer", "value":"8"},
        "value": {"type":"text", "value":"first"}
    }]);

    let first = PostgresTestFixture::invoke(
        &provider,
        "flektor.sql.batch.v1",
        "batch",
        first_input.clone(),
        "batch-effect-ledger-8",
    )
    .await
    .expect("first ledger batch");
    first_input["parameterSets"][0]["value"]["value"] = json!("must-not-run-twice");
    let redelivered = PostgresTestFixture::invoke(
        &provider,
        "flektor.sql.batch.v1",
        "batch",
        first_input,
        "batch-effect-ledger-8",
    )
    .await
    .expect("duplicate batch returns stored result");
    let stored: String = query_scalar("SELECT value FROM sql_provider_items WHERE id = 8")
        .fetch_one(&fixture.observer)
        .await
        .expect("read exactly-once ledger batch");

    assert_eq!(redelivered, first);
    assert_eq!(redelivered["affectedRows"], 1);
    assert_eq!(stored, "first");
    assert!(provider.shutdown(Duration::from_secs(1)).await.is_ok());
}

#[tokio::test]
async fn broken_postgres_connection_is_discarded_before_reconnect() {
    // Arrange
    let Some(fixture) = PostgresTestFixture::start().await else {
        return;
    };
    let provider = PostgresTestFixture::configured_provider(
        fixture.dsn.clone(),
        PostgresTestFixture::egress_authorizer(fixture.port),
        1,
        500,
        2_000,
        None,
    );

    // Act
    let terminated = PostgresTestFixture::invoke(
        &provider,
        QUERY_CAPABILITY,
        "query",
        PostgresTestFixture::request(
            "query",
            "SELECT pg_terminate_backend(pg_backend_pid()) AS terminated",
        ),
        "terminate-connection",
    )
    .await
    .expect_err("terminated backend invalidates its connection");
    let reconnected = PostgresTestFixture::invoke(
        &provider,
        QUERY_CAPABILITY,
        "query",
        PostgresTestFixture::request("query", "SELECT 4::bigint AS value"),
        "after-termination",
    )
    .await
    .expect("pool creates a fresh connection");

    // Assert
    assert_eq!(terminated.code, "DATA_TRANSIENT");
    assert_eq!(reconnected["rows"][0]["value"], "4");
    assert!(provider.shutdown(Duration::from_secs(1)).await.is_ok());
}

#[tokio::test]
async fn denied_egress_and_bad_credentials_are_typed_and_redacted() {
    // Arrange
    let Some(fixture) = PostgresTestFixture::start().await else {
        return;
    };
    let denied_provider = PostgresTestFixture::configured_provider(
        fixture.dsn.clone(),
        PostgresTestFixture::denied_egress_authorizer(fixture.port),
        1,
        100,
        2_000,
        None,
    );
    let wrong_credentials = PostgresTestFixture::configured_provider(
        PostgresTestFixture::postgres_dsn(fixture.port, "wrong-password"),
        PostgresTestFixture::egress_authorizer(fixture.port),
        1,
        100,
        2_000,
        None,
    );
    let probe = RedactionProbe::new([TEST_PASSWORD, "wrong-password"]);

    // Act
    let denied = PostgresTestFixture::invoke(
        &denied_provider,
        QUERY_CAPABILITY,
        "query",
        PostgresTestFixture::request("query", "SELECT 1 AS value"),
        "egress-denied",
    )
    .await
    .expect_err("egress must fail closed");
    let credential = PostgresTestFixture::invoke(
        &wrong_credentials,
        QUERY_CAPABILITY,
        "query",
        PostgresTestFixture::request("query", "SELECT 1 AS value"),
        "wrong-password",
    )
    .await
    .expect_err("wrong credentials fail");
    let logs = probe.capture_logs(|| {
        vec![
            format!("egress failure: {denied:?}"),
            format!("credential failure: {credential}"),
        ]
    });

    // Assert
    assert_eq!(denied.code, "FLEKTOR.EGRESS.DENIED");
    assert_eq!(credential.code, "DATA_CREDENTIAL");
    assert!(probe.assert_absent(&denied).is_ok());
    assert!(probe.assert_absent(&credential).is_ok());
    assert!(logs.is_ok());
    assert!(
        denied_provider
            .shutdown(Duration::from_secs(1))
            .await
            .is_ok()
    );
    assert!(
        wrong_credentials
            .shutdown(Duration::from_secs(1))
            .await
            .is_ok()
    );
}
