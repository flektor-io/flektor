#![cfg(feature = "sql-mysql")]

use std::env::var;
use std::net::{IpAddr, Ipv4Addr};
use std::path::Path;
use std::path::PathBuf as PathPathBuf;
use std::process::Command;
use tokio::sync::SemaphorePermit as SyncSemaphorePermit;

use std::str::FromStr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use flektor_connector_sql_provider::{
    BATCH_CAPABILITY, EXECUTE_CAPABILITY, MySqlProvider, QUERY_CAPABILITY,
};
use flektor_contracts::ports::{
    EgressAuthorizer, EgressError, EgressPolicy, EgressResolver, OriginRule, PolicyEgressAuthorizer,
};
use flektor_plugin_sdk::{
    CapabilityInvocationContext, CapabilityInvocationRequest, CapabilityInvoker,
    ConnectorErrorKind, OperatorError, SecretHandleResolver,
};
use serde_json::{Value, json};
use sqlx::mysql::{MySqlConnectOptions, MySqlConnection};
use sqlx::{Connection, query};
use testcontainers_modules::testcontainers::core::{ContainerRequest, IntoContainerPort, WaitFor};
use testcontainers_modules::testcontainers::{
    ContainerAsync, CopyTargetOptions, GenericImage, ImageExt, runners::AsyncRunner,
};
use tokio::sync::Semaphore;

const TEST_PASSWORD: &str = "mysql-test-password";
const TEST_SECRET_HANDLE: &str = "@secret.MYSQL_URL";
static MYSQL_TEST_CONTAINER_PERMIT: Semaphore = Semaphore::const_new(1);

struct TestSecretResolver {
    dsn: String,
}

impl SecretHandleResolver for TestSecretResolver {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        if handle == TEST_SECRET_HANDLE {
            Ok(self.dsn.as_bytes().to_vec())
        } else {
            Err(OperatorError::new(
                "secret.not_found",
                "unknown test handle",
            ))
        }
    }
}

struct LoopbackResolver;

#[async_trait]
impl EgressResolver for LoopbackResolver {
    async fn resolve(&self, host: &str, _port: u16) -> Result<Vec<IpAddr>, EgressError> {
        if matches!(host, "127.0.0.1" | "mysql.test") {
            Ok(vec![IpAddr::V4(Ipv4Addr::LOCALHOST)])
        } else {
            Err(EgressError::MissingHost)
        }
    }
}

struct MySqlTestFixture {
    _container: ContainerAsync<GenericImage>,
    _container_permit: SyncSemaphorePermit<'static>,
    port: u16,
    ca_path: PathPathBuf,
}

impl MySqlTestFixture {
    async fn start() -> Option<Self> {
        Self::start_with_certificate(
            include_bytes!("fixtures/mysql-tls/server-cert.pem"),
            include_bytes!("fixtures/mysql-tls/server-key.pem"),
        )
        .await
    }

    async fn start_with_mismatched_certificate() -> Option<Self> {
        Self::start_with_certificate(
            include_bytes!("fixtures/mysql-tls/server-cert-mismatch.pem"),
            include_bytes!("fixtures/mysql-tls/server-key-mismatch.pem"),
        )
        .await
    }
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    async fn start_with_certificate(certificate: &[u8], private_key: &[u8]) -> Option<Self> {
        if var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
            eprintln!("SKIP SQL MySQL conformance: set FLEKTOR_TEST_SERVICES=1");
            return None;
        }
        let permit = MYSQL_TEST_CONTAINER_PERMIT
            .acquire()
            .await
            .expect("MySQL test service permit");
        if !Command::new("docker")
            .arg("info")
            .output()
            .is_ok_and(|output| output.status.success())
        {
            eprintln!("SKIP SQL MySQL conformance: Docker is unavailable");
            return None;
        }
        let ca_path =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/mysql-tls/ca-cert.pem");
        let container = Self::image(certificate, private_key)
            .start()
            .await
            .expect("start TLS MySQL fixture");
        let port = container
            .get_host_port_ipv4(3306)
            .await
            .expect("mapped MySQL port");
        Some(Self {
            _container: container,
            _container_permit: permit,
            port,
            ca_path,
        })
    }

    fn image(certificate: &[u8], private_key: &[u8]) -> ContainerRequest<GenericImage> {
        GenericImage::new("mysql", "8.4")
            .with_wait_for(WaitFor::message_on_stderr(
                "X Plugin ready for connections. Bind-address",
            ))
            .with_exposed_port(3306.tcp())
            .with_env_var("MYSQL_ROOT_PASSWORD", TEST_PASSWORD)
            .with_env_var("MYSQL_DATABASE", "test")
            .with_env_var("MYSQL_USER", "flektor")
            .with_env_var("MYSQL_PASSWORD", TEST_PASSWORD)
            .with_env_var("MYSQL_ROOT_HOST", "%")
            .with_cmd([
                "--bind-address=0.0.0.0",
                "--ssl-ca=/tmp/sql-mysql-ca.pem",
                "--ssl-cert=/tmp/sql-mysql-cert.pem",
                "--ssl-key=/tmp/sql-mysql-key.pem",
                "--require-secure-transport=ON",
            ])
            .with_copy_to(
                CopyTargetOptions::new("/tmp/sql-mysql-ca.pem").with_mode(0o644),
                include_bytes!("fixtures/mysql-tls/ca-cert.pem").to_vec(),
            )
            .with_copy_to(
                CopyTargetOptions::new("/tmp/sql-mysql-cert.pem").with_mode(0o644),
                certificate.to_vec(),
            )
            .with_copy_to(
                CopyTargetOptions::new("/tmp/sql-mysql-key.pem").with_mode(0o644),
                private_key.to_vec(),
            )
    }

    fn dsn(&self) -> String {
        format!(
            "mysql://flektor:{TEST_PASSWORD}@mysql.test:{}/test?ssl-mode=VERIFY_IDENTITY&ssl-ca={}",
            self.port,
            self.ca_path.display()
        )
    }

    fn egress_authorizer(&self) -> Arc<dyn EgressAuthorizer> {
        let mut policy = EgressPolicy {
            allow_private_networks: true,
            ..EgressPolicy::default()
        };
        policy
            .allowed_origins
            .insert(OriginRule::new("mysql", "mysql.test", Some(self.port)));
        Arc::new(PolicyEgressAuthorizer::new(policy, LoopbackResolver))
    }

    fn denied_egress_authorizer(&self) -> Arc<dyn EgressAuthorizer> {
        let mut policy = EgressPolicy {
            allow_private_networks: true,
            ..EgressPolicy::default()
        };
        policy.allowed_origins.insert(OriginRule::new(
            "mysql",
            "mysql.test",
            Some(self.port.saturating_add(1)),
        ));
        Arc::new(PolicyEgressAuthorizer::new(policy, LoopbackResolver))
    }
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    fn provider(&self, authorizer: Arc<dyn EgressAuthorizer>, timeout_ms: u64) -> MySqlProvider {
        MySqlProvider::configured(
            json!({
                "connectionProfiles": {
                    "orders": {
                        "dsn": TEST_SECRET_HANDLE,
                        "maxConnections": 2,
                        "acquireTimeoutMs": 500,
                        "idleTimeoutMs": 5000,
                        "statementTimeoutMs": timeout_ms,
                        "statementCacheCapacity": 32
                    }
                }
            }),
            Arc::new(TestSecretResolver { dsn: self.dsn() }),
            authorizer,
            None,
        )
        .expect("configured test MySQL provider")
    }

    async fn execute(provider: &MySqlProvider, statement: &str) -> Result<Value, OperatorError> {
        Self::invoke(
            provider,
            EXECUTE_CAPABILITY,
            "execute",
            Self::request("execute", statement),
        )
        .await
    }

    async fn query(provider: &MySqlProvider, statement: &str) -> Result<Value, OperatorError> {
        Self::invoke(
            provider,
            QUERY_CAPABILITY,
            "query",
            Self::request("query", statement),
        )
        .await
    }

    async fn invoke(
        provider: &MySqlProvider,
        capability: &str,
        operation: &str,
        mut input: Value,
    ) -> Result<Value, OperatorError> {
        let object = input
            .as_object_mut()
            .ok_or_else(|| OperatorError::invalid("test capability input is not an object"))?;
        object.insert(
            "invocation_id".into(),
            Value::String("mysql-test-invocation".into()),
        );
        object.insert(
            "effect_key".into(),
            Value::String("mysql-test-effect".into()),
        );
        provider
            .invoke_with_context(CapabilityInvocationRequest {
                capability: capability.into(),
                operation: operation.into(),
                descriptor_digest: String::new(),
                request_schema_digest: String::new(),
                response_schema_digest: String::new(),
                input,
                context: CapabilityInvocationContext::default(),
            })
            .await
    }

    fn request(operation: &str, statement: &str) -> Value {
        json!({
            "connectionProfile": "orders",
            "driverProfile": "mysql",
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
    async fn close_observer(&self) {
        let mut options = MySqlConnectOptions::from_str(&self.dsn())
            .expect("parse test MySQL DSN")
            .host("127.0.0.1")
            .tls_sni_servername("mysql.test");
        options = options.statement_cache_capacity(0);
        let mut connection = MySqlConnection::connect_with(&options)
            .await
            .expect("connect MySQL test observer");
        query("DROP TABLE IF EXISTS sql_provider_items")
            .execute(&mut connection)
            .await
            .expect("drop MySQL test table");
        query("DROP TABLE IF EXISTS flektor_sql_effects")
            .execute(&mut connection)
            .await
            .expect("drop MySQL idempotency table");
        connection.close().await.expect("close MySQL observer");
    }
}

#[tokio::test]
async fn mysql_query_maps_typed_values_and_reuses_named_parameters() {
    let Some(fixture) = MySqlTestFixture::start().await else {
        return;
    };
    let observer_options = MySqlConnectOptions::from_str(&fixture.dsn())
        .expect("parse test MySQL DSN")
        .host("127.0.0.1")
        .tls_sni_servername("mysql.test");
    let mut observer = MySqlConnection::connect_with(&observer_options)
        .await
        .expect("direct MySQL TLS observer connection");
    query("SELECT 1")
        .execute(&mut observer)
        .await
        .expect("observer query");
    observer.close().await.expect("close direct MySQL observer");
    let provider = fixture.provider(fixture.egress_authorizer(), 5_000);
    MySqlTestFixture::execute(&provider, "CREATE TABLE sql_provider_items (id BIGINT PRIMARY KEY, amount DECIMAL(30,4) NOT NULL, note TEXT NOT NULL, ts TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP, enabled BOOLEAN NOT NULL)")
        .await
        .expect("create MySQL test table");
    MySqlTestFixture::execute(
        &provider,
        "INSERT INTO sql_provider_items(id, amount, note, ts, enabled) VALUES (7, 12345678901234567890.1250, 'sql mysql', '2026-11-24 12:03:04', TRUE)",
    )
    .await
    .expect("insert MySQL test row");

    let mut request = MySqlTestFixture::request(
        "query",
        "SELECT id, amount, note, ts, enabled, :id AS repeated, CAST(4.25 AS DOUBLE) AS floating, CAST('2026-11-24' AS DATE) AS day, CAST('12:03:04' AS TIME) AS clock, CAST('2026-11-24 12:03:04' AS DATETIME) AS local_time, CAST('a' AS BINARY) AS binary_value, JSON_OBJECT('source', 'mysql') AS document, NULL AS missing FROM sql_provider_items WHERE id = :id",
    );
    request["params"] = json!([{"name":"id","value":{"type":"text","value":"7"}}]);

    let result = MySqlTestFixture::invoke(&provider, QUERY_CAPABILITY, "query", request).await;
    assert!(
        result.is_ok(),
        "MySQL typed row failed, unsupported type: {:?}",
        result
            .as_ref()
            .err()
            .and_then(|error| error.details.get("column_type"))
    );
    let result = result.expect("validated MySQL typed row");
    let row = &result["rows"][0];
    assert_eq!(row["id"], "7");
    assert_eq!(row["amount"], "12345678901234567890.1250");
    assert_eq!(row["note"], "sql mysql");
    assert_eq!(row["ts"], "2026-11-24T12:03:04+00:00");
    assert_eq!(row["enabled"], true);
    assert_eq!(row["repeated"], "7");
    assert_eq!(row["floating"], 4.25);
    assert_eq!(row["day"], "2026-11-24");
    assert_eq!(row["clock"], "12:03:04");
    assert_eq!(row["local_time"], "2026-11-24 12:03:04");
    assert_eq!(row["binary_value"], "YQ==");
    assert_eq!(row["document"], json!({"source": "mysql"}));
    assert!(row["missing"].is_null());
    assert_eq!(result["rowCount"], 1);
    fixture.close_observer().await;
}

#[tokio::test]
async fn mysql_transaction_references_rows_and_rolls_back_failures() {
    let Some(fixture) = MySqlTestFixture::start().await else {
        return;
    };
    let provider = fixture.provider(fixture.egress_authorizer(), 5_000);
    MySqlTestFixture::execute(&provider, "CREATE TABLE sql_provider_items (id BIGINT PRIMARY KEY, amount DECIMAL(30,4) NOT NULL, note TEXT NOT NULL, ts TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP)")
        .await
        .expect("create MySQL test table");
    MySqlTestFixture::execute(
        &provider,
        "INSERT INTO sql_provider_items(id, amount, note, ts) VALUES (7, 1.2500, 'before', '2026-11-24 12:03:04')",
    )
    .await
    .expect("insert initial MySQL row");

    let mut request = MySqlTestFixture::request("transaction", "");
    request["operation"] = Value::String("transaction".into());
    request["statements"] = json!([
        {"statement":"SELECT id FROM sql_provider_items WHERE id = 7"},
        {"statement":"UPDATE sql_provider_items SET note = 'after' WHERE id = :id", "params":[{"name":"id","value":{"type":"reference","statement_index":0,"row_index":0,"column_name":"id"}}]}
    ]);
    let transaction =
        MySqlTestFixture::invoke(&provider, EXECUTE_CAPABILITY, "transaction", request)
            .await
            .expect("execute MySQL read then write transaction");
    assert_eq!(transaction["results"][0]["rows"][0]["id"], "7");

    let mut rollback = MySqlTestFixture::request("transaction", "");
    rollback["operation"] = Value::String("transaction".into());
    rollback["statements"] = json!([
        {"statement":"UPDATE sql_provider_items SET note = 'rolled-back' WHERE id = 7"},
        {"statement":"SELECT * FROM table_that_does_not_exist"}
    ]);
    assert!(
        MySqlTestFixture::invoke(&provider, EXECUTE_CAPABILITY, "transaction", rollback,)
            .await
            .is_err()
    );

    let result = MySqlTestFixture::query(
        &provider,
        "SELECT note FROM sql_provider_items WHERE id = 7",
    )
    .await
    .expect("read post-rollback MySQL row");
    assert_eq!(result["rows"][0]["note"], "after");
    fixture.close_observer().await;
}

#[tokio::test]
async fn mysql_batch_ledger_timeout_and_egress_are_bounded() {
    let Some(fixture) = MySqlTestFixture::start().await else {
        return;
    };
    let provider = fixture.provider(fixture.egress_authorizer(), 5_000);
    MySqlTestFixture::execute(&provider, "CREATE TABLE sql_provider_items (id BIGINT PRIMARY KEY, amount DECIMAL(30,4) NOT NULL, note TEXT NOT NULL, ts TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP)")
        .await
        .expect("create MySQL test table");
    MySqlTestFixture::execute(
        &provider,
        "CREATE TABLE flektor_sql_effects (effect_key VARCHAR(128) PRIMARY KEY, result JSON NOT NULL)",
    )
    .await
    .expect("create MySQL effect ledger");

    let mut batch = MySqlTestFixture::request(
        "batch",
        "INSERT INTO sql_provider_items(id, amount, note) VALUES (:id, :amount, :note)",
    );
    batch["parameterSets"] = json!([
        {"id":{"type":"integer","value":"1"},"amount":{"type":"decimal","value":"1.0000"},"note":{"type":"text","value":"one"}},
        {"id":{"type":"integer","value":"2"},"amount":{"type":"decimal","value":"2.0000"},"note":{"type":"text","value":"two"}}
    ]);
    MySqlTestFixture::invoke(&provider, BATCH_CAPABILITY, "batch", batch)
        .await
        .expect("run MySQL batch");

    let mut ledger_write = MySqlTestFixture::request(
        "execute",
        "INSERT INTO sql_provider_items(id, amount, note) VALUES (3, 3.0000, 'ledger')",
    );
    ledger_write["idempotencyMode"] = Value::String("ledger".into());
    MySqlTestFixture::invoke(
        &provider,
        EXECUTE_CAPABILITY,
        "execute",
        ledger_write.clone(),
    )
    .await
    .expect("first MySQL ledger write");
    MySqlTestFixture::invoke(&provider, EXECUTE_CAPABILITY, "execute", ledger_write)
        .await
        .expect("deduplicated MySQL ledger write");

    let denied = fixture.provider(fixture.denied_egress_authorizer(), 5_000);
    let denied_error = MySqlTestFixture::query(&denied, "SELECT 1")
        .await
        .expect_err("MySQL egress must be authorized");
    assert_eq!(denied_error.code, "FLEKTOR.EGRESS.DENIED");
    assert_eq!(denied_error.kind, ConnectorErrorKind::Policy);

    let short_timeout = fixture.provider(fixture.egress_authorizer(), 100);
    let mut slow = MySqlTestFixture::request("query", "SELECT SLEEP(5) AS wait_result");
    slow["statementTimeoutMs"] = Value::from(100);
    let started = Instant::now();
    let timeout = MySqlTestFixture::invoke(&short_timeout, QUERY_CAPABILITY, "query", slow)
        .await
        .expect_err("slow MySQL query should time out");
    assert_eq!(timeout.code, "DATA_TIMEOUT");
    assert!(started.elapsed() < Duration::from_secs(3));
    fixture.close_observer().await;
}

#[tokio::test]
async fn mysql_egress_pins_socket_ip_and_keeps_dns_tls_identity() {
    let Some(fixture) = MySqlTestFixture::start().await else {
        return;
    };
    let provider = fixture.provider(fixture.egress_authorizer(), 5_000);
    let result = MySqlTestFixture::query(&provider, "SELECT 1 AS value")
        .await
        .expect("DNS certificate identity should be checked while connecting to pinned IP");
    assert_eq!(result["rows"][0]["value"], "1");
    fixture.close_observer().await;
}

#[tokio::test]
async fn mysql_rejects_a_certificate_with_a_mismatched_dns_name() {
    let Some(fixture) = MySqlTestFixture::start_with_mismatched_certificate().await else {
        return;
    };
    let provider = fixture.provider(fixture.egress_authorizer(), 5_000);
    let error = MySqlTestFixture::query(&provider, "SELECT 1 AS value")
        .await
        .expect_err("MySQL certificate identity mismatch must fail closed");
    assert!(matches!(
        error.code.as_str(),
        "DATA_CREDENTIAL" | "DATA_TRANSIENT"
    ));
}
