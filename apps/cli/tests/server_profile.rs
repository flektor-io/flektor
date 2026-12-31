#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

//! Runs the real server from a configuration file, with an identity provider behind HTTPS.

#[path = "support/server.rs"]
mod server;

use std::env::temp_dir as EnvTempDir;
use std::env::var as EnvVar;
use std::fs;
use std::path::PathBuf;
use std::process::{Command, Output, Stdio};
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chrono::Utc;
use flektor_contracts::tls;
use flektor_host::protocol_impl::flektor_admin_v1 as admin;
use flektor_host::protocol_impl::flektor_admin_v1::host_admin_service_client::HostAdminServiceClient;
use flektor_hosting_testkit::FixturePort;
use flektor_sdk::client::{FlektorError, SessionTransport};
use flektor_sdk::{ExecutionStatus, Flektor, FlektorConnection, HostOptions, Scope};
use reqwest::{Client, StatusCode};
use ring::rand::SystemRandom;
use ring::signature::{Ed25519KeyPair, KeyPair};
use rustls::ServerConfig;
use rustls::crypto::CryptoProvider;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use serde_json::{Value, json};
use server::{Server, fixture_token};
use testcontainers_modules::postgres::Postgres;
use testcontainers_modules::testcontainers::ImageExt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep};
use tokio_rustls::TlsAcceptor;
use tonic::transport::Channel;
use tonic::{Code, Request};
use uuid::Uuid;

const CERTIFICATE: &[u8] =
    include_bytes!("../../../connectors/kubernetes/provider/tests/fixtures/kube-api-cert.der");
const PRIVATE_KEY: &[u8] =
    include_bytes!("../../../connectors/kubernetes/provider/tests/fixtures/kube-api-key.der");
const AUTHORITY: &[u8] =
    include_bytes!("../../../connectors/kubernetes/provider/tests/fixtures/kube-api-ca.pem");
const DATABASE_CERTIFICATE: &[u8] =
    include_bytes!("../../../connectors/kubernetes/provider/tests/fixtures/kube-api-cert.pem");
const DATABASE_KEY: &[u8] =
    include_bytes!("../../../connectors/kubernetes/provider/tests/fixtures/kube-api-key.pem");
/// PostgreSQL refuses a key that other users can read.
const TLS_POSTGRES: &str = "install -o postgres -m 600 /tls/key.pem /tls/server.key && exec docker-entrypoint.sh postgres -c ssl=on -c ssl_cert_file=/tls/cert.pem -c ssl_key_file=/tls/server.key";
const ISSUER: &str = "https://issuer.example";
const CONTROL_AUDIENCE: &str = "flektor.control.v1";
const UNUSED_DATABASE: &str = "postgres://nobody:unused-password@127.0.0.1:1/none";
const TAKEOVER_LIMIT: Duration = Duration::from_secs(120);

/// An identity provider that serves its key set over HTTPS and signs tokens.
struct Issuer {
    key: Ed25519KeyPair,
    jwks_url: String,
    task: JoinHandle<()>,
}

impl Drop for Issuer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Issuer {
    async fn start() -> Self {
        tls::initialize_tls_provider().expect("install the TLS provider");
        let document = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).expect("key");
        let key = Ed25519KeyPair::from_pkcs8(document.as_ref()).expect("key pair");
        let body = json!({"keys": [{
            "kty": "OKP", "crv": "Ed25519", "use": "sig", "alg": "EdDSA", "kid": "test",
            "x": URL_SAFE_NO_PAD.encode(key.public_key().as_ref()),
        }]})
        .to_string();
        let config = ServerConfig::builder_with_provider(Arc::clone(
            CryptoProvider::get_default().expect("installed TLS provider"),
        ))
        .with_safe_default_protocol_versions()
        .expect("TLS versions")
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(CERTIFICATE)],
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(PRIVATE_KEY)),
        )
        .expect("TLS fixture");
        let acceptor = TlsAcceptor::from(Arc::new(config));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("address");
        let task = tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let Ok(mut stream) = acceptor.accept(socket).await else {
                    continue;
                };
                let mut request = [0; 4096];
                let _ = stream.read(&mut request).await;
                let response = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes()).await;
                let _ = stream.shutdown().await;
            }
        });
        Self {
            key,
            jwks_url: format!("https://{address}/jwks.json"),
            task,
        }
    }

    fn token(&self, subject: &str, audience: &str, lifetime_seconds: i64) -> String {
        let now = Utc::now().timestamp();
        let part = |value: Value| URL_SAFE_NO_PAD.encode(value.to_string());
        let signed = format!(
            "{}.{}",
            part(json!({"alg": "EdDSA", "kid": "test", "typ": "JWT"})),
            part(json!({
                "iss": ISSUER, "sub": subject, "aud": audience,
                "iat": now, "nbf": now, "exp": now + lifetime_seconds,
            }))
        );
        let signature = URL_SAFE_NO_PAD.encode(self.key.sign(signed.as_bytes()).as_ref());
        format!("{signed}.{signature}")
    }

    fn caller(&self) -> String {
        self.token("orders", CONTROL_AUDIENCE, 600)
    }
}

/// The files of one server configuration. Dropping it removes them.
struct Files {
    directory: PathBuf,
    admin_token: String,
}

impl Drop for Files {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.directory);
    }
}

impl Files {
    fn new(issuer: &Issuer, durability: &Value) -> Self {
        let directory = EnvTempDir().join(format!("flektor-profile-{}", Uuid::new_v4()));
        fs::create_dir(&directory).expect("profile directory");
        let files = Self {
            directory,
            admin_token: format!("admin-{}", fixture_token()),
        };
        fs::write(files.path("ca.pem"), AUTHORITY).expect("CA file");
        fs::write(files.path("admin-token"), &files.admin_token).expect("admin token");
        // Linux containers accept clients from other hosts; a developer computer stays on loopback.
        let bind = if cfg!(target_os = "linux") {
            "0.0.0.0:0"
        } else {
            "127.0.0.1:0"
        };
        let profile = json!({
            "schemaVersion": 1,
            "listener": {"grpcBind": bind, "httpBind": bind},
            "durability": durability,
            "identity": {
                "issuer": ISSUER, "jwksUrl": issuer.jwks_url, "caFile": files.path("ca.pem"),
            },
            "callers": [{
                "subject": "orders",
                "grants": [{"organization": "acme", "role": "workflow_user"}],
            }],
            "admin": {"bind": "127.0.0.1:0", "tokenFile": files.path("admin-token")},
            "workflowApi": true,
        });
        fs::write(files.path("server.json"), profile.to_string()).expect("profile file");
        files
    }

    fn path(&self, name: &str) -> PathBuf {
        self.directory.join(name)
    }

    fn start(&self, database_url: &str) -> Server {
        Server::with_profile(&self.path("server.json"), database_url)
    }

    fn refused(&self, database_url: &str) -> String {
        let output = Command::new(env!("CARGO_BIN_EXE_flektor-server"))
            .arg("--config")
            .arg(self.path("server.json"))
            .env("FLEKTOR_DATABASE_URL", database_url)
            .stdin(Stdio::null())
            .output()
            .expect("run the server");
        assert!(!output.status.success());
        let printed = String::from_utf8(output.stderr).expect("UTF-8 output");
        assert!(!printed.contains("listening on"), "{printed}");
        printed
    }
}

fn volatile() -> Value {
    json!({"backend": "stateless"})
}

fn durable() -> Value {
    json!({
        "backend": "postgres",
        "connection": {"type": "secret_ref", "ref": "env:FLEKTOR_DATABASE_URL"},
        "schema": "flektor",
    })
}

/// The address a local client uses for a listener that is bound to every interface.
fn reachable(endpoint: &str) -> String {
    endpoint.replace("0.0.0.0", "127.0.0.1")
}

async fn session(
    server: &Server,
    token: &str,
    organization: &str,
) -> Result<Flektor, FlektorError> {
    let scope = Scope::new(organization, "orders", "test");
    let connection = FlektorConnection::new(reachable(&server.http), scope)
        .expect("connection")
        .with_token(token);
    Flektor::connect(connection).await
}

fn order(id: &str, delay_ms: u64) -> Value {
    json!({
        "apiVersion": "1.0.0",
        "workflow": {"id": id, "entry": ["wait"]},
        "nodes": [
            {"id": "wait", "operation": "core.delay", "input": {"durationMs": delay_ms}},
            {"id": "finish", "operation": "core.end", "input": {"answer": 42}}
        ],
        "edges": [{"from": "wait", "to": "finish"}]
    })
}

async fn register(server: &Server, token: &str, organization: &str) -> Result<(), FlektorError> {
    let session = session(server, token, organization).await?;
    session.register(order("order", 1)).await.map(|_| ())
}

async fn call(server: &Server, token: &str, method: &str, body: &Value) -> (StatusCode, Value) {
    let response = Client::new()
        .post(format!(
            "{}/flektor.api.v1.WorkflowService/{method}",
            reachable(&server.http)
        ))
        .bearer_auth(token)
        .timeout(Duration::from_secs(20))
        .json(body)
        .send()
        .await
        .expect("HTTP response");
    let status = response.status();
    (status, response.json().await.expect("JSON response"))
}

fn scope() -> Value {
    json!({"organization": "acme", "project": "orders", "environment": "test"})
}

// The identity provider answers while the test waits for the server process.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn verified_callers_run_work_and_every_other_credential_is_refused() {
    // Arrange
    let issuer = Issuer::start().await;
    let files = Files::new(&issuer, &volatile());
    let server = files.start(UNUSED_DATABASE);
    let caller = issuer.caller();

    // Act
    let session = session(&server, &caller, "acme").await.expect("connect");
    let registration = session.register(order("order", 1)).await.expect("register");
    let result = session.run(&registration, json!({})).await.expect("run");
    let refused = [
        register(&server, &caller, "globex").await,
        register(
            &server,
            &issuer.token("stranger", CONTROL_AUDIENCE, 600),
            "acme",
        )
        .await,
        register(
            &server,
            &issuer.token("orders", "another-service", 600),
            "acme",
        )
        .await,
        register(
            &server,
            &issuer.token("orders", CONTROL_AUDIENCE, -600),
            "acme",
        )
        .await,
        register(&server, &Issuer::start().await.caller(), "acme").await,
        register(&server, &files.admin_token, "acme").await,
    ];
    let (api, _) = call(
        &server,
        &caller,
        "Negotiate",
        &json!({"clientMinVersion": 1, "clientMaxVersion": 1}),
    )
    .await;
    let ready = readiness(&server).await;
    let printed = server.stop();

    // Assert
    assert_eq!(result.status, ExecutionStatus::Succeeded);
    for (case, outcome) in refused.iter().enumerate() {
        assert!(outcome.is_err(), "credential {case} was accepted");
    }
    assert_eq!(api, StatusCode::OK);
    assert_eq!(ready, StatusCode::OK);
    for secret in [&caller, &files.admin_token, &UNUSED_DATABASE.to_owned()] {
        assert!(!printed.contains(secret.as_str()));
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_sdk_host_verifies_the_callers_of_its_identity_section() {
    // Arrange
    let issuer = Issuer::start().await;
    let files = Files::new(&issuer, &volatile());
    let options: HostOptions = serde_json::from_value(json!({
        "identity": {
            "issuer": ISSUER, "jwksUrl": issuer.jwks_url, "caFile": files.path("ca.pem"),
            "callers": [{
                "subject": "orders",
                "grants": [{"organization": "acme", "role": "workflow_user"}],
            }],
        },
    }))
    .expect("Host options");
    let host = Flektor::builder(Scope::new("acme", "orders", "test"))
        .options(options)
        .transport(SessionTransport::Loopback)
        .build()
        .await
        .expect("start the Host");
    let endpoint = host.endpoint().expect("endpoint").to_owned();
    let connect = async |token: String| {
        let scope = Scope::new("acme", "orders", "test");
        let connection = FlektorConnection::new(endpoint.clone(), scope)
            .expect("connection")
            .with_token(token);
        let session = Flektor::connect(connection).await?;
        session.register(order("order", 1)).await.map(|_| ())
    };
    // The keys are already cached, so an outage of the provider does not stop known callers.
    issuer.task.abort();

    // Act
    let own = host.register(order("own-order", 1)).await;
    let accepted = connect(issuer.caller()).await;
    let refused = [
        connect(issuer.token("stranger", CONTROL_AUDIENCE, 600)).await,
        connect(issuer.token("orders", "another-service", 600)).await,
        connect(issuer.token("orders", CONTROL_AUDIENCE, -600)).await,
        connect(Issuer::start().await.caller()).await,
    ];
    host.close().await.expect("close");

    // Assert
    own.expect("the application keeps its own access");
    accepted.expect("a known caller");
    for (case, outcome) in refused.iter().enumerate() {
        assert!(outcome.is_err(), "credential {case} was accepted");
    }
}

// The identity provider answers while the test waits for the server process.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn administration_has_its_own_listener_and_credential() {
    // Arrange
    let issuer = Issuer::start().await;
    let files = Files::new(&issuer, &volatile());
    let mut server = files.start(UNUSED_DATABASE);
    let endpoint = server.next_endpoint();
    let mut client = HostAdminServiceClient::connect(endpoint.clone())
        .await
        .expect("admin listener");
    let status = |token: &str| {
        let mut request = Request::new(admin::GetAdminStatusRequest {
            scope: Some(admin::HostAdminScope {
                selector: Some(admin::host_admin_scope::Selector::Host(admin::HostScope {})),
            }),
        });
        let bearer = format!("Bearer {token}").parse().expect("metadata");
        request.metadata_mut().insert("authorization", bearer);
        request
    };

    // Act
    let operator = client.get_admin_status(status(&files.admin_token)).await;
    let caller = client.get_admin_status(status(&issuer.caller())).await;
    let mut public = HostAdminServiceClient::connect(reachable(&server.grpc))
        .await
        .expect("public listener");
    let absent = public.get_admin_status(status(&files.admin_token)).await;

    // Assert
    assert!(endpoint.starts_with("http://127.0.0.1:"));
    assert!(!operator.expect("operator").into_inner().admission_paused);
    assert_eq!(caller.expect_err("caller").code(), Code::Unauthenticated);
    assert_eq!(absent.expect_err("public").code(), Code::Unimplemented);
}

// The identity provider answers while the test waits for the server process.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unusable_dependency_stops_the_server_before_it_listens() {
    // Arrange
    let issuer = Issuer::start().await;
    let without_database = Files::new(&issuer, &durable());
    let without_keys = Files::new(&issuer, &volatile());

    // Act
    let database = without_database.refused(UNUSED_DATABASE);
    issuer.task.abort();
    let keys = without_keys.refused(UNUSED_DATABASE);

    // Assert
    assert!(
        database.contains("durable storage is unavailable"),
        "{database}"
    );
    assert!(!database.contains("unused-password"));
    assert!(keys.contains("identity provider keys"), "{keys}");
}

async fn readiness(server: &Server) -> StatusCode {
    Client::new()
        .get(format!("{}/readyz", reachable(&server.http)))
        .send()
        .await
        .expect("readiness")
        .status()
}

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_termination_signal_drains_a_server_with_work_in_progress() {
    // Arrange
    let issuer = Issuer::start().await;
    let files = Files::new(&issuer, &volatile());
    let mut server = files.start(UNUSED_DATABASE);
    let caller = issuer.caller();
    let session = session(&server, &caller, "acme").await.expect("connect");
    session
        .register(order("slow-order", 60_000))
        .await
        .expect("register");
    let (accepted, _) = call(&server, &caller, "StartWorkflow", &start("slow-order")).await;

    // Act
    let signalled = Command::new("kill")
        .args(["-TERM", &server.child.id().to_string()])
        .status()
        .expect("send SIGTERM");
    let sent = Instant::now();
    let status = server.child.wait().expect("server exit");

    // Assert
    assert_eq!(accepted, StatusCode::OK);
    assert!(signalled.success());
    assert!(status.success());
    assert!(sent.elapsed() < Duration::from_secs(15));
}

async fn running_executions(
    operator: &mut HostAdminServiceClient<Channel>,
    admin_token: &str,
) -> u64 {
    let mut request = Request::new(admin::GetTenantUsageRequest {
        scope: Some(admin::HostAdminScope {
            selector: Some(admin::host_admin_scope::Selector::Tenant(
                admin::TenantScope {
                    tenant_id: "acme".into(),
                },
            )),
        }),
        window: "PT1H".into(),
    });
    let bearer = format!("Bearer {admin_token}");
    request
        .metadata_mut()
        .insert("authorization", bearer.parse().expect("metadata"));
    operator
        .get_tenant_usage(request)
        .await
        .expect("tenant usage")
        .into_inner()
        .executions_running
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_repeated_start_does_not_count_a_finished_execution_as_running() {
    // Arrange
    let issuer = Issuer::start().await;
    let files = Files::new(&issuer, &volatile());
    let mut server = files.start(UNUSED_DATABASE);
    let caller = issuer.caller();
    let mut operator = HostAdminServiceClient::connect(server.next_endpoint())
        .await
        .expect("admin listener");
    let session = session(&server, &caller, "acme").await.expect("connect");
    session.register(order("order", 1)).await.expect("register");
    let (_, first) = call(&server, &caller, "StartWorkflow", &start("order")).await;
    let take = json!({"scope": scope(), "execution": first["execution"], "waitMs": 10_000});
    let (taken, _) = call(&server, &caller, "TakeWorkflowResult", &take).await;

    // Act
    let (_, repeated) = call(&server, &caller, "StartWorkflow", &start("order")).await;
    let running = running_executions(&mut operator, &files.admin_token).await;

    // Assert
    assert_eq!(taken, StatusCode::OK);
    assert_eq!(repeated["execution"], first["execution"], "{repeated}");
    assert_eq!(running, 0);
}

fn start(workflow: &str) -> Value {
    json!({
        "scope": scope(), "workflowId": workflow, "workflowVersion": "1.0.0",
        "inputJson": "{}", "idempotencyKey": "order-1",
    })
}

fn migrate(database_url: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_flektorctl"))
        .args(["storage", "migrate", "postgres", "--schema", "flektor"])
        .args(["--connection-ref", "env:FLEKTOR_DATABASE_URL"])
        .env("FLEKTOR_DATABASE_URL", database_url)
        .stdin(Stdio::null())
        .output()
        .expect("run the migration")
}

// The identity provider answers while the test waits for the server process.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_second_server_finishes_the_work_of_a_killed_server() {
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP durable server: set FLEKTOR_TEST_SERVICES=1");
        return;
    }

    // Arrange
    let request = Postgres::default()
        .with_tag("16-alpine")
        .with_copy_to("/tls/cert.pem", DATABASE_CERTIFICATE.to_vec())
        .with_copy_to("/tls/key.pem", DATABASE_KEY.to_vec())
        .with_cmd(["sh", "-c", TLS_POSTGRES]);
    let postgres = FixturePort::start(request, 5432)
        .await
        .expect("start PostgreSQL");
    let port = postgres.get_host_port_ipv4(5432).await.expect("port");
    let issuer = Issuer::start().await;
    let files = Files::new(&issuer, &durable());
    let authority = files
        .path("ca.pem")
        .display()
        .to_string()
        .replace('\\', "/");
    let database =
        format!("postgres://postgres:postgres@127.0.0.1:{port}/postgres?sslrootcert={authority}");
    let token = issuer.caller();

    // Act
    let pending = files.refused(&database);
    let migration = migrate(&database);
    assert!(migration.status.success(), "{migration:?}");
    let first = files.start(&database);
    let mut second = files.start(&database);
    let mut operator = HostAdminServiceClient::connect(second.next_endpoint())
        .await
        .expect("admin listener");
    let connected = session(&first, &token, "acme").await.expect("connect");
    connected
        .register(order("slow-order", 4_000))
        .await
        .expect("register");
    let start = start("slow-order");
    let (accepted, started) = call(&first, &token, "StartWorkflow", &start).await;
    let execution = started["execution"].clone();
    drop(first);
    let killed = Instant::now();
    let query = json!({"scope": scope(), "execution": execution});
    let finished = loop {
        let (_, status) = call(&second, &token, "GetWorkflowStatus", &query).await;
        if status["terminal"] == json!(true) || killed.elapsed() > TAKEOVER_LIMIT {
            break status;
        }
        sleep(Duration::from_millis(250)).await;
    };
    let (_, repeated) = call(&second, &token, "StartWorkflow", &start).await;
    let (_, lost) = call(
        &second,
        &token,
        "TakeWorkflowResult",
        &json!({"scope": scope(), "execution": execution, "waitMs": 100}),
    )
    .await;
    let running = running_executions(&mut operator, &files.admin_token).await;
    eprintln!("takeover after {:?}", killed.elapsed());
    let ready_with_database = readiness(&second).await;
    postgres.stop().await.expect("stop PostgreSQL");
    let outage = Instant::now();
    let mut ready_without_database = ready_with_database;
    while ready_without_database == StatusCode::OK && outage.elapsed() < TAKEOVER_LIMIT {
        sleep(Duration::from_millis(250)).await;
        ready_without_database = readiness(&second).await;
    }
    second.stop();

    // Assert
    assert!(
        pending.contains("durable storage is unavailable"),
        "{pending}"
    );
    assert_eq!(accepted, StatusCode::OK, "{started}");
    assert_eq!(finished["status"], json!("succeeded"), "{finished}");
    assert_eq!(repeated["execution"], execution, "{repeated}");
    assert_ne!(repeated["created"], json!(true));
    assert_eq!(ready_with_database, StatusCode::OK);
    assert_eq!(ready_without_database, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(running, 0);
    assert!(
        lost.to_string().contains("another Host") || !lost.to_string().contains("42"),
        "{lost}"
    );
}
