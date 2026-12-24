#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use flektor_hosting_testkit::FixturePort;
use std::{
    env, io,
    net::SocketAddr,
    process::Command,
    str,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use testcontainers_modules::testcontainers::ContainerAsync as TestcontainersContainerAsync;
use tokio::net::lookup_host as NetLookupHost;
use tokio::time::sleep as TimeSleep;
use tokio::time::timeout as TimeTimeout;

use flektor_contracts::domain::{context::NodeContext, error::CoreError};
use flektor_contracts::{
    ports::{BLOB_SCHEMA_VERSION, BlobInput, BlobRef, BlobStorePort},
    tls,
};
use flektor_host::objects_s3::{
    BlobUploadRelay, S3BlobStore, S3Client, S3CredentialHandles, S3Options,
};
use flektor_host::storage_postgres_implementation::{
    PostgresBase, PostgresBlobReferenceRegistry, PostgresModule, PostgresOptions, PostgresStorage,
    PostgresTls, TlsMode,
};
use flektor_sdk::plugins::api::{OperatorError, SecretHandleResolver};
use testcontainers_modules::{
    postgres::Postgres,
    testcontainers::{
        GenericImage, ImageExt,
        core::{CmdWaitFor, ExecCommand, IntoContainerPort},
        runners::AsyncRunner,
    },
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    task::JoinHandle,
};
use url::Url;

const LOCALSTACK_IMAGE_TAG: &str = "3.8.1";
const S3_BUCKET: &str = "flektor-durable-recovery";
const MAX_FIXTURE_BODY_BYTES: usize = 1024 * 1024;

struct TestSecretResolver(String);

impl SecretHandleResolver for TestSecretResolver {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        match handle {
            "postgres/test-dsn" => Ok(self.0.as_bytes().to_vec()),
            "s3/test/access" => Ok(b"test-access-key".to_vec()),
            "s3/test/secret" => Ok(b"test-secret-key".to_vec()),
            _ => Err(OperatorError::new(
                "secret.not_found",
                "unknown test handle",
            )),
        }
    }
}

struct S3FaultProxy {
    address: SocketAddr,
    drop_next_put_response: Arc<AtomicBool>,
    corrupt_next_get_response: Arc<AtomicBool>,
    task: JoinHandle<()>,
}

impl S3FaultProxy {
    async fn start(upstream: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind S3 response fault proxy");
        let address = listener.local_addr().expect("read S3 proxy address");
        let drop_next_put_response = Arc::new(AtomicBool::new(false));
        let corrupt_next_get_response = Arc::new(AtomicBool::new(false));
        let task_drop = Arc::clone(&drop_next_put_response);
        let task_corrupt = Arc::clone(&corrupt_next_get_response);
        let task = tokio::spawn(async move {
            loop {
                let Ok((client, _)) = listener.accept().await else {
                    break;
                };
                let drop_next_put_response = Arc::clone(&task_drop);
                let corrupt_next_get_response = Arc::clone(&task_corrupt);
                tokio::spawn(async move {
                    handle_s3_connection(
                        client,
                        upstream,
                        &drop_next_put_response,
                        &corrupt_next_get_response,
                    )
                    .await;
                });
            }
        });
        Self {
            address,
            drop_next_put_response,
            corrupt_next_get_response,
            task,
        }
    }

    fn drop_next_put_response(&self) {
        self.drop_next_put_response.store(true, Ordering::SeqCst);
    }

    fn corrupt_next_get_response(&self) {
        self.corrupt_next_get_response.store(true, Ordering::SeqCst);
    }
}

impl Drop for S3FaultProxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct HttpMessage {
    header: Vec<u8>,
    body: Vec<u8>,
    chunked: bool,
}

async fn read_http_message(stream: &mut TcpStream) -> io::Result<HttpMessage> {
    let mut header = Vec::with_capacity(1024);
    let mut byte = [0_u8; 1];
    while !header.ends_with(b"\r\n\r\n") {
        stream.read_exact(&mut byte).await?;
        header.push(byte[0]);
        if header.len() > 64 * 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "S3 fixture received an oversized HTTP header",
            ));
        }
    }
    let header_text = String::from_utf8_lossy(&header);
    let content_length = header_text.lines().find_map(|line| {
        let (name, value) = line.split_once(':')?;
        name.eq_ignore_ascii_case("content-length")
            .then(|| value.trim().parse::<usize>().ok())
            .flatten()
    });
    let chunked = header_text.lines().any(|line| {
        line.split_once(':').is_some_and(|(name, value)| {
            name.eq_ignore_ascii_case("transfer-encoding")
                && value.to_ascii_lowercase().contains("chunked")
        })
    });
    let body = if chunked {
        read_chunked_body(stream).await?
    } else {
        let length = content_length.unwrap_or_default();
        if length > MAX_FIXTURE_BODY_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "S3 fixture received an oversized HTTP body",
            ));
        }
        let mut body = vec![0; length];
        stream.read_exact(&mut body).await?;
        body
    };
    Ok(HttpMessage {
        header,
        body,
        chunked,
    })
}

async fn read_crlf_line(stream: &mut TcpStream) -> io::Result<Vec<u8>> {
    let mut line = Vec::new();
    let mut byte = [0_u8; 1];
    loop {
        stream.read_exact(&mut byte).await?;
        line.push(byte[0]);
        if line.ends_with(b"\r\n") {
            return Ok(line);
        }
        if line.len() > 8 * 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "S3 fixture received an oversized chunk header",
            ));
        }
    }
}

async fn read_chunked_body(stream: &mut TcpStream) -> io::Result<Vec<u8>> {
    let mut wire = Vec::new();
    loop {
        let size_line = read_crlf_line(stream).await?;
        let size_text = str::from_utf8(&size_line[..size_line.len() - 2])
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid chunk size"))?;
        let size = usize::from_str_radix(size_text.split(';').next().unwrap_or_default(), 16)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid chunk size"))?;
        wire.extend_from_slice(&size_line);
        if size == 0 {
            loop {
                let trailer = read_crlf_line(stream).await?;
                let is_final_trailer = trailer == b"\r\n";
                wire.extend_from_slice(&trailer);
                if is_final_trailer {
                    return Ok(wire);
                }
            }
        }
        if size > MAX_FIXTURE_BODY_BYTES.saturating_sub(wire.len()) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "S3 fixture received an oversized chunked body",
            ));
        }
        let mut chunk = vec![0; size + 2];
        stream.read_exact(&mut chunk).await?;
        wire.extend_from_slice(&chunk);
    }
}

fn status_code(header: &[u8]) -> Option<u16> {
    String::from_utf8_lossy(header)
        .lines()
        .next()?
        .split_whitespace()
        .nth(1)?
        .parse()
        .ok()
}

fn corrupt_message_body(message: &mut HttpMessage) -> io::Result<()> {
    if message.chunked {
        let line_end = message
            .body
            .windows(2)
            .position(|window| window == b"\r\n")
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "missing first chunk"))?;
        let size_text = str::from_utf8(&message.body[..line_end])
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid first chunk"))?;
        let size = usize::from_str_radix(size_text.split(';').next().unwrap_or_default(), 16)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "invalid first chunk"))?;
        if size == 0 || message.body.len() <= line_end + 2 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "S3 GET response contains no object bytes",
            ));
        }
        message.body[line_end + 2] ^= 1;
    } else if let Some(byte) = message.body.first_mut() {
        *byte ^= 1;
    } else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "S3 GET response contains no object bytes",
        ));
    }
    Ok(())
}

async fn handle_s3_connection(
    mut client: TcpStream,
    upstream: SocketAddr,
    drop_next_put_response: &AtomicBool,
    corrupt_next_get_response: &AtomicBool,
) {
    let Ok(request) = read_http_message(&mut client).await else {
        return;
    };
    let request_line = String::from_utf8_lossy(&request.header);
    let method = request_line.split_whitespace().next().unwrap_or_default();
    let Ok(mut server) = TcpStream::connect(upstream).await else {
        return;
    };
    if server.write_all(&request.header).await.is_err()
        || server.write_all(&request.body).await.is_err()
    {
        return;
    }
    let Ok(mut response) = read_http_message(&mut server).await else {
        return;
    };
    let success = status_code(&response.header).is_some_and(|code| (200..300).contains(&code));
    if method == "PUT" && success && drop_next_put_response.swap(false, Ordering::SeqCst) {
        // LocalStack has committed this content-addressed PUT; closing here loses only its reply.
        return;
    }
    if method == "GET"
        && success
        && corrupt_next_get_response.swap(false, Ordering::SeqCst)
        && corrupt_message_body(&mut response).is_err()
    {
        return;
    }
    if client.write_all(&response.header).await.is_err() {
        return;
    }
    let _ = client.write_all(&response.body).await;
}

async fn expire_upload_lease(storage: &PostgresStorage, digest: &str) {
    sqlx::query(
        "UPDATE flektor_blob_upload_outbox
         SET lease_expires_at = clock_timestamp() - interval '1 second'
         WHERE digest = $1",
    )
    .bind(digest)
    .execute(storage.pool())
    .await
    .expect("expire the upload lease to model relay restart");
}

async fn assert_single_local_object(
    container: &TestcontainersContainerAsync<GenericImage>,
    key: &str,
) {
    let mut listing = container
        .exec(
            ExecCommand::new([
                "awslocal",
                "s3api",
                "list-objects-v2",
                "--bucket",
                S3_BUCKET,
                "--prefix",
                key,
                "--query",
                "length(Contents[])",
                "--output",
                "text",
            ])
            .with_cmd_ready_condition(CmdWaitFor::exit()),
        )
        .await
        .expect("list S3 keys after relay recovery");
    let exit_code = listing.exit_code().await.expect("read S3 list exit code");
    let stdout = listing.stdout_to_vec().await.expect("read S3 key count");
    let stderr = listing.stderr_to_vec().await.expect("read S3 list errors");
    assert_eq!(
        exit_code,
        Some(0),
        "awslocal list failed: {}",
        String::from_utf8_lossy(&stderr)
    );
    assert_eq!(
        String::from_utf8_lossy(&stdout).trim(),
        "1",
        "one digest-addressed S3 key remains"
    );
}

fn digest_key(client: &S3Client, digest: &str) -> String {
    let suffix = digest
        .strip_prefix("sha256:")
        .expect("blob digest has the SHA-256 prefix");
    client
        .object_key(&format!("blobs/{suffix}"))
        .expect("build digest-addressed S3 key")
}

fn blob_input(bytes: &[u8]) -> BlobInput {
    BlobInput {
        bytes: bytes.to_vec(),
        content_type: "application/octet-stream".into(),
        schema_version: BLOB_SCHEMA_VERSION,
    }
}

#[tokio::test]
async fn postgres_s3_blob_recovery_reconciles_lost_put_and_failed_completion() {
    if env::var("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("SKIP DUR-00 PostgreSQL/S3 recovery: set FLEKTOR_TEST_SERVICES=1 with Docker");
        return;
    }
    if !Command::new("docker")
        .arg("info")
        .output()
        .is_ok_and(|output| output.status.success())
    {
        eprintln!("SKIP DUR-00 PostgreSQL/S3 recovery: Docker is unavailable");
        return;
    }
    tls::initialize_tls_provider().expect("install the Rustls provider");

    let postgres = FixturePort::start(Postgres::default(), 5432)
        .await
        .expect("start PostgreSQL for S3 blob recovery");
    let postgres_host = postgres.get_host().await.expect("PostgreSQL host");
    let postgres_port = postgres
        .get_host_port_ipv4(5432)
        .await
        .expect("PostgreSQL port");
    let dsn = format!(
        "postgres://postgres:postgres@{postgres_host}:{postgres_port}/postgres?sslmode=disable"
    );
    let resolver = Arc::new(TestSecretResolver(dsn.clone()));
    let storage = PostgresStorage::connect(
        PostgresOptions::new("postgres/test-dsn")
            .with_modules(
                PostgresBase::Standard
                    .modules()
                    .with(PostgresModule::Artifacts),
            )
            .with_tls(PostgresTls {
                mode: TlsMode::Disable,
                root_certificate: None,
                client_certificate: None,
                client_key: None,
            })
            .expect("PostgreSQL test TLS options"),
        resolver.as_ref(),
    )
    .await
    .expect("connect PostgreSQL blob registry");
    storage
        .migrate_schema()
        .await
        .expect("migrate PostgreSQL blob registry");

    let localstack = GenericImage::new("localstack/localstack", LOCALSTACK_IMAGE_TAG)
        .with_exposed_port(4566.tcp())
        .with_env_var("SERVICES", "s3")
        .with_env_var("DEFAULT_REGION", "us-east-1")
        .with_env_var("AWS_ACCESS_KEY_ID", "test-access-key")
        .with_env_var("AWS_SECRET_ACCESS_KEY", "test-secret-key")
        .start()
        .await
        .expect("start local S3-compatible LocalStack service");
    let s3_host = localstack.get_host().await.expect("LocalStack host");
    let s3_port = localstack
        .get_host_port_ipv4(4566)
        .await
        .expect("LocalStack S3 port");
    let s3_endpoint = format!("http://{s3_host}:{s3_port}");
    let readiness = reqwest::Client::new();
    TimeTimeout(Duration::from_secs(90), async {
        loop {
            if readiness
                .get(format!("{s3_endpoint}/_localstack/health"))
                .send()
                .await
                .is_ok_and(|response| response.status().is_success())
            {
                break;
            }
            TimeSleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .expect("LocalStack S3 service became ready");
    let create_bucket = localstack
        .exec(
            ExecCommand::new([
                "awslocal",
                "s3api",
                "create-bucket",
                "--bucket",
                S3_BUCKET,
                "--region",
                "us-east-1",
            ])
            .with_env_vars([
                ("AWS_ACCESS_KEY_ID", "test-access-key"),
                ("AWS_SECRET_ACCESS_KEY", "test-secret-key"),
                ("AWS_DEFAULT_REGION", "us-east-1"),
            ])
            .with_cmd_ready_condition(CmdWaitFor::exit()),
        )
        .await
        .expect("create test S3 bucket");
    assert_eq!(
        create_bucket
            .exit_code()
            .await
            .expect("bucket create exit code"),
        Some(0),
        "LocalStack S3 bucket creation succeeded"
    );

    let upstream = NetLookupHost((s3_host.to_string(), s3_port))
        .await
        .expect("resolve LocalStack service host")
        .find(SocketAddr::is_ipv4)
        .expect("LocalStack service address");
    let proxy = S3FaultProxy::start(upstream).await;
    let endpoint = Url::parse(&format!("http://{}", proxy.address)).expect("S3 fault proxy URL");
    let mut s3_options = S3Options::new(endpoint, "us-east-1", S3_BUCKET);
    s3_options.max_retries = 0;
    s3_options.timeout = Duration::from_secs(15);
    let client = S3Client::new(
        s3_options,
        S3CredentialHandles {
            access_key: "s3/test/access".into(),
            secret_key: "s3/test/secret".into(),
        },
        resolver,
    )
    .expect("create S3 client against the local service");
    let context = NodeContext::new();
    let registry =
        PostgresBlobReferenceRegistry::new(storage.clone()).expect("selected schema module");
    let blob_store = S3BlobStore::new(client.clone(), registry.clone());

    // Service gate: FLEKTOR_TEST_SERVICES=1 and Docker. LocalStack commits PUT before
    // the TCP proxy drops its reply; state and retry identity are checked around relay restart.
    let lost_response_bytes = b"durable blob whose PUT reply is lost";
    let lost_response_digest = BlobRef::content_hash(lost_response_bytes);
    let lost_response_key = digest_key(&client, &lost_response_digest);
    proxy.drop_next_put_response();
    let lost_response = blob_store
        .put_if_absent(&context, blob_input(lost_response_bytes))
        .await;
    assert!(lost_response.is_err(), "PUT acknowledgement was dropped");
    assert_eq!(
        registry
            .pending_upload_count()
            .await
            .expect("pending count"),
        1
    );
    assert!(
        registry
            .lookup_available(&context, &lost_response_digest)
            .await
            .expect("lookup before recovery")
            .is_none(),
        "the reference remains unavailable before recovery"
    );
    assert_eq!(
        client
            .get_object(&context, &lost_response_key, lost_response_bytes.len())
            .await
            .expect("read LocalStack object after lost PUT response"),
        lost_response_bytes,
        "the S3-compatible service committed the object before closing the reply"
    );

    expire_upload_lease(&storage, &lost_response_digest).await;
    proxy.corrupt_next_get_response();
    let first_relay_after_restart = BlobUploadRelay::new(
        blob_store.clone(),
        "dur-00-recovered-relay-integrity-check",
        8,
    )
    .expect("create replacement S3 relay");
    assert!(
        first_relay_after_restart.run_once(&context).await.is_err(),
        "a mismatched GET response prevents upload completion"
    );
    assert_eq!(
        registry
            .pending_upload_count()
            .await
            .expect("pending count"),
        1
    );
    assert!(
        registry
            .lookup_available(&context, &lost_response_digest)
            .await
            .expect("lookup after integrity failure")
            .is_none(),
        "the reference is not available until the fetched bytes match its digest"
    );

    expire_upload_lease(&storage, &lost_response_digest).await;
    let recovered_relay = BlobUploadRelay::new(
        blob_store.clone(),
        "dur-00-recovered-relay-after-lost-response",
        8,
    )
    .expect("create relay after the lost response");
    assert_eq!(
        recovered_relay
            .run_once(&context)
            .await
            .expect("reconcile lost PUT response after lease expiry"),
        1
    );
    let available_after_recovery = registry
        .lookup_available(&context, &lost_response_digest)
        .await
        .expect("lookup recovered blob")
        .expect("recovered reference is available");
    assert_eq!(available_after_recovery.hash, lost_response_digest);
    assert_eq!(
        available_after_recovery.size,
        lost_response_bytes.len() as u64
    );
    assert_eq!(
        available_after_recovery.content_type,
        "application/octet-stream"
    );
    assert_eq!(
        registry
            .pending_upload_count()
            .await
            .expect("pending count"),
        0
    );
    assert_eq!(
        blob_store
            .get(&context, &available_after_recovery)
            .await
            .expect("verify recovered blob"),
        lost_response_bytes
    );
    assert_single_local_object(&localstack, &lost_response_key).await;
    let mismatched_payload = registry
        .register_pending_with_payload(
            &context,
            &available_after_recovery,
            Some(b"different payload for the same digest"),
        )
        .await;
    assert!(
        matches!(mismatched_payload, Err(CoreError::Blob { .. })),
        "a payload that does not match the registered digest is rejected"
    );
    eprintln!(
        "DUR-00 WP2 recovered cut=PUT-response-lost-before-relay-ack service=LocalStack+PostgreSQL pre-restart=pending-upload+persisted-object retry_identity={} post-recovery=one-available-reference+one-key+no-pending-obligation",
        lost_response_digest
    );

    sqlx::query(
        "CREATE FUNCTION flektor_reject_dur00_blob_completion() RETURNS trigger
         LANGUAGE plpgsql AS $$
         BEGIN
             IF NEW.state = 'available' THEN
                 RAISE EXCEPTION 'DUR-00 test completion cut';
             END IF;
             RETURN NEW;
         END;
         $$",
    )
    .execute(storage.pool())
    .await
    .expect("install PostgreSQL completion failure fixture");
    sqlx::query(
        "CREATE TRIGGER flektor_reject_dur00_blob_completion_trigger
         BEFORE UPDATE ON flektor_blob_refs
         FOR EACH ROW EXECUTE FUNCTION flektor_reject_dur00_blob_completion()",
    )
    .execute(storage.pool())
    .await
    .expect("install completion failure trigger");
    let completion_failure_bytes = b"S3 response succeeded before PostgreSQL completion failed";
    let completion_failure_digest = BlobRef::content_hash(completion_failure_bytes);
    let completion_failure_key = digest_key(&client, &completion_failure_digest);
    let completion_failure = blob_store
        .put_if_absent(&context, blob_input(completion_failure_bytes))
        .await;
    assert!(
        completion_failure.is_err(),
        "the test trigger rejects PostgreSQL completion after PUT and integrity read"
    );
    assert_eq!(
        registry
            .pending_upload_count()
            .await
            .expect("pending count"),
        1
    );
    assert!(
        registry
            .lookup_available(&context, &completion_failure_digest)
            .await
            .expect("lookup after PostgreSQL completion failure")
            .is_none(),
        "the reference remains pending after PostgreSQL completion fails"
    );
    assert_eq!(
        client
            .get_object(
                &context,
                &completion_failure_key,
                completion_failure_bytes.len(),
            )
            .await
            .expect("read object after PostgreSQL completion failure"),
        completion_failure_bytes,
        "the S3 PUT was committed before the PostgreSQL failure"
    );
    sqlx::query("DROP TRIGGER flektor_reject_dur00_blob_completion_trigger ON flektor_blob_refs")
        .execute(storage.pool())
        .await
        .expect("remove completion failure trigger");
    sqlx::query("DROP FUNCTION flektor_reject_dur00_blob_completion()")
        .execute(storage.pool())
        .await
        .expect("remove completion failure function");
    expire_upload_lease(&storage, &completion_failure_digest).await;
    let completion_recovery_relay = BlobUploadRelay::new(
        blob_store.clone(),
        "dur-00-recovered-relay-after-postgres-failure",
        8,
    )
    .expect("create replacement relay after PostgreSQL failure");
    assert_eq!(
        completion_recovery_relay
            .run_once(&context)
            .await
            .expect("reconcile PostgreSQL completion failure after lease expiry"),
        1
    );
    let recovered_completion_failure = registry
        .lookup_available(&context, &completion_failure_digest)
        .await
        .expect("lookup PostgreSQL completion recovery")
        .expect("reference is available after the completion retry");
    assert_eq!(recovered_completion_failure.hash, completion_failure_digest);
    assert_eq!(
        registry
            .pending_upload_count()
            .await
            .expect("pending count"),
        0
    );
    assert_eq!(
        blob_store
            .get(&context, &recovered_completion_failure)
            .await
            .expect("verify object after PostgreSQL completion recovery"),
        completion_failure_bytes
    );
    assert_single_local_object(&localstack, &completion_failure_key).await;
    eprintln!(
        "DUR-00 WP2 recovered cut=S3-PUT-success-before-PostgreSQL-completion service=LocalStack+PostgreSQL pre-restart=pending-upload+verified-object retry_identity={} post-recovery=one-available-reference+one-key+no-pending-obligation",
        completion_failure_digest
    );
    storage.pool().close().await;
}
