#![cfg(unix)]

use std::borrow::Cow;
use std::collections::BTreeMap;
use std::env::var as EnvVar;
use std::fs::{Permissions, create_dir as FsCreateDir, set_permissions as FsSetPermissions};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::net::UnixListener;
use std::path::Path;
use std::process::Command;
use std::sync::Arc;
use std::sync::Mutex as SyncMutex;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::task::yield_now as TaskYieldNow;

use async_trait::async_trait;
use flektor_connector_docker_provider::DockerProvider;
use flektor_host::external_execution::{ExternalConnector, InvocationIdentity};
use flektor_hosting_testkit::{ExternalExecutionHarness, MassCancellationHarness};
use flektor_plugin_sdk::{
    CancellationContext, ConnectorHostContext, ConnectorPackage, Invocation,
    InvocationExecutionJournalProvider, InvocationJournalClaim, InvocationJournalOutcome,
    InvocationReservation, InvocationReservationProvider, OperatorError, OperatorHandler,
    SecretHandleResolver,
};
use serde_json::{Value, json};
use tempfile::TempDir;
use testcontainers::Image;
use testcontainers::core::WaitFor;
use testcontainers::runners::AsyncRunner;
use tokio::fs;
use tokio::time::timeout;

const FIXTURE_DIGEST: &str =
    "postgres@sha256:84962f84a57fd2e6333de040999ad81cb6497e10bbf428579955fec06c5db325";
const TEST_ORGANIZATION: &str = "org";
const SECRET_SENTINEL: &str = "docker-promotion-secret-62d41a7b";

#[derive(Default)]
struct ReservationCounts {
    acquired: AtomicUsize,
    released: AtomicUsize,
    retained: AtomicUsize,
}

struct TestReservations(Arc<ReservationCounts>);

struct TestReservation(Arc<ReservationCounts>);

type JournalEntries = BTreeMap<String, (i64, Option<Vec<u8>>)>;

#[derive(Default)]
struct JournalState {
    next_id: AtomicUsize,
    entries: SyncMutex<JournalEntries>,
}

struct TestJournalProvider(Arc<JournalState>);

#[async_trait]
impl InvocationReservationProvider for TestReservations {
    async fn acquire(
        &self,
        connector: &str,
        resource_scope: &str,
        max_concurrent: u32,
    ) -> Result<Box<dyn InvocationReservation>, OperatorError> {
        assert_eq!(connector, "docker");
        assert!(resource_scope.starts_with("flektor-"));
        assert!(max_concurrent > 0);
        self.0.acquired.fetch_add(1, Ordering::Relaxed);
        Ok(Box::new(TestReservation(Arc::clone(&self.0))))
    }
}

#[async_trait]
impl InvocationReservation for TestReservation {
    async fn release(self: Box<Self>) -> Result<(), OperatorError> {
        self.0.released.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }

    async fn retain_on_uncertain(self: Box<Self>) -> Result<(), OperatorError> {
        self.0.retained.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

#[async_trait]
impl InvocationExecutionJournalProvider for TestJournalProvider {
    async fn claim(&self, fingerprint: &str) -> Result<InvocationJournalOutcome, OperatorError> {
        let mut entries = self
            .0
            .entries
            .lock()
            .map_err(|_| OperatorError::new("INTERNAL", "test journal is poisoned"))?;
        if let Some((_, Some(receipt))) = entries.get(fingerprint) {
            return Ok(InvocationJournalOutcome::Completed {
                receipt: receipt.clone(),
            });
        }
        if let Some((claim_id, None)) = entries.get(fingerprint) {
            return Ok(InvocationJournalOutcome::InProgress {
                claim: InvocationJournalClaim {
                    claim_id: *claim_id,
                    fingerprint: fingerprint.into(),
                },
            });
        }
        let claim_id = i64::try_from(self.0.next_id.fetch_add(1, Ordering::Relaxed) + 1)
            .map_err(|_| OperatorError::new("INTERNAL", "test journal id overflow"))?;
        entries.insert(fingerprint.into(), (claim_id, None));
        Ok(InvocationJournalOutcome::Claimed {
            claim: InvocationJournalClaim {
                claim_id,
                fingerprint: fingerprint.into(),
            },
        })
    }

    async fn complete(
        &self,
        claim: InvocationJournalClaim,
        receipt: Vec<u8>,
    ) -> Result<(), OperatorError> {
        let mut entries = self
            .0
            .entries
            .lock()
            .map_err(|_| OperatorError::new("INTERNAL", "test journal is poisoned"))?;
        let Some((claim_id, stored_receipt)) = entries.get_mut(&claim.fingerprint) else {
            return Err(OperatorError::new(
                "INTERNAL",
                "test journal claim is missing",
            ));
        };
        if *claim_id != claim.claim_id || stored_receipt.is_some() {
            return Err(OperatorError::new(
                "INTERNAL",
                "test journal claim is stale",
            ));
        }
        *stored_receipt = Some(receipt);
        Ok(())
    }

    async fn release(&self, claim: InvocationJournalClaim) -> Result<(), OperatorError> {
        let mut entries = self
            .0
            .entries
            .lock()
            .map_err(|_| OperatorError::new("INTERNAL", "test journal is poisoned"))?;
        if entries
            .get(&claim.fingerprint)
            .is_some_and(|(claim_id, receipt)| *claim_id == claim.claim_id && receipt.is_none())
        {
            entries.remove(&claim.fingerprint);
            Ok(())
        } else {
            Err(OperatorError::new(
                "INTERNAL",
                "test journal claim is stale",
            ))
        }
    }
}

struct TestSecrets;

impl SecretHandleResolver for TestSecrets {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        match handle {
            "TOKEN" => Ok(SECRET_SENTINEL.as_bytes().to_vec()),
            _ => Err(OperatorError::new(
                "TEST.SECRET_MISSING",
                "missing test secret",
            )),
        }
    }

    fn resolve_for_organization(
        &self,
        organization: &str,
        handle: &str,
    ) -> Result<Vec<u8>, OperatorError> {
        if organization != TEST_ORGANIZATION {
            return Err(OperatorError::capability_unauthorized("secret handle"));
        }
        self.resolve(handle)
    }
}

struct FixtureImage;

impl Image for FixtureImage {
    fn name(&self) -> &str {
        "postgres@sha256"
    }

    fn tag(&self) -> &str {
        "84962f84a57fd2e6333de040999ad81cb6497e10bbf428579955fec06c5db325"
    }

    fn ready_conditions(&self) -> Vec<WaitFor> {
        Vec::new()
    }

    fn entrypoint(&self) -> Option<&str> {
        Some("/bin/true")
    }

    fn cmd(&self) -> impl IntoIterator<Item = impl Into<Cow<'_, str>>> {
        Vec::<String>::new()
    }
}

fn configured_handler(socket: &str, mount_root: &str) -> Arc<dyn OperatorHandler> {
    configured_handler_with_network(socket, mount_root, false)
}
#[expect(
    clippy::expect_used,
    reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
)]
fn configured_handler_with_network(
    socket: &str,
    mount_root: &str,
    allow_network: bool,
) -> Arc<dyn OperatorHandler> {
    let package = DockerProvider::configured_package(json!({
        "allowedDaemonSockets": [socket],
        "allowedMountSources": [mount_root],
        "allowNetwork": allow_network,
        "allowWritableMounts": true,
        "maxMemoryBytes": 536870912,
        "maxCpuNanoCpus": 1000000000,
        "maxPids": 128,
        "maxWritableBytes": 67108864,
        "maxConcurrent": 2
    }))
    .expect("configured Docker package");
    Arc::clone(
        package.operators()[0]
            .in_process
            .as_ref()
            .expect("configured Docker handler"),
    )
}

fn invocation(
    config: Value,
    invocation_id: &str,
    cancellation: CancellationContext,
    reservations: Arc<ReservationCounts>,
) -> Invocation {
    invocation_with_journal(
        config,
        invocation_id,
        cancellation,
        reservations,
        Arc::new(JournalState::default()),
    )
}

fn invocation_with_journal(
    config: Value,
    invocation_id: &str,
    cancellation: CancellationContext,
    reservations: Arc<ReservationCounts>,
    journal: Arc<JournalState>,
) -> Invocation {
    let mut invocation = Invocation {
        execution_id: "docker-promotion-execution".into(),
        invocation_id: invocation_id.into(),
        input: config,
        ..Invocation::default()
    };
    invocation.metadata = BTreeMap::from([
        ("organizationId".into(), json!(TEST_ORGANIZATION)),
        ("runId".into(), json!("docker-promotion-run")),
        (
            "flektor.scopeKey".into(),
            json!("org/project/docker-promotion"),
        ),
    ]);
    invocation.services.cancellation = Arc::new(cancellation);
    invocation.services.secrets = Arc::new(TestSecrets);
    invocation.services.host_context = Some(Arc::new(
        ConnectorHostContext::new(
            "org/project/docker-promotion",
            Some(Arc::new(TestReservations(reservations))),
        )
        .with_journal_provider(Some(Arc::new(TestJournalProvider(journal)))),
    ));
    invocation
}

fn docker_config(socket: &str, command: &[&str], max_output_bytes: usize) -> Value {
    json!({
        "image": FIXTURE_DIGEST,
        "args": [],
        "command": command,
        "environment": {},
        "secretEnvironment": {"TOKEN": "@secret.TOKEN"},
        "pullPolicy": "never",
        "daemonSocket": socket,
        "memoryBytes": 134217728,
        "cpuNanoCpus": 500000000,
        "pidsLimit": 32,
        "writableBytes": 16777216,
        "mounts": [],
        "networkMode": "none",
        "timeoutMs": 10000,
        "maxOutputBytes": max_output_bytes
    })
}

fn docker_socket() -> String {
    EnvVar("FLEKTOR_DOCKER_SOCKET").unwrap_or_else(|_| "/var/run/docker.sock".into())
}

fn inspect_container(name: &str) -> Result<Value, String> {
    let output = Command::new("docker")
        .args(["inspect", name])
        .output()
        .map_err(|_| "Docker CLI is required by the promotion test".to_owned())?;
    if !output.status.success() {
        return Err("Docker inspect failed".into());
    }
    let value: Value = serde_json::from_slice(&output.stdout)
        .map_err(|_| "Docker inspect returned invalid JSON".to_owned())?;
    value
        .as_array()
        .and_then(|items| items.first())
        .cloned()
        .ok_or_else(|| "Docker inspect returned no container".into())
}
#[expect(
    clippy::expect_used,
    reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
)]
fn fixture_is_supported() -> bool {
    let pulled = Command::new("docker")
        .args(["pull", "--quiet", FIXTURE_DIGEST])
        .output()
        .expect("Docker CLI is required by the promotion test");
    assert!(
        pulled.status.success(),
        "digest-pinned Docker fixture must be available locally or from its registry"
    );
    let limited = Command::new("docker")
        .args([
            "run",
            "--rm",
            "--network",
            "none",
            "--storage-opt",
            "size=16777216b",
            "--entrypoint",
            "/bin/true",
            FIXTURE_DIGEST,
        ])
        .output()
        .expect("Docker CLI is required by the promotion test");
    if limited.status.success() {
        return true;
    }
    assert!(
        String::from_utf8_lossy(&limited.stderr).contains("storage-opt"),
        "Docker fixture container must start"
    );
    eprintln!("skipped: the Docker storage driver cannot limit the writable layer");
    false
}
#[expect(
    clippy::expect_used,
    reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
)]
fn shared_workspace(prefix: &str) -> TempDir {
    let workspace = tempfile::Builder::new()
        .prefix(prefix)
        .tempdir_in(".")
        .expect("Docker workspace");
    share_directory(workspace.path());
    workspace
}

#[expect(
    clippy::expect_used,
    reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
)]
fn create_shared_directory(path: &Path) {
    FsCreateDir(path).expect("shared Docker directory");
    share_directory(path);
}

/// The container has no capabilities, so its user needs explicit write access.
#[expect(
    clippy::expect_used,
    reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
)]
fn share_directory(path: &Path) {
    FsSetPermissions(path, Permissions::from_mode(0o777)).expect("writable Docker directory");
}

#[expect(
    clippy::expect_used,
    reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
)]
fn configured_identity(invocation_id: &str) -> String {
    InvocationIdentity::from_parts(
        "docker-promotion-execution",
        "docker-promotion-run",
        invocation_id,
        ExternalConnector::Docker,
    )
    .expect("valid test identity")
    .remote_resource_name()
    .to_string()
}

#[tokio::test]
async fn local_daemon_adopts_completed_receipt_without_launching_twice() {
    // Arrange
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("skipped: set FLEKTOR_TEST_SERVICES=1 to run Docker conformance");
        return;
    }
    let socket = docker_socket();
    if !fixture_is_supported() {
        return;
    }
    let fixture = FixtureImage
        .start()
        .await
        .expect("testcontainers Docker fixture");
    let mount_root = shared_workspace("docker-journal-replay-");
    let mount_root = mount_root
        .path()
        .canonicalize()
        .expect("canonical replay workspace");
    let marker = mount_root.join("launches");
    let handler = configured_handler(&socket, mount_root.to_str().expect("mount path is UTF-8"));
    let reservations = Arc::new(ReservationCounts::default());
    let journal = Arc::new(JournalState::default());
    let mut config = docker_config(
        &socket,
        &[
            "/bin/bash",
            "-c",
            "printf x >> /workspace/launches; printf durable",
        ],
        64,
    );
    config["mounts"] = json!([{
        "source": mount_root,
        "target": "/workspace",
        "readOnly": false
    }]);
    let make_invocation = || {
        invocation_with_journal(
            config.clone(),
            "docker-durable-replay",
            CancellationContext::default(),
            Arc::clone(&reservations),
            Arc::clone(&journal),
        )
    };

    // Act
    let first = handler
        .invoke(make_invocation())
        .await
        .expect("first Docker invocation completes");
    let retry = handler
        .invoke(make_invocation())
        .await
        .expect("retry adopts the durable receipt");

    // Assert
    assert_eq!(first.output["stdout"], "durable");
    assert_eq!(retry.output, first.output);
    assert_eq!(fs::read(&marker).await.expect("launch marker"), b"x");
    assert!(inspect_container(&configured_identity("docker-durable-replay")).is_err());
    assert_eq!(reservations.acquired.load(Ordering::Relaxed), 2);
    assert_eq!(reservations.released.load(Ordering::Relaxed), 2);
    assert_eq!(reservations.retained.load(Ordering::Relaxed), 0);
    drop(fixture);
}

#[tokio::test]
async fn local_daemon_executes_a_digest_pinned_container_and_cleans_it() {
    // Arrange
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("skipped: set FLEKTOR_TEST_SERVICES=1 to run Docker conformance");
        return;
    }
    let socket = docker_socket();
    if !fixture_is_supported() {
        return;
    }
    let fixture = FixtureImage
        .start()
        .await
        .expect("testcontainers Docker fixture");
    let mount_root = shared_workspace("docker-promotion-");
    let read_only = mount_root.path().join("read-only");
    fs::create_dir(&read_only)
        .await
        .expect("read-only fixture directory");
    fs::write(read_only.join("payload"), b"mounted")
        .await
        .expect("mount fixture payload");
    let mount_root = mount_root
        .path()
        .canonicalize()
        .expect("canonical mount root");
    let read_only = read_only.canonicalize().expect("canonical read-only mount");
    let signal = mount_root.join("signal");
    create_shared_directory(&signal);
    let release = signal.join("release");
    fs::write(&release, b"").await.expect("release signal file");
    let handler = configured_handler(&socket, mount_root.to_str().expect("mount path is UTF-8"));
    let fault_harness = ExternalExecutionHarness::new(1, 166).expect("external provider harness");
    let redaction_probe = fault_harness.redaction_probe([SECRET_SENTINEL]);
    let reservations = Arc::new(ReservationCounts::default());
    let cancellation = CancellationContext::default();
    let mut config = docker_config(
        &socket,
        &[
            "/bin/bash",
            "-c",
            "set -e; if /bin/bash -c 'echo > /dev/tcp/1.1.1.1/443' 2>/dev/null; then exit 21; fi; printf '0123456789'; printf 'error' >&2; test -r \"$TOKEN_FILE\"; test -f /workspace/payload; if touch /workspace/new-file 2>/dev/null; then exit 20; fi; printf ready > /signals/ready; until grep -q release /signals/release; do sleep 0.1; done",
        ],
        8,
    );
    config["mounts"] = json!([
        {"source": read_only, "target": "/workspace", "readOnly": true},
        {"source": signal, "target": "/signals", "readOnly": false}
    ]);
    let invocation = invocation(
        config,
        "docker-promotion-success",
        cancellation.clone(),
        Arc::clone(&reservations),
    );
    let name = configured_identity("docker-promotion-success");

    // Act
    let handler_task = tokio::spawn({
        let handler = Arc::clone(&handler);
        async move { handler.invoke(invocation).await }
    });
    timeout(Duration::from_secs(10), async {
        while !signal.join("ready").exists() {
            TaskYieldNow().await;
        }
    })
    .await
    .expect("container became observable through the explicit mount");
    let inspect = inspect_container(&name).expect("inspect running Flektor container");
    fs::write(&release, b"release\n")
        .await
        .expect("release container synchronization");
    let output = handler_task
        .await
        .expect("Docker invocation task")
        .expect("Docker execution succeeded");

    // Assert
    assert_eq!(output.output["stdout"], "01234567");
    assert!(output.output["stdoutTruncated"].as_bool().unwrap_or(false));
    assert_eq!(output.output["stderr"], "error");
    assert_eq!(inspect["Config"]["Labels"]["io.flektor.invocation"], name);
    assert_eq!(inspect["Config"]["Image"], FIXTURE_DIGEST);
    assert_eq!(inspect["HostConfig"]["Memory"], 134217728);
    assert_eq!(inspect["HostConfig"]["MemorySwap"], 134217728);
    assert_eq!(inspect["HostConfig"]["NanoCpus"], 500000000);
    assert_eq!(inspect["HostConfig"]["PidsLimit"], 32);
    assert_eq!(inspect["HostConfig"]["ReadonlyRootfs"], true);
    assert_eq!(inspect["HostConfig"]["Privileged"], false);
    assert_eq!(inspect["HostConfig"]["NetworkMode"], "none");
    assert_eq!(
        inspect["HostConfig"]["Tmpfs"]["/tmp"],
        "rw,noexec,nosuid,nodev,size=16777216"
    );
    assert_eq!(inspect["HostConfig"]["ShmSize"], 16777216);
    assert!(
        inspect["HostConfig"]["CapDrop"]
            .as_array()
            .is_some_and(|values| values.contains(&json!("ALL")))
    );
    assert!(
        inspect["HostConfig"]["SecurityOpt"]
            .as_array()
            .is_some_and(|values| values.contains(&json!("no-new-privileges:true")))
    );
    assert!(inspect["Mounts"].as_array().is_some_and(|mounts| {
        mounts
            .iter()
            .any(|mount| mount["Destination"] == "/workspace" && mount["RW"] == false)
            && mounts
                .iter()
                .any(|mount| mount["Destination"] == "/run/secrets/TOKEN" && mount["RW"] == false)
            && mounts.iter().all(|mount| {
                mount["Source"] != socket && mount["Destination"] != "/var/run/docker.sock"
            })
    }));
    assert!(!inspect.to_string().contains(SECRET_SENTINEL));
    redaction_probe
        .assert_absent(&output.output)
        .expect("provider output is redacted");
    redaction_probe
        .capture_logs(|| vec![output.output.to_string()])
        .expect("captured provider output contains no secret");
    assert!(inspect_container(&name).is_err());
    assert_eq!(reservations.acquired.load(Ordering::Relaxed), 1);
    assert_eq!(reservations.released.load(Ordering::Relaxed), 1);
    assert_eq!(reservations.retained.load(Ordering::Relaxed), 0);
    drop(fixture);
}

#[tokio::test]
async fn local_daemon_cancellation_removes_the_owned_container() {
    // Arrange
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("skipped: set FLEKTOR_TEST_SERVICES=1 to run Docker conformance");
        return;
    }
    let socket = docker_socket();
    if !fixture_is_supported() {
        return;
    }
    let fixture = FixtureImage
        .start()
        .await
        .expect("testcontainers Docker fixture");
    let mount_root = shared_workspace("docker-promotion-cancel-");
    let signal = mount_root.path().join("signal");
    create_shared_directory(&signal);
    let mount_root = mount_root
        .path()
        .canonicalize()
        .expect("canonical mount root");
    let signal = signal.canonicalize().expect("canonical signal directory");
    let handler = configured_handler(&socket, mount_root.to_str().expect("mount path is UTF-8"));
    let reservations = Arc::new(ReservationCounts::default());
    let cancellation = CancellationContext::default();
    let mut config = docker_config(
        &socket,
        &[
            "/bin/bash",
            "-c",
            "printf ready > /signals/ready; exec tail -f /dev/null",
        ],
        128,
    );
    config["mounts"] = json!([
        {"source": signal, "target": "/signals", "readOnly": false}
    ]);
    let invocation = invocation(
        config,
        "docker-promotion-cancel",
        cancellation.clone(),
        Arc::clone(&reservations),
    );
    let name = configured_identity("docker-promotion-cancel");

    // Act
    let handler_task = tokio::spawn({
        let handler = Arc::clone(&handler);
        async move { handler.invoke(invocation).await }
    });
    timeout(Duration::from_secs(10), async {
        while !signal.join("ready").exists() {
            TaskYieldNow().await;
        }
    })
    .await
    .expect("container reached the cancellation synchronization point");
    cancellation.cancel();
    let result = handler_task.await.expect("Docker invocation task");

    // Assert
    assert_eq!(
        result.expect_err("cancelled invocation").code,
        "FLEKTOR.OPERATOR.CANCELLED"
    );
    assert!(inspect_container(&name).is_err());
    assert_eq!(reservations.acquired.load(Ordering::Relaxed), 1);
    assert_eq!(reservations.released.load(Ordering::Relaxed), 1);
    assert_eq!(reservations.retained.load(Ordering::Relaxed), 0);
    drop(fixture);
}

#[tokio::test]
async fn local_daemon_redacts_secret_bytes_from_collected_logs() {
    // Arrange
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("skipped: set FLEKTOR_TEST_SERVICES=1 to run Docker conformance");
        return;
    }
    let socket = docker_socket();
    if !fixture_is_supported() {
        return;
    }
    let fixture = FixtureImage
        .start()
        .await
        .expect("testcontainers Docker fixture");
    let mount_root = shared_workspace("docker-promotion-redaction-");
    let mount_root = mount_root
        .path()
        .canonicalize()
        .expect("canonical mount root");
    let handler = configured_handler(&socket, mount_root.to_str().expect("mount path is UTF-8"));
    let reservations = Arc::new(ReservationCounts::default());
    let fault_harness = ExternalExecutionHarness::new(1, 167).expect("external provider harness");
    let redaction_probe = fault_harness.redaction_probe([SECRET_SENTINEL]);
    let invocation = invocation(
        docker_config(&socket, &["/bin/bash", "-c", "cat \"$TOKEN_FILE\""], 128),
        "docker-promotion-redaction",
        CancellationContext::default(),
        Arc::clone(&reservations),
    );

    // Act
    let output = handler
        .invoke(invocation)
        .await
        .expect("Docker secret file invocation");

    // Assert
    assert_eq!(output.output["stdout"], "*".repeat(SECRET_SENTINEL.len()));
    redaction_probe
        .assert_absent(&output.output)
        .expect("provider output is redacted");
    redaction_probe
        .capture_logs(|| vec![output.output.to_string()])
        .expect("captured output is redacted");
    assert_eq!(reservations.released.load(Ordering::Relaxed), 1);
    assert_eq!(reservations.retained.load(Ordering::Relaxed), 0);
    drop(fixture);
}

#[tokio::test]
async fn local_daemon_mass_cancellation_uses_the_provider_fault_harness() {
    // Arrange
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("skipped: set FLEKTOR_TEST_SERVICES=1 to run Docker conformance");
        return;
    }
    let socket = docker_socket();
    if !fixture_is_supported() {
        return;
    }
    let fixture = FixtureImage
        .start()
        .await
        .expect("testcontainers Docker fixture");
    let mount_root = shared_workspace("docker-promotion-mass-cancel-");
    let mount_root = mount_root
        .path()
        .canonicalize()
        .expect("canonical mount root");
    let handler = configured_handler(&socket, mount_root.to_str().expect("mount path is UTF-8"));
    let reservations = Arc::new(ReservationCounts::default());
    let harness = MassCancellationHarness::new(4, 166).expect("mass cancellation harness");

    // Act
    let report = harness
        .run(move |index, cancellation| {
            let handler = Arc::clone(&handler);
            let socket = socket.clone();
            let reservations = Arc::clone(&reservations);
            async move {
                let invocation = invocation(
                    docker_config(&socket, &["/bin/bash", "-c", "exec tail -f /dev/null"], 128),
                    &format!("docker-mass-cancel-{index}"),
                    cancellation,
                    reservations,
                );
                handler.invoke(invocation).await.map(|_| ())
            }
        })
        .await;

    // Assert
    assert_eq!(report.started, 4);
    assert_eq!(report.cancelled, 4);
    assert!(report.is_clean());
    drop(fixture);
}

#[tokio::test]
async fn local_daemon_preflight_denies_ungranted_socket_network_and_resource_limits() {
    // Arrange
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("skipped: set FLEKTOR_TEST_SERVICES=1 to run Docker conformance");
        return;
    }
    let socket = docker_socket();
    let mount_root = shared_workspace("docker-promotion-preflight-");
    let mount_root = mount_root
        .path()
        .canonicalize()
        .expect("canonical mount root");
    let handler = configured_handler(&socket, mount_root.to_str().expect("mount path is UTF-8"));
    let egress_handler = configured_handler_with_network(
        &socket,
        mount_root.to_str().expect("mount path is UTF-8"),
        true,
    );
    let reservations = Arc::new(ReservationCounts::default());
    let other_socket_directory = tempfile::tempdir().expect("unauthorized socket directory");
    let other_socket = other_socket_directory.path().join("other.sock");
    let _other_listener = UnixListener::bind(&other_socket).expect("unauthorized socket");
    let mut unauthorized_socket = docker_config(&socket, &["/bin/true"], 128);
    unauthorized_socket["secretEnvironment"] = json!({});
    unauthorized_socket["daemonSocket"] = json!(other_socket);
    let mut over_limit = docker_config(&socket, &["/bin/true"], 128);
    over_limit["secretEnvironment"] = json!({});
    over_limit["memoryBytes"] = json!(536870913_u64);
    let mut bridge = docker_config(&socket, &["/bin/true"], 128);
    bridge["secretEnvironment"] = json!({});
    bridge["networkMode"] = json!("bridge");
    let mut tenant_egress_denied = bridge.clone();
    tenant_egress_denied["networkMode"] = json!("bridge");
    let mut granted_bridge = invocation(
        bridge.clone(),
        "docker-preflight-egress-filter-unavailable",
        CancellationContext::default(),
        Arc::clone(&reservations),
    );
    granted_bridge.egress_policy_json =
        br#"{"allowedOrigins":[{"scheme":"https","host":"approved.example","port":443}]}"#.to_vec();

    // Act
    let socket_error = handler
        .invoke(invocation(
            unauthorized_socket,
            "docker-preflight-socket-denied",
            CancellationContext::default(),
            Arc::clone(&reservations),
        ))
        .await
        .expect_err("ungranted daemon socket is denied");
    let limit_error = handler
        .invoke(invocation(
            over_limit,
            "docker-preflight-limit-denied",
            CancellationContext::default(),
            Arc::clone(&reservations),
        ))
        .await
        .expect_err("profile resource ceiling is enforced");
    let network_error = handler
        .invoke(invocation(
            bridge,
            "docker-preflight-network-denied",
            CancellationContext::default(),
            Arc::clone(&reservations),
        ))
        .await
        .expect_err("bridge network requires a profile grant");
    let tenant_egress_error = egress_handler
        .invoke(invocation(
            tenant_egress_denied,
            "docker-preflight-egress-denied",
            CancellationContext::default(),
            Arc::clone(&reservations),
        ))
        .await
        .expect_err("bridge network requires a tenant egress grant");
    let egress_enforcement_error = egress_handler
        .invoke(granted_bridge)
        .await
        .expect_err("bridge network fails closed without an egress filter");

    // Assert
    assert_eq!(socket_error.code, "EXTERNAL_POLICY_DENIED");
    assert_eq!(limit_error.code, "EXTERNAL_LIMIT_EXCEEDED");
    assert_eq!(network_error.code, "EXTERNAL_POLICY_DENIED");
    assert_eq!(tenant_egress_error.code, "EXTERNAL_POLICY_DENIED");
    assert_eq!(
        egress_enforcement_error.code,
        "EXTERNAL_CAPABILITY_UNAVAILABLE"
    );
    assert_eq!(reservations.acquired.load(Ordering::Relaxed), 0);
    assert_eq!(reservations.released.load(Ordering::Relaxed), 0);
    assert_eq!(reservations.retained.load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn local_daemon_nonzero_exit_returns_typed_status_and_redacted_logs() {
    // Arrange
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("skipped: set FLEKTOR_TEST_SERVICES=1 to run Docker conformance");
        return;
    }
    let socket = docker_socket();
    if !fixture_is_supported() {
        return;
    }
    let fixture = FixtureImage
        .start()
        .await
        .expect("testcontainers Docker fixture");
    let mount_root = shared_workspace("docker-promotion-exit-");
    let mount_root = mount_root
        .path()
        .canonicalize()
        .expect("canonical mount root");
    let handler = configured_handler(&socket, mount_root.to_str().expect("mount path is UTF-8"));
    let reservations = Arc::new(ReservationCounts::default());
    let fault_harness = ExternalExecutionHarness::new(1, 168).expect("external provider harness");
    let redaction_probe = fault_harness.redaction_probe([SECRET_SENTINEL]);
    let invocation = invocation(
        docker_config(
            &socket,
            &["/bin/bash", "-c", "cat \"$TOKEN_FILE\" >&2; exit 23"],
            128,
        ),
        "docker-promotion-exit",
        CancellationContext::default(),
        Arc::clone(&reservations),
    );
    let name = configured_identity("docker-promotion-exit");

    // Act
    let error = handler
        .invoke(invocation)
        .await
        .expect_err("nonzero container exit is an operator error");

    // Assert
    assert_eq!(error.code, "EXTERNAL_REMOTE_FAILED");
    assert_eq!(error.details["exitCode"], 23);
    assert_eq!(error.details["stderr"], "*".repeat(SECRET_SENTINEL.len()));
    assert!(error.message.contains("23"));
    redaction_probe
        .assert_absent(&error.details)
        .expect("failure details are redacted");
    assert!(inspect_container(&name).is_err());
    assert_eq!(reservations.acquired.load(Ordering::Relaxed), 1);
    assert_eq!(reservations.released.load(Ordering::Relaxed), 1);
    assert_eq!(reservations.retained.load(Ordering::Relaxed), 0);
    drop(fixture);
}

#[tokio::test]
async fn local_daemon_timeout_removes_the_owned_container() {
    // Arrange
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("skipped: set FLEKTOR_TEST_SERVICES=1 to run Docker conformance");
        return;
    }
    let socket = docker_socket();
    if !fixture_is_supported() {
        return;
    }
    let fixture = FixtureImage
        .start()
        .await
        .expect("testcontainers Docker fixture");
    let mount_root = shared_workspace("docker-promotion-timeout-");
    let signal = mount_root.path().join("signal");
    create_shared_directory(&signal);
    let mount_root = mount_root
        .path()
        .canonicalize()
        .expect("canonical mount root");
    let signal = signal.canonicalize().expect("canonical signal directory");
    let handler = configured_handler(&socket, mount_root.to_str().expect("mount path is UTF-8"));
    let reservations = Arc::new(ReservationCounts::default());
    let mut config = docker_config(
        &socket,
        &[
            "/bin/bash",
            "-c",
            "printf ready > /signals/ready; exec tail -f /dev/null",
        ],
        128,
    );
    config["secretEnvironment"] = json!({});
    config["timeoutMs"] = json!(3000);
    config["mounts"] = json!([
        {"source": signal, "target": "/signals", "readOnly": false}
    ]);
    let invocation = invocation(
        config,
        "docker-promotion-timeout",
        CancellationContext::default(),
        Arc::clone(&reservations),
    );
    let name = configured_identity("docker-promotion-timeout");

    // Act
    let handler_task = tokio::spawn({
        let handler = Arc::clone(&handler);
        async move { handler.invoke(invocation).await }
    });
    timeout(Duration::from_secs(10), async {
        while !signal.join("ready").exists() {
            TaskYieldNow().await;
        }
    })
    .await
    .expect("container reached the timeout synchronization point");
    let error = handler_task
        .await
        .expect("Docker timeout task")
        .expect_err("the configured deadline expires");

    // Assert
    assert_eq!(error.code, "EXTERNAL_TIMEOUT");
    assert!(inspect_container(&name).is_err());
    assert_eq!(reservations.acquired.load(Ordering::Relaxed), 1);
    assert_eq!(reservations.released.load(Ordering::Relaxed), 1);
    assert_eq!(reservations.retained.load(Ordering::Relaxed), 0);
    drop(fixture);
}

#[tokio::test]
async fn local_daemon_reconciles_an_existing_container_for_the_same_identity() {
    // Arrange
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("skipped: set FLEKTOR_TEST_SERVICES=1 to run Docker conformance");
        return;
    }
    let socket = docker_socket();
    if !fixture_is_supported() {
        return;
    }
    let fixture = FixtureImage
        .start()
        .await
        .expect("testcontainers Docker fixture");
    let mount_root = shared_workspace("docker-promotion-reconcile-");
    let mount_root = mount_root
        .path()
        .canonicalize()
        .expect("canonical mount root");
    let handler = configured_handler(&socket, mount_root.to_str().expect("mount path is UTF-8"));
    let reservations = Arc::new(ReservationCounts::default());
    let command = "printf reconciled";
    let mut config = docker_config(&socket, &["/bin/bash", "-c", command], 128);
    config["secretEnvironment"] = json!({});
    config["mounts"] = json!([
        {"source": mount_root, "target": "/input", "readOnly": true},
        {"source": mount_root, "target": "/output", "readOnly": false}
    ]);
    let input_mount = format!(
        "type=bind,source={},target=/input,readonly",
        mount_root.display()
    );
    let output_mount = format!("type=bind,source={},target=/output", mount_root.display());
    let name = configured_identity("docker-promotion-reconcile");
    let invocation_label = format!("io.flektor.invocation={name}");
    let created = Command::new("docker")
        .args([
            "create",
            "--name",
            &name,
            "--label",
            &invocation_label,
            "--label",
            "io.flektor.owner=flektor",
            "--network",
            "none",
            "--memory",
            "134217728",
            "--memory-swap",
            "134217728",
            "--cpus",
            "0.5",
            "--pids-limit",
            "32",
            "--storage-opt",
            "size=16777216b",
            "--read-only",
            "--cap-drop",
            "ALL",
            "--security-opt",
            "no-new-privileges:true",
            "--tmpfs",
            "/tmp:rw,noexec,nosuid,nodev,size=16777216",
            "--shm-size",
            "16777216",
            "--mount",
            &input_mount,
            "--mount",
            &output_mount,
            FIXTURE_DIGEST,
            "/bin/bash",
            "-c",
            command,
        ])
        .output()
        .expect("Docker CLI create command");
    assert!(created.status.success(), "precreated identity container");
    let invocation = invocation(
        config,
        "docker-promotion-reconcile",
        CancellationContext::default(),
        Arc::clone(&reservations),
    );

    // Act
    let output = handler
        .invoke(invocation)
        .await
        .expect("existing same-identity container is reconciled");

    // Assert
    assert_eq!(output.output["stdout"], "reconciled");
    assert!(inspect_container(&name).is_err());
    assert_eq!(reservations.acquired.load(Ordering::Relaxed), 1);
    assert_eq!(reservations.released.load(Ordering::Relaxed), 1);
    assert_eq!(reservations.retained.load(Ordering::Relaxed), 0);
    drop(fixture);
}

#[tokio::test]
async fn local_daemon_retains_reservation_when_same_name_is_not_owned() {
    // Arrange
    if EnvVar("FLEKTOR_TEST_SERVICES").as_deref() != Ok("1") {
        eprintln!("skipped: set FLEKTOR_TEST_SERVICES=1 to run Docker conformance");
        return;
    }
    let socket = docker_socket();
    if !fixture_is_supported() {
        return;
    }
    let fixture = FixtureImage
        .start()
        .await
        .expect("testcontainers Docker fixture");
    let mount_root = shared_workspace("docker-promotion-uncertain-");
    let mount_root = mount_root
        .path()
        .canonicalize()
        .expect("canonical mount root");
    let handler = configured_handler(&socket, mount_root.to_str().expect("mount path is UTF-8"));
    let reservations = Arc::new(ReservationCounts::default());
    let name = configured_identity("docker-promotion-uncertain");
    let invocation_label = format!("io.flektor.invocation={name}");
    let created = Command::new("docker")
        .args([
            "create",
            "--name",
            &name,
            "--label",
            &invocation_label,
            "--label",
            "io.flektor.owner=another-provider",
            FIXTURE_DIGEST,
            "/bin/true",
        ])
        .output()
        .expect("Docker CLI create command");
    assert!(created.status.success(), "foreign identity container");
    let mut config = docker_config(&socket, &["/bin/true"], 128);
    config["secretEnvironment"] = json!({});
    let invocation = invocation(
        config,
        "docker-promotion-uncertain",
        CancellationContext::default(),
        Arc::clone(&reservations),
    );

    // Act
    let result = handler.invoke(invocation).await;
    let foreign_container_remains = inspect_container(&name).is_ok();
    let removed = Command::new("docker")
        .args(["rm", "--force", &name])
        .output()
        .expect("Docker CLI cleanup command");
    let error = result.expect_err("a same-name container owned by another provider is uncertain");

    // Assert
    assert_eq!(error.code, "EXTERNAL_OUTCOME_UNCERTAIN");
    assert!(foreign_container_remains);
    assert!(removed.status.success());
    assert_eq!(reservations.acquired.load(Ordering::Relaxed), 1);
    assert_eq!(reservations.released.load(Ordering::Relaxed), 0);
    assert_eq!(reservations.retained.load(Ordering::Relaxed), 1);
    drop(fixture);
}
