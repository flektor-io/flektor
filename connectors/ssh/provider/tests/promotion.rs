use russh::keys::Algorithm as KeysAlgorithm;
use russh::keys::HashAlg as KeysHashAlg;
use russh::keys::PrivateKey as KeysPrivateKey;
use russh::keys::PublicKey as KeysPublicKey;
use russh::server::Config as ServerConfig;
use russh::server::Handler as ServerHandler;
use russh::server::RunningServerHandle as ServerRunningServerHandle;
use russh::server::Server as ServerServer;
use russh_sftp::server::run as ServerRun;
use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{self, File, OpenOptions};
use std::io::Result as IoResult;
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::SocketAddr;
#[cfg(unix)]
use std::os::unix::fs::symlink as OsUnixFsSymlink;
use std::path::Component as PathComponent;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::AtomicBool as SyncAtomicAtomicBool;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;
use tokio::process::Command as ProcessCommand;

use async_trait::async_trait;
use flektor_connector_ssh_provider::SshProvider;
use flektor_contracts::ports::{EgressPolicy, OriginRule};
use flektor_host::external_execution::{ExternalConnector, InvocationIdentity};
#[cfg(unix)]
use flektor_hosting_testkit::RedactionProbe;
use flektor_plugin_sdk::{
    CancellationContext, ConnectorHostContext, ConnectorPackage, Invocation,
    InvocationExecutionJournalProvider, InvocationJournalClaim, InvocationJournalOutcome,
    InvocationReservation, InvocationReservationProvider, OperatorError, OperatorHandler,
    SecretHandleResolver,
};
use russh::kex::Name as KexName;
use russh::keys::PublicKeyBase64;
use russh::keys::ssh_key::LineEnding;
use russh::server::{Auth, ChannelOpenHandle, Msg, Session, VerifiedPublicKey};
use russh::{Channel, ChannelId};
use russh_sftp::protocol::{
    Attrs, Data, File as SftpFile, FileAttributes, Handle, Name, OpenFlags, SftpHandle, Status,
    StatusCode,
};
use russh_sftp::server::Handler as SftpHandler;
use serde_json::{Value, json};
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::{Barrier, Mutex, Semaphore, oneshot};
use tokio::task::JoinHandle;
use tokio::task::JoinSet;
use tokio::time::timeout;

const TEST_PASSWORD: &str = "ssh-provider-secret-sentinel";
const HOSTNAME: &str = "127.0.0.1";
const SFTP_ROOT: &str = "/srv/flektor";

#[derive(Default)]
struct ReservationCounts {
    acquired: AtomicUsize,
    released: AtomicUsize,
    retained: AtomicUsize,
}

struct TestReservationProvider(Arc<ReservationCounts>);
struct TestReservation(Arc<ReservationCounts>);

type JournalEntries = BTreeMap<String, (i64, Option<Vec<u8>>)>;

#[derive(Default)]
struct JournalState {
    next_id: AtomicUsize,
    force_in_progress: AtomicBool,
    entries: Mutex<JournalEntries>,
}

struct TestJournalProvider(Arc<JournalState>);

#[async_trait]
impl InvocationReservationProvider for TestReservationProvider {
    async fn acquire(
        &self,
        connector: &str,
        resource_scope: &str,
        max_concurrent: u32,
    ) -> Result<Box<dyn InvocationReservation>, OperatorError> {
        assert_eq!(connector, "ssh");
        assert!(!resource_scope.is_empty());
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
        let mut entries = self.0.entries.lock().await;
        if self.0.force_in_progress.swap(false, Ordering::AcqRel) {
            let claim_id = i64::try_from(self.0.next_id.fetch_add(1, Ordering::Relaxed) + 1)
                .map_err(|_| OperatorError::new("TEST.JOURNAL", "test journal id overflow"))?;
            entries.insert(fingerprint.into(), (claim_id, None));
            return Ok(InvocationJournalOutcome::InProgress {
                claim: InvocationJournalClaim {
                    claim_id,
                    fingerprint: fingerprint.into(),
                },
            });
        }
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
            .map_err(|_| OperatorError::new("TEST.JOURNAL", "test journal id overflow"))?;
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
        let mut entries = self.0.entries.lock().await;
        let Some((claim_id, stored_receipt)) = entries.get_mut(&claim.fingerprint) else {
            return Err(OperatorError::new(
                "TEST.JOURNAL",
                "journal claim is missing",
            ));
        };
        if *claim_id != claim.claim_id || stored_receipt.is_some() {
            return Err(OperatorError::new("TEST.JOURNAL", "journal claim is stale"));
        }
        *stored_receipt = Some(receipt);
        Ok(())
    }

    async fn release(&self, claim: InvocationJournalClaim) -> Result<(), OperatorError> {
        let mut entries = self.0.entries.lock().await;
        if entries
            .get(&claim.fingerprint)
            .is_some_and(|(claim_id, receipt)| *claim_id == claim.claim_id && receipt.is_none())
        {
            entries.remove(&claim.fingerprint);
            Ok(())
        } else {
            Err(OperatorError::new("TEST.JOURNAL", "journal claim is stale"))
        }
    }
}

struct TestSecrets {
    password: String,
    private_key: String,
}

impl SecretHandleResolver for TestSecrets {
    fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
        if handle == "PASSWORD" {
            Ok(self.password.as_bytes().to_vec())
        } else if handle == "SSH_KEY" {
            Ok(self.private_key.as_bytes().to_vec())
        } else {
            Err(OperatorError::new(
                "TEST.SECRET",
                "fixture secret is missing",
            ))
        }
    }

    fn resolve_for_organization(
        &self,
        organization: &str,
        handle: &str,
    ) -> Result<Vec<u8>, OperatorError> {
        if organization == "org" {
            self.resolve(handle)
        } else {
            Err(OperatorError::capability_unauthorized("secret handle"))
        }
    }
}

struct FixtureState {
    password: String,
    client_public_key: KeysPublicKey,
    auth_attempts: AtomicUsize,
    public_key_auth_attempts: AtomicUsize,
    accepted_authentications: AtomicUsize,
    completed_auth_callbacks: AtomicUsize,
    hold_auth_callbacks: SyncAtomicAtomicBool,
    auth_callback_progress: Semaphore,
    auth_callback_gate: Semaphore,
    command_requests: AtomicUsize,
    hold_command_requests: AtomicBool,
    command_request_progress: Semaphore,
    command_request_gate: Semaphore,
    command_request_released: Semaphore,
    remote_root: PathBuf,
}

struct FixtureServer {
    state: Arc<FixtureState>,
}

struct FixtureClient {
    state: Arc<FixtureState>,
    channels: HashMap<ChannelId, Channel<Msg>>,
}

struct SshFixture {
    address: SocketAddr,
    fingerprint: String,
    known_hosts: String,
    client_private_key: String,
    state: Arc<FixtureState>,
    remote_directory: TempDir,
    shutdown: ServerRunningServerHandle,
    task: JoinHandle<IoResult<()>>,
}

impl SshFixture {
    async fn start() -> Self {
        Self::start_with_server_kex(None).await
    }
    #[expect(
        clippy::expect_used,
        reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
    )]
    async fn start_with_server_kex(server_kex: Option<&str>) -> Self {
        let remote_directory = tempfile::tempdir().expect("remote SFTP fixture directory");
        fs::create_dir_all(remote_directory.path()).expect("remote SFTP root");
        let client_private_key = KeysPrivateKey::random(&mut rand::rng(), KeysAlgorithm::Ed25519)
            .expect("fixture client key");
        let client_public_key = client_private_key.public_key().clone();
        let client_private_key = client_private_key
            .to_openssh(LineEnding::LF)
            .expect("fixture client key PEM")
            .as_str()
            .to_owned();
        let state = Arc::new(FixtureState {
            password: TEST_PASSWORD.into(),
            client_public_key,
            auth_attempts: AtomicUsize::new(0),
            public_key_auth_attempts: AtomicUsize::new(0),
            accepted_authentications: AtomicUsize::new(0),
            completed_auth_callbacks: AtomicUsize::new(0),
            hold_auth_callbacks: SyncAtomicAtomicBool::new(false),
            auth_callback_progress: Semaphore::new(0),
            auth_callback_gate: Semaphore::new(0),
            command_requests: AtomicUsize::new(0),
            hold_command_requests: AtomicBool::new(false),
            command_request_progress: Semaphore::new(0),
            command_request_gate: Semaphore::new(0),
            command_request_released: Semaphore::new(0),
            remote_root: fs::canonicalize(remote_directory.path())
                .expect("canonical fixture SFTP root"),
        });
        let key = KeysPrivateKey::random(&mut rand::rng(), KeysAlgorithm::Ed25519)
            .expect("fixture host key");
        let public_key = key.public_key();
        let fingerprint = public_key.fingerprint(KeysHashAlg::Sha256).to_string();
        let listener = TcpListener::bind((HOSTNAME, 0))
            .await
            .expect("bind local SSH fixture");
        let address = listener.local_addr().expect("fixture address");
        let known_hosts = format!(
            "[{HOSTNAME}]:{} {} {} fixture\n",
            address.port(),
            public_key.algorithm().as_str(),
            public_key.public_key_base64()
        );
        let mut configuration = ServerConfig {
            auth_rejection_time: Duration::ZERO,
            auth_rejection_time_initial: Some(Duration::ZERO),
            keys: vec![key],
            ..Default::default()
        };
        if let Some(kex) = server_kex {
            configuration.preferred.kex =
                Cow::Owned(vec![KexName::try_from(kex).expect("fixture KEX algorithm")]);
        }
        let configuration = Arc::new(configuration);
        let (started_tx, started_rx) = oneshot::channel();
        let task_state = Arc::clone(&state);
        let task = tokio::spawn(async move {
            let mut server = FixtureServer { state: task_state };
            let running = server.run_on_socket(configuration, &listener);
            let _ = started_tx.send(running.handle());
            running.await
        });
        let shutdown = started_rx.await.expect("SSH fixture starts");
        Self {
            address,
            fingerprint,
            known_hosts,
            client_private_key,
            state,
            remote_directory,
            shutdown,
            task,
        }
    }

    async fn stop(self) {
        self.shutdown.shutdown("SSH fixture test complete".into());
        let _ = self.task.await;
        drop(self.remote_directory);
    }

    fn profile(
        &self,
        local_root: &Path,
        max_file_bytes: u64,
        max_concurrent: u32,
        max_stdout_bytes: usize,
    ) -> Value {
        json!({
            "allowedHosts": [{"host": HOSTNAME, "port": self.address.port()}],
            "localRoots": [local_root.to_string_lossy()],
            "remoteRoots": [SFTP_ROOT],
            "maxFileBytes": max_file_bytes,
            "maxTransferBytes": max_file_bytes.saturating_mul(2).max(max_file_bytes),
            "maxConcurrent": max_concurrent,
            "maxStdoutBytes": max_stdout_bytes,
            "maxTimeoutMs": 30000
        })
    }

    fn input(&self) -> Value {
        json!({
            "host": HOSTNAME,
            "port": self.address.port(),
            "username": "runner",
            "knownHosts": self.known_hosts,
            "hostKey": self.fingerprint,
            "password": "@secret.PASSWORD",
            "timeoutMs": 10000
        })
    }
}

impl FixtureServer {
    fn session(&self) -> FixtureClient {
        FixtureClient {
            state: Arc::clone(&self.state),
            channels: HashMap::new(),
        }
    }
}

impl ServerServer for FixtureServer {
    type Handler = FixtureClient;

    fn new_client(&mut self, _: Option<SocketAddr>) -> Self::Handler {
        self.session()
    }
}

impl ServerHandler for FixtureClient {
    type Error = russh::Error;

    async fn auth_password(&mut self, user: &str, password: &str) -> Result<Auth, Self::Error> {
        self.state.auth_attempts.fetch_add(1, Ordering::Relaxed);
        if user == "runner" && password == self.state.password {
            self.state
                .accepted_authentications
                .fetch_add(1, Ordering::Relaxed);
            Ok(Auth::Accept)
        } else {
            Ok(Auth::reject())
        }
    }

    async fn auth_publickey(
        &mut self,
        user: &str,
        key: VerifiedPublicKey<'_>,
    ) -> Result<Auth, Self::Error> {
        self.state
            .public_key_auth_attempts
            .fetch_add(1, Ordering::Relaxed);
        if user == "runner" && key.public_key == &self.state.client_public_key {
            self.state
                .accepted_authentications
                .fetch_add(1, Ordering::Relaxed);
            Ok(Auth::Accept)
        } else {
            Ok(Auth::reject())
        }
    }

    async fn auth_succeeded(&mut self, _: &mut Session) -> Result<(), Self::Error> {
        self.state
            .completed_auth_callbacks
            .fetch_add(1, Ordering::Relaxed);
        self.state.auth_callback_progress.add_permits(1);
        if self.state.hold_auth_callbacks.load(Ordering::Acquire) {
            self.state
                .auth_callback_gate
                .acquire()
                .await
                .map_err(|_| russh::Error::Disconnect)?
                .forget();
        }
        Ok(())
    }

    async fn channel_open_session(
        &mut self,
        channel: Channel<Msg>,
        reply: ChannelOpenHandle,
        _: &mut Session,
    ) -> Result<(), Self::Error> {
        self.channels.insert(channel.id(), channel);
        reply.accept().await;
        Ok(())
    }

    async fn exec_request(
        &mut self,
        channel: ChannelId,
        command: &[u8],
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        self.state.command_requests.fetch_add(1, Ordering::Relaxed);
        self.state.command_request_progress.add_permits(1);
        if self.state.hold_command_requests.load(Ordering::Acquire) {
            self.state
                .command_request_gate
                .acquire()
                .await
                .map_err(|_| russh::Error::Disconnect)?
                .forget();
        }
        self.state.command_request_released.add_permits(1);
        session.channel_success(channel)?;
        let output = ProcessCommand::new("/bin/sh")
            .arg("-c")
            .arg(String::from_utf8_lossy(command).as_ref())
            .output()
            .await
            .map_err(|_| russh::Error::Disconnect)?;
        if !output.stdout.is_empty() {
            session.data(channel, output.stdout)?;
        }
        if !output.stderr.is_empty() {
            session.extended_data(channel, 1, output.stderr)?;
        }
        session.exit_status_request(
            channel,
            output
                .status
                .code()
                .unwrap_or(255)
                .try_into()
                .unwrap_or(255),
        )?;
        session.close(channel)?;
        Ok(())
    }

    async fn subsystem_request(
        &mut self,
        channel: ChannelId,
        name: &str,
        session: &mut Session,
    ) -> Result<(), Self::Error> {
        if name != "sftp" {
            session.channel_failure(channel)?;
            return Ok(());
        }
        let channel_stream = self
            .channels
            .remove(&channel)
            .ok_or(russh::Error::Disconnect)?;
        session.channel_success(channel)?;
        ServerRun(
            channel_stream.into_stream(),
            FixtureSftp::new(self.state.remote_root.clone()),
        )
        .await;
        Ok(())
    }
}

struct FixtureSftp {
    root: PathBuf,
    handles: HashMap<SftpHandle, File>,
    next_handle: u32,
}

impl FixtureSftp {
    fn new(root: PathBuf) -> Self {
        Self {
            root,
            handles: HashMap::new(),
            next_handle: 0,
        }
    }

    fn path(&self, remote: &str) -> Result<PathBuf, StatusCode> {
        if remote == SFTP_ROOT || remote == format!("{SFTP_ROOT}/") {
            return Ok(self.root.clone());
        }
        let relative = remote
            .strip_prefix(SFTP_ROOT)
            .and_then(|suffix| suffix.strip_prefix('/'))
            .ok_or(StatusCode::PermissionDenied)?;
        if Path::new(relative)
            .components()
            .any(|component| component == PathComponent::ParentDir)
        {
            return Err(StatusCode::PermissionDenied);
        }
        Ok(self.root.join(relative))
    }

    fn virtual_path(&self, path: &Path) -> String {
        match fs::canonicalize(path) {
            Ok(canonical) => match canonical.strip_prefix(&self.root) {
                Ok(relative) if relative.as_os_str().is_empty() => SFTP_ROOT.into(),
                Ok(relative) => format!("{SFTP_ROOT}/{}", relative.to_string_lossy()),
                Err(_) => canonical.to_string_lossy().into_owned(),
            },
            Err(_) => path.to_string_lossy().into_owned(),
        }
    }

    fn status(id: u32) -> Status {
        Status {
            id,
            status_code: StatusCode::Ok,
            error_message: "Ok".into(),
            language_tag: "en".into(),
        }
    }

    fn attributes(path: &Path, follow: bool) -> Result<FileAttributes, StatusCode> {
        let metadata = if follow {
            fs::metadata(path)
        } else {
            fs::symlink_metadata(path)
        }
        .map_err(|_| StatusCode::NoSuchFile)?;
        let mut attributes = FileAttributes::from(&metadata);
        if metadata.file_type().is_symlink() {
            attributes.set_symlink(true);
        }
        Ok(attributes)
    }
}

impl SftpHandler for FixtureSftp {
    type Error = StatusCode;

    fn unimplemented(&self) -> Self::Error {
        StatusCode::OpUnsupported
    }

    async fn open(
        &mut self,
        id: u32,
        filename: String,
        pflags: OpenFlags,
        _: FileAttributes,
    ) -> Result<Handle, Self::Error> {
        let path = self.path(&filename)?;
        let options: OpenOptions = pflags.into();
        let file = options.open(path).map_err(|_| StatusCode::Failure)?;
        self.next_handle = self.next_handle.saturating_add(1);
        let handle: SftpHandle = self.next_handle.to_string().into();
        self.handles.insert(handle.clone(), file);
        Ok(Handle { id, handle })
    }

    async fn close(&mut self, id: u32, handle: SftpHandle) -> Result<Status, Self::Error> {
        self.handles.remove(&handle).ok_or(StatusCode::Failure)?;
        Ok(Self::status(id))
    }

    async fn read(
        &mut self,
        id: u32,
        handle: SftpHandle,
        offset: u64,
        length: u32,
    ) -> Result<Data, Self::Error> {
        let file = self.handles.get_mut(&handle).ok_or(StatusCode::Failure)?;
        file.seek(SeekFrom::Start(offset))
            .map_err(|_| StatusCode::Failure)?;
        let mut data = vec![0; length as usize];
        let read = file.read(&mut data).map_err(|_| StatusCode::Failure)?;
        if read == 0 {
            return Err(StatusCode::Eof);
        }
        data.truncate(read);
        Ok(Data { id, data })
    }

    async fn write(
        &mut self,
        id: u32,
        handle: SftpHandle,
        offset: u64,
        data: Vec<u8>,
    ) -> Result<Status, Self::Error> {
        let file = self.handles.get_mut(&handle).ok_or(StatusCode::Failure)?;
        file.seek(SeekFrom::Start(offset))
            .map_err(|_| StatusCode::Failure)?;
        file.write_all(&data).map_err(|_| StatusCode::Failure)?;
        Ok(Self::status(id))
    }

    async fn stat(&mut self, id: u32, path: String) -> Result<Attrs, Self::Error> {
        let local = self.path(&path)?;
        let mut attrs = Self::attributes(&local, true)?;
        if path.ends_with("overflow.bin") {
            attrs.size = Some(1);
        }
        Ok(Attrs { id, attrs })
    }

    async fn lstat(&mut self, id: u32, path: String) -> Result<Attrs, Self::Error> {
        let local = self.path(&path)?;
        let mut attrs = Self::attributes(&local, false)?;
        if path.ends_with("overflow.bin") {
            attrs.size = Some(1);
        }
        Ok(Attrs { id, attrs })
    }

    async fn realpath(&mut self, id: u32, path: String) -> Result<Name, Self::Error> {
        let local = self.path(&path)?;
        Ok(Name {
            id,
            files: vec![SftpFile::dummy(self.virtual_path(&local))],
        })
    }

    async fn rename(
        &mut self,
        id: u32,
        oldpath: String,
        newpath: String,
    ) -> Result<Status, Self::Error> {
        fs::rename(self.path(&oldpath)?, self.path(&newpath)?).map_err(|_| StatusCode::Failure)?;
        Ok(Self::status(id))
    }

    async fn remove(&mut self, id: u32, filename: String) -> Result<Status, Self::Error> {
        fs::remove_file(self.path(&filename)?).map_err(|_| StatusCode::NoSuchFile)?;
        Ok(Self::status(id))
    }
}

fn handler(
    fixture: &SshFixture,
    local_root: &Path,
    max_file_bytes: u64,
) -> Arc<dyn OperatorHandler> {
    handler_with_output_limit(fixture, local_root, max_file_bytes, 1024)
}
#[expect(
    clippy::expect_used,
    reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
)]
fn handler_with_output_limit(
    fixture: &SshFixture,
    local_root: &Path,
    max_file_bytes: u64,
    max_stdout_bytes: usize,
) -> Arc<dyn OperatorHandler> {
    let package = SshProvider::configured_package(fixture.profile(
        local_root,
        max_file_bytes,
        256,
        max_stdout_bytes,
    ))
    .expect("configured SSH provider");
    Arc::clone(
        package
            .operators()
            .iter()
            .find(|operator| operator.descriptor.kind == "FLEKTOR.SSH:RUN")
            .and_then(|operator| operator.in_process.as_ref())
            .expect("configured SSH run handler"),
    )
}
#[expect(
    clippy::expect_used,
    reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
)]
fn sftp_handler(
    fixture: &SshFixture,
    local_root: &Path,
    max_file_bytes: u64,
) -> Arc<dyn OperatorHandler> {
    let package =
        SshProvider::configured_package(fixture.profile(local_root, max_file_bytes, 256, 1024))
            .expect("configured SSH provider");
    Arc::clone(
        package
            .operators()
            .iter()
            .find(|operator| operator.descriptor.kind == "FLEKTOR.SSH:SFTP")
            .and_then(|operator| operator.in_process.as_ref())
            .expect("configured SSH SFTP handler"),
    )
}
#[expect(
    clippy::expect_used,
    reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
)]
fn services(
    fixture: &SshFixture,
    password: &str,
    reservations: Arc<ReservationCounts>,
    journal: Arc<JournalState>,
    invocation_id: &str,
) -> Invocation {
    let mut invocation = Invocation {
        execution_id: "ssh-fixture-execution".into(),
        invocation_id: invocation_id.into(),
        node_id: "ssh-fixture-node".into(),
        idempotency_key: invocation_id.into(),
        ..Default::default()
    };
    invocation
        .metadata
        .insert("runId".into(), json!("ssh-fixture-run"));
    invocation
        .metadata
        .insert("organizationId".into(), json!("org"));
    invocation
        .metadata
        .insert("flektor.scopeKey".into(), json!("org/project/test"));
    invocation.egress_policy_json = serde_json::to_vec(&EgressPolicy {
        allowed_origins: BTreeSet::from([OriginRule::new(
            "ssh",
            HOSTNAME,
            Some(fixture.address.port()),
        )]),
        allow_private_networks: true,
        ..Default::default()
    })
    .expect("egress policy JSON");
    invocation.services.secrets = Arc::new(TestSecrets {
        password: password.into(),
        private_key: fixture.client_private_key.clone(),
    });
    invocation.services.host_context = Some(Arc::new(
        ConnectorHostContext::new(
            "org/project/test",
            Some(Arc::new(TestReservationProvider(reservations))),
        )
        .with_journal_provider(Some(Arc::new(TestJournalProvider(journal)))),
    ));
    invocation
}
#[expect(
    clippy::expect_used,
    reason = "Integration fixtures intentionally stop with context when setup or assertions fail."
)]
fn prepare_input(fixture: &SshFixture, mut operation: Value) -> Value {
    let mut input = fixture.input();
    input
        .as_object_mut()
        .expect("base SSH input")
        .extend(operation.as_object_mut().expect("operation input").clone());
    input
}

#[tokio::test]
async fn changed_host_key_is_rejected_before_any_password_attempt() {
    // Arrange
    let fixture = SshFixture::start().await;
    let local_root = tempfile::tempdir().expect("local root fixture");
    let handler = handler(&fixture, local_root.path(), 1024);
    let reservations = Arc::new(ReservationCounts::default());
    let mut invocation = services(
        &fixture,
        TEST_PASSWORD,
        Arc::clone(&reservations),
        Arc::new(JournalState::default()),
        "changed-key",
    );
    invocation.input = fixture.input();
    invocation.input["hostKey"] = json!("SHA256:changed-pin");
    invocation.input["argv"] = json!(["printf", "unreachable"]);

    // Act
    let result = handler.invoke(invocation).await;

    // Assert
    let error = result.expect_err("changed server key must be rejected");
    assert_eq!(error.code, "EXTERNAL_HOST_KEY_MISMATCH");
    assert_eq!(fixture.state.auth_attempts.load(Ordering::Relaxed), 0);
    assert_eq!(reservations.released.load(Ordering::Relaxed), 1);
    fixture.stop().await;
}

#[tokio::test]
async fn host_outside_the_exact_profile_grant_is_denied_before_connecting() {
    // Arrange
    let fixture = SshFixture::start().await;
    let local_root = tempfile::tempdir().expect("local root fixture");
    let handler = handler(&fixture, local_root.path(), 1024);
    let mut invocation = services(
        &fixture,
        TEST_PASSWORD,
        Arc::new(ReservationCounts::default()),
        Arc::new(JournalState::default()),
        "ungranted-host",
    );
    invocation.input = fixture.input();
    invocation.input["host"] = json!("unlisted.example");
    invocation.input["argv"] = json!(["printf", "unreachable"]);

    // Act
    let result = handler.invoke(invocation).await;

    // Assert
    assert_eq!(
        result.expect_err("host outside the profile is denied").code,
        "EXTERNAL_POLICY_DENIED"
    );
    assert_eq!(fixture.state.auth_attempts.load(Ordering::Relaxed), 0);
    fixture.stop().await;
}

#[tokio::test]
async fn missing_algorithm_intersection_fails_before_authentication() {
    // Arrange
    let fixture = SshFixture::start_with_server_kex(Some("curve25519-sha256")).await;
    let local_root = tempfile::tempdir().expect("local root fixture");
    let mut profile = fixture.profile(local_root.path(), 1024, 4, 1024);
    profile["allowedKeyExchanges"] = json!(["diffie-hellman-group18-sha512"]);
    let package = SshProvider::configured_package(profile).expect("configured SSH provider");
    let handler = Arc::clone(
        package
            .operators()
            .iter()
            .find(|operator| operator.descriptor.kind == "FLEKTOR.SSH:RUN")
            .and_then(|operator| operator.in_process.as_ref())
            .expect("configured SSH run handler"),
    );
    let reservations = Arc::new(ReservationCounts::default());
    let mut invocation = services(
        &fixture,
        TEST_PASSWORD,
        Arc::clone(&reservations),
        Arc::new(JournalState::default()),
        "no-common-kex",
    );
    invocation.input = prepare_input(&fixture, json!({"argv": ["printf", "unreachable"]}));

    // Act
    let result = handler.invoke(invocation).await;

    // Assert
    assert_eq!(
        result.expect_err("KEX intersection is empty").code,
        "EXTERNAL_ALGORITHM_UNAVAILABLE"
    );
    assert_eq!(fixture.state.auth_attempts.load(Ordering::Relaxed), 0);
    assert_eq!(reservations.released.load(Ordering::Relaxed), 1);
    fixture.stop().await;
}

#[tokio::test]
async fn rejected_password_uses_a_generic_authentication_error() {
    // Arrange
    let fixture = SshFixture::start().await;
    let local_root = tempfile::tempdir().expect("local root fixture");
    let handler = handler(&fixture, local_root.path(), 1024);
    let reservations = Arc::new(ReservationCounts::default());
    let mut invocation = services(
        &fixture,
        "wrong-password-secret",
        Arc::clone(&reservations),
        Arc::new(JournalState::default()),
        "bad-password",
    );
    invocation.input = fixture.input();
    invocation.input["argv"] = json!(["printf", "unreachable"]);

    // Act
    let result = handler.invoke(invocation).await;

    // Assert
    let error = result.expect_err("invalid credentials must fail");
    assert_eq!(error.code, "EXTERNAL_AUTH_FAILED");
    assert!(!error.to_string().contains("wrong-password-secret"));
    assert_eq!(fixture.state.auth_attempts.load(Ordering::Relaxed), 1);
    assert_eq!(reservations.released.load(Ordering::Relaxed), 1);
    fixture.stop().await;
}

#[cfg(unix)]
#[tokio::test]
async fn private_key_authentication_resolves_the_secret_handle_and_runs() {
    // Arrange
    let fixture = SshFixture::start().await;
    let local_root = tempfile::tempdir().expect("local root fixture");
    let handler = handler(&fixture, local_root.path(), 1024);
    let reservations = Arc::new(ReservationCounts::default());
    let mut invocation = services(
        &fixture,
        "unused-password",
        Arc::clone(&reservations),
        Arc::new(JournalState::default()),
        "private-key-auth",
    );
    invocation.input = prepare_input(&fixture, json!({"argv": ["printf", "key-auth"]}));
    invocation.input.as_object_mut().unwrap().remove("password");
    invocation.input["privateKey"] = json!("@secret.SSH_KEY");

    // Act
    let output = handler
        .invoke(invocation)
        .await
        .expect("private key authenticates through the secret resolver");

    // Assert
    assert_eq!(output.output["stdout"], "key-auth");
    assert_eq!(fixture.state.auth_attempts.load(Ordering::Relaxed), 0);
    assert!(
        fixture
            .state
            .public_key_auth_attempts
            .load(Ordering::Relaxed)
            > 0
    );
    assert_eq!(
        fixture
            .state
            .accepted_authentications
            .load(Ordering::Relaxed),
        1
    );
    assert_eq!(reservations.released.load(Ordering::Relaxed), 1);
    fixture.stop().await;
}

#[cfg(unix)]
#[tokio::test]
async fn run_quotes_metacharacters_redacts_secrets_and_bounds_output() {
    // Arrange
    let fixture = SshFixture::start().await;
    let local_root = tempfile::tempdir().expect("local root fixture");
    let handler = handler(&fixture, local_root.path(), 1024);
    let reservations = Arc::new(ReservationCounts::default());
    let journal = Arc::new(JournalState::default());
    let redaction_probe = RedactionProbe::new([TEST_PASSWORD]);
    let marker = local_root.path().join("shell-expansion-ran");
    let argument = format!("$(touch {});literal", marker.display());
    let mut literal_invocation = services(
        &fixture,
        TEST_PASSWORD,
        Arc::clone(&reservations),
        journal,
        "literal-argv",
    );
    literal_invocation.input = prepare_input(&fixture, json!({"argv": ["printf", "%s", argument]}));
    let mut secret_invocation = services(
        &fixture,
        TEST_PASSWORD,
        Arc::clone(&reservations),
        Arc::new(JournalState::default()),
        "redacted-output",
    );
    secret_invocation.input =
        prepare_input(&fixture, json!({"argv": ["printf", "%s", TEST_PASSWORD]}));

    // Act
    let output = handler
        .invoke(literal_invocation)
        .await
        .expect("SSH command succeeds");
    let redacted = handler
        .invoke(secret_invocation)
        .await
        .expect("SSH secret output is redacted");

    // Assert
    assert_eq!(output.output["stdout"], argument);
    assert!(!marker.exists());
    assert_eq!(redacted.output["stdout"], "*".repeat(TEST_PASSWORD.len()));
    assert!(redaction_probe.assert_absent(&redacted).is_ok());
    assert_eq!(reservations.released.load(Ordering::Relaxed), 2);
    fixture.stop().await;
}

#[cfg(unix)]
#[tokio::test]
async fn run_returns_exit_code_errors_and_truncated_output() {
    // Arrange
    let fixture = SshFixture::start().await;
    let local_root = tempfile::tempdir().expect("local root fixture");
    let handler = handler_with_output_limit(&fixture, local_root.path(), 1024, 3);
    let reservations = Arc::new(ReservationCounts::default());
    let journal = Arc::new(JournalState::default());
    let mut successful = services(
        &fixture,
        TEST_PASSWORD,
        Arc::clone(&reservations),
        Arc::clone(&journal),
        "output-bound",
    );
    successful.input = prepare_input(&fixture, json!({"argv": ["printf", "abcdef"]}));
    let mut failed = services(
        &fixture,
        TEST_PASSWORD,
        Arc::clone(&reservations),
        journal,
        "exit-code",
    );
    failed.input = prepare_input(&fixture, json!({"argv": ["sh", "-c", "exit 23"]}));

    // Act
    let output = handler.invoke(successful).await.expect("bounded command");
    let error = handler
        .invoke(failed)
        .await
        .expect_err("non-zero exit code is reported");

    // Assert
    assert_eq!(output.output["stdout"], "abc");
    assert_eq!(output.output["stdoutTruncated"], true);
    assert_eq!(error.code, "EXTERNAL_REMOTE_FAILED");
    assert_eq!(error.details.get("exitCode"), Some(&json!(23)));
    assert_eq!(reservations.released.load(Ordering::Relaxed), 2);
    fixture.stop().await;
}

#[tokio::test]
async fn sftp_upload_download_and_same_identity_retry_reconcile_atomically() {
    // Arrange
    let fixture = SshFixture::start().await;
    let local_root = tempfile::tempdir().expect("local root fixture");
    let source = local_root.path().join("source.txt");
    fs::write(&source, b"upload payload").expect("source file");
    fs::write(
        fixture.remote_directory.path().join("seed.txt"),
        b"download payload",
    )
    .expect("remote source file");
    let handler = sftp_handler(&fixture, local_root.path(), 1024);
    let reservations = Arc::new(ReservationCounts::default());
    let journal = Arc::new(JournalState::default());
    let mut upload = services(
        &fixture,
        TEST_PASSWORD,
        Arc::clone(&reservations),
        Arc::clone(&journal),
        "sftp-upload",
    );
    upload.input = prepare_input(
        &fixture,
        json!({
            "direction": "upload",
            "source": source,
            "destination": format!("{SFTP_ROOT}/uploaded.txt")
        }),
    );
    let retry = upload.clone();
    let mut download = services(
        &fixture,
        TEST_PASSWORD,
        Arc::clone(&reservations),
        journal,
        "sftp-download",
    );
    let destination = local_root.path().join("downloaded.txt");
    download.input = prepare_input(
        &fixture,
        json!({
            "direction": "download",
            "source": format!("{SFTP_ROOT}/seed.txt"),
            "destination": destination
        }),
    );

    // Act
    let uploaded = handler.invoke(upload).await.expect("SFTP upload");
    let auth_after_upload = fixture
        .state
        .accepted_authentications
        .load(Ordering::Relaxed);
    let recovered = handler.invoke(retry).await.expect("journal replay");
    let downloaded = handler.invoke(download).await.expect("SFTP download");

    // Assert
    assert_eq!(uploaded.output, json!({"transferredBytes": 14}));
    assert_eq!(recovered.output, uploaded.output);
    assert_eq!(
        fixture
            .state
            .accepted_authentications
            .load(Ordering::Relaxed),
        auth_after_upload + 1
    );
    assert_eq!(downloaded.output, json!({"transferredBytes": 16}));
    assert_eq!(
        fs::read(fixture.remote_directory.path().join("uploaded.txt")).unwrap(),
        b"upload payload"
    );
    assert_eq!(fs::read(destination).unwrap(), b"download payload");
    assert_eq!(reservations.released.load(Ordering::Relaxed), 3);
    fixture.stop().await;
}

#[tokio::test]
async fn in_progress_upload_adopts_a_matching_temp_file_before_starting_another_transfer() {
    // Arrange
    let fixture = SshFixture::start().await;
    let local_root = tempfile::tempdir().expect("local root fixture");
    let source = local_root.path().join("retry-source.txt");
    fs::write(&source, b"reconcile payload").expect("upload source");
    let invocation_id = "sftp-reconcile";
    let identity = InvocationIdentity::from_parts(
        "ssh-fixture-execution",
        "ssh-fixture-run",
        invocation_id,
        ExternalConnector::Ssh,
    )
    .expect("valid external invocation identity");
    let target = format!("{SFTP_ROOT}/reconciled.txt");
    let temporary = fixture.remote_directory.path().join(format!(
        "reconciled.txt.flektor-{}.tmp",
        identity.remote_resource_name()
    ));
    fs::write(&temporary, b"reconcile payload").expect("recoverable remote temp");
    let handler = sftp_handler(&fixture, local_root.path(), 1024);
    let reservations = Arc::new(ReservationCounts::default());
    let journal = Arc::new(JournalState::default());
    journal.force_in_progress.store(true, Ordering::Release);
    let mut invocation = services(
        &fixture,
        TEST_PASSWORD,
        Arc::clone(&reservations),
        journal,
        invocation_id,
    );
    invocation.input = prepare_input(
        &fixture,
        json!({
            "direction": "upload",
            "source": source,
            "destination": target
        }),
    );

    // Act
    let output = handler
        .invoke(invocation)
        .await
        .expect("matching temp content is adopted");

    // Assert
    assert_eq!(output.output, json!({"transferredBytes": 17}));
    assert_eq!(
        fs::read(fixture.remote_directory.path().join("reconciled.txt")).unwrap(),
        b"reconcile payload"
    );
    assert!(!temporary.exists());
    assert_eq!(reservations.released.load(Ordering::Relaxed), 1);
    assert_eq!(reservations.retained.load(Ordering::Relaxed), 0);
    fixture.stop().await;
}

#[tokio::test]
async fn sftp_rejects_escape_paths_and_cleans_download_temp_after_overflow() {
    // Arrange
    let fixture = SshFixture::start().await;
    let local_root = tempfile::tempdir().expect("local root fixture");
    fs::write(
        fixture.remote_directory.path().join("overflow.bin"),
        b"payload larger than limit",
    )
    .expect("oversized remote file");
    let handler = sftp_handler(&fixture, local_root.path(), 8);
    let reservations = Arc::new(ReservationCounts::default());
    let journal = Arc::new(JournalState::default());
    let mut traversal = services(
        &fixture,
        TEST_PASSWORD,
        Arc::clone(&reservations),
        Arc::clone(&journal),
        "sftp-traversal",
    );
    traversal.input = prepare_input(
        &fixture,
        json!({
            "direction": "upload",
            "source": local_root.path().join("missing.txt"),
            "destination": format!("{SFTP_ROOT}/../outside.txt")
        }),
    );
    let destination = local_root.path().join("overflow-copy.bin");
    let mut overflow = services(
        &fixture,
        TEST_PASSWORD,
        Arc::clone(&reservations),
        journal,
        "sftp-overflow",
    );
    overflow.input = prepare_input(
        &fixture,
        json!({
            "direction": "download",
            "source": format!("{SFTP_ROOT}/overflow.bin"),
            "destination": destination
        }),
    );

    // Act
    let traversal_result = handler.invoke(traversal).await;
    let overflow_result = handler.invoke(overflow).await;

    // Assert
    assert_eq!(
        traversal_result.expect_err("parent path is denied").code,
        "EXTERNAL_POLICY_DENIED"
    );
    assert_eq!(
        overflow_result
            .expect_err("transfer exceeds the profile limit")
            .code,
        "EXTERNAL_LIMIT_EXCEEDED"
    );
    assert!(!local_root.path().join("overflow-copy.bin").exists());
    let temporary_files = fs::read_dir(local_root.path())
        .expect("local root remains readable")
        .filter_map(Result::ok)
        .filter(|entry| entry.file_name().to_string_lossy().contains("flektor-"))
        .count();
    assert_eq!(temporary_files, 0);
    assert_eq!(reservations.released.load(Ordering::Relaxed), 2);
    fixture.stop().await;
}

#[cfg(unix)]
#[tokio::test]
async fn sftp_rejects_a_remote_symlink_that_resolves_outside_the_profile_root() {
    // Arrange
    let fixture = SshFixture::start().await;
    let local_root = tempfile::tempdir().expect("local root fixture");
    let outside_root = tempfile::tempdir().expect("outside remote root fixture");
    fs::write(outside_root.path().join("secret.txt"), b"outside").expect("outside file");
    OsUnixFsSymlink(
        outside_root.path(),
        fixture.remote_directory.path().join("escape"),
    )
    .expect("remote symlink fixture");
    let handler = sftp_handler(&fixture, local_root.path(), 1024);
    let mut invocation = services(
        &fixture,
        TEST_PASSWORD,
        Arc::new(ReservationCounts::default()),
        Arc::new(JournalState::default()),
        "symlink-escape",
    );
    invocation.input = prepare_input(
        &fixture,
        json!({
            "direction": "download",
            "source": format!("{SFTP_ROOT}/escape/secret.txt"),
            "destination": local_root.path().join("download.txt")
        }),
    );

    // Act
    let result = handler.invoke(invocation).await;

    // Assert
    assert_eq!(
        result.expect_err("remote symlink escape is denied").code,
        "EXTERNAL_POLICY_DENIED"
    );
    assert!(!local_root.path().join("download.txt").exists());
    fixture.stop().await;
}

#[tokio::test]
async fn in_progress_run_returns_uncertain_and_retains_its_reservation() {
    // Arrange
    let fixture = SshFixture::start().await;
    let local_root = tempfile::tempdir().expect("local root fixture");
    let handler = handler(&fixture, local_root.path(), 1024);
    let reservations = Arc::new(ReservationCounts::default());
    let journal = Arc::new(JournalState::default());
    let mut invocation = services(
        &fixture,
        TEST_PASSWORD,
        Arc::clone(&reservations),
        Arc::clone(&journal),
        "uncertain-run",
    );
    journal.force_in_progress.store(true, Ordering::Release);
    invocation.input = prepare_input(&fixture, json!({"argv": ["printf", "unreachable"]}));

    // Act
    let result = handler.invoke(invocation).await;

    // Assert
    assert_eq!(
        result.expect_err("in-progress Run is uncertain").code,
        "EXTERNAL_OUTCOME_UNCERTAIN"
    );
    assert_eq!(fixture.state.auth_attempts.load(Ordering::Relaxed), 0);
    assert_eq!(reservations.retained.load(Ordering::Relaxed), 1);
    assert_eq!(reservations.released.load(Ordering::Relaxed), 0);
    fixture.stop().await;
}

#[tokio::test]
async fn run_deadline_after_remote_command_start_returns_uncertain() {
    // Arrange
    let fixture = Arc::new(SshFixture::start().await);
    fixture
        .state
        .hold_command_requests
        .store(true, Ordering::Release);
    let local_root = tempfile::tempdir().expect("local root fixture");
    let handler = handler(&fixture, local_root.path(), 1024);
    let reservations = Arc::new(ReservationCounts::default());
    let mut invocation = services(
        &fixture,
        TEST_PASSWORD,
        Arc::clone(&reservations),
        Arc::new(JournalState::default()),
        "timeout-run",
    );
    invocation.input = prepare_input(
        &fixture,
        json!({"argv": ["printf", "unreachable"], "timeoutMs": 3000}),
    );
    let task = tokio::spawn(async move { handler.invoke(invocation).await });
    timeout(
        Duration::from_secs(5),
        fixture.state.command_request_progress.acquire(),
    )
    .await
    .expect("remote command reached the fixture")
    .expect("fixture command gate remains open")
    .forget();

    // Act
    let result = timeout(Duration::from_secs(6), task)
        .await
        .expect("SSH invocation respects its configured deadline")
        .expect("SSH invocation task completes");

    // Assert
    assert_eq!(
        result
            .expect_err("timed out remote command has uncertain outcome")
            .code,
        "EXTERNAL_OUTCOME_UNCERTAIN"
    );
    assert_eq!(reservations.retained.load(Ordering::Relaxed), 1);
    assert_eq!(reservations.released.load(Ordering::Relaxed), 0);
    fixture.state.command_request_gate.add_permits(1);
    timeout(
        Duration::from_secs(5),
        fixture.state.command_request_released.acquire(),
    )
    .await
    .expect("fixture command callback was released")
    .expect("fixture completion gate remains open")
    .forget();
    let fixture = Arc::try_unwrap(fixture)
        .ok()
        .expect("timeout task released the fixture");
    fixture.stop().await;
}

#[tokio::test]
async fn cancelling_256_authenticated_sessions_in_two_bounded_waves_closes_them_before_commands_start()
 {
    // Arrange
    let fixture = Arc::new(SshFixture::start().await);
    fixture
        .state
        .hold_auth_callbacks
        .store(true, Ordering::Release);
    let local_root = tempfile::tempdir().expect("local root fixture");
    let handler = handler(&fixture, local_root.path(), 1024);
    let reservations = Arc::new(ReservationCounts::default());
    // Act
    for wave in 0..2 {
        let barrier = Arc::new(Barrier::new(129));
        let cancellations = (0..128)
            .map(|_| CancellationContext::default())
            .collect::<Vec<_>>();
        let mut tasks = JoinSet::new();
        for (index, cancellation) in cancellations.iter().cloned().enumerate() {
            let handler = Arc::clone(&handler);
            let fixture = Arc::clone(&fixture);
            let reservations = Arc::clone(&reservations);
            let barrier = Arc::clone(&barrier);
            tasks.spawn(async move {
                let invocation_id = format!("cancel-{wave}-{index}");
                let mut invocation = services(
                    &fixture,
                    TEST_PASSWORD,
                    reservations,
                    Arc::new(JournalState::default()),
                    &invocation_id,
                );
                invocation.input =
                    prepare_input(&fixture, json!({"argv": ["printf", "unreachable"]}));
                invocation.services.cancellation = Arc::new(cancellation);
                barrier.wait().await;
                handler.invoke(invocation).await
            });
        }
        barrier.wait().await;
        timeout(
            Duration::from_secs(20),
            fixture.state.auth_callback_progress.acquire_many(128),
        )
        .await
        .expect("all sessions reached the post-authentication pause")
        .expect("fixture authentication gate remains open")
        .forget();
        for cancellation in &cancellations {
            cancellation.cancel();
        }
        fixture.state.auth_callback_gate.add_permits(128);
        let mut cancelled = 0;
        let mut failed = Vec::new();
        while let Some(result) = tasks.join_next().await {
            match result.expect("cancellation task completes") {
                Err(error)
                    if error.code == "EXTERNAL_CANCELLED"
                        || error.code == "FLEKTOR.OPERATOR.CANCELLED" =>
                {
                    cancelled += 1;
                }
                Err(error) => failed.push(error.code),
                Ok(_) => failed.push("unexpected-success".into()),
            }
        }
        assert_eq!(
            cancelled, 128,
            "unexpected cancellation outcomes: {failed:?}"
        );
        assert!(failed.is_empty(), "unexpected outcomes: {failed:?}");
    }

    // Assert
    assert_eq!(
        fixture
            .state
            .accepted_authentications
            .load(Ordering::Relaxed),
        256
    );
    assert_eq!(
        fixture
            .state
            .completed_auth_callbacks
            .load(Ordering::Relaxed),
        256
    );
    assert_eq!(fixture.state.command_requests.load(Ordering::Relaxed), 0);
    assert_eq!(reservations.acquired.load(Ordering::Relaxed), 256);
    assert_eq!(reservations.released.load(Ordering::Relaxed), 256);
    assert_eq!(reservations.retained.load(Ordering::Relaxed), 0);
    drop(handler);
    drop(local_root);
    let fixture = Arc::try_unwrap(fixture)
        .ok()
        .expect("all cancellation tasks released the fixture");
    fixture.stop().await;
}
