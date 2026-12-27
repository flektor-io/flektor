use std::borrow::Cow;
use std::ffi::OsStr;
use std::fs;
use std::net::{IpAddr, SocketAddr};
use std::path::{Component, Path, PathBuf};
use std::str::from_utf8;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;
use tokio::fs::File as FsFile;
use tokio::fs::OpenOptions as FsOpenOptions;
use tokio::fs::metadata as FsMetadata;
use tokio::fs::remove_file as FsRemoveFile;
use tokio::fs::rename as FsRename;
use tokio::fs::symlink_metadata as FsSymlinkMetadata;
use tokio::net::lookup_host as NetLookupHost;

use flektor_contracts::ports::EgressPolicy;
use flektor_plugin_sdk::{ConnectorErrorKind, OperatorError, SecretHandleResolver};
use flektor_ssh::SshConfig;
use russh::cipher::Name as CipherName;
use russh::client::{self, Handle};
use russh::compression::NONE as COMPRESSION_NONE;
use russh::kex::Name as KexName;
use russh::keys::{
    self as ssh_keys, Algorithm, EcdsaCurve, HashAlg, PrivateKeyWithHashAlg, PublicKey,
    PublicKeyOrCertificate,
};
use russh::mac::Name as MacName;
use russh::{ChannelMsg, Disconnect, Error as RusshError};
use russh_sftp::client::SftpSession;
use russh_sftp::protocol::OpenFlags;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::time::{Instant, timeout_at};
use url::Url;
use zeroize::Zeroizing;

use crate::provider_ssh::profile::{SshProviderProfile, ValidatedSshTarget};

const MAX_COMMAND_BYTES: usize = 64 * 1024;
const MAX_KNOWN_HOSTS_BYTES: usize = 256 * 1024;
const MAX_KNOWN_HOSTS_LINES: usize = 4096;
const MAX_KNOWN_HOSTS: usize = 64;
const CONNECTOR_ERROR: &str = "EXTERNAL_CONNECT_FAILED";

pub(crate) struct SshClient;

pub(crate) struct SshCredentials {
    private_key: Option<Zeroizing<String>>,
    password: Option<Zeroizing<String>>,
}

#[derive(Clone, Debug)]
struct PinnedHostKey {
    fingerprint: String,
    known_keys: Vec<PublicKey>,
    decision: Arc<AtomicU8>,
}

pub(crate) struct SshSession {
    handle: Handle<PinnedHostKey>,
}

pub(crate) struct SshRunOutput {
    pub(crate) output: Value,
}

pub(crate) struct TransferState {
    pub(crate) temporary_remote: Option<String>,
    pub(crate) temporary_local: Option<PathBuf>,
}

struct BoundedOutput {
    bytes: Vec<u8>,
    limit: usize,
    truncated: bool,
}

impl SshCredentials {
    pub(crate) fn resolve(
        config: &SshConfig,
        resolver: &dyn SecretHandleResolver,
    ) -> Result<Self, OperatorError> {
        let private_key = config
            .private_key
            .as_deref()
            .map(|reference| Self::resolve_secret(reference, resolver))
            .transpose()?;
        let password = config
            .password
            .as_deref()
            .map(|reference| Self::resolve_secret(reference, resolver))
            .transpose()?;
        if private_key.is_some() == password.is_some() {
            return Err(Self::auth_failed());
        }
        Ok(Self {
            private_key,
            password,
        })
    }

    pub(crate) fn redact(&self, output: &mut [u8]) {
        if let Some(password) = &self.password {
            Self::redact_secret(output, password.as_bytes());
        }
        if let Some(private_key) = &self.private_key {
            Self::redact_secret(output, private_key.as_bytes());
        }
    }

    pub(crate) fn redact_value(&self, output: &mut Value) {
        let Some(output) = output.as_object_mut() else {
            return;
        };
        for field in ["stdout", "stderr"] {
            let Some(value) = output.get(field).and_then(Value::as_str) else {
                continue;
            };
            let mut bytes = value.as_bytes().to_vec();
            self.redact(&mut bytes);
            output.insert(
                field.into(),
                Value::String(String::from_utf8_lossy(&bytes).into_owned()),
            );
        }
    }

    fn resolve_secret(
        reference: &str,
        resolver: &dyn SecretHandleResolver,
    ) -> Result<Zeroizing<String>, OperatorError> {
        let handle = reference
            .strip_prefix("@secret.")
            .filter(|value| !value.is_empty())
            .ok_or_else(Self::auth_failed)?;
        let bytes = Zeroizing::new(resolver.resolve(handle).map_err(|_| Self::auth_failed())?);
        let value = from_utf8(&bytes).map_err(|_| Self::auth_failed())?;
        Ok(Zeroizing::new(value.to_owned()))
    }

    fn redact_secret(output: &mut [u8], secret: &[u8]) {
        if secret.is_empty() || secret.len() > output.len() {
            return;
        }
        for start in 0..=output.len() - secret.len() {
            if output[start..start + secret.len()] == *secret {
                output[start..start + secret.len()].fill(b'*');
            }
        }
    }

    fn auth_failed() -> OperatorError {
        OperatorError::new("EXTERNAL_AUTH_FAILED", "SSH authentication failed")
            .with_kind(ConnectorErrorKind::Authentication)
    }
}

impl PinnedHostKey {
    fn new(
        host: &str,
        port: u16,
        fingerprint: &str,
        known_hosts: &str,
    ) -> Result<Self, OperatorError> {
        if known_hosts.len() > MAX_KNOWN_HOSTS_BYTES {
            return Err(Self::host_key_mismatch());
        }
        let expected_host = if port == 22 {
            host.to_owned()
        } else {
            format!("[{host}]:{port}")
        };
        let mut known_keys = Vec::new();
        for (line_index, line) in known_hosts.lines().enumerate() {
            if line_index >= MAX_KNOWN_HOSTS_LINES {
                return Err(Self::host_key_mismatch());
            }
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let mut fields = line.split_ascii_whitespace();
            let Some(hosts) = fields.next() else {
                continue;
            };
            let Some(algorithm) = fields.next() else {
                continue;
            };
            let Some(encoded_key) = fields.next() else {
                continue;
            };
            if !hosts.split(',').any(|candidate| candidate == expected_host) {
                continue;
            }
            let key = ssh_keys::parse_public_key_base64(encoded_key)
                .map_err(|_| Self::host_key_mismatch())?;
            if algorithm != key.algorithm().as_str() {
                return Err(Self::host_key_mismatch());
            }
            if known_keys.len() == MAX_KNOWN_HOSTS {
                return Err(Self::host_key_mismatch());
            }
            known_keys.push(key);
        }
        if fingerprint.len() > 128 || !fingerprint.starts_with("SHA256:") || known_keys.is_empty() {
            return Err(Self::host_key_mismatch());
        }
        Ok(Self {
            fingerprint: fingerprint.to_owned(),
            known_keys,
            decision: Arc::new(AtomicU8::new(0)),
        })
    }

    fn host_key_mismatch() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_HOST_KEY_MISMATCH",
            "SSH server host key does not match the pinned key",
        )
        .with_kind(ConnectorErrorKind::Integrity)
    }
}

impl client::Handler for PinnedHostKey {
    type Error = RusshError;

    async fn check_server_key(
        &mut self,
        server_public_key: &PublicKeyOrCertificate,
    ) -> Result<bool, Self::Error> {
        let key = server_public_key.public_key();
        let fingerprint = key.fingerprint(HashAlg::Sha256).to_string();
        let trusted = fingerprint == self.fingerprint && self.known_keys.contains(&key);
        self.decision
            .store(if trusted { 1 } else { 2 }, Ordering::Release);
        Ok(trusted)
    }
}

impl SshClient {
    #[expect(
        clippy::too_many_arguments,
        reason = "Connection setup keeps the address list, identity, credentials, pinned host key, profile, and deadline explicit so each is verified before the handshake."
    )]
    pub(crate) async fn connect(
        addresses: &[SocketAddr],
        username: &str,
        credentials: &SshCredentials,
        host: &str,
        port: u16,
        fingerprint: &str,
        known_hosts: &str,
        profile: &SshProviderProfile,
        deadline: Instant,
    ) -> Result<SshSession, OperatorError> {
        let trust = PinnedHostKey::new(host, port, fingerprint, known_hosts)?;
        let config = Arc::new(Self::client_config(profile)?);
        let mut last_error = None;
        for address in addresses {
            let socket = match timeout_at(deadline, TcpStream::connect(address)).await {
                Ok(Ok(socket)) => socket,
                Ok(Err(_)) => {
                    last_error = Some(Self::connect_failed());
                    continue;
                }
                Err(_) => return Err(Self::timeout_error()),
            };
            let _ = socket.set_nodelay(true);
            let handler = trust.clone();
            let decision = Arc::clone(&handler.decision);
            let mut handle = match timeout_at(
                deadline,
                client::connect_stream(Arc::clone(&config), socket, handler),
            )
            .await
            {
                Ok(Ok(handle)) => handle,
                Ok(Err(error)) => {
                    if decision.load(Ordering::Acquire) == 2 {
                        return Err(PinnedHostKey::host_key_mismatch());
                    }
                    if matches!(error, RusshError::NoCommonAlgo { .. }) {
                        return Err(Self::algorithm_unavailable());
                    }
                    last_error = Some(Self::connect_failed());
                    continue;
                }
                Err(_) => return Err(Self::timeout_error()),
            };
            let auth = Self::authenticate(&mut handle, username, credentials, deadline).await;
            if let Err(error) = auth {
                let _ = handle
                    .disconnect(Disconnect::ByApplication, "authentication failed", "")
                    .await;
                return Err(error);
            }
            return Ok(SshSession { handle });
        }
        Err(last_error.unwrap_or_else(Self::connect_failed))
    }

    pub(crate) async fn run(
        session: &mut SshSession,
        argv: &[String],
        max_stdout_bytes: usize,
        max_stderr_bytes: usize,
        command_started: &mut bool,
        deadline: Instant,
    ) -> Result<SshRunOutput, OperatorError> {
        let command = CommandLine::from_argv(argv)?;
        let mut channel = timeout_at(deadline, session.handle.channel_open_session())
            .await
            .map_err(|_| Self::timeout_error())?
            .map_err(|_| Self::connect_failed())?;
        *command_started = true;
        timeout_at(deadline, channel.exec(true, command.as_str()))
            .await
            .map_err(|_| Self::timeout_error())?
            .map_err(|_| Self::connect_failed())?;
        let mut stdout = BoundedOutput::new(max_stdout_bytes);
        let mut stderr = BoundedOutput::new(max_stderr_bytes);
        let mut exit_code = None;
        loop {
            let message = timeout_at(deadline, channel.wait())
                .await
                .map_err(|_| Self::timeout_error())?
                .ok_or_else(Self::connect_failed)?;
            match message {
                ChannelMsg::Data { data } => stdout.push(&data),
                ChannelMsg::ExtendedData { data, .. } => stderr.push(&data),
                ChannelMsg::ExitStatus { exit_status } => exit_code = Some(exit_status),
                ChannelMsg::Close => break,
                _ => {}
            }
        }
        let exit_code = exit_code.unwrap_or(255);
        if exit_code != 0 {
            let mut error = OperatorError::new(
                "EXTERNAL_REMOTE_FAILED",
                "SSH command returned a non-zero exit code",
            )
            .with_kind(ConnectorErrorKind::Terminal);
            error.details.insert("exitCode".into(), json!(exit_code));
            return Err(error);
        }
        Ok(SshRunOutput {
            output: json!({
                "exitCode": exit_code,
                "stdout": String::from_utf8_lossy(&stdout.bytes),
                "stderr": String::from_utf8_lossy(&stderr.bytes),
                "stdoutTruncated": stdout.truncated,
                "stderrTruncated": stderr.truncated
            }),
        })
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "An SFTP transfer keeps the session, endpoints, direction, target policy, identity, transfer state, and deadline explicit so each is checked before any bytes move."
    )]
    pub(crate) async fn sftp(
        session: &mut SshSession,
        source: &str,
        destination: &str,
        direction: &str,
        target: &ValidatedSshTarget,
        profile: &SshProviderProfile,
        identity_name: &str,
        may_start_transfer: bool,
        state: &mut TransferState,
        deadline: Instant,
    ) -> Result<Value, OperatorError> {
        let channel = timeout_at(deadline, session.handle.channel_open_session())
            .await
            .map_err(|_| Self::timeout_error())?
            .map_err(|_| Self::connect_failed())?;
        timeout_at(deadline, channel.request_subsystem(true, "sftp"))
            .await
            .map_err(|_| Self::timeout_error())?
            .map_err(|_| Self::connect_failed())?;
        let sftp = SftpSession::new(channel.into_stream())
            .await
            .map_err(|_| Self::connect_failed())?;
        let transferred = match direction {
            "upload" => {
                Self::upload(
                    &sftp,
                    source,
                    destination,
                    target,
                    profile,
                    identity_name,
                    may_start_transfer,
                    state,
                    deadline,
                )
                .await?
            }
            "download" => {
                Self::download(
                    &sftp,
                    source,
                    destination,
                    target,
                    profile,
                    identity_name,
                    state,
                    deadline,
                )
                .await?
            }
            _ => return Err(Self::policy_denied()),
        };
        Ok(json!({"transferredBytes": transferred}))
    }

    pub(crate) async fn close(session: &SshSession) {
        let _ = session
            .handle
            .disconnect(Disconnect::ByApplication, "operation complete", "")
            .await;
    }

    pub(crate) async fn cleanup_transfer(
        session: &mut SshSession,
        state: &TransferState,
        deadline: Instant,
    ) -> bool {
        if let Some(path) = state.temporary_remote.as_deref() {
            let channel = match timeout_at(deadline, session.handle.channel_open_session()).await {
                Ok(Ok(channel)) => channel,
                _ => return false,
            };
            if timeout_at(deadline, channel.request_subsystem(true, "sftp"))
                .await
                .is_err()
            {
                return false;
            }
            let sftp = match timeout_at(deadline, SftpSession::new(channel.into_stream())).await {
                Ok(Ok(sftp)) => sftp,
                _ => return false,
            };
            if timeout_at(deadline, sftp.remove_file(path)).await.is_err() {
                return false;
            }
            let remains = match timeout_at(deadline, sftp.symlink_metadata(path)).await {
                Ok(Ok(_)) => true,
                Ok(Err(_)) => false,
                Err(_) => return false,
            };
            if remains {
                return false;
            }
        }
        if let Some(path) = state.temporary_local.as_ref()
            && FsRemoveFile(path).await.is_err()
            && FsMetadata(path).await.is_ok()
        {
            return false;
        }
        true
    }

    pub(crate) async fn authorize_egress(
        host: &str,
        port: u16,
        policy_json: &[u8],
    ) -> Result<Vec<SocketAddr>, OperatorError> {
        let policy = serde_json::from_slice::<EgressPolicy>(policy_json)
            .map_err(|_| Self::policy_denied())?;
        let authority = if host.contains(':') {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        };
        let url = Url::parse(&format!("ssh://{authority}/")).map_err(|_| Self::policy_denied())?;
        policy
            .validate_url(&url)
            .map_err(|_| Self::policy_denied())?;
        let host = url.host_str().ok_or_else(Self::policy_denied)?;
        let port = url.port().ok_or_else(Self::policy_denied)?;
        let resolved = if let Ok(address) = host.parse::<IpAddr>() {
            vec![address]
        } else {
            NetLookupHost((host, port))
                .await
                .map_err(|_| Self::connect_failed())?
                .map(|address| address.ip())
                .take(33)
                .collect::<Vec<_>>()
        };
        if resolved.is_empty() || resolved.len() > 32 {
            return Err(Self::connect_failed());
        }
        let mut addresses = Vec::with_capacity(resolved.len());
        for address in resolved {
            policy
                .validate_resolved_address(host, address)
                .map_err(|_| Self::policy_denied())?;
            addresses.push(SocketAddr::new(address, port));
        }
        addresses.sort_unstable();
        addresses.dedup();
        Ok(addresses)
    }

    fn client_config(profile: &SshProviderProfile) -> Result<client::Config, OperatorError> {
        let kex = profile
            .allowed_key_exchanges()
            .iter()
            .map(|value| KexName::try_from(value.as_str()))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| Self::algorithm_unavailable())?;
        let cipher = profile
            .allowed_ciphers()
            .iter()
            .map(|value| CipherName::try_from(value.as_str()))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| Self::algorithm_unavailable())?;
        let mac = profile
            .allowed_macs()
            .iter()
            .map(|value| MacName::try_from(value.as_str()))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| Self::algorithm_unavailable())?;
        if kex.is_empty() || cipher.is_empty() || mac.is_empty() {
            return Err(Self::algorithm_unavailable());
        }
        let mut config = client::Config::default();
        config.preferred.kex = Cow::Owned(kex);
        config.preferred.key = Cow::Owned(vec![
            Algorithm::Ed25519,
            Algorithm::Ecdsa {
                curve: EcdsaCurve::NistP256,
            },
            Algorithm::Ecdsa {
                curve: EcdsaCurve::NistP384,
            },
            Algorithm::Ecdsa {
                curve: EcdsaCurve::NistP521,
            },
        ]);
        config.preferred.host_key_certificates = Cow::Borrowed(&[]);
        config.preferred.cipher = Cow::Owned(cipher);
        config.preferred.mac = Cow::Owned(mac);
        config.preferred.compression = Cow::Borrowed(&[COMPRESSION_NONE]);
        config.inactivity_timeout = Some(Duration::from_secs(30));
        config.channel_buffer_size = 4;
        Ok(config)
    }

    async fn authenticate(
        handle: &mut Handle<PinnedHostKey>,
        username: &str,
        credentials: &SshCredentials,
        deadline: Instant,
    ) -> Result<(), OperatorError> {
        let success = if let Some(password) = credentials.password.as_ref() {
            timeout_at(
                deadline,
                handle.authenticate_password(username, password.as_str()),
            )
            .await
            .map_err(|_| Self::timeout_error())?
            .map(|result| result.success())
            .unwrap_or(false)
        } else if let Some(private_key) = credentials.private_key.as_ref() {
            let key = ssh_keys::decode_secret_key(private_key.as_str(), None)
                .map_err(|_| SshCredentials::auth_failed())?;
            timeout_at(
                deadline,
                handle.authenticate_publickey(
                    username,
                    PrivateKeyWithHashAlg::new(Arc::new(key), None),
                ),
            )
            .await
            .map_err(|_| Self::timeout_error())?
            .map(|result| result.success())
            .unwrap_or(false)
        } else {
            false
        };
        if success {
            Ok(())
        } else {
            Err(SshCredentials::auth_failed())
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "An upload keeps the endpoints, target policy, identity, transfer state, and deadline explicit so each is checked before any bytes move."
    )]
    async fn upload(
        sftp: &SftpSession,
        source: &str,
        destination: &str,
        target: &ValidatedSshTarget,
        profile: &SshProviderProfile,
        identity_name: &str,
        may_start_transfer: bool,
        state: &mut TransferState,
        deadline: Instant,
    ) -> Result<u64, OperatorError> {
        let source = Self::local_source(source, &target.local_roots)?;
        let metadata = FsMetadata(&source)
            .await
            .map_err(|_| Self::policy_denied())?;
        let file_size = metadata.len();
        if !metadata.is_file()
            || file_size > profile.max_file_bytes()
            || file_size > profile.max_transfer_bytes()
        {
            return Err(Self::limit_exceeded());
        }
        let (remote_target, remote_root) =
            Self::remote_destination(destination, &target.remote_roots)?;
        let canonical_root = timeout_at(deadline, sftp.canonicalize(remote_root.as_str()))
            .await
            .map_err(|_| Self::timeout_error())?
            .map_err(|_| Self::policy_denied())?;
        let remote_parent = Self::remote_parent(&remote_target)?;
        let canonical_parent = timeout_at(deadline, sftp.canonicalize(remote_parent.as_str()))
            .await
            .map_err(|_| Self::timeout_error())?
            .map_err(|_| Self::policy_denied())?;
        if !Self::path_is_within(&canonical_parent, &canonical_root) {
            return Err(Self::policy_denied());
        }
        let remote_target = format!(
            "{canonical_parent}/{}",
            Self::remote_file_name(&remote_target)?
        );
        let temporary = format!("{remote_target}.flektor-{identity_name}.tmp");
        state.temporary_remote = Some(temporary.clone());
        if let Some(digest) =
            Self::remote_digest_if_regular(sftp, &remote_target, profile, deadline).await?
        {
            if digest == Self::local_digest(&source, profile.buffer_bytes()).await? {
                state.temporary_remote = None;
                return Ok(file_size);
            }
            return Err(Self::policy_denied());
        }
        let expected_digest = Self::local_digest(&source, profile.buffer_bytes()).await?;
        if let Some(digest) =
            Self::remote_digest_if_regular(sftp, &temporary, profile, deadline).await?
        {
            if digest == expected_digest {
                timeout_at(
                    deadline,
                    sftp.rename(temporary.clone(), remote_target.clone()),
                )
                .await
                .map_err(|_| Self::timeout_error())?
                .map_err(|_| Self::outcome_uncertain())?;
                state.temporary_remote = None;
                return Ok(file_size);
            }
            timeout_at(deadline, sftp.remove_file(temporary.clone()))
                .await
                .map_err(|_| Self::timeout_error())?
                .map_err(|_| Self::outcome_uncertain())?;
        }
        if !may_start_transfer {
            return Err(Self::outcome_uncertain());
        }
        let mut local = FsFile::open(&source)
            .await
            .map_err(|_| Self::policy_denied())?;
        let mut remote = timeout_at(
            deadline,
            sftp.open_with_flags(
                temporary.clone(),
                OpenFlags::CREATE | OpenFlags::EXCLUDE | OpenFlags::WRITE,
            ),
        )
        .await
        .map_err(|_| Self::timeout_error())?
        .map_err(|_| Self::connect_failed())?;
        let mut buffer = vec![0; profile.buffer_bytes()];
        let mut total = 0_u64;
        loop {
            let read = timeout_at(deadline, local.read(&mut buffer))
                .await
                .map_err(|_| Self::timeout_error())?
                .map_err(|_| Self::connect_failed())?;
            if read == 0 {
                break;
            }
            total = total.saturating_add(read as u64);
            if total > profile.max_file_bytes() || total > profile.max_transfer_bytes() {
                return Err(Self::limit_exceeded());
            }
            timeout_at(deadline, remote.write_all(&buffer[..read]))
                .await
                .map_err(|_| Self::timeout_error())?
                .map_err(|_| Self::connect_failed())?;
        }
        timeout_at(deadline, remote.shutdown())
            .await
            .map_err(|_| Self::timeout_error())?
            .map_err(|_| Self::connect_failed())?;
        let staged_digest = Self::remote_digest_if_regular(sftp, &temporary, profile, deadline)
            .await?
            .ok_or_else(Self::outcome_uncertain)?;
        if staged_digest != expected_digest {
            return Err(Self::outcome_uncertain());
        }
        timeout_at(deadline, sftp.rename(temporary.clone(), remote_target))
            .await
            .map_err(|_| Self::timeout_error())?
            .map_err(|_| Self::outcome_uncertain())?;
        state.temporary_remote = None;
        Ok(total)
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "A download keeps the endpoints, target policy, identity, transfer state, and deadline explicit so each is checked before any bytes move."
    )]
    async fn download(
        sftp: &SftpSession,
        source: &str,
        destination: &str,
        target: &ValidatedSshTarget,
        profile: &SshProviderProfile,
        identity_name: &str,
        state: &mut TransferState,
        deadline: Instant,
    ) -> Result<u64, OperatorError> {
        let (remote_source, remote_root) = Self::remote_source(source, &target.remote_roots)?;
        let canonical_root = timeout_at(deadline, sftp.canonicalize(remote_root.as_str()))
            .await
            .map_err(|_| Self::timeout_error())?
            .map_err(|_| Self::policy_denied())?;
        let canonical_source = timeout_at(deadline, sftp.canonicalize(remote_source.as_str()))
            .await
            .map_err(|_| Self::timeout_error())?
            .map_err(|_| Self::policy_denied())?;
        if !Self::path_is_within(&canonical_source, &canonical_root) {
            return Err(Self::policy_denied());
        }
        let remote_metadata = timeout_at(deadline, sftp.symlink_metadata(canonical_source.clone()))
            .await
            .map_err(|_| Self::timeout_error())?
            .map_err(|_| Self::connect_failed())?;
        if remote_metadata.is_symlink() || !remote_metadata.file_type().is_file() {
            return Err(Self::policy_denied());
        }
        let expected_size = remote_metadata.size.unwrap_or(u64::MAX);
        if expected_size > profile.max_file_bytes() || expected_size > profile.max_transfer_bytes()
        {
            return Err(Self::limit_exceeded());
        }
        let destination = Self::local_destination(destination, &target.local_roots)?;
        let parent = destination.parent().ok_or_else(Self::policy_denied)?;
        let name = destination.file_name().ok_or_else(Self::policy_denied)?;
        let temporary = parent.join(format!(
            ".{}.flektor-{identity_name}.tmp",
            name.to_string_lossy()
        ));
        state.temporary_local = Some(temporary.clone());
        if FsSymlinkMetadata(&destination).await.is_ok() {
            return Err(Self::policy_denied());
        }
        let mut remote = timeout_at(deadline, sftp.open(canonical_source))
            .await
            .map_err(|_| Self::timeout_error())?
            .map_err(|_| Self::connect_failed())?;
        let mut local = FsOpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)
            .await
            .map_err(|_| Self::policy_denied())?;
        let mut buffer = vec![0; profile.buffer_bytes()];
        let mut total = 0_u64;
        loop {
            let read = timeout_at(deadline, remote.read(&mut buffer))
                .await
                .map_err(|_| Self::timeout_error())?
                .map_err(|_| Self::connect_failed())?;
            if read == 0 {
                break;
            }
            total = total.saturating_add(read as u64);
            if total > profile.max_file_bytes() || total > profile.max_transfer_bytes() {
                return Err(Self::limit_exceeded());
            }
            timeout_at(deadline, local.write_all(&buffer[..read]))
                .await
                .map_err(|_| Self::timeout_error())?
                .map_err(|_| Self::connect_failed())?;
        }
        timeout_at(deadline, local.sync_all())
            .await
            .map_err(|_| Self::timeout_error())?
            .map_err(|_| Self::connect_failed())?;
        if total != expected_size {
            return Err(Self::outcome_uncertain());
        }
        drop(local);
        FsRename(&temporary, &destination)
            .await
            .map_err(|_| Self::outcome_uncertain())?;
        state.temporary_local = None;
        Ok(total)
    }

    async fn remote_digest_if_regular(
        sftp: &SftpSession,
        path: &str,
        profile: &SshProviderProfile,
        deadline: Instant,
    ) -> Result<Option<String>, OperatorError> {
        let metadata = match timeout_at(deadline, sftp.symlink_metadata(path.to_owned())).await {
            Ok(Ok(metadata)) => metadata,
            Ok(Err(_)) => return Ok(None),
            Err(_) => return Err(Self::timeout_error()),
        };
        if metadata.is_symlink() || !metadata.file_type().is_file() {
            return Err(Self::policy_denied());
        }
        let length = metadata.size.unwrap_or(u64::MAX);
        if length > profile.max_file_bytes() || length > profile.max_transfer_bytes() {
            return Err(Self::limit_exceeded());
        }
        let mut file = timeout_at(deadline, sftp.open(path.to_owned()))
            .await
            .map_err(|_| Self::timeout_error())?
            .map_err(|_| Self::connect_failed())?;
        let mut digest = Sha256::new();
        let mut buffer = vec![0; profile.buffer_bytes()];
        let mut total = 0_u64;
        loop {
            let read = timeout_at(deadline, file.read(&mut buffer))
                .await
                .map_err(|_| Self::timeout_error())?
                .map_err(|_| Self::connect_failed())?;
            if read == 0 {
                break;
            }
            total = total.saturating_add(read as u64);
            if total > profile.max_file_bytes() || total > profile.max_transfer_bytes() {
                return Err(Self::limit_exceeded());
            }
            digest.update(&buffer[..read]);
        }
        if total != length {
            return Err(Self::outcome_uncertain());
        }
        Ok(Some(Self::hex(&digest.finalize())))
    }

    async fn local_digest(path: &Path, buffer_bytes: usize) -> Result<String, OperatorError> {
        let mut file = FsFile::open(path)
            .await
            .map_err(|_| Self::policy_denied())?;
        let mut digest = Sha256::new();
        let mut buffer = vec![0; buffer_bytes];
        loop {
            let read = file
                .read(&mut buffer)
                .await
                .map_err(|_| Self::policy_denied())?;
            if read == 0 {
                break;
            }
            digest.update(&buffer[..read]);
        }
        Ok(Self::hex(&digest.finalize()))
    }

    fn local_source(value: &str, roots: &[PathBuf]) -> Result<PathBuf, OperatorError> {
        let source = PathBufExt::resolve_local(value, roots)?;
        let metadata = fs::symlink_metadata(&source).map_err(|_| Self::policy_denied())?;
        if metadata.file_type().is_symlink() {
            return Err(Self::policy_denied());
        }
        let canonical = fs::canonicalize(&source).map_err(|_| Self::policy_denied())?;
        if !roots.iter().any(|root| canonical.starts_with(root)) {
            return Err(Self::policy_denied());
        }
        Ok(canonical)
    }

    fn local_destination(value: &str, roots: &[PathBuf]) -> Result<PathBuf, OperatorError> {
        let destination = PathBufExt::resolve_local(value, roots)?;
        let parent = destination.parent().ok_or_else(Self::policy_denied)?;
        let canonical_parent = fs::canonicalize(parent).map_err(|_| Self::policy_denied())?;
        if !roots.iter().any(|root| canonical_parent.starts_with(root)) {
            return Err(Self::policy_denied());
        }
        let name = destination.file_name().ok_or_else(Self::policy_denied)?;
        let resolved = canonical_parent.join(name);
        if fs::symlink_metadata(&resolved).is_ok() {
            return Err(Self::policy_denied());
        }
        Ok(resolved)
    }

    fn remote_source(value: &str, roots: &[String]) -> Result<(String, String), OperatorError> {
        Self::remote_path(value, roots)
    }

    fn remote_destination(
        value: &str,
        roots: &[String],
    ) -> Result<(String, String), OperatorError> {
        Self::remote_path(value, roots)
    }

    fn remote_path(value: &str, roots: &[String]) -> Result<(String, String), OperatorError> {
        if value.contains('\0') {
            return Err(Self::policy_denied());
        }
        let path = Path::new(value);
        if path.components().any(|part| part == Component::ParentDir) {
            return Err(Self::policy_denied());
        }
        let candidate = if path.is_absolute() {
            value.to_owned()
        } else {
            let root = roots.first().ok_or_else(Self::policy_denied)?;
            format!("{root}/{value}")
        };
        let normalized = Self::normalize_path(&candidate)?;
        let root = roots
            .iter()
            .find(|root| Self::path_is_within(&normalized, root))
            .cloned()
            .ok_or_else(Self::policy_denied)?;
        Ok((normalized, root))
    }

    fn normalize_path(value: &str) -> Result<String, OperatorError> {
        let path = Path::new(value);
        if !path.is_absolute()
            || path
                .components()
                .any(|part| matches!(part, Component::ParentDir | Component::Prefix(_)))
        {
            return Err(Self::policy_denied());
        }
        let normalized = path.to_string_lossy().into_owned();
        Ok(if normalized.len() > 1 {
            normalized.trim_end_matches('/').to_owned()
        } else {
            normalized
        })
    }

    fn path_is_within(path: &str, root: &str) -> bool {
        path == root
            || path
                .strip_prefix(root)
                .is_some_and(|suffix| suffix.starts_with('/'))
    }

    fn remote_parent(path: &str) -> Result<String, OperatorError> {
        Path::new(path)
            .parent()
            .map(|parent| parent.to_string_lossy().into_owned())
            .ok_or_else(Self::policy_denied)
    }

    fn remote_file_name(path: &str) -> Result<&str, OperatorError> {
        Path::new(path)
            .file_name()
            .and_then(OsStr::to_str)
            .filter(|name| !name.is_empty() && *name != "." && *name != "..")
            .ok_or_else(Self::policy_denied)
    }

    fn connect_failed() -> OperatorError {
        OperatorError::new(CONNECTOR_ERROR, "SSH connection failed")
            .with_kind(ConnectorErrorKind::Transient)
    }

    fn algorithm_unavailable() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_ALGORITHM_UNAVAILABLE",
            "SSH algorithm policy has no compatible negotiation",
        )
        .with_kind(ConnectorErrorKind::Configuration)
    }

    fn timeout_error() -> OperatorError {
        OperatorError::new("EXTERNAL_TIMEOUT", "SSH operation exceeded its deadline")
            .with_kind(ConnectorErrorKind::Timeout)
    }

    fn limit_exceeded() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_LIMIT_EXCEEDED",
            "SSH operation exceeded a Host limit",
        )
        .with_kind(ConnectorErrorKind::Policy)
    }

    fn outcome_uncertain() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_OUTCOME_UNCERTAIN",
            "SSH remote outcome could not be reconciled",
        )
        .with_kind(ConnectorErrorKind::Transient)
    }

    fn policy_denied() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_POLICY_DENIED",
            "SSH request is denied by Host policy",
        )
        .with_kind(ConnectorErrorKind::Policy)
    }

    fn hex(bytes: &[u8]) -> String {
        bytes.iter().map(|byte| format!("{byte:02x}")).collect()
    }
}

impl SshSession {
    pub(crate) async fn close(&self) {
        SshClient::close(self).await;
    }
}

impl TransferState {
    pub(crate) fn new() -> Self {
        Self {
            temporary_remote: None,
            temporary_local: None,
        }
    }
}

impl BoundedOutput {
    fn new(limit: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(limit),
            limit,
            truncated: false,
        }
    }

    fn push(&mut self, chunk: &[u8]) {
        let remaining = self.limit.saturating_sub(self.bytes.len());
        let accepted = remaining.min(chunk.len());
        self.bytes.extend_from_slice(&chunk[..accepted]);
        self.truncated |= accepted < chunk.len();
    }
}

struct CommandLine(String);

impl CommandLine {
    fn from_argv(argv: &[String]) -> Result<Self, OperatorError> {
        if argv.is_empty()
            || argv.len() > 128
            || argv.iter().map(String::len).sum::<usize>() > MAX_COMMAND_BYTES
            || argv.iter().any(|argument| argument.contains('\0'))
        {
            return Err(OperatorError::invalid(
                "SSH argv is outside the allowed bounds",
            ));
        }
        let capacity = argv.iter().map(String::len).sum::<usize>() + argv.len() * 5;
        let mut command = String::with_capacity(capacity);
        for (index, argument) in argv.iter().enumerate() {
            if index != 0 {
                command.push(' ');
            }
            command.push('\'');
            for character in argument.chars() {
                if character == '\'' {
                    command.push_str("'\\''");
                } else {
                    command.push(character);
                }
            }
            command.push('\'');
        }
        Ok(Self(command))
    }

    fn as_str(&self) -> &str {
        &self.0
    }
}

struct PathBufExt;

impl PathBufExt {
    fn resolve_local(value: &str, roots: &[PathBuf]) -> Result<PathBuf, OperatorError> {
        let path = Path::new(value);
        if path.components().any(|part| part == Component::ParentDir) {
            return Err(SshClient::policy_denied());
        }
        if path.is_absolute() {
            return Ok(path.to_path_buf());
        }
        roots
            .first()
            .map(|root| root.join(path))
            .ok_or_else(SshClient::policy_denied)
    }
}

#[cfg(test)]
mod tests {
    use std::env::temp_dir as EnvTempDir;
    use std::path::PathBuf;
    use std::slice::from_ref as SliceFromRef;

    use rand::rng;
    use russh::client::Handler;
    use russh::keys::{Algorithm, EcdsaCurve, HashAlg, PrivateKey, PublicKeyBase64};
    use serde_json::json;

    use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
    use flektor_ssh::SshConfig;

    use super::{
        BoundedOutput, CommandLine, PathBufExt, PinnedHostKey, SshClient, SshCredentials,
        SshProviderProfile,
    };

    struct FixtureSecrets;

    impl SecretHandleResolver for FixtureSecrets {
        fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
            match handle {
                "PASSWORD" => Ok(b"fixture-password".to_vec()),
                "SSH_KEY" => Ok(b"fixture-private-key".to_vec()),
                "INVALID_UTF8" => Ok(vec![0xff]),
                _ => Err(OperatorError::invalid("missing test secret")),
            }
        }
    }

    fn ssh_config(private_key: Option<&str>, password: Option<&str>) -> SshConfig {
        SshConfig {
            host: "server.example".into(),
            port: 22,
            username: "runner".into(),
            known_hosts: String::new(),
            host_key: "SHA256:fixture".into(),
            private_key: private_key.map(str::to_owned),
            password: password.map(str::to_owned),
            argv: Some(vec!["true".into()]),
            source: None,
            destination: None,
            direction: None,
            timeout_ms: 1_000,
        }
    }

    #[test]
    fn ssh_client_advertises_only_supported_non_rsa_host_key_algorithms() {
        // Arrange
        let profile = SshProviderProfile::parse(json!({
            "allowedHosts": [{"host": "server.example", "port": 22}],
            "localRoots": [EnvTempDir()],
            "remoteRoots": ["/srv/flektor"],
            "maxFileBytes": 4096,
            "maxTransferBytes": 4096
        }))
        .expect("valid profile");

        // Act
        let config = SshClient::client_config(&profile).expect("supported algorithms");

        // Assert
        assert_eq!(
            config.preferred.key.as_ref(),
            &vec![
                Algorithm::Ed25519,
                Algorithm::Ecdsa {
                    curve: EcdsaCurve::NistP256,
                },
                Algorithm::Ecdsa {
                    curve: EcdsaCurve::NistP384,
                },
                Algorithm::Ecdsa {
                    curve: EcdsaCurve::NistP521,
                },
            ]
        );
    }

    #[test]
    fn ssh_client_supports_every_algorithm_the_profile_permits() {
        // Arrange
        let profile = SshProviderProfile::parse(json!({
            "allowedHosts": [{"host": "server.example", "port": 22}],
            "localRoots": [EnvTempDir()],
            "remoteRoots": ["/srv/flektor"],
            "allowedKeyExchanges": [
                "curve25519-sha256",
                "curve25519-sha256@libssh.org",
                "mlkem768x25519-sha256",
                "diffie-hellman-group14-sha256",
                "diffie-hellman-group15-sha512",
                "diffie-hellman-group16-sha512",
                "diffie-hellman-group18-sha512"
            ],
            "allowedCiphers": [
                "chacha20-poly1305@openssh.com",
                "aes128-gcm@openssh.com",
                "aes256-gcm@openssh.com",
                "aes128-ctr",
                "aes192-ctr",
                "aes256-ctr"
            ],
            "allowedMacs": [
                "hmac-sha2-256",
                "hmac-sha2-512",
                "hmac-sha2-256-etm@openssh.com",
                "hmac-sha2-512-etm@openssh.com"
            ],
            "maxFileBytes": 4096,
            "maxTransferBytes": 4096
        }))
        .expect("valid profile");

        // Act
        let config = SshClient::client_config(&profile).expect("supported algorithms");

        // Assert
        assert_eq!(config.preferred.kex.len(), 7);
        assert_eq!(config.preferred.cipher.len(), 6);
        assert_eq!(config.preferred.mac.len(), 4);
    }

    #[test]
    fn shell_metacharacters_are_single_quoted_as_literal_arguments() {
        // Arrange
        let argv = vec!["printf".into(), "$(touch /tmp/nope); 'x'".into()];

        // Act
        let command = CommandLine::from_argv(&argv).expect("quoted command");

        // Assert
        assert_eq!(
            command.as_str(),
            "'printf' '$(touch /tmp/nope); '\\''x'\\'''"
        );
    }

    #[test]
    fn output_limits_discard_bytes_after_the_configured_bound() {
        // Arrange
        let mut output = BoundedOutput::new(4);

        // Act
        output.push(b"abc");
        output.push(b"def");

        // Assert
        assert_eq!(output.bytes, b"abcd");
        assert!(output.truncated);
    }

    #[tokio::test]
    async fn matching_known_hosts_entry_and_fingerprint_are_required() {
        // Arrange
        let key = PrivateKey::random(&mut rng(), Algorithm::Ed25519).expect("fixture host key");
        let public = key.public_key();
        let fingerprint = public.fingerprint(HashAlg::Sha256).to_string();
        let known_hosts = format!(
            "server.example {} {} fixture\n",
            public.algorithm().as_str(),
            public.public_key_base64()
        );

        // Act
        let mut pinned =
            PinnedHostKey::new("server.example", 22, &fingerprint, &known_hosts).expect("pin");
        let mut rejected_fingerprint =
            PinnedHostKey::new("server.example", 22, "SHA256:changed", &known_hosts)
                .expect("syntactically valid changed pin");

        // Assert
        assert!(
            pinned
                .check_server_key(&public.clone().into())
                .await
                .expect("trusted key")
        );
        assert!(
            !rejected_fingerprint
                .check_server_key(&public.clone().into())
                .await
                .expect("untrusted key is rejected by policy")
        );
    }

    #[test]
    fn missing_or_mismatched_host_entries_fail_closed() {
        // Arrange
        let key = PrivateKey::random(&mut rng(), Algorithm::Ed25519).expect("fixture host key");
        let public = key.public_key();
        let fingerprint = public.fingerprint(HashAlg::Sha256).to_string();
        let known_hosts = format!(
            "other.example {} {} fixture\n",
            public.algorithm().as_str(),
            public.public_key_base64()
        );

        // Act
        let result = PinnedHostKey::new("server.example", 22, &fingerprint, &known_hosts);

        // Assert
        assert_eq!(
            result.expect_err("host not pinned").code,
            "EXTERNAL_HOST_KEY_MISMATCH"
        );
    }

    #[test]
    fn credentials_require_exactly_one_resolvable_utf8_secret_handle() {
        // Arrange
        let secrets = FixtureSecrets;
        let no_credentials = ssh_config(None, None);
        let both_credentials = ssh_config(Some("@secret.SSH_KEY"), Some("@secret.PASSWORD"));
        let invalid_handle = ssh_config(None, Some("literal-password"));
        let unavailable_secret = ssh_config(None, Some("@secret.MISSING"));
        let invalid_utf8 = ssh_config(None, Some("@secret.INVALID_UTF8"));
        let valid_password = ssh_config(None, Some("@secret.PASSWORD"));

        // Act
        let no_credentials_result = SshCredentials::resolve(&no_credentials, &secrets);
        let both_credentials_result = SshCredentials::resolve(&both_credentials, &secrets);
        let invalid_handle_result = SshCredentials::resolve(&invalid_handle, &secrets);
        let unavailable_secret_result = SshCredentials::resolve(&unavailable_secret, &secrets);
        let invalid_utf8_result = SshCredentials::resolve(&invalid_utf8, &secrets);
        let valid_password_result = SshCredentials::resolve(&valid_password, &secrets);

        // Assert
        for result in [
            no_credentials_result,
            both_credentials_result,
            invalid_handle_result,
            unavailable_secret_result,
            invalid_utf8_result,
        ] {
            let error = match result {
                Ok(_) => panic!("invalid SSH credential selection succeeded"),
                Err(error) => error,
            };
            assert_eq!(error.code, "EXTERNAL_AUTH_FAILED");
        }
        let credentials = valid_password_result.expect("resolved password");
        assert_eq!(
            credentials.password.as_deref().map(String::as_str),
            Some("fixture-password")
        );
        assert!(credentials.private_key.is_none());
    }

    #[test]
    fn host_key_parser_ignores_comments_and_malformed_nonmatching_entries() {
        // Arrange
        let key = PrivateKey::random(&mut rng(), Algorithm::Ed25519).expect("fixture host key");
        let public = key.public_key();
        let fingerprint = public.fingerprint(HashAlg::Sha256).to_string();
        let known_hosts = format!(
            "\n# pinned host\nmalformed\nother.example ssh-ed25519 AAAA\nserver.example {} {} comment\n",
            public.algorithm().as_str(),
            public.public_key_base64()
        );

        // Act
        let result = PinnedHostKey::new("server.example", 22, &fingerprint, &known_hosts);

        // Assert
        assert!(result.is_ok());
    }

    #[test]
    fn host_key_parser_rejects_oversized_malformed_and_unpinned_key_data() {
        // Arrange
        let key = PrivateKey::random(&mut rng(), Algorithm::Ed25519).expect("fixture host key");
        let public = key.public_key();
        let fingerprint = public.fingerprint(HashAlg::Sha256).to_string();
        let matching_entry = format!(
            "server.example {} {}\n",
            public.algorithm().as_str(),
            public.public_key_base64()
        );
        let oversized = "x".repeat(256 * 1024 + 1);
        let excessive_lines = "\n".repeat(4097);
        let bad_key = "server.example ssh-ed25519 not-base64\n";
        let wrong_algorithm = format!("server.example ssh-rsa {}\n", public.public_key_base64());
        let mut too_many_keys = matching_entry.repeat(65);

        // Act
        let oversized_result = PinnedHostKey::new("server.example", 22, &fingerprint, &oversized);
        let excessive_lines_result =
            PinnedHostKey::new("server.example", 22, &fingerprint, &excessive_lines);
        let bad_key_result = PinnedHostKey::new("server.example", 22, &fingerprint, bad_key);
        let wrong_algorithm_result =
            PinnedHostKey::new("server.example", 22, &fingerprint, &wrong_algorithm);
        let empty_fingerprint_result =
            PinnedHostKey::new("server.example", 22, "MD5:invalid", &matching_entry);
        too_many_keys.push_str("# bounded key list\n");
        let too_many_keys_result =
            PinnedHostKey::new("server.example", 22, &fingerprint, &too_many_keys);

        // Assert
        for result in [
            oversized_result,
            excessive_lines_result,
            bad_key_result,
            wrong_algorithm_result,
            empty_fingerprint_result,
            too_many_keys_result,
        ] {
            assert_eq!(
                result.expect_err("invalid host key data").code,
                "EXTERNAL_HOST_KEY_MISMATCH"
            );
        }
    }

    #[test]
    fn credentials_redact_only_string_output_fields() {
        // Arrange
        let config = ssh_config(None, Some("@secret.PASSWORD"));
        let credentials = SshCredentials::resolve(&config, &FixtureSecrets).expect("credentials");
        let mut scalar = json!("not an output object");
        let mut structured = json!({"stdout": "fixture-password", "stderr": 42});

        // Act
        credentials.redact_value(&mut scalar);
        credentials.redact_value(&mut structured);

        // Assert
        assert_eq!(scalar, json!("not an output object"));
        assert_eq!(structured["stdout"], "****************");
        assert_eq!(structured["stderr"], 42);
    }

    #[test]
    fn command_line_rejects_empty_oversized_and_nul_arguments() {
        // Arrange
        let too_many_arguments = vec!["arg".to_owned(); 129];
        let too_many_bytes = vec!["x".repeat(64 * 1024 + 1)];
        let nul_argument = vec!["bad\0argument".to_owned()];

        // Act
        let results = [
            CommandLine::from_argv(&[]),
            CommandLine::from_argv(&too_many_arguments),
            CommandLine::from_argv(&too_many_bytes),
            CommandLine::from_argv(&nul_argument),
        ];

        // Assert
        for result in results {
            assert!(result.is_err());
        }
    }

    #[test]
    fn local_and_remote_paths_stay_within_configured_roots() {
        // Arrange
        let local_root = PathBuf::from("/tmp/ssh-profile");
        let remote_roots = vec!["/srv/ssh".to_owned()];

        // Act
        let local_relative = PathBufExt::resolve_local("folder/file", SliceFromRef(&local_root));
        let local_absolute = PathBufExt::resolve_local("/var/tmp/file", &[]);
        let remote_relative = SshClient::remote_source("folder/file", &remote_roots);
        let remote_absolute = SshClient::remote_destination("/srv/ssh/file", &remote_roots);
        let remote_escape = SshClient::remote_source("../outside", &remote_roots);
        let remote_sibling = SshClient::remote_source("/srv/ssh-private/file", &remote_roots);

        // Assert
        assert_eq!(
            local_relative.expect("relative local path"),
            local_root.join("folder/file")
        );
        assert_eq!(
            local_absolute.expect("absolute local path"),
            PathBuf::from("/var/tmp/file")
        );
        assert_eq!(
            remote_relative.expect("relative remote path"),
            ("/srv/ssh/folder/file".into(), "/srv/ssh".into())
        );
        assert_eq!(
            remote_absolute.expect("absolute remote path"),
            ("/srv/ssh/file".into(), "/srv/ssh".into())
        );
        assert!(remote_escape.is_err());
        assert!(remote_sibling.is_err());
    }
}
