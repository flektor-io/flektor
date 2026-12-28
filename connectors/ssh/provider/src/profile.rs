use std::collections::BTreeSet;
use std::fs;
use std::net::IpAddr;
use std::path::{Component, Path, PathBuf};

use flektor_plugin_sdk::{ConnectorErrorKind, OperatorError};
use serde::Deserialize;
use serde_json::Value;

const MAX_HOSTS: usize = 64;
const MAX_LOCAL_ROOTS: usize = 32;
const MAX_REMOTE_ROOTS: usize = 32;
const MIN_BUFFER_BYTES: usize = 4096;
const MAX_BUFFER_BYTES: usize = 1024 * 1024;
const MAX_TRANSFER_BYTES: u64 = 2 * 1024 * 1024 * 1024;

#[derive(Clone, Debug, Deserialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct HostGrant {
    host: String,
    port: u16,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct ProfileDocument {
    allowed_hosts: Vec<HostGrant>,
    local_roots: Vec<PathBuf>,
    remote_roots: Vec<String>,
    #[serde(default = "default_key_exchanges")]
    allowed_key_exchanges: Vec<String>,
    #[serde(default = "default_ciphers")]
    allowed_ciphers: Vec<String>,
    #[serde(default = "default_macs")]
    allowed_macs: Vec<String>,
    max_file_bytes: u64,
    max_transfer_bytes: u64,
    #[serde(default = "default_buffer_bytes")]
    buffer_bytes: usize,
    #[serde(default = "default_max_output_bytes")]
    max_stdout_bytes: usize,
    #[serde(default = "default_max_output_bytes")]
    max_stderr_bytes: usize,
    #[serde(default = "default_max_timeout_ms")]
    max_timeout_ms: u64,
    #[serde(default = "default_max_concurrent")]
    max_concurrent: u32,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) struct SshHostPort {
    host: String,
    port: u16,
}

impl SshHostPort {
    fn new(value: &HostGrant) -> Result<Self, OperatorError> {
        let host = value.host.trim().trim_end_matches('.').to_ascii_lowercase();
        if value.port == 0 || !Self::valid_host(&host) {
            return Err(SshProviderProfile::policy_denied());
        }
        let host = match host.parse::<IpAddr>() {
            Ok(address) => address.to_string(),
            Err(_) => host,
        };
        Ok(Self {
            host,
            port: value.port,
        })
    }

    fn valid_host(host: &str) -> bool {
        if host.is_empty() || host.len() > 253 || host.contains('\0') {
            return false;
        }
        if host.parse::<IpAddr>().is_ok() {
            return true;
        }
        host.split('.').all(|label| {
            !label.is_empty()
                && label.len() <= 63
                && label
                    .as_bytes()
                    .first()
                    .is_some_and(u8::is_ascii_alphanumeric)
                && label
                    .as_bytes()
                    .last()
                    .is_some_and(u8::is_ascii_alphanumeric)
                && label
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        })
    }

    pub(crate) fn allows(&self, host: &str, port: u16) -> bool {
        self.host == host.trim().trim_end_matches('.').to_ascii_lowercase() && self.port == port
    }
}

#[derive(Clone, Debug)]
pub(crate) struct SshProviderProfile {
    hosts: BTreeSet<SshHostPort>,
    local_roots: Vec<PathBuf>,
    remote_roots: Vec<String>,
    allowed_key_exchanges: Vec<String>,
    allowed_ciphers: Vec<String>,
    allowed_macs: Vec<String>,
    max_file_bytes: u64,
    max_transfer_bytes: u64,
    buffer_bytes: usize,
    max_stdout_bytes: usize,
    max_stderr_bytes: usize,
    max_timeout_ms: u64,
    max_concurrent: u32,
}

pub(crate) struct ValidatedSshTarget {
    pub(crate) local_roots: Vec<PathBuf>,
    pub(crate) remote_roots: Vec<String>,
}

impl SshProviderProfile {
    pub(crate) fn parse(value: Value) -> Result<Self, OperatorError> {
        let document: ProfileDocument =
            serde_json::from_value(value).map_err(|_| Self::policy_denied())?;
        if document.allowed_hosts.is_empty()
            || document.allowed_hosts.len() > MAX_HOSTS
            || document.local_roots.is_empty()
            || document.local_roots.len() > MAX_LOCAL_ROOTS
            || document.remote_roots.is_empty()
            || document.remote_roots.len() > MAX_REMOTE_ROOTS
            || document.max_file_bytes == 0
            || document.max_transfer_bytes == 0
            || document.max_file_bytes > document.max_transfer_bytes
            || document.max_transfer_bytes > MAX_TRANSFER_BYTES
            || !(MIN_BUFFER_BYTES..=MAX_BUFFER_BYTES).contains(&document.buffer_bytes)
            || document.max_stdout_bytes == 0
            || document.max_stderr_bytes == 0
            || document.max_stdout_bytes > MAX_BUFFER_BYTES
            || document.max_stderr_bytes > MAX_BUFFER_BYTES
            || document.max_timeout_ms == 0
            || document.max_concurrent == 0
            || document.max_concurrent > 256
        {
            return Err(Self::policy_denied());
        }

        let hosts = document
            .allowed_hosts
            .into_iter()
            .map(|value| SshHostPort::new(&value))
            .collect::<Result<BTreeSet<_>, _>>()?;
        if hosts.is_empty() || hosts.len() > MAX_HOSTS {
            return Err(Self::policy_denied());
        }
        let local_roots = document
            .local_roots
            .iter()
            .map(|root| Self::canonical_local_root(root))
            .collect::<Result<BTreeSet<_>, _>>()?
            .into_iter()
            .collect::<Vec<_>>();
        let remote_roots = document
            .remote_roots
            .iter()
            .map(|root| Self::normalize_remote_root(root))
            .collect::<Result<BTreeSet<_>, _>>()?
            .into_iter()
            .collect::<Vec<_>>();
        let allowed_key_exchanges = Self::validate_algorithms(
            document.allowed_key_exchanges,
            &[
                "curve25519-sha256",
                "curve25519-sha256@libssh.org",
                "mlkem768x25519-sha256",
                "diffie-hellman-group14-sha256",
                "diffie-hellman-group15-sha512",
                "diffie-hellman-group16-sha512",
                "diffie-hellman-group18-sha512",
            ],
        )?;
        let allowed_ciphers = Self::validate_algorithms(
            document.allowed_ciphers,
            &[
                "chacha20-poly1305@openssh.com",
                "aes128-gcm@openssh.com",
                "aes256-gcm@openssh.com",
                "aes128-ctr",
                "aes192-ctr",
                "aes256-ctr",
            ],
        )?;
        let allowed_macs = Self::validate_algorithms(
            document.allowed_macs,
            &[
                "hmac-sha2-256",
                "hmac-sha2-512",
                "hmac-sha2-256-etm@openssh.com",
                "hmac-sha2-512-etm@openssh.com",
            ],
        )?;

        Ok(Self {
            hosts,
            local_roots,
            remote_roots,
            allowed_key_exchanges,
            allowed_ciphers,
            allowed_macs,
            max_file_bytes: document.max_file_bytes,
            max_transfer_bytes: document.max_transfer_bytes,
            buffer_bytes: document.buffer_bytes,
            max_stdout_bytes: document.max_stdout_bytes,
            max_stderr_bytes: document.max_stderr_bytes,
            max_timeout_ms: document.max_timeout_ms,
            max_concurrent: document.max_concurrent,
        })
    }

    pub(crate) fn allows_host(&self, host: &str, port: u16) -> bool {
        self.hosts.iter().any(|grant| grant.allows(host, port))
    }

    pub(crate) fn validate_target(
        &self,
        host: &str,
        port: u16,
        timeout_ms: u64,
    ) -> Result<ValidatedSshTarget, OperatorError> {
        if !self.allows_host(host, port) {
            return Err(Self::policy_denied());
        }
        if timeout_ms > self.max_timeout_ms {
            return Err(OperatorError::new(
                "EXTERNAL_LIMIT_EXCEEDED",
                "SSH timeout exceeds the Host profile ceiling",
            ));
        }
        Ok(ValidatedSshTarget {
            local_roots: self.local_roots.clone(),
            remote_roots: self.remote_roots.clone(),
        })
    }

    pub(crate) fn allowed_key_exchanges(&self) -> &[String] {
        &self.allowed_key_exchanges
    }

    pub(crate) fn allowed_ciphers(&self) -> &[String] {
        &self.allowed_ciphers
    }

    pub(crate) fn allowed_macs(&self) -> &[String] {
        &self.allowed_macs
    }

    pub(crate) fn max_file_bytes(&self) -> u64 {
        self.max_file_bytes
    }

    pub(crate) fn max_transfer_bytes(&self) -> u64 {
        self.max_transfer_bytes
    }

    pub(crate) fn buffer_bytes(&self) -> usize {
        self.buffer_bytes
    }

    pub(crate) fn max_stdout_bytes(&self) -> usize {
        self.max_stdout_bytes
    }

    pub(crate) fn max_stderr_bytes(&self) -> usize {
        self.max_stderr_bytes
    }

    pub(crate) fn max_concurrent(&self) -> u32 {
        self.max_concurrent
    }

    fn validate_algorithms(
        values: Vec<String>,
        allowed: &[&str],
    ) -> Result<Vec<String>, OperatorError> {
        if values.is_empty() || values.len() > allowed.len() {
            return Err(Self::policy_denied());
        }
        let mut result = Vec::with_capacity(values.len());
        for value in values {
            if !allowed.contains(&value.as_str()) || result.iter().any(|item| item == &value) {
                return Err(Self::policy_denied());
            }
            result.push(value);
        }
        Ok(result)
    }

    fn canonical_local_root(root: &Path) -> Result<PathBuf, OperatorError> {
        if !root.is_absolute() || root.components().any(|part| part == Component::ParentDir) {
            return Err(Self::policy_denied());
        }
        let canonical = fs::canonicalize(root).map_err(|_| Self::policy_denied())?;
        if !canonical.is_dir() {
            return Err(Self::policy_denied());
        }
        Ok(canonical)
    }

    fn normalize_remote_root(root: &str) -> Result<String, OperatorError> {
        let path = Path::new(root);
        if !path.is_absolute()
            || path.components().any(|part| {
                matches!(
                    part,
                    Component::ParentDir | Component::CurDir | Component::Prefix(_)
                )
            })
            || root.contains('\0')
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

    fn policy_denied() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_POLICY_DENIED",
            "SSH request is denied by the Host profile",
        )
        .with_kind(ConnectorErrorKind::Policy)
    }
}

fn default_key_exchanges() -> Vec<String> {
    vec![
        "curve25519-sha256".into(),
        "curve25519-sha256@libssh.org".into(),
        "diffie-hellman-group14-sha256".into(),
    ]
}

fn default_ciphers() -> Vec<String> {
    vec![
        "chacha20-poly1305@openssh.com".into(),
        "aes256-gcm@openssh.com".into(),
        "aes256-ctr".into(),
    ]
}

fn default_macs() -> Vec<String> {
    vec![
        "hmac-sha2-256-etm@openssh.com".into(),
        "hmac-sha2-512-etm@openssh.com".into(),
        "hmac-sha2-256".into(),
        "hmac-sha2-512".into(),
    ]
}

const fn default_buffer_bytes() -> usize {
    64 * 1024
}

const fn default_max_output_bytes() -> usize {
    1024 * 1024
}

const fn default_max_timeout_ms() -> u64 {
    300_000
}

const fn default_max_concurrent() -> u32 {
    1
}

#[cfg(test)]
mod tests {
    use std::fs;

    use serde_json::json;
    use tempfile::tempdir;

    use super::SshProviderProfile;

    fn profile(local_root: &str) -> serde_json::Value {
        json!({
            "allowedHosts": [{"host": "server.example", "port": 22}],
            "localRoots": [local_root],
            "remoteRoots": ["/srv/ssh"],
            "maxFileBytes": 1048576,
            "maxTransferBytes": 2097152
        })
    }

    #[test]
    fn profile_rejects_weak_algorithms() {
        // Arrange
        let directory = tempdir().expect("local root fixture");
        let mut value = profile(directory.path().to_str().expect("root path"));
        value["allowedMacs"] = json!(["hmac-sha1"]);

        // Act
        let result = SshProviderProfile::parse(value);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn profile_rejects_parent_components_in_remote_roots() {
        // Arrange
        let directory = tempdir().expect("local root fixture");
        let mut value = profile(directory.path().to_str().expect("root path"));
        value["remoteRoots"] = json!(["/srv/ssh/../outside"]);

        // Act
        let result = SshProviderProfile::parse(value);

        // Assert
        assert!(result.is_err());
    }

    #[test]
    fn profile_rejects_invalid_host_names_and_unknown_bypass_fields() {
        // Arrange
        let directory = tempdir().expect("local root fixture");
        let mut invalid_host = profile(directory.path().to_str().expect("root path"));
        invalid_host["allowedHosts"] = json!([{"host": "ssh *.example", "port": 22}]);
        let mut bypass = profile(directory.path().to_str().expect("root path"));
        bypass["insecureSkipHostKey"] = json!(true);

        // Act
        let invalid_host_result = SshProviderProfile::parse(invalid_host);
        let bypass_result = SshProviderProfile::parse(bypass);

        // Assert
        assert!(invalid_host_result.is_err());
        assert!(bypass_result.is_err());
    }

    #[test]
    fn profile_canonicalizes_local_roots_and_matches_host_port_exactly() {
        // Arrange
        let directory = tempdir().expect("local root fixture");
        fs::create_dir_all(directory.path()).expect("root exists");
        let value = profile(directory.path().to_str().expect("root path"));

        // Act
        let parsed = SshProviderProfile::parse(value).expect("valid profile");
        let allowed = parsed.allows_host("SERVER.EXAMPLE.", 22);
        let rejected_port = parsed.allows_host("server.example", 2222);

        // Assert
        assert!(allowed);
        assert!(!rejected_port);
    }
}
