#[cfg(unix)]
use std::fs;
#[cfg(unix)]
use std::os::unix::fs::FileTypeExt;
#[cfg(unix)]
use std::path::Component;
#[cfg(unix)]
use std::path::Path;
use std::path::PathBuf;

use flektor_docker::DockerConfig;
#[cfg(unix)]
use flektor_docker::DockerNetworkMode;
use flektor_plugin_sdk::{ConnectorErrorKind, OperatorError};
use serde::Deserialize;
use serde_json::Value;

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct ProfileDocument {
    allowed_daemon_sockets: Vec<PathBuf>,
    #[serde(default)]
    allowed_mount_sources: Vec<PathBuf>,
    #[serde(default)]
    allow_network: bool,
    #[serde(default)]
    allow_writable_mounts: bool,
    max_memory_bytes: u64,
    max_cpu_nano_cpus: u64,
    max_pids: u32,
    max_writable_bytes: u64,
    #[serde(default = "default_max_concurrent")]
    max_concurrent: u32,
}

const fn default_max_concurrent() -> u32 {
    1
}

#[derive(Clone, Debug)]
pub(crate) struct DockerProviderProfile {
    daemon_sockets: Vec<PathBuf>,
    mount_sources: Vec<PathBuf>,
    allow_network: bool,
    allow_writable_mounts: bool,
    max_memory_bytes: u64,
    max_cpu_nano_cpus: u64,
    max_pids: u32,
    max_writable_bytes: u64,
    max_concurrent: u32,
}

#[cfg(unix)]
#[derive(Debug)]
pub(crate) struct ValidatedDockerAccess {
    pub(crate) daemon_socket: PathBuf,
    pub(crate) mount_sources: Vec<PathBuf>,
}

impl DockerProviderProfile {
    #[cfg(unix)]
    pub(crate) fn parse(value: Value) -> Result<Self, OperatorError> {
        let document: ProfileDocument = serde_json::from_value(value).map_err(|_| {
            OperatorError::new(
                "EXTERNAL_POLICY_DENIED",
                "Docker provider profile is invalid",
            )
        })?;
        if document.allowed_daemon_sockets.is_empty()
            || document.allowed_daemon_sockets.len() > 16
            || document.allowed_mount_sources.len() > 64
            || document.max_memory_bytes == 0
            || document.max_cpu_nano_cpus == 0
            || document.max_pids == 0
            || document.max_writable_bytes == 0
            || document.max_concurrent == 0
            || document.max_concurrent > 256
        {
            return Err(Self::policy_denied());
        }
        let daemon_sockets = document
            .allowed_daemon_sockets
            .iter()
            .map(|path| Self::canonical_socket(path))
            .collect::<Result<Vec<_>, _>>()?;
        let mut unique_sockets = daemon_sockets.clone();
        unique_sockets.sort();
        unique_sockets.dedup();
        if unique_sockets.len() != daemon_sockets.len() {
            return Err(Self::policy_denied());
        }
        let mount_sources = document
            .allowed_mount_sources
            .iter()
            .map(|path| Self::canonical_mount_source(path))
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            daemon_sockets,
            mount_sources,
            allow_network: document.allow_network,
            allow_writable_mounts: document.allow_writable_mounts,
            max_memory_bytes: document.max_memory_bytes,
            max_cpu_nano_cpus: document.max_cpu_nano_cpus,
            max_pids: document.max_pids,
            max_writable_bytes: document.max_writable_bytes,
            max_concurrent: document.max_concurrent,
        })
    }

    #[cfg(not(unix))]
    pub(crate) fn parse(_value: Value) -> Result<Self, OperatorError> {
        Err(OperatorError::new(
            "EXTERNAL_CAPABILITY_UNAVAILABLE",
            "Docker Engine API over Unix sockets is unsupported on this platform",
        ))
    }

    pub(crate) fn max_concurrent(&self) -> u32 {
        self.max_concurrent
    }

    pub(crate) fn allows_network(&self) -> bool {
        self.allow_network
    }

    #[cfg(unix)]
    pub(crate) fn validate_config(
        &self,
        config: &DockerConfig,
        hermetic: bool,
    ) -> Result<ValidatedDockerAccess, OperatorError> {
        config.validate()?;
        let socket = config
            .daemon_socket
            .as_deref()
            .map(Path::new)
            .ok_or_else(Self::policy_denied)?;
        let canonical_socket = Self::canonical_socket(socket)?;
        if !self.daemon_sockets.contains(&canonical_socket) {
            return Err(Self::policy_denied());
        }
        if config.memory_bytes > self.max_memory_bytes
            || config.cpu_nano_cpus > self.max_cpu_nano_cpus
            || config.pids_limit > self.max_pids
            || config.writable_bytes > self.max_writable_bytes
        {
            return Err(OperatorError::new(
                "EXTERNAL_LIMIT_EXCEEDED",
                "Docker resource request exceeds the Host profile ceilings",
            ));
        }
        if config.network_mode == DockerNetworkMode::Bridge && (!self.allow_network || hermetic) {
            return Err(Self::policy_denied());
        }
        let mut targets = Vec::with_capacity(config.mounts.len());
        let mut mount_sources = Vec::with_capacity(config.mounts.len());
        for mount in &config.mounts {
            let source = Path::new(&mount.source);
            let canonical_source = fs::canonicalize(source).map_err(|_| Self::policy_denied())?;
            let metadata = fs::metadata(&canonical_source).map_err(|_| Self::policy_denied())?;
            if metadata.file_type().is_socket()
                || !self
                    .mount_sources
                    .iter()
                    .any(|root| canonical_source.starts_with(root))
                || (!mount.read_only && !self.allow_writable_mounts)
            {
                return Err(Self::policy_denied());
            }
            let target = Self::validate_mount_target(&mount.target)?;
            if targets.iter().any(|previous| previous == &target) {
                return Err(Self::policy_denied());
            }
            targets.push(target);
            mount_sources.push(canonical_source);
        }
        Ok(ValidatedDockerAccess {
            daemon_socket: canonical_socket,
            mount_sources,
        })
    }

    #[cfg(not(unix))]
    pub(crate) fn validate_config(
        &self,
        _config: &DockerConfig,
        _hermetic: bool,
    ) -> Result<PathBuf, OperatorError> {
        Err(OperatorError::new(
            "EXTERNAL_CAPABILITY_UNAVAILABLE",
            "Docker Engine API over Unix sockets is unsupported on this platform",
        ))
    }

    #[cfg(unix)]
    fn canonical_socket(path: &Path) -> Result<PathBuf, OperatorError> {
        if !path.is_absolute() || path.components().any(|part| part == Component::ParentDir) {
            return Err(Self::policy_denied());
        }
        let path = fs::canonicalize(path).map_err(|_| Self::policy_denied())?;
        let metadata = fs::symlink_metadata(&path).map_err(|_| Self::policy_denied())?;
        if !metadata.file_type().is_socket() {
            return Err(Self::policy_denied());
        }
        Ok(path)
    }

    #[cfg(unix)]
    fn canonical_mount_source(path: &Path) -> Result<PathBuf, OperatorError> {
        if !path.is_absolute()
            || path.components().any(|part| part == Component::ParentDir)
            || Self::is_host_system_path(path)
        {
            return Err(Self::policy_denied());
        }
        let path = fs::canonicalize(path).map_err(|_| Self::policy_denied())?;
        let metadata = fs::symlink_metadata(&path).map_err(|_| Self::policy_denied())?;
        if metadata.file_type().is_socket() || Self::is_host_system_path(&path) {
            return Err(Self::policy_denied());
        }
        Ok(path)
    }

    #[cfg(unix)]
    fn validate_mount_target(value: &str) -> Result<PathBuf, OperatorError> {
        let path = Path::new(value);
        if !path.is_absolute()
            || path.components().any(|part| part == Component::ParentDir)
            || Self::is_container_system_path(path)
        {
            return Err(Self::policy_denied());
        }
        Ok(path.to_path_buf())
    }

    #[cfg(unix)]
    fn is_host_system_path(path: &Path) -> bool {
        path == Path::new("/")
            || [
                "/etc",
                "/proc",
                "/sys",
                "/dev",
                "/run",
                "/var/run",
                "/boot",
                "/root",
                "/usr",
                "/bin",
                "/sbin",
                "/lib",
                "/lib64",
                "/var/lib/docker",
                "/var/lib/containerd",
            ]
            .into_iter()
            .any(|root| path == Path::new(root) || path.starts_with(root))
    }

    #[cfg(unix)]
    fn is_container_system_path(path: &Path) -> bool {
        path == Path::new("/")
            || [
                "/etc",
                "/proc",
                "/sys",
                "/dev",
                "/run",
                "/var/run",
                "/boot",
                "/root",
                "/usr",
                "/bin",
                "/sbin",
                "/lib",
                "/lib64",
                "/var/lib/docker",
                "/var/lib/containerd",
            ]
            .into_iter()
            .any(|root| path == Path::new(root) || path.starts_with(root))
    }

    fn policy_denied() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_POLICY_DENIED",
            "Docker request is outside the Host provider profile",
        )
        .with_kind(ConnectorErrorKind::Policy)
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::DockerProviderProfile;
    use flektor_docker::{DockerConfig, DockerMount, DockerNetworkMode, PullPolicy};
    use serde_json::json;
    use std::collections::BTreeMap;
    use std::fs;
    use std::os::unix::fs::symlink;
    use std::os::unix::net::UnixListener;

    #[expect(
        clippy::expect_used,
        reason = "The Docker profile fixture must create a valid socket and profile before assertions run."
    )]
    fn fixture() -> (DockerProviderProfile, DockerConfig, tempfile::TempDir) {
        let directory = tempfile::tempdir().expect("Docker profile fixture");
        let socket = directory.path().join("daemon.sock");
        let _listener = UnixListener::bind(&socket).expect("Docker socket fixture");
        let mounts = directory.path().join("mounts");
        fs::create_dir(&mounts).expect("mount root");
        let profile = DockerProviderProfile::parse(json!({
            "allowedDaemonSockets": [socket],
            "allowedMountSources": [mounts],
            "maxMemoryBytes": 1048576,
            "maxCpuNanoCpus": 1000000000,
            "maxPids": 64,
            "maxWritableBytes": 1048576
        }))
        .expect("provider profile");
        let config = DockerConfig {
            image: "alpine@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                .into(),
            args: Vec::new(),
            command: vec!["true".into()],
            environment: BTreeMap::new(),
            secret_environment: BTreeMap::new(),
            pull_policy: PullPolicy::Never,
            daemon_socket: Some(socket.to_string_lossy().into_owned()),
            memory_bytes: 512 * 1024,
            cpu_nano_cpus: 500_000_000,
            pids_limit: 16,
            writable_bytes: 512 * 1024,
            mounts: Vec::new(),
            network_mode: DockerNetworkMode::None,
            timeout_ms: 1000,
            max_output_bytes: 128,
        };
        (profile, config, directory)
    }

    #[test]
    fn profile_rejects_a_daemon_socket_outside_the_allowlist() {
        // Arrange
        let (profile, mut config, directory) = fixture();
        let other = directory.path().join("other.sock");
        let _listener = UnixListener::bind(&other).expect("other socket fixture");
        config.daemon_socket = Some(other.to_string_lossy().into_owned());

        // Act
        let result = profile.validate_config(&config, false);

        // Assert
        assert_eq!(
            result.expect_err("socket is not granted").code,
            "EXTERNAL_POLICY_DENIED"
        );
    }

    #[test]
    fn profile_denies_bridge_network_for_hermetic_invocations() {
        // Arrange
        let (mut profile, mut config, _directory) = fixture();
        config.network_mode = DockerNetworkMode::Bridge;
        profile.allow_network = true;

        // Act
        let result = profile.validate_config(&config, true);

        // Assert
        assert_eq!(
            result.expect_err("hermetic network is denied").code,
            "EXTERNAL_POLICY_DENIED"
        );
    }

    #[test]
    fn profile_rejects_system_mounts_and_duplicate_targets() {
        // Arrange
        let (profile, mut config, directory) = fixture();
        let source = directory.path().join("mounts").join("nested");
        fs::create_dir(&source).expect("nested mount source");
        config.mounts = vec![
            DockerMount {
                source: source.to_string_lossy().into_owned(),
                target: "/workspace".into(),
                read_only: true,
            },
            DockerMount {
                source: source.to_string_lossy().into_owned(),
                target: "/workspace".into(),
                read_only: true,
            },
        ];
        let system = DockerMount {
            source: source.to_string_lossy().into_owned(),
            target: "/etc".into(),
            read_only: true,
        };

        // Act
        let duplicate = profile.validate_config(&config, false);
        config.mounts = vec![system];
        let system_path = profile.validate_config(&config, false);

        // Assert
        assert_eq!(
            duplicate.expect_err("targets are unique").code,
            "EXTERNAL_POLICY_DENIED"
        );
        assert_eq!(
            system_path.expect_err("system target is denied").code,
            "EXTERNAL_POLICY_DENIED"
        );
    }

    #[test]
    fn profile_rejects_mount_sources_that_escape_the_allowlist_through_symlinks() {
        // Arrange
        let (profile, mut config, directory) = fixture();
        let allowed_root = directory.path().join("mounts");
        let outside_source = directory.path().join("outside");
        fs::write(&outside_source, b"outside").expect("outside source");
        let escaping_link = allowed_root.join("escape");
        symlink(&outside_source, &escaping_link).expect("escaping symlink");
        config.mounts = vec![DockerMount {
            source: escaping_link.to_string_lossy().into_owned(),
            target: "/workspace".into(),
            read_only: true,
        }];

        // Act
        let result = profile.validate_config(&config, false);

        // Assert
        assert_eq!(
            result
                .expect_err("canonical source escapes the allowlist")
                .code,
            "EXTERNAL_POLICY_DENIED"
        );
    }

    #[test]
    fn profile_rejects_mounting_a_daemon_socket() {
        // Arrange
        let (profile, mut config, directory) = fixture();
        let socket_path = directory.path().join("mounts/daemon.sock");
        let _listener = UnixListener::bind(&socket_path).expect("mount socket fixture");
        config.mounts = vec![DockerMount {
            source: socket_path.to_string_lossy().into_owned(),
            target: "/workspace/docker.sock".into(),
            read_only: true,
        }];

        // Act
        let result = profile.validate_config(&config, false);

        // Assert
        assert_eq!(
            result.expect_err("daemon socket mounts are denied").code,
            "EXTERNAL_POLICY_DENIED"
        );
    }

    #[test]
    fn profile_caps_external_execution_concurrency() {
        // Arrange
        let (profile, _, directory) = fixture();
        let socket = directory.path().join("daemon.sock");

        // Act
        let configured = DockerProviderProfile::parse(json!({
            "allowedDaemonSockets": [socket],
            "maxMemoryBytes": 1048576,
            "maxCpuNanoCpus": 1000000000,
            "maxPids": 64,
            "maxWritableBytes": 1048576,
            "maxConcurrent": 257
        }));

        // Assert
        assert_eq!(
            configured.expect_err("concurrency is capped").code,
            "EXTERNAL_POLICY_DENIED"
        );
        assert_eq!(profile.max_concurrent(), 1);
    }
}
