//! Verified executable staging and launch-directory cleanup for sidecars.

use crate::plugin_host::supervisor::{
    PluginSecurityMode, SupervisorError, private_root::PrivateRoot,
};
use sha2::{Digest, Sha256};
use std::fs::{self, DirBuilder, OpenOptions};
use std::io::Result as IoResult;
use std::io::Write;
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use tokio::runtime::Handle as RuntimeHandle;
use tokio::task::spawn_blocking as TaskSpawnBlocking;

pub(super) struct PreparedPluginFiles {
    pub(super) executable: PathBuf,
    pub(super) working_directory: PathBuf,
}

pub(super) struct WorkingDirectoryLease {
    path: Option<PathBuf>,
}

impl WorkingDirectoryLease {
    pub(super) fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    pub(super) fn release(&mut self) {
        self.path = None;
    }
}

impl Drop for WorkingDirectoryLease {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            schedule_directory_cleanup(path);
        }
    }
}

pub(super) fn prepare_plugin_files(
    plugin_id: &str,
    configured_executable: &Path,
    expected_sha256: Option<&str>,
    working_directory_root: &PrivateRoot,
    instance_id: &str,
    allowlist: &[PathBuf],
    security_mode: PluginSecurityMode,
) -> Result<PreparedPluginFiles, SupervisorError> {
    let path = canonical_or_original(configured_executable);
    if !allowlist
        .iter()
        .any(|allowed| allowed == &path || allowed == configured_executable)
    {
        return Err(SupervisorError::NotAllowlisted(
            configured_executable.to_path_buf(),
        ));
    }
    if !path.exists() {
        return Err(SupervisorError::MissingExecutable(path));
    }
    if expected_sha256.is_none() && security_mode == PluginSecurityMode::EnforceSha256 {
        return Err(SupervisorError::InvalidConfig(format!(
            "sha256 digest is required for plugin {plugin_id} in production mode"
        )));
    }

    let working_directory = working_directory_root
        .path()
        .join(format!("flektor-plugin-{plugin_id}-{instance_id}"));
    create_working_directory(&working_directory)?;
    let result = (|| {
        let executable = match expected_sha256 {
            Some(expected) => {
                let bytes = fs::read(&path)?;
                verify_sha256_bytes(&path, &bytes, expected)?;
                // Execute the verified copy in this launch's private directory so the source
                // path cannot be swapped after verification but before process startup.
                let verified = working_directory.join("verified-plugin");
                create_verified_executable(&verified, &bytes)?;
                verified
            }
            None => path,
        };
        Ok(PreparedPluginFiles {
            executable,
            working_directory: working_directory.clone(),
        })
    })();
    if result.is_err() {
        let _ = fs::remove_dir_all(&working_directory);
    }
    result
}

fn create_working_directory(path: &Path) -> IoResult<()> {
    #[cfg(unix)]
    let mut builder = DirBuilder::new();
    #[cfg(not(unix))]
    let builder = DirBuilder::new();
    #[cfg(unix)]
    builder.mode(0o700);
    builder.create(path)
}

fn create_verified_executable(path: &Path, bytes: &[u8]) -> IoResult<()> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    options.mode(0o700);
    let mut file = options.open(path)?;
    file.write_all(bytes)
}

pub(super) async fn cleanup_working_directory(path: PathBuf) {
    let _ = TaskSpawnBlocking(move || {
        let _ = fs::remove_dir_all(path);
    })
    .await;
}

pub(super) fn schedule_directory_cleanup(path: PathBuf) {
    if let Ok(handle) = RuntimeHandle::try_current() {
        handle.spawn_blocking(move || {
            let _ = fs::remove_dir_all(path);
        });
    } else {
        let _ = fs::remove_dir_all(path);
    }
}

fn canonical_or_original(path: &Path) -> PathBuf {
    path.canonicalize().unwrap_or_else(|_| path.to_path_buf())
}

pub(super) fn valid_environment_name(name: &str) -> bool {
    !name.trim().is_empty()
        && !name
            .chars()
            .any(|character| matches!(character, '=' | '\0'))
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
}

pub(super) fn valid_plugin_id(id: &str) -> bool {
    !id.trim().is_empty()
        && id != "."
        && id != ".."
        && !id.contains(['/', '\\'])
        && id
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

pub(super) fn looks_sensitive(name: &str) -> bool {
    let name = name.to_ascii_lowercase();
    [
        "secret",
        "token",
        "password",
        "credential",
        "authorization",
        "api_key",
    ]
    .iter()
    .any(|needle| name.contains(needle))
}

fn verify_sha256_bytes(path: &Path, bytes: &[u8], expected: &str) -> Result<(), SupervisorError> {
    let expected = expected
        .trim()
        .strip_prefix("sha256:")
        .unwrap_or(expected.trim());
    if expected.len() != 64
        || !expected
            .chars()
            .all(|character| character.is_ascii_hexdigit())
    {
        return Err(SupervisorError::InvalidConfig(
            "plugin sha256 must be sha256:<64 hexadecimal characters>".into(),
        ));
    }
    let actual = hex::encode(Sha256::digest(bytes));
    if !actual.eq_ignore_ascii_case(expected) {
        return Err(SupervisorError::ChecksumMismatch {
            path: path.to_path_buf(),
            expected: expected.into(),
            actual,
        });
    }
    Ok(())
}
