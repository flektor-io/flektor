use crate::plugin_manager::manager::{PluginError, PluginPackageManifest};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

pub(super) struct StagingDirectory {
    path: Option<PathBuf>,
}

impl StagingDirectory {
    pub(super) fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: staging directory is active."
    )]
    pub(super) fn path(&self) -> &Path {
        self.path.as_deref().expect("staging directory is active")
    }

    pub(super) fn disarm(&mut self) {
        self.path = None;
    }
}

impl Drop for StagingDirectory {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            let _ = fs::remove_dir_all(path);
        }
    }
}

pub(super) fn verify_manifest_files(
    manifest: &PluginPackageManifest,
    files: &BTreeMap<String, Vec<u8>>,
    max_files: usize,
    max_unpacked_bytes: u64,
) -> Result<(), PluginError> {
    if files.len() > max_files {
        return Err(PluginError::Invalid(
            "package contains too many files".into(),
        ));
    }
    let total = files.values().map(|bytes| bytes.len() as u64).sum::<u64>();
    if total > max_unpacked_bytes {
        return Err(PluginError::Invalid(
            "package exceeds unpacked size limit".into(),
        ));
    }
    if files.len() != manifest.files.len() {
        return Err(PluginError::Invalid(
            "package files do not match the manifest exactly".into(),
        ));
    }
    for (path, bytes) in files {
        let expected = manifest
            .files
            .get(path)
            .ok_or_else(|| PluginError::Invalid(format!("file is absent from manifest: {path}")))?;
        let actual = format!("sha256:{}", hex::encode(Sha256::digest(bytes)));
        if expected != &actual {
            return Err(PluginError::Invalid(format!(
                "file digest mismatch: {path}"
            )));
        }
    }
    Ok(())
}

pub(super) fn stage_files(
    staging: &Path,
    files: &BTreeMap<String, Vec<u8>>,
) -> Result<(), PluginError> {
    for (path, bytes) in files {
        let target = staging.join(path);
        if let Some(parent) = target.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(target, bytes)?;
    }
    Ok(())
}

pub(super) fn activate_atomically(
    staging: &StagingDirectory,
    destination: &Path,
    backup: &Path,
    had_previous: bool,
) -> Result<(), PluginError> {
    if let Err(error) = fs::rename(staging.path(), destination) {
        if had_previous && let Err(restore) = fs::rename(backup, destination) {
            return Err(PluginError::Invalid(format!(
                "activation failed ({error}) and previous version could not be restored ({restore})",
                error = "<redacted>"
            )));
        }
        return Err(error.into());
    }
    Ok(())
}

#[cfg(unix)]
pub(super) fn make_executable(staging: &Path, executable: &str) -> Result<(), PluginError> {
    let executable = staging.join(executable);
    let mut permissions = fs::metadata(&executable)?.permissions();
    permissions.set_mode(permissions.mode() | 0o111);
    fs::set_permissions(&executable, permissions)?;
    Ok(())
}

#[cfg(not(unix))]
pub(super) fn make_executable(_staging: &Path, _executable: &str) -> Result<(), PluginError> {
    Ok(())
}
