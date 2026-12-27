use std::env::temp_dir as EnvTempDir;
use std::fs;
#[cfg(unix)]
use std::fs::{DirBuilder, OpenOptions};
use std::io;
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

use super::SupervisorError;
#[cfg(unix)]
use uuid::Uuid;

const INVALID_ROOT_MESSAGE: &str = "plugin working directory root is not private";

#[derive(Clone, Debug)]
pub(super) struct PrivateRoot {
    path: PathBuf,
    #[cfg(unix)]
    owner_uid: u32,
}

impl PrivateRoot {
    pub(super) fn open(configured: Option<&Path>) -> Result<Self, SupervisorError> {
        #[cfg(unix)]
        {
            Self::open_unix(configured)
        }
        #[cfg(not(unix))]
        {
            Self::open_non_unix(configured)
        }
    }

    pub(super) fn path(&self) -> &Path {
        &self.path
    }

    pub(super) fn owner_uid(&self) -> Option<u32> {
        #[cfg(unix)]
        {
            Some(self.owner_uid)
        }
        #[cfg(not(unix))]
        {
            None
        }
    }

    #[cfg(unix)]
    fn open_unix(configured: Option<&Path>) -> Result<Self, SupervisorError> {
        let (path, is_default, expected_uid) = match configured {
            Some(path) => {
                let path = path.to_path_buf();
                create_configured_root(&path)?;
                (path, false, None)
            }
            None => {
                let temporary_directory = EnvTempDir();
                let uid = probe_uid(&temporary_directory)?;
                let path = temporary_directory.join(format!("flektor-sidecars-{uid}"));
                create_default_root(&path)?;
                (path, true, Some(uid))
            }
        };

        let before = fs::symlink_metadata(&path).map_err(|_| invalid_root())?;
        if !before.is_dir() || before.file_type().is_symlink() {
            return Err(invalid_root());
        }
        let observed_uid = probe_uid(&path)?;
        let after = fs::symlink_metadata(&path).map_err(|_| invalid_root())?;
        let owner_uid = expected_uid.unwrap_or(observed_uid);
        if !after.is_dir()
            || after.file_type().is_symlink()
            || observed_uid != owner_uid
            || after.uid() != owner_uid
            || (after.mode() & 0o022) != 0
            || (is_default && (after.mode() & 0o077) != 0)
            || before.dev() != after.dev()
            || before.ino() != after.ino()
        {
            return Err(invalid_root());
        }

        Ok(Self { path, owner_uid })
    }

    #[cfg(not(unix))]
    fn open_non_unix(configured: Option<&Path>) -> Result<Self, SupervisorError> {
        let path = configured
            .map(Path::to_path_buf)
            .unwrap_or_else(|| EnvTempDir().join("flektor-sidecars"));
        match fs::symlink_metadata(&path) {
            Ok(metadata) if !metadata.is_dir() || metadata.file_type().is_symlink() => {
                return Err(invalid_root());
            }
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                fs::create_dir_all(&path).map_err(|_| invalid_root())?;
            }
            Err(_) => return Err(invalid_root()),
        }
        let metadata = fs::symlink_metadata(&path).map_err(|_| invalid_root())?;
        if !metadata.is_dir() || metadata.file_type().is_symlink() {
            return Err(invalid_root());
        }
        Ok(Self { path })
    }
}

#[cfg(unix)]
fn create_default_root(path: &Path) -> Result<(), SupervisorError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if !metadata.is_dir() || metadata.file_type().is_symlink() => {
            return Err(invalid_root());
        }
        Ok(_) => return Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(_) => return Err(invalid_root()),
    }
    let result = DirBuilder::new().mode(0o700).create(path);
    match result {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => Ok(()),
        Err(_) => Err(invalid_root()),
    }
}

#[cfg(unix)]
fn create_configured_root(path: &Path) -> Result<(), SupervisorError> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if !metadata.is_dir() || metadata.file_type().is_symlink() => {
            return Err(invalid_root());
        }
        Ok(_) => return Ok(()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(_) => return Err(invalid_root()),
    }

    validate_creation_parent(path)?;
    create_missing_components(path)?;
    Ok(())
}

#[cfg(unix)]
fn validate_creation_parent(path: &Path) -> Result<(), SupervisorError> {
    let mut parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    loop {
        match fs::symlink_metadata(parent) {
            Ok(metadata) => {
                if !metadata.is_dir() || metadata.file_type().is_symlink() {
                    return Err(invalid_root());
                }
                let owner_uid = probe_uid(parent)?;
                if metadata.uid() != owner_uid || (metadata.mode() & 0o022) != 0 {
                    return Err(invalid_root());
                }
                return Ok(());
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                parent = parent.parent().ok_or_else(invalid_root)?;
            }
            Err(_) => return Err(invalid_root()),
        }
    }
}

#[cfg(unix)]
fn create_missing_components(path: &Path) -> Result<(), SupervisorError> {
    let mut missing = Vec::new();
    let mut current = path;
    loop {
        match fs::symlink_metadata(current) {
            Ok(metadata) => {
                if !metadata.is_dir() || metadata.file_type().is_symlink() {
                    return Err(invalid_root());
                }
                break;
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                missing.push(current.to_path_buf());
                current = current
                    .parent()
                    .filter(|parent| !parent.as_os_str().is_empty())
                    .unwrap_or_else(|| Path::new("."));
            }
            Err(_) => return Err(invalid_root()),
        }
    }
    for component in missing.into_iter().rev() {
        match DirBuilder::new().mode(0o700).create(&component) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(_) => return Err(invalid_root()),
        }
    }
    Ok(())
}

#[cfg(unix)]
fn probe_uid(directory: &Path) -> Result<u32, SupervisorError> {
    let path = directory.join(format!(".flektor-owner-probe-{}", Uuid::new_v4()));
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&path)
        .map_err(|_| invalid_root())?;
    let uid = file.metadata().map_err(|_| invalid_root())?.uid();
    drop(file);
    fs::remove_file(path).map_err(|_| invalid_root())?;
    Ok(uid)
}

fn invalid_root() -> SupervisorError {
    SupervisorError::InvalidConfig(INVALID_ROOT_MESSAGE.into())
}

#[cfg(test)]
mod tests {
    #[cfg(unix)]
    use std::env;
    #[cfg(unix)]
    use std::fs;
    #[cfg(unix)]
    use std::os::unix::fs::PermissionsExt;
    #[cfg(unix)]
    use std::path::PathBuf;

    #[cfg(unix)]
    use uuid::Uuid;

    #[cfg(unix)]
    use super::PrivateRoot;

    #[cfg(unix)]
    fn test_root(label: &str) -> PathBuf {
        let path = env::temp_dir().join(format!("flektor-private-root-{label}-{}", Uuid::new_v4()));
        fs::create_dir(&path).expect("create configured root");
        path
    }

    #[cfg(unix)]
    fn set_mode(path: &PathBuf, mode: u32) {
        let mut permissions = fs::metadata(path).expect("root metadata").permissions();
        permissions.set_mode(mode);
        fs::set_permissions(path, permissions).expect("set root mode");
    }

    #[cfg(unix)]
    #[test]
    fn private_root_creates_the_default_directory_with_mode_0700_and_reuses_it() {
        let first = PrivateRoot::open(None).expect("private default root");
        let second = PrivateRoot::open(None).expect("reuse private default root");
        let mode = fs::metadata(first.path())
            .expect("default root metadata")
            .permissions()
            .mode()
            & 0o777;

        assert_eq!(first.path(), second.path());
        assert_eq!(mode, 0o700);
    }

    #[cfg(unix)]
    #[test]
    fn private_root_creates_missing_configured_components_with_mode_0700() {
        let parent = test_root("parent");
        let path = parent.join("nested").join("root");
        let root = PrivateRoot::open(Some(&path)).expect("create configured private root");
        let mode = fs::metadata(root.path())
            .expect("configured root metadata")
            .permissions()
            .mode()
            & 0o777;

        assert_eq!(mode, 0o700);
        fs::remove_dir_all(parent).expect("remove test root");
    }

    #[cfg(unix)]
    #[test]
    fn private_root_rejects_a_symlink() {
        use std::os::unix::fs::symlink;

        let target = test_root("symlink-target");
        let link = target.with_extension("link");
        symlink(&target, &link).expect("create root symlink");
        let result = PrivateRoot::open(Some(&link));

        assert!(result.is_err());
        fs::remove_file(link).expect("remove root symlink");
        fs::remove_dir_all(target).expect("remove target root");
    }

    #[cfg(unix)]
    #[test]
    fn private_root_rejects_a_group_writable_directory() {
        let path = test_root("group-write");
        set_mode(&path, 0o775);
        let result = PrivateRoot::open(Some(&path));
        set_mode(&path, 0o700);

        assert!(result.is_err());
        fs::remove_dir_all(path).expect("remove test root");
    }

    #[cfg(unix)]
    #[test]
    fn private_root_rejects_a_world_writable_directory() {
        let path = test_root("world-write");
        set_mode(&path, 0o777);
        let result = PrivateRoot::open(Some(&path));
        set_mode(&path, 0o700);

        assert!(result.is_err());
        fs::remove_dir_all(path).expect("remove test root");
    }

    #[cfg(unix)]
    #[test]
    fn private_root_accepts_a_0755_configured_root_owned_by_the_host_user() {
        let path = test_root("compatible");
        set_mode(&path, 0o755);
        let root = PrivateRoot::open(Some(&path)).expect("accept configured 0755 root");

        assert_eq!(root.path(), path);
        fs::remove_dir_all(path).expect("remove test root");
    }
}
