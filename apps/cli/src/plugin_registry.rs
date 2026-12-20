use flektor_host::plugin_manager::RegistryMode;
use std::fs;
use std::path::Component as PathComponent;
use std::path::{Path, PathBuf};

use crate::operations::OperationError;

pub struct PluginRegistryTransport {
    pub mode: RegistryMode,
    pub index_path: PathBuf,
    pub signature_path: PathBuf,
    pub archive_root: PathBuf,
}

impl PluginRegistryTransport {
    pub fn load_index_bytes(&self) -> Result<(Vec<u8>, Vec<u8>), OperationError> {
        Ok((
            read_file(&self.index_path)?,
            read_file(&self.signature_path)?,
        ))
    }

    pub fn load_archive_bytes(&self, asset_name: &str) -> Result<Vec<u8>, OperationError> {
        if asset_name.is_empty()
            || asset_name.contains('\0')
            || Path::new(asset_name).components().any(|component| {
                matches!(component, PathComponent::ParentDir | PathComponent::RootDir)
            })
        {
            return Err(OperationError::Message(format!(
                "unsafe plugin archive name: {asset_name}"
            )));
        }
        read_file(&self.archive_root.join(asset_name))
    }
}

fn read_file(path: &Path) -> Result<Vec<u8>, OperationError> {
    fs::read(path).map_err(|source| OperationError::Io {
        path: path.to_path_buf(),
        source,
    })
}

#[cfg(test)]
mod tests {
    use crate::operations::OperationError;
    use crate::plugin_registry::PluginRegistryTransport;
    use flektor_host::plugin_manager::RegistryMode;
    use std::env::temp_dir as EnvTempDir;
    use std::fs;
    use std::path::PathBuf;
    use uuid::Uuid;

    fn write_registry(mode: RegistryMode) -> (PluginRegistryTransport, PathBuf) {
        let root = EnvTempDir().join(format!("flektor-plugin-registry-{}", Uuid::new_v4()));
        fs::create_dir_all(root.join("archives")).expect("registry root");
        let index_path = root.join("index.json");
        let signature_path = root.join("index.json.sig");
        let archive_path = root.join("archives").join("flektor-http.tar.zst");
        fs::write(&index_path, b"{\"schema\":\"flektor.plugin-index/v1\"}").expect("index");
        fs::write(&signature_path, b"signature").expect("signature");
        fs::write(&archive_path, b"archive-bytes").expect("archive");
        (
            PluginRegistryTransport {
                mode,
                index_path,
                signature_path,
                archive_root: root.join("archives"),
            },
            root,
        )
    }

    #[test]
    fn transport_loads_index_signature_and_archive_for_every_registry_mode() {
        // Arrange
        let modes = [
            RegistryMode::Online,
            RegistryMode::Offline,
            RegistryMode::Private,
            RegistryMode::Mirror,
        ];

        for mode in modes {
            let (transport, root) = write_registry(mode);

            // Act
            let (index, signature) = transport.load_index_bytes().expect("index bytes");
            let archive = transport
                .load_archive_bytes("flektor-http.tar.zst")
                .expect("archive bytes");
            let recorded_mode = transport.mode;
            fs::remove_dir_all(root).expect("cleanup");

            // Assert
            assert_eq!(index, b"{\"schema\":\"flektor.plugin-index/v1\"}");
            assert_eq!(signature, b"signature");
            assert_eq!(archive, b"archive-bytes");
            assert_eq!(recorded_mode, mode);
        }
    }

    #[test]
    fn transport_rejects_parent_directory_archive_names() {
        // Arrange
        let (transport, root) = write_registry(RegistryMode::Private);

        // Act
        let result = transport.load_archive_bytes("../secret.tar.zst");
        fs::remove_dir_all(root).expect("cleanup");

        // Assert
        let error = result.expect_err("parent paths must be rejected");
        assert!(matches!(&error, OperationError::Message(_)));
        assert_eq!(error.to_string(), "<redacted>");
        assert!(!error.to_string().contains("secret"));
    }
}
