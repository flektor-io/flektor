use flektor_host::plugin_manager::{
    PluginError, PluginIndex, PluginTrustStore, RegistryMode, RootStatus, TrustRoot,
    VerifiedPluginIndex,
};
use std::fs;
use std::path::Component as PathComponent;
use std::path::{Path, PathBuf};

use crate::operation_error::OperationError;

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

    /// Verifies the index with the key that the user trusts.
    ///
    /// The index names its own registry. The signature covers that name, so the trust store checks
    /// it together with the rest of the index.
    pub fn verify_index(
        &self,
        plugin_root: &Path,
        index_bytes: &[u8],
        signature: &[u8],
        trusted_key: &str,
    ) -> Result<VerifiedPluginIndex, OperationError> {
        let public_key = hex::decode(trusted_key).map_err(|_| {
            OperationError::Usage("--trust-root-key must be 64 hexadecimal characters")
        })?;
        if public_key.len() != 32 {
            return Err(OperationError::Usage(
                "--trust-root-key must decode to a 32-byte Ed25519 public key",
            ));
        }
        let index: PluginIndex = serde_json::from_slice(index_bytes).map_err(PluginError::from)?;
        fs::create_dir_all(plugin_root).map_err(|source| OperationError::Io {
            path: plugin_root.to_path_buf(),
            source,
        })?;
        let mut trust = PluginTrustStore::with_sequence_ledger(
            vec![TrustRoot {
                id: hex::encode(&public_key),
                public_key,
                status: RootStatus::Active,
                not_after: None,
            }],
            plugin_root.join("registry-sequences.json"),
        )
        .map_err(OperationError::from)?;
        trust
            .verify_index(&index.registry, index_bytes, signature)
            .map_err(OperationError::from)
    }

    pub fn load_archive_bytes(&self, asset_name: &str) -> Result<Vec<u8>, OperationError> {
        if asset_name.is_empty()
            || asset_name.contains('\0')
            || Path::new(asset_name).components().any(|component| {
                matches!(component, PathComponent::ParentDir | PathComponent::RootDir)
            })
        {
            return Err(OperationError::Usage(
                "the registry index names an archive outside its directory",
            ));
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
    use crate::operation_error::OperationError;
    use crate::plugin_registry::PluginRegistryTransport;
    use flektor_host::plugin_manager::{PluginError, RegistryMode};
    use ring::rand::SystemRandom;
    use ring::signature::{Ed25519KeyPair, KeyPair};
    use serde_json::json;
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
        assert!(matches!(&error, OperationError::Usage(_)));
        assert!(!error.to_string().contains("secret"));
    }

    struct SignedIndex {
        bytes: Vec<u8>,
        signature: Vec<u8>,
        public_key: String,
    }

    impl SignedIndex {
        fn official() -> Self {
            let bytes = json!({
                "schema": "flektor.plugin-index/v1", "registry": "official", "sequence": 1,
                "generatedAt": "2026-01-01T00:00:00Z", "expiresAt": "2999-01-01T00:00:00Z",
                "release": "v0.1.0", "sourceRevision": "0123456789", "packages": [],
            })
            .to_string()
            .into_bytes();
            let document = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).expect("key");
            let key = Ed25519KeyPair::from_pkcs8(document.as_ref()).expect("key pair");
            Self {
                signature: key.sign(&bytes).as_ref().to_vec(),
                public_key: hex::encode(key.public_key().as_ref()),
                bytes,
            }
        }
    }

    #[test]
    fn a_published_index_is_trusted_under_the_registry_that_it_names() {
        // Arrange
        let (transport, root) = write_registry(RegistryMode::Offline);
        let index = SignedIndex::official();

        // Act
        let verified =
            transport.verify_index(&root, &index.bytes, &index.signature, &index.public_key);
        fs::remove_dir_all(&root).expect("cleanup");

        // Assert
        assert_eq!(verified.expect("verified index").registry_id(), "official");
    }

    #[test]
    fn an_index_with_another_key_or_other_bytes_is_refused() {
        // Arrange
        let (transport, root) = write_registry(RegistryMode::Offline);
        let index = SignedIndex::official();
        let other_key = SignedIndex::official().public_key;
        let mut changed = index.bytes.clone();
        changed.push(b' ');

        // Act
        let results = [
            transport.verify_index(&root, &index.bytes, &index.signature, &other_key),
            transport.verify_index(&root, &changed, &index.signature, &index.public_key),
        ];
        fs::remove_dir_all(&root).expect("cleanup");

        // Assert
        for result in results {
            assert!(matches!(
                result,
                Err(OperationError::Plugin(PluginError::Signature))
            ));
        }
    }
}
