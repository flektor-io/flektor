use crate::contracts::ports::{
    BLOB_SCHEMA_VERSION, BlobInput, BlobRef, BlobStorePort, ToolEnvironment, ToolProvisioningPort,
};
use crate::domain::context::NodeContext;
use crate::domain::error::{CoreError, StructuredError};
use crate::domain::workflow::ToolPin;
use async_trait::async_trait;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::id as ProcessId;
use std::sync::Arc;
use tokio::fs;
use tokio::io::AsyncWriteExt;
use tokio::sync::Mutex;

#[async_trait]
pub trait ToolArtifactSource: Send + Sync {
    async fn fetch(&self, context: &NodeContext, pin: &ToolPin) -> Result<Vec<u8>, CoreError>;
}

pub struct BlobStoreToolProvisioner {
    blob_store: Arc<dyn BlobStorePort>,
    source: Arc<dyn ToolArtifactSource>,
    install_root: PathBuf,
    install_lock: Mutex<()>,
}

impl BlobStoreToolProvisioner {
    pub fn new(
        blob_store: Arc<dyn BlobStorePort>,
        source: Arc<dyn ToolArtifactSource>,
        install_root: impl Into<PathBuf>,
    ) -> Self {
        Self {
            blob_store,
            source,
            install_root: install_root.into(),
            install_lock: Mutex::new(()),
        }
    }

    fn reference(pin: &ToolPin) -> BlobRef {
        BlobRef {
            hash: pin.digest.clone(),
            size: 0,
            location: format!("tool://{}", pin.name),
            content_type: "application/octet-stream".into(),
            schema_version: BLOB_SCHEMA_VERSION,
        }
    }

    fn path_for(&self, pin: &ToolPin) -> PathBuf {
        self.install_root
            .join(pin.digest.trim_start_matches("sha256:"))
            .join(&pin.name)
    }

    async fn cached_bytes(&self, context: &NodeContext, pin: &ToolPin) -> Option<Vec<u8>> {
        let reference = Self::reference(pin);
        let bytes = self.blob_store.get(context, &reference).await.ok()?;
        if digest(&bytes) == pin.digest {
            return Some(bytes);
        }
        let _ = self.blob_store.delete(context, &reference).await;
        None
    }

    async fn install(&self, pin: &ToolPin, bytes: &[u8]) -> Result<PathBuf, CoreError> {
        let _guard = self.install_lock.lock().await;
        let path = self.path_for(pin);
        if let Ok(existing) = fs::read(&path).await
            && digest(&existing) == pin.digest
        {
            set_executable(&path).await?;
            return Ok(path);
        }
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)
                .await
                .map_err(|_error| CoreError::Blob {
                    reason: format!("create tool cache: {error}", error = "<redacted>"),
                })?;
        }
        let temporary = path.with_extension(format!("partial-{}", ProcessId()));
        let mut file = fs::File::create(&temporary)
            .await
            .map_err(|_error| CoreError::Blob {
                reason: format!("create tool staging file: {error}", error = "<redacted>"),
            })?;
        file.write_all(bytes)
            .await
            .map_err(|_error| CoreError::Blob {
                reason: format!("write tool cache: {error}", error = "<redacted>"),
            })?;
        file.flush().await.map_err(|_error| CoreError::Blob {
            reason: format!("flush tool cache: {error}", error = "<redacted>"),
        })?;
        drop(file);
        if let Err(_error) = fs::rename(&temporary, &path).await {
            let _ = fs::remove_file(&temporary).await;
            let existing = fs::read(&path).await.map_err(|_| CoreError::Blob {
                reason: format!("publish tool cache: {error}", error = "<redacted>"),
            })?;
            if digest(&existing) != pin.digest {
                return Err(CoreError::Blob {
                    reason: format!(
                        "published tool cache for {} failed digest verification",
                        pin.name
                    ),
                });
            }
        }
        set_executable(&path).await?;
        Ok(path)
    }
}

#[async_trait]
impl ToolProvisioningPort for BlobStoreToolProvisioner {
    async fn provision(
        &self,
        context: &NodeContext,
        pins: &BTreeMap<String, ToolPin>,
    ) -> Result<ToolEnvironment, CoreError> {
        let mut paths = BTreeMap::new();
        for (name, pin) in pins {
            if name != &pin.name {
                return Err(supply_chain_error(
                    pin,
                    "tool declaration key does not match the pinned tool name",
                ));
            }
            let bytes = match self.cached_bytes(context, pin).await {
                Some(bytes) => bytes,
                None => {
                    let bytes = self.source.fetch(context, pin).await?;
                    if digest(&bytes) != pin.digest {
                        return Err(supply_chain_error(
                            pin,
                            "fetched tool bytes do not match the pinned sha256 digest",
                        ));
                    }
                    let reference = Self::reference(pin);
                    let stored = self
                        .blob_store
                        .put_if_absent(
                            context,
                            BlobInput {
                                bytes: bytes.clone(),
                                content_type: "application/octet-stream".into(),
                                schema_version: BLOB_SCHEMA_VERSION,
                            },
                        )
                        .await?;
                    if stored.hash != reference.hash {
                        return Err(supply_chain_error(
                            pin,
                            "blob store returned a reference with a different digest",
                        ));
                    }
                    bytes
                }
            };
            let path = self.install(pin, &bytes).await?;
            paths.insert(name.clone(), path.to_string_lossy().into_owned());
        }
        Ok(ToolEnvironment { paths })
    }
}

fn digest(bytes: &[u8]) -> String {
    format!("sha256:{}", hex::encode(Sha256::digest(bytes)))
}

fn supply_chain_error(pin: &ToolPin, detail: &str) -> CoreError {
    CoreError::Structured(Box::new(StructuredError::new(
        "TOOL_SUPPLY_CHAIN_VIOLATION",
        format!(
            "tool {} failed supply-chain verification: {detail}",
            pin.name
        ),
    )))
}

async fn set_executable(_path: &Path) -> Result<(), CoreError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut permissions = fs::metadata(_path)
            .await
            .map_err(|_error| CoreError::Blob {
                reason: format!("inspect tool cache: {error}", error = "<redacted>"),
            })?
            .permissions();
        permissions.set_mode(0o755);
        fs::set_permissions(_path, permissions)
            .await
            .map_err(|_error| CoreError::Blob {
                reason: format!("set tool permissions: {error}", error = "<redacted>"),
            })?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::contracts::ports::{BlobInput, BlobRef, BlobStorePort, ToolProvisioningPort};
    use crate::domain::context::NodeContext;
    use crate::domain::error::CoreError;
    use crate::domain::workflow::ToolPin;
    use crate::tools::{BlobStoreToolProvisioner, ToolArtifactSource, digest};
    use async_trait::async_trait;
    use std::collections::BTreeMap;
    use std::env::temp_dir as EnvTempDir;
    use std::path::PathBuf;
    use std::process::id as ProcessId;
    use std::sync::{Arc, Mutex};
    use tokio::fs::remove_dir_all as FsRemoveDirAll;

    const BYTES: &[u8] = b"#!/bin/sh\nprintf tool\n";

    fn pin() -> ToolPin {
        format!("jq@1.7.1#{}", digest(BYTES)).parse().expect("pin")
    }

    #[derive(Default)]
    struct Store {
        bytes: Mutex<Option<Vec<u8>>>,
        gets: Mutex<usize>,
        puts: Mutex<usize>,
        deletes: Mutex<usize>,
    }

    #[async_trait]
    impl BlobStorePort for Store {
        async fn put_if_absent(
            &self,
            _context: &NodeContext,
            blob: BlobInput,
        ) -> Result<BlobRef, CoreError> {
            *self.puts.lock().expect("puts") += 1;
            let mut bytes = self.bytes.lock().expect("bytes");
            if bytes.is_none() {
                *bytes = Some(blob.bytes.clone());
            }
            Ok(BlobRef {
                hash: digest(bytes.as_deref().expect("stored")),
                size: blob.bytes.len() as u64,
                location: "memory://tool".into(),
                content_type: blob.content_type,
                schema_version: blob.schema_version,
            })
        }

        async fn get(
            &self,
            _context: &NodeContext,
            _reference: &BlobRef,
        ) -> Result<Vec<u8>, CoreError> {
            *self.gets.lock().expect("gets") += 1;
            self.bytes
                .lock()
                .expect("bytes")
                .clone()
                .ok_or_else(|| CoreError::Blob {
                    reason: "missing".into(),
                })
        }

        async fn delete(
            &self,
            _context: &NodeContext,
            _reference: &BlobRef,
        ) -> Result<(), CoreError> {
            *self.deletes.lock().expect("deletes") += 1;
            *self.bytes.lock().expect("bytes") = None;
            Ok(())
        }
    }

    struct Source {
        fetches: Arc<Mutex<usize>>,
        bytes: Vec<u8>,
    }

    #[async_trait]
    impl ToolArtifactSource for Source {
        async fn fetch(
            &self,
            _context: &NodeContext,
            _pin: &ToolPin,
        ) -> Result<Vec<u8>, CoreError> {
            *self.fetches.lock().expect("fetches") += 1;
            Ok(self.bytes.clone())
        }
    }

    fn provisioner(
        store: Arc<Store>,
        fetches: Arc<Mutex<usize>>,
        root: PathBuf,
    ) -> BlobStoreToolProvisioner {
        let store_port: Arc<dyn BlobStorePort> = store;
        BlobStoreToolProvisioner::new(
            store_port,
            Arc::new(Source {
                fetches,
                bytes: BYTES.to_vec(),
            }),
            root,
        )
    }

    #[tokio::test]
    async fn a_valid_tool_is_fetched_once_and_reused_from_the_blob_cache() {
        let root = EnvTempDir().join(format!("flektor-tool-{}", ProcessId()));
        let store = Arc::new(Store::default());
        let fetches = Arc::new(Mutex::new(0));
        let provisioner = provisioner(Arc::clone(&store), Arc::clone(&fetches), root.clone());
        let pins = BTreeMap::from([(String::from("jq"), pin())]);

        let first = provisioner
            .provision(&NodeContext::new(), &pins)
            .await
            .expect("first provision");
        let second = provisioner
            .provision(&NodeContext::new(), &pins)
            .await
            .expect("second provision");

        assert_eq!(*fetches.lock().expect("fetches"), 1);
        assert_eq!(*store.puts.lock().expect("puts"), 1);
        assert_eq!(first, second);
        let _ = FsRemoveDirAll(root).await;
    }

    #[tokio::test]
    async fn a_mismatched_tool_is_rejected_before_install() {
        let root = EnvTempDir().join(format!("flektor-tool-bad-{}", ProcessId()));
        let store = Arc::new(Store::default());
        let fetches = Arc::new(Mutex::new(0));
        let store_port: Arc<dyn BlobStorePort> = store.clone();
        let provisioner = BlobStoreToolProvisioner::new(
            store_port,
            Arc::new(Source {
                fetches: Arc::clone(&fetches),
                bytes: b"different".to_vec(),
            }),
            root.clone(),
        );
        let pins = BTreeMap::from([(String::from("jq"), pin())]);

        let result = provisioner.provision(&NodeContext::new(), &pins).await;

        assert!(matches!(
            result,
            Err(CoreError::Structured(error)) if error.code == "TOOL_SUPPLY_CHAIN_VIOLATION"
        ));
        assert_eq!(*store.puts.lock().expect("puts"), 0);
        assert!(!root.exists());
    }

    #[tokio::test]
    async fn a_corrupt_blob_cache_entry_is_deleted_and_refetched() {
        let root = EnvTempDir().join(format!("flektor-tool-corrupt-{}", ProcessId()));
        let store = Arc::new(Store::default());
        *store.bytes.lock().expect("bytes") = Some(b"corrupt".to_vec());
        let fetches = Arc::new(Mutex::new(0));
        let provisioner = provisioner(Arc::clone(&store), Arc::clone(&fetches), root.clone());
        let pins = BTreeMap::from([(String::from("jq"), pin())]);

        let result = provisioner.provision(&NodeContext::new(), &pins).await;

        assert!(result.is_ok());
        assert_eq!(*fetches.lock().expect("fetches"), 1);
        assert_eq!(*store.deletes.lock().expect("deletes"), 1);
        assert_eq!(*store.puts.lock().expect("puts"), 1);
        let _ = FsRemoveDirAll(root).await;
    }
}
