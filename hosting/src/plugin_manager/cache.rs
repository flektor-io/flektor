use base64::{Engine as _, engine::general_purpose::STANDARD};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::fs::TryLockError as FsTryLockError;
use std::fs::{self, File, OpenOptions};
use std::io::Error as IoError;
use std::io::ErrorKind as IoErrorKind;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::str::from_utf8 as StrFromUtf8;
use tempfile::NamedTempFile;
use thiserror::Error;

use crate::plugin_manager::{ComponentLock, PluginError, PluginIndex, VerifiedPluginIndex};

#[derive(Debug, Error)]
pub enum ComponentCacheError {
    #[error("component cache I/O failed: <redacted>")]
    Io(#[from] IoError),
    #[error("component cache metadata is invalid")]
    Metadata,
    #[error("component cache digest is invalid")]
    Digest,
    #[error("component cache entry is missing")]
    Missing,
    #[error("component cache entry is leased by another process")]
    Busy,
    #[error("component cache entry does not match its declared digest or size")]
    Integrity,
    #[error("component cache serialization failed: <redacted>")]
    Serialization(#[from] serde_json::Error),
    #[error(transparent)]
    Plugin(#[from] PluginError),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ComponentArtifactIdentity {
    pub package_id: String,
    pub version: String,
    pub target: String,
}

#[derive(Clone, Debug)]
pub struct CachedRegistryIndex {
    pub registry_id: String,
    pub payload_digest: String,
    pub signed_by: String,
    pub signature: Vec<u8>,
    pub accepted_at: DateTime<Utc>,
    pub sequence: u64,
    pub bytes: Vec<u8>,
}

pub struct CachedComponentArtifact {
    bytes: Vec<u8>,
    _lease: File,
}

impl CachedComponentArtifact {
    pub fn bytes(&self) -> &[u8] {
        &self.bytes
    }
}

pub struct ComponentCache {
    root: PathBuf,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RegistryIndexRecord {
    schema: String,
    registry_id: String,
    payload_digest: String,
    signed_by: String,
    signature: String,
    accepted_at: DateTime<Utc>,
    sequence: u64,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ArtifactRecord {
    schema: String,
    digest: String,
    bytes: u64,
    identities: Vec<ComponentArtifactIdentity>,
}

impl ComponentCache {
    const INDEX_RECORD_SCHEMA: &'static str = "flektor.component-cache-index/v1";
    const ARTIFACT_RECORD_SCHEMA: &'static str = "flektor.component-cache-artifact/v1";

    pub fn new(root: impl Into<PathBuf>) -> Result<Self, ComponentCacheError> {
        let root = root.into();
        for directory in [
            root.clone(),
            root.join("objects"),
            root.join("indexes"),
            root.join("locks"),
            root.join("lock-records"),
            root.join("trust-ledgers"),
        ] {
            fs::create_dir_all(&directory)?;
            Self::restrict_directory(&directory)?;
        }
        Ok(Self { root })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn trust_ledger_path(&self, registry_id: &str) -> PathBuf {
        Self::trust_ledger_path_at(&self.root, registry_id)
    }

    pub fn trust_ledger_path_at(root: impl AsRef<Path>, registry_id: &str) -> PathBuf {
        let digest = hex::encode(Sha256::digest(registry_id.as_bytes()));
        root.as_ref()
            .join("trust-ledgers")
            .join(format!("{digest}.json"))
    }

    pub fn export_trust_ledger(
        &self,
        destination: &ComponentCache,
        registry_id: &str,
    ) -> Result<(), ComponentCacheError> {
        let source = self.trust_ledger_path(registry_id);
        if !source.exists() {
            return Ok(());
        }
        let bytes = Self::read_bounded(&source, 1024 * 1024)?;
        destination.write_atomic(&destination.trust_ledger_path(registry_id), &bytes)
    }

    pub fn store_verified_index(
        &self,
        verified: &VerifiedPluginIndex,
        bytes: &[u8],
        accepted_at: DateTime<Utc>,
    ) -> Result<CachedRegistryIndex, ComponentCacheError> {
        let digest = Self::validate_digest(verified.payload_digest())?;
        if Self::digest_bytes(bytes) != verified.payload_digest()
            || verified.signature_bytes().len() != 64
            || verified.index().registry != verified.registry_id()
        {
            return Err(ComponentCacheError::Integrity);
        }
        let index = serde_json::from_slice::<PluginIndex>(bytes)
            .map_err(|_| ComponentCacheError::Metadata)?;
        if index.registry != verified.registry_id()
            || index.sequence != verified.index().sequence
            || index.expires_at <= accepted_at
        {
            return Err(ComponentCacheError::Integrity);
        }
        let record = CachedRegistryIndex {
            registry_id: verified.registry_id().to_owned(),
            payload_digest: verified.payload_digest().to_owned(),
            signed_by: verified.signed_by().to_owned(),
            signature: verified.signature_bytes().to_vec(),
            accepted_at,
            sequence: index.sequence,
            bytes: bytes.to_vec(),
        };
        self.store_registry_index(&record, digest)?;
        Ok(record)
    }

    pub fn load_registry_index(
        &self,
        payload_digest: &str,
    ) -> Result<CachedRegistryIndex, ComponentCacheError> {
        let digest = Self::validate_digest(payload_digest)?;
        let lease = self.open_lease(payload_digest, false)?;
        let bytes = Self::read_bounded(&self.index_path(&digest)?, 8 * 1024 * 1024)?;
        if Self::digest_bytes(&bytes) != payload_digest {
            return Err(ComponentCacheError::Integrity);
        }
        let record_bytes = Self::read_bounded(&self.index_record_path(&digest)?, 64 * 1024)?;
        let record: RegistryIndexRecord =
            serde_json::from_slice(&record_bytes).map_err(|_| ComponentCacheError::Metadata)?;
        let signature = STANDARD
            .decode(record.signature)
            .map_err(|_| ComponentCacheError::Metadata)?;
        let index: PluginIndex =
            serde_json::from_slice(&bytes).map_err(|_| ComponentCacheError::Metadata)?;
        if record.schema != Self::INDEX_RECORD_SCHEMA
            || record.payload_digest != payload_digest
            || record.registry_id != index.registry
            || record.sequence != index.sequence
            || record.signed_by.is_empty()
            || signature.len() != 64
            || record.accepted_at >= index.expires_at
        {
            return Err(ComponentCacheError::Metadata);
        }
        drop(lease);
        Ok(CachedRegistryIndex {
            registry_id: record.registry_id,
            payload_digest: record.payload_digest,
            signed_by: record.signed_by,
            signature,
            accepted_at: record.accepted_at,
            sequence: record.sequence,
            bytes,
        })
    }

    pub fn import_registry_index(
        &self,
        record: &CachedRegistryIndex,
    ) -> Result<(), ComponentCacheError> {
        let digest = Self::validate_digest(&record.payload_digest)?;
        self.store_registry_index(record, digest)
    }

    pub fn store_artifact(
        &self,
        digest: &str,
        expected_bytes: u64,
        identity: &ComponentArtifactIdentity,
        bytes: &[u8],
    ) -> Result<(), ComponentCacheError> {
        let digest_path = Self::validate_digest(digest)?;
        if bytes.len() as u64 != expected_bytes || Self::digest_bytes(bytes) != digest {
            return Err(ComponentCacheError::Integrity);
        }
        let _lock = self.open_lease(digest, true)?;
        let artifact_path = self.artifact_path(&digest_path);
        if artifact_path.exists() {
            let existing = Self::read_bounded(&artifact_path, expected_bytes)?;
            if existing.len() as u64 == expected_bytes && Self::digest_bytes(&existing) == digest {
                return self.store_artifact_record(digest, expected_bytes, identity);
            }
            fs::remove_file(&artifact_path)?;
        }
        self.write_atomic(&artifact_path, bytes)?;
        self.store_artifact_record(digest, expected_bytes, identity)
    }

    pub fn load_artifact(
        &self,
        digest: &str,
        expected_bytes: u64,
    ) -> Result<CachedComponentArtifact, ComponentCacheError> {
        let digest_path = Self::validate_digest(digest)?;
        let lease = self.open_lease(digest, false)?;
        let bytes = Self::read_bounded(&self.artifact_path(&digest_path), expected_bytes)?;
        if bytes.len() as u64 != expected_bytes || Self::digest_bytes(&bytes) != digest {
            return Err(ComponentCacheError::Integrity);
        }
        Ok(CachedComponentArtifact {
            bytes,
            _lease: lease,
        })
    }

    pub fn artifact_records(
        &self,
    ) -> Result<Vec<(String, ComponentArtifactIdentity)>, ComponentCacheError> {
        let mut records = Vec::new();
        for entry in fs::read_dir(self.root.join("objects"))? {
            let entry = entry?;
            if !entry.file_type()?.is_file()
                || !entry.path().extension().is_some_and(|ext| ext == "zst")
            {
                continue;
            }
            let digest = format!(
                "sha256:{}",
                entry
                    .file_name()
                    .to_string_lossy()
                    .trim_end_matches(".tar.zst")
            );
            let digest_hex = Self::validate_digest(&digest)?;
            let metadata = Self::read_bounded(&self.artifact_record_path(&digest_hex), 64 * 1024)?;
            let record: ArtifactRecord =
                serde_json::from_slice(&metadata).map_err(|_| ComponentCacheError::Metadata)?;
            if record.schema != Self::ARTIFACT_RECORD_SCHEMA || record.digest != digest {
                return Err(ComponentCacheError::Metadata);
            }
            records.extend(
                record
                    .identities
                    .into_iter()
                    .map(|identity| (digest.clone(), identity)),
            );
        }
        Ok(records)
    }

    pub fn register_lock(&self, lock: &ComponentLock) -> Result<(), ComponentCacheError> {
        let bytes = lock.canonical_json()?;
        let digest = Self::digest_bytes(&bytes);
        let digest = Self::validate_digest(&digest)?;
        let path = self
            .root
            .join("lock-records")
            .join(format!("{}.json", digest));
        self.write_atomic(&path, &bytes)
    }

    pub fn retained_digests(&self) -> Result<BTreeSet<String>, ComponentCacheError> {
        let mut digests = BTreeSet::new();
        for entry in fs::read_dir(self.root.join("lock-records"))? {
            let entry = entry?;
            if !entry.file_type()?.is_file()
                || entry.path().extension().is_none_or(|ext| ext != "json")
            {
                continue;
            }
            let bytes = Self::read_bounded(&entry.path(), 8 * 1024 * 1024)?;
            let lock = ComponentLock::parse_json(
                StrFromUtf8(&bytes).map_err(|_| ComponentCacheError::Metadata)?,
            )?;
            for package in lock.packages {
                digests.insert(package.archive_sha256);
                digests.insert(package.signed_metadata.payload_digest);
            }
        }
        Ok(digests)
    }

    pub fn export_lock(
        &self,
        destination: &ComponentCache,
        lock: &ComponentLock,
    ) -> Result<(), ComponentCacheError> {
        for package in &lock.packages {
            let index = self.load_registry_index(&package.signed_metadata.payload_digest)?;
            if index.registry_id != package.registry
                || index.sequence != package.sequence
                || index.signed_by != package.signed_metadata.key_id
                || STANDARD.encode(&index.signature) != package.signed_metadata.signature
            {
                return Err(ComponentCacheError::Integrity);
            }
            destination.import_registry_index(&index)?;
            let artifact = self.load_artifact(&package.archive_sha256, package.bytes)?;
            destination.store_artifact(
                &package.archive_sha256,
                package.bytes,
                &ComponentArtifactIdentity {
                    package_id: package.id.clone(),
                    version: package.version.clone(),
                    target: package.target.clone(),
                },
                artifact.bytes(),
            )?;
        }
        destination.register_lock(lock)
    }

    pub fn garbage_collect(
        &self,
        retained: &BTreeSet<String>,
        durably_pinned: &BTreeSet<String>,
    ) -> Result<Vec<String>, ComponentCacheError> {
        let protected = retained
            .union(durably_pinned)
            .cloned()
            .collect::<BTreeSet<_>>();
        let mut removed = Vec::new();
        for entry in fs::read_dir(self.root.join("objects"))? {
            let entry = entry?;
            if !entry.file_type()?.is_file()
                || !entry.path().extension().is_some_and(|ext| ext == "zst")
            {
                continue;
            }
            let digest = format!(
                "sha256:{}",
                entry
                    .file_name()
                    .to_string_lossy()
                    .trim_end_matches(".tar.zst")
            );
            Self::validate_digest(&digest)?;
            if protected.contains(&digest) {
                continue;
            }
            let Ok(lease) = self.try_open_exclusive_lease(&digest) else {
                continue;
            };
            fs::remove_file(entry.path())?;
            let digest_path = Self::validate_digest(&digest)?;
            let record = self.artifact_record_path(&digest_path);
            if record.exists() {
                fs::remove_file(record)?;
            }
            removed.push(digest);
            drop(lease);
        }
        for entry in fs::read_dir(self.root.join("indexes"))? {
            let entry = entry?;
            let path = entry.path();
            if !entry.file_type()?.is_file()
                || !path
                    .file_name()
                    .is_some_and(|name| name.to_string_lossy().ends_with(".json"))
                || path
                    .file_name()
                    .is_some_and(|name| name.to_string_lossy().ends_with(".record.json"))
            {
                continue;
            }
            let digest = format!(
                "sha256:{}",
                path.file_name()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .trim_end_matches(".json")
            );
            Self::validate_digest(&digest)?;
            if protected.contains(&digest) {
                continue;
            }
            let Ok(lease) = self.try_open_exclusive_lease(&digest) else {
                continue;
            };
            fs::remove_file(&path)?;
            let record = self.index_record_path(&Self::validate_digest(&digest)?)?;
            if record.exists() {
                fs::remove_file(record)?;
            }
            removed.push(digest);
            drop(lease);
        }
        Ok(removed)
    }

    fn store_registry_index(
        &self,
        record: &CachedRegistryIndex,
        digest: String,
    ) -> Result<(), ComponentCacheError> {
        if record.signature.len() != 64
            || record.registry_id.is_empty()
            || record.signed_by.is_empty()
            || record.payload_digest != format!("sha256:{digest}")
            || Self::digest_bytes(&record.bytes) != record.payload_digest
        {
            return Err(ComponentCacheError::Integrity);
        }
        let index = serde_json::from_slice::<PluginIndex>(&record.bytes)
            .map_err(|_| ComponentCacheError::Metadata)?;
        if index.registry != record.registry_id
            || index.sequence != record.sequence
            || record.accepted_at >= index.expires_at
        {
            return Err(ComponentCacheError::Integrity);
        }
        let _lock = self.open_lease(&record.payload_digest, true)?;
        self.write_atomic(&self.index_path(&digest)?, &record.bytes)?;
        let saved = RegistryIndexRecord {
            schema: Self::INDEX_RECORD_SCHEMA.into(),
            registry_id: record.registry_id.clone(),
            payload_digest: record.payload_digest.clone(),
            signed_by: record.signed_by.clone(),
            signature: STANDARD.encode(&record.signature),
            accepted_at: record.accepted_at,
            sequence: record.sequence,
        };
        self.write_atomic(
            &self.index_record_path(&digest)?,
            &serde_json::to_vec(&saved)?,
        )
    }

    fn store_artifact_record(
        &self,
        digest: &str,
        bytes_count: u64,
        identity: &ComponentArtifactIdentity,
    ) -> Result<(), ComponentCacheError> {
        let digest_path = Self::validate_digest(digest)?;
        let path = self.artifact_record_path(&digest_path);
        let mut identities = if path.exists() {
            let record_bytes = Self::read_bounded(&path, 64 * 1024)?;
            let existing: ArtifactRecord =
                serde_json::from_slice(&record_bytes).map_err(|_| ComponentCacheError::Metadata)?;
            if existing.schema != Self::ARTIFACT_RECORD_SCHEMA
                || existing.digest != digest
                || existing.bytes != bytes_count
            {
                return Err(ComponentCacheError::Metadata);
            }
            existing.identities
        } else {
            Vec::new()
        };
        if !identities.contains(identity) {
            identities.push(identity.clone());
            identities.sort_by(|left, right| {
                left.package_id
                    .cmp(&right.package_id)
                    .then_with(|| left.version.cmp(&right.version))
                    .then_with(|| left.target.cmp(&right.target))
            });
        }
        let record = ArtifactRecord {
            schema: Self::ARTIFACT_RECORD_SCHEMA.into(),
            digest: digest.to_owned(),
            bytes: bytes_count,
            identities,
        };
        self.write_atomic(&path, &serde_json::to_vec(&record)?)
    }

    fn artifact_path(&self, digest: &str) -> PathBuf {
        self.root.join("objects").join(format!("{digest}.tar.zst"))
    }

    fn artifact_record_path(&self, digest: &str) -> PathBuf {
        self.root
            .join("objects")
            .join(format!("{digest}.record.json"))
    }

    fn index_path(&self, digest: &str) -> Result<PathBuf, ComponentCacheError> {
        Ok(self.root.join("indexes").join(format!(
            "{}.json",
            Self::validate_digest(&format!("sha256:{digest}"))?
        )))
    }

    fn index_record_path(&self, digest: &str) -> Result<PathBuf, ComponentCacheError> {
        Ok(self.root.join("indexes").join(format!(
            "{}.record.json",
            Self::validate_digest(&format!("sha256:{digest}"))?
        )))
    }

    fn open_lease(&self, digest: &str, exclusive: bool) -> Result<File, ComponentCacheError> {
        let digest_path = Self::validate_digest(digest)?;
        let lock_path = self.root.join("locks").join(format!("{digest_path}.lock"));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path)?;
        if exclusive {
            file.lock()?;
        } else {
            file.lock_shared()?;
        }
        Ok(file)
    }

    fn try_open_exclusive_lease(&self, digest: &str) -> Result<File, ComponentCacheError> {
        let digest_path = Self::validate_digest(digest)?;
        let lock_path = self.root.join("locks").join(format!("{digest_path}.lock"));
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path)?;
        match file.try_lock() {
            Ok(()) => {}
            Err(FsTryLockError::WouldBlock) => return Err(ComponentCacheError::Busy),
            Err(FsTryLockError::Error(error)) => {
                return Err(ComponentCacheError::Io(error));
            }
        }
        Ok(file)
    }

    fn write_atomic(&self, path: &Path, bytes: &[u8]) -> Result<(), ComponentCacheError> {
        let parent = path.parent().ok_or(ComponentCacheError::Metadata)?;
        fs::create_dir_all(parent)?;
        let mut temporary = NamedTempFile::new_in(parent)?;
        temporary.write_all(bytes)?;
        temporary.as_file().sync_all()?;
        temporary.persist(path).map_err(|error| error.error)?;
        #[cfg(unix)]
        File::open(parent)?.sync_all()?;
        Ok(())
    }

    fn read_bounded(path: &Path, maximum_bytes: u64) -> Result<Vec<u8>, ComponentCacheError> {
        let metadata = fs::metadata(path).map_err(|error| {
            if error.kind() == IoErrorKind::NotFound {
                ComponentCacheError::Missing
            } else {
                ComponentCacheError::Io(error)
            }
        })?;
        if !metadata.is_file() || metadata.len() > maximum_bytes {
            return Err(ComponentCacheError::Integrity);
        }
        let file = File::open(path)?;
        let mut bytes = Vec::with_capacity(metadata.len() as usize);
        file.take(maximum_bytes.saturating_add(1))
            .read_to_end(&mut bytes)?;
        if bytes.len() as u64 > maximum_bytes {
            return Err(ComponentCacheError::Integrity);
        }
        Ok(bytes)
    }

    fn restrict_directory(_path: &Path) -> Result<(), ComponentCacheError> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut permissions = fs::metadata(_path)?.permissions();
            permissions.set_mode(0o700);
            fs::set_permissions(_path, permissions)?;
        }
        Ok(())
    }

    fn digest_bytes(bytes: &[u8]) -> String {
        format!("sha256:{}", hex::encode(Sha256::digest(bytes)))
    }

    fn validate_digest(digest: &str) -> Result<String, ComponentCacheError> {
        let Some(hex) = digest.strip_prefix("sha256:") else {
            return Err(ComponentCacheError::Digest);
        };
        if hex.len() != 64
            || !hex
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        {
            return Err(ComponentCacheError::Digest);
        }
        Ok(hex.to_owned())
    }
}

#[cfg(test)]
mod tests;
