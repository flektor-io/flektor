//! Archive verification, consent-bound activation, and installed-package recovery.

#[cfg(unix)]
use crate::plugin_manager::installation::make_executable;
use crate::plugin_manager::installation::{
    StagingDirectory, activate_atomically, stage_files, verify_manifest_files,
};
use crate::plugin_manager::manager::manifest::{
    ConsentDisclosure, InstalledPlugin, PluginConsent, PluginConsentKey, PluginPackageManifest,
    PluginState, PluginVersionRef, VerifiedInstalledPlugin,
};
use crate::plugin_manager::manager::manifest::{validate_path_component, validate_relative_path};
use crate::plugin_manager::manager::{
    InterprocessLock, PluginArtifact, PluginArtifactLane, PluginError, PluginIndexEntry,
    PluginTransitionLedger, PluginTransitionState, VerifiedPluginIndex,
};
use crate::plugin_manager::state::{PackagePinIdentity, PinUsageQuery};
use crate::plugins::api::DescriptorDigest;
use crate::plugins::api::VerifiedPluginInstall;
use chrono::{DateTime, Utc};
use semver::Version;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::collections::BTreeSet;
use std::fs;
use std::io::ErrorKind as IoErrorKind;
use std::io::{Cursor, Read, Write};
use std::path::MAIN_SEPARATOR as PathMAINSEPARATOR;
use std::path::{Path, PathBuf};
use std::process::id as ProcessId;
use zstd::stream::read::Decoder;

#[derive(Clone, Debug)]
pub struct PluginInstaller {
    root: PathBuf,
    max_compressed_bytes: u64,
    max_archive_entries: usize,
    max_files: usize,
    max_unpacked_bytes: u64,
}

#[derive(Clone, Debug)]
struct InstalledPackages {
    root: PathBuf,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct InstalledRegistryOrigin {
    schema: String,
    registry_id: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(rename_all = "camelCase")]
struct InstalledPackageMetadata {
    schema: String,
    package: PluginVersionRef,
    artifact_digest: String,
}

impl InstalledPackages {
    const ORIGIN_SCHEMA: &'static str = "flektor.plugin-install-origin/v1";

    fn new(root: &Path) -> Self {
        Self {
            root: root.to_path_buf(),
        }
    }

    fn reserve(&self, package_id: &str, requested_from: &str) -> Result<bool, PluginError> {
        if requested_from.trim().is_empty() {
            return Err(PluginError::Invalid(
                "installation registry is required".into(),
            ));
        }
        let package_root = self.root.join(package_id);
        let origin_path = package_root.join(".registry.json");
        if origin_path.exists() {
            let origin: InstalledRegistryOrigin = serde_json::from_slice(&fs::read(&origin_path)?)?;
            if origin.schema != Self::ORIGIN_SCHEMA || origin.registry_id.trim().is_empty() {
                return Err(PluginError::Invalid(
                    "installed package registry record is invalid".into(),
                ));
            }
            if origin.registry_id != requested_from {
                return Err(PluginError::RegistryConflict {
                    package_id: package_id.to_owned(),
                    installed_from: origin.registry_id,
                    requested_from: requested_from.to_owned(),
                });
            }
            return Ok(false);
        }

        fs::create_dir_all(&package_root)?;
        let origin = InstalledRegistryOrigin {
            schema: Self::ORIGIN_SCHEMA.into(),
            registry_id: requested_from.to_owned(),
        };
        let temporary = origin_path.with_extension("json.tmp");
        let mut file = fs::File::create(&temporary)?;
        file.write_all(&serde_json::to_vec(&origin)?)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temporary, &origin_path)?;
        #[cfg(unix)]
        fs::File::open(&package_root)?.sync_all()?;
        Ok(true)
    }

    fn release(&self, package_id: &str) -> Result<(), PluginError> {
        let package_root = self.root.join(package_id);
        let origin_path = package_root.join(".registry.json");
        if origin_path.exists() {
            fs::remove_file(origin_path)?;
        }
        if fs::read_dir(&package_root)?.next().is_none() {
            fs::remove_dir(package_root)?;
        }
        Ok(())
    }

    fn registry_id(&self, package_id: &str) -> Result<String, PluginError> {
        let path = self.root.join(package_id).join(".registry.json");
        let origin: InstalledRegistryOrigin = serde_json::from_slice(&fs::read(path)?)?;
        if origin.schema != Self::ORIGIN_SCHEMA || origin.registry_id.trim().is_empty() {
            return Err(PluginError::Invalid(
                "installed package registry record is invalid".into(),
            ));
        }
        Ok(origin.registry_id)
    }
}

fn indexed_asset<'a>(
    index: &'a VerifiedPluginIndex,
    asset_name: &str,
) -> Result<(&'a PluginIndexEntry, &'a PluginArtifact), PluginError> {
    let mut selected = None;
    for entry in &index.index.packages {
        for artifact in &entry.artifacts {
            if artifact.asset_name != asset_name {
                continue;
            }
            if selected.is_some() {
                return Err(PluginError::Invalid(format!(
                    "verified index contains an ambiguous asset name: {asset_name}"
                )));
            }
            selected = Some((entry, artifact));
        }
    }
    selected.ok_or_else(|| {
        PluginError::Invalid(format!(
            "verified index does not contain asset: {asset_name}"
        ))
    })
}

fn verify_indexed_contents(
    index: &PluginIndexEntry,
    artifact: &PluginArtifact,
    manifest: &PluginPackageManifest,
    files: &BTreeMap<String, Vec<u8>>,
    max_files: usize,
    max_unpacked_bytes: u64,
) -> Result<(), PluginError> {
    let target_matches = manifest.target_triple == artifact.target_triple.as_deref().unwrap_or("")
        || (artifact.lane == PluginArtifactLane::Wasm && manifest.target_triple.is_empty());
    if manifest.package_id != index.package_id
        || manifest.version != index.version
        || manifest.lane != artifact.lane
        || manifest.execution_profile != artifact.profile
        || !target_matches
        || manifest.executable != artifact.executable_path
        || manifest.provenance != index.metadata.provenance
        || manifest.engine_compatibility != index.engine_compatibility
        || manifest.protocol_compatibility != index.protocol_compatibility
    {
        return Err(PluginError::Invalid(
            "package manifest does not match the selected index entry".into(),
        ));
    }
    if manifest.permissions_hash()? != index.permissions_hash {
        return Err(PluginError::Invalid(
            "package permissions do not match the index".into(),
        ));
    }
    if artifact.permissions.normalized_hash()? != manifest.permissions_hash()?
        || manifest
            .files
            .get(&manifest.executable)
            .is_none_or(|digest| digest != &artifact.executable_sha256)
    {
        return Err(PluginError::Invalid(
            "artifact execution metadata does not match the package manifest".into(),
        ));
    }
    let manifest_capabilities: BTreeSet<&str> =
        manifest.capabilities.iter().map(String::as_str).collect();
    let indexed_capabilities: BTreeSet<&str> =
        artifact.capabilities.iter().map(String::as_str).collect();
    if manifest_capabilities != indexed_capabilities {
        return Err(PluginError::Invalid(
            "artifact capabilities do not match the package manifest".into(),
        ));
    }
    let manifest_kinds: BTreeSet<&str> = manifest
        .operators
        .iter()
        .map(|operator| operator.kind.as_str())
        .collect();
    let indexed_kinds: BTreeSet<&str> = index.operator_kinds.iter().map(String::as_str).collect();
    if manifest_kinds != indexed_kinds {
        return Err(PluginError::Invalid(
            "operator kinds do not match the signed index".into(),
        ));
    }
    let descriptor_digest = DescriptorDigest::from_descriptors(&manifest.operators)?;
    if descriptor_digest.as_str() != index.operator_descriptors_digest
        || descriptor_digest.as_str() != artifact.operator_descriptors_digest
    {
        return Err(PluginError::Invalid(
            "operator descriptors do not match the index".into(),
        ));
    }
    verify_manifest_files(manifest, files, max_files, max_unpacked_bytes)
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PluginInstallRecovery {
    pub removed_staging: usize,
    pub restored_previous: Vec<PluginVersionRef>,
    pub removed_previous: usize,
}

impl PluginInstaller {
    const MAX_INITIAL_ENTRY_CAPACITY: u64 = 64 * 1024;
    const MAX_ARCHIVE_METADATA_BYTES: u64 = 1024 * 1024;
    const MAX_ARCHIVE_ENTRY_METADATA_BYTES: u64 = 16 * 1024;
    const TAR_BLOCK_BYTES: u64 = 512;
    const MAX_TAR_ENTRY_OVERHEAD_BYTES: u64 = Self::TAR_BLOCK_BYTES * 2;
    const TAR_END_MARKER_BYTES: u64 = Self::TAR_BLOCK_BYTES * 2;

    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self {
            root: root.into(),
            max_compressed_bytes: 64 * 1024 * 1024,
            max_archive_entries: 512,
            max_files: 256,
            max_unpacked_bytes: 256 * 1024 * 1024,
        }
    }

    /// Compressed package size accepted by [`PluginInstaller::for_fuzzing`].
    #[cfg(any(fuzzing, test))]
    pub const FUZZ_MAX_COMPRESSED_BYTES: u64 = 1024 * 1024;

    /// Creates an installer with tight limits so a fuzz input cannot exhaust memory.
    ///
    /// The limits keep the production checks (file count, unpacked bytes, path validation) but
    /// shrink their ceilings; only the package unpacking path is exercised by the harness.
    #[cfg(any(fuzzing, test))]
    #[must_use]
    pub fn for_fuzzing() -> Self {
        Self {
            root: PathBuf::new(),
            max_compressed_bytes: Self::FUZZ_MAX_COMPRESSED_BYTES,
            max_archive_entries: 64,
            max_files: 32,
            max_unpacked_bytes: 8 * 1024 * 1024,
        }
    }

    /// Unpacks and validates an archive without staging it on disk.
    #[cfg(any(fuzzing, test))]
    pub fn unpack_for_fuzzing(&self, archive: &[u8]) -> Result<(), PluginError> {
        if archive.len() as u64 > self.max_compressed_bytes {
            return Err(PluginError::Invalid(
                "package exceeds compressed size limit".into(),
            ));
        }
        self.unpack_tar_zst(archive).map(drop)
    }

    fn entry_buffer(declared: u64) -> Vec<u8> {
        Vec::with_capacity(declared.min(Self::MAX_INITIAL_ENTRY_CAPACITY) as usize)
    }

    fn max_decompressed_bytes(&self) -> u64 {
        self.max_unpacked_bytes
            .saturating_add(Self::MAX_ARCHIVE_METADATA_BYTES)
            .saturating_add(
                (self.max_archive_entries as u64)
                    .saturating_mul(Self::MAX_TAR_ENTRY_OVERHEAD_BYTES),
            )
            .saturating_add(Self::TAR_END_MARKER_BYTES)
    }

    fn validate_archive_bounds(&self, archive: &[u8]) -> Result<(), PluginError> {
        if archive.len() as u64 > self.max_compressed_bytes {
            return Err(PluginError::Invalid(
                "package exceeds compressed size limit".into(),
            ));
        }
        let decoder = Decoder::new(Cursor::new(archive)).map_err(|_error| {
            PluginError::Invalid(format!(
                "invalid zstd package: {error}",
                error = "<redacted>"
            ))
        })?;
        let max_decompressed = self.max_decompressed_bytes();
        let read_limit = max_decompressed.saturating_add(1);
        let mut tar = tar::Archive::new(decoder.take(read_limit));
        let mut archive_entries = 0;
        let mut regular_files = 0;
        let mut regular_file_bytes = 0_u64;
        let mut metadata_bytes = 0_u64;
        {
            let entries = tar.entries().map_err(|_error| {
                PluginError::Invalid(format!(
                    "invalid tar package: {error}",
                    error = "<redacted>"
                ))
            })?;
            for entry in entries.raw(true) {
                if archive_entries >= self.max_archive_entries {
                    return Err(PluginError::Invalid(
                        "package contains too many archive entries".into(),
                    ));
                }
                archive_entries += 1;
                let entry = entry.map_err(|_error| {
                    PluginError::Invalid(format!(
                        "invalid tar entry: {error}",
                        error = "<redacted>"
                    ))
                })?;
                let entry_type = entry.header().entry_type();
                let size = entry.size();
                if entry_type.is_file() {
                    if regular_files >= self.max_files {
                        return Err(PluginError::Invalid(
                            "package contains too many files".into(),
                        ));
                    }
                    regular_files += 1;
                    regular_file_bytes = regular_file_bytes.checked_add(size).ok_or_else(|| {
                        PluginError::Invalid("package exceeds unpacked size limit".into())
                    })?;
                    if regular_file_bytes > self.max_unpacked_bytes {
                        return Err(PluginError::Invalid(
                            "package exceeds unpacked size limit".into(),
                        ));
                    }
                } else if entry_type.is_dir() {
                    if size != 0 {
                        return Err(PluginError::Invalid(
                            "package directory entries must be empty".into(),
                        ));
                    }
                } else if entry_type.is_gnu_longname()
                    || entry_type.is_gnu_longlink()
                    || entry_type.is_pax_local_extensions()
                {
                    if size > Self::MAX_ARCHIVE_ENTRY_METADATA_BYTES {
                        return Err(PluginError::Invalid(
                            "package archive metadata entry exceeds size limit".into(),
                        ));
                    }
                    metadata_bytes = metadata_bytes.checked_add(size).ok_or_else(|| {
                        PluginError::Invalid("package archive metadata exceeds size limit".into())
                    })?;
                    if metadata_bytes > Self::MAX_ARCHIVE_METADATA_BYTES {
                        return Err(PluginError::Invalid(
                            "package archive metadata exceeds size limit".into(),
                        ));
                    }
                } else {
                    return Err(PluginError::Invalid(
                        "package contains an unsupported archive entry".into(),
                    ));
                }
            }
        }

        let mut reader = tar.into_inner();
        let mut trailing_nonzero = false;
        let mut buffer = [0_u8; 8192];
        loop {
            let read = reader.read(&mut buffer).map_err(|_error| {
                PluginError::Invalid(format!(
                    "invalid zstd package: {error}",
                    error = "<redacted>"
                ))
            })?;
            if read == 0 {
                break;
            }
            trailing_nonzero |= buffer[..read].iter().any(|byte| *byte != 0);
        }
        let decompressed_bytes = read_limit.saturating_sub(reader.limit());
        if decompressed_bytes > max_decompressed {
            return Err(PluginError::Invalid(
                "package exceeds decompressed size limit".into(),
            ));
        }
        if trailing_nonzero {
            return Err(PluginError::Invalid(
                "package contains data after the tar archive".into(),
            ));
        }
        Ok(())
    }

    pub fn verify_artifact(
        &self,
        artifact: &PluginArtifact,
        archive: &[u8],
    ) -> Result<(), PluginError> {
        if archive.len() as u64 != artifact.compressed_size {
            return Err(PluginError::Invalid(format!(
                "compressed size mismatch: expected {}, found {}",
                artifact.compressed_size,
                archive.len()
            )));
        }
        if archive.len() as u64 > self.max_compressed_bytes {
            return Err(PluginError::Invalid(
                "package exceeds compressed size limit".into(),
            ));
        }
        let actual = format!("sha256:{}", hex::encode(Sha256::digest(archive)));
        if actual != artifact.sha256 {
            return Err(PluginError::Invalid("archive digest mismatch".into()));
        }
        Ok(())
    }

    pub(crate) fn install_indexed_tar_zst_from_registry(
        &self,
        index: &PluginIndexEntry,
        artifact: &PluginArtifact,
        archive: &[u8],
        registry_id: &str,
    ) -> Result<PathBuf, PluginError> {
        let (manifest, files) = self.unpack_indexed_tar_zst(index, artifact, archive)?;
        self.install_manifest_from_registry(&manifest, &files, registry_id, &artifact.sha256)
    }

    fn unpack_indexed_tar_zst(
        &self,
        index: &PluginIndexEntry,
        artifact: &PluginArtifact,
        archive: &[u8],
    ) -> Result<(PluginPackageManifest, BTreeMap<String, Vec<u8>>), PluginError> {
        self.verify_artifact(artifact, archive)?;
        let (manifest, files) = self.unpack_tar_zst(archive)?;
        verify_indexed_contents(
            index,
            artifact,
            &manifest,
            &files,
            self.max_files,
            self.max_unpacked_bytes,
        )?;
        Ok((manifest, files))
    }

    /// Verifies an archive against a previously authenticated index without installing it.
    ///
    /// The archive asset is selected by exact name. The returned manifest is safe to display for
    /// a permission review; the signed index, artifact digest, manifest, descriptor digest,
    /// permission hash, and file inventory have all been cross-checked.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::Invalid`] for a missing or ambiguous asset, a mismatched package,
    /// or an invalid archive. Signature verification has already been represented by
    /// [`VerifiedPluginIndex`].
    ///
    /// # Panics
    ///
    /// This method does not panic for invalid archive input.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use crate::plugin_manager::{PluginInstaller, VerifiedPluginIndex};
    /// # fn inspect(installer: &PluginInstaller, index: &VerifiedPluginIndex, archive: &[u8]) -> Result<(), Box<dyn std::error::Error>> {
    /// let manifest = installer.verify_indexed_tar_zst(index, "plugin.tar.zst", archive)?;
    /// println!("{}@{}", manifest.package_id, manifest.version);
    /// # Ok(())
    /// # }
    /// ```
    pub fn verify_indexed_tar_zst(
        &self,
        index: &VerifiedPluginIndex,
        asset_name: &str,
        archive: &[u8],
    ) -> Result<PluginPackageManifest, PluginError> {
        let (entry, artifact) = indexed_asset(index, asset_name)?;
        self.unpack_indexed_tar_zst(entry, artifact, archive)
            .map(|(manifest, _)| manifest)
    }

    /// Installs an indexed archive after the caller accepts its normalized permission hash.
    ///
    /// The index must be a [`VerifiedPluginIndex`] and `accepted_permissions_hash` must equal
    /// both the package manifest's normalized permission hash and the signed index entry.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::Invalid`] when consent does not match or any index, artifact,
    /// manifest, or file check fails; filesystem failures are returned as [`PluginError::Io`].
    ///
    /// # Panics
    ///
    /// This method does not panic for invalid archive input.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// # use crate::plugin_manager::{PluginInstaller, VerifiedPluginIndex};
    /// # fn install(installer: &PluginInstaller, index: &VerifiedPluginIndex, archive: &[u8], accepted_hash: &str) -> Result<(), Box<dyn std::error::Error>> {
    /// installer.install_verified_indexed_tar_zst_with_consent(
    ///     index,
    ///     "plugin.tar.zst",
    ///     archive,
    ///     accepted_hash,
    /// )?;
    /// # Ok(())
    /// # }
    /// ```
    pub fn install_verified_indexed_tar_zst_with_consent(
        &self,
        index: &VerifiedPluginIndex,
        asset_name: &str,
        archive: &[u8],
        accepted_permissions_hash: &str,
    ) -> Result<PathBuf, PluginError> {
        let (entry, artifact) = indexed_asset(index, asset_name)?;
        let (manifest, files) = self.unpack_indexed_tar_zst(entry, artifact, archive)?;
        let manifest_consent = PluginConsentKey::for_manifest(&manifest)?;
        let index_consent = PluginConsentKey::for_index(entry)?;
        if accepted_permissions_hash != manifest_consent.normalized_permissions_sha256
            || manifest_consent != index_consent
        {
            return Err(PluginError::Invalid(
                "accepted permissions hash does not match the signed package".into(),
            ));
        }
        self.install_manifest_from_registry(
            &manifest,
            &files,
            index.registry_id(),
            &artifact.sha256,
        )
    }

    pub fn install_verified_indexed_tar_zst_with_trust(
        &self,
        index: &VerifiedPluginIndex,
        asset_name: &str,
        archive: &[u8],
        consent: &PluginConsent,
    ) -> Result<(PathBuf, VerifiedPluginInstall), PluginError> {
        let (entry, artifact) = indexed_asset(index, asset_name)?;
        let (manifest, files) = self.unpack_indexed_tar_zst(entry, artifact, archive)?;
        let manifest_consent = PluginConsentKey::for_manifest(&manifest)?;
        let index_consent = PluginConsentKey::for_index(entry)?;
        let disclosure = ConsentDisclosure::for_target(&manifest.target_triple);
        if consent.key != manifest_consent
            || manifest_consent != index_consent
            || consent.disclosure != disclosure
            || consent.registry != index.registry_id()
        {
            return Err(PluginError::ConsentRequired {
                package_id: index_consent.package_id,
                package_major: index_consent.package_major,
                permissions_hash: index_consent.normalized_permissions_sha256,
            });
        }
        self.install_verified_manifest_with_trust(
            &manifest,
            &files,
            index.registry_id(),
            &artifact.sha256,
        )
    }

    pub(crate) fn install_indexed_tar_zst_with_consent_and_trust(
        &self,
        index: &PluginIndexEntry,
        artifact: &PluginArtifact,
        archive: &[u8],
        consent: Option<&PluginConsent>,
        registry_id: &str,
    ) -> Result<(PathBuf, VerifiedPluginInstall), PluginError> {
        let required = PluginConsentKey::for_index(index)?;
        let disclosure = artifact
            .target_triple
            .as_deref()
            .and_then(ConsentDisclosure::for_target);
        if consent.is_none_or(|value| {
            value.key != required || value.disclosure != disclosure || value.registry != registry_id
        }) {
            return Err(PluginError::ConsentRequired {
                package_id: required.package_id,
                package_major: required.package_major,
                permissions_hash: required.normalized_permissions_sha256,
            });
        }
        let (manifest, files) = self.unpack_indexed_tar_zst(index, artifact, archive)?;
        let manifest_consent = PluginConsentKey::for_manifest(&manifest)?;
        if manifest_consent != required {
            return Err(PluginError::Invalid(
                "accepted permissions hash does not match the signed package".into(),
            ));
        }
        self.install_verified_manifest_with_trust(&manifest, &files, registry_id, &artifact.sha256)
    }

    fn install_verified_manifest_with_trust(
        &self,
        manifest: &PluginPackageManifest,
        files: &BTreeMap<String, Vec<u8>>,
        registry_id: &str,
        artifact_digest: &str,
    ) -> Result<(PathBuf, VerifiedPluginInstall), PluginError> {
        if manifest.lane != PluginArtifactLane::Native {
            return Err(PluginError::Invalid(
                "only native packages can create a sidecar install proof".into(),
            ));
        }
        let executable_sha256 = manifest
            .files
            .get(&manifest.executable)
            .cloned()
            .ok_or_else(|| PluginError::Invalid("package executable digest is missing".into()))?;
        let descriptors_sha256 = DescriptorDigest::from_descriptors(&manifest.operators)?;
        let installed_path =
            self.install_manifest_from_registry(manifest, files, registry_id, artifact_digest)?;
        let executable_path = installed_path.join(&manifest.executable);
        Ok((
            installed_path,
            VerifiedPluginInstall::from_verified_package(
                executable_path,
                executable_sha256,
                descriptors_sha256.as_str().to_owned(),
                manifest.package_id.clone(),
                manifest.version.clone(),
                manifest.target_triple.clone(),
                artifact_digest.to_owned(),
            ),
        ))
    }

    pub(crate) fn install_indexed_tar_zst_with_consent_from_registry(
        &self,
        index: &PluginIndexEntry,
        artifact: &PluginArtifact,
        archive: &[u8],
        consent: Option<&PluginConsent>,
        registry_id: &str,
    ) -> Result<PathBuf, PluginError> {
        let required = PluginConsentKey::for_index(index)?;
        if consent.is_none_or(|value| value.key != required || value.registry != registry_id) {
            return Err(PluginError::ConsentRequired {
                package_id: required.package_id,
                package_major: required.package_major,
                permissions_hash: required.normalized_permissions_sha256,
            });
        }
        self.install_indexed_tar_zst_from_registry(index, artifact, archive, registry_id)
    }

    /// Validates an archive and returns its manifest for a local consent preview.
    ///
    /// The package archive and every declared file digest are checked before the manifest is
    /// returned. This method does not activate or install package contents.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::Invalid`] for malformed, oversized, unsafe, or digest-mismatched
    /// archives, and [`PluginError::Serialization`] when the manifest cannot be decoded.
    ///
    /// # Panics
    ///
    /// This method does not panic for invalid archive input.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use crate::plugin_manager::PluginInstaller;
    ///
    /// let installer = PluginInstaller::new(".flektor/plugins");
    /// let archive = std::fs::read("plugin.tar.zst")?;
    /// let manifest = installer.inspect_tar_zst(&archive)?;
    /// println!("{}@{}", manifest.package_id, manifest.version);
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn inspect_tar_zst(&self, archive: &[u8]) -> Result<PluginPackageManifest, PluginError> {
        if archive.len() as u64 > self.max_compressed_bytes {
            return Err(PluginError::Invalid(
                "package exceeds compressed size limit".into(),
            ));
        }
        let (manifest, files) = self.unpack_tar_zst(archive)?;
        verify_manifest_files(&manifest, &files, self.max_files, self.max_unpacked_bytes)?;
        Ok(manifest)
    }

    /// Installs a local archive only when the caller supplies its displayed permission hash.
    ///
    /// The hash is compared with the normalized permissions from the validated archive before
    /// activation. Registry authenticity is not implied; use
    /// [`super::PluginTrustStore::verify_index`] and [`super::ConfirmedInstall`] for an indexed
    /// package.
    ///
    /// # Errors
    ///
    /// Returns [`PluginError::Invalid`] when the accepted hash differs or the archive fails
    /// validation, and an I/O error when staging or activation fails.
    ///
    /// # Panics
    ///
    /// This method does not panic for invalid archive input.
    ///
    /// # Examples
    ///
    /// ```no_run
    /// use crate::plugin_manager::PluginInstaller;
    ///
    /// let installer = PluginInstaller::new(".flektor/plugins");
    /// let archive = std::fs::read("plugin.tar.zst")?;
    /// let preview = installer.inspect_tar_zst(&archive)?;
    /// let accepted_hash = preview.permissions_hash()?;
    /// installer.install_tar_zst_with_consent(&archive, &accepted_hash)?;
    /// # Ok::<(), Box<dyn std::error::Error>>(())
    /// ```
    pub fn install_tar_zst_with_consent(
        &self,
        archive: &[u8],
        accepted_permissions_hash: &str,
    ) -> Result<PathBuf, PluginError> {
        if archive.len() as u64 > self.max_compressed_bytes {
            return Err(PluginError::Invalid(
                "package exceeds compressed size limit".into(),
            ));
        }
        let (manifest, files) = self.unpack_tar_zst(archive)?;
        let required = PluginConsentKey::for_manifest(&manifest)?;
        if accepted_permissions_hash != required.normalized_permissions_sha256 {
            return Err(PluginError::Invalid(
                "accepted permissions hash does not match the local package".into(),
            ));
        }
        self.install_manifest(&manifest, &files)
    }

    #[cfg(test)]
    pub(crate) fn install_tar_zst(&self, archive: &[u8]) -> Result<PathBuf, PluginError> {
        if archive.len() as u64 > self.max_compressed_bytes {
            return Err(PluginError::Invalid(
                "package exceeds compressed size limit".into(),
            ));
        }
        let (manifest, files) = self.unpack_tar_zst(archive)?;
        self.install_manifest(&manifest, &files)
    }

    fn unpack_tar_zst(
        &self,
        archive: &[u8],
    ) -> Result<(PluginPackageManifest, BTreeMap<String, Vec<u8>>), PluginError> {
        self.validate_archive_bounds(archive)?;
        let decoder = Decoder::new(Cursor::new(archive)).map_err(|_error| {
            PluginError::Invalid(format!(
                "invalid zstd package: {error}",
                error = "<redacted>"
            ))
        })?;
        let mut tar =
            tar::Archive::new(decoder.take(self.max_decompressed_bytes().saturating_add(1)));
        let entries = tar.entries().map_err(|_error| {
            PluginError::Invalid(format!(
                "invalid tar package: {error}",
                error = "<redacted>"
            ))
        })?;
        let mut files = BTreeMap::new();
        let mut seen = BTreeSet::new();
        let mut unpacked_bytes = 0_u64;
        for (archive_entries, entry) in entries.enumerate() {
            if archive_entries >= self.max_archive_entries {
                return Err(PluginError::Invalid(
                    "package contains too many archive entries".into(),
                ));
            }
            let entry = entry.map_err(|_error| {
                PluginError::Invalid(format!("invalid tar entry: {error}", error = "<redacted>"))
            })?;
            let path = entry.path().map_err(|_error| {
                PluginError::Invalid(format!("invalid tar path: {error}", error = "<redacted>"))
            })?;
            let path = path
                .to_str()
                .ok_or_else(|| PluginError::Invalid("package paths must be valid UTF-8".into()))?
                .to_owned();
            validate_relative_path(&path)?;
            if !seen.insert(path.clone()) {
                return Err(PluginError::Invalid(format!(
                    "package contains a duplicate path: {path}"
                )));
            }
            let entry_type = entry.header().entry_type();
            if entry_type.is_dir() {
                continue;
            }
            if !entry_type.is_file() {
                return Err(PluginError::Invalid(format!(
                    "package contains a non-regular file: {path}"
                )));
            }
            if files.len() >= self.max_files {
                return Err(PluginError::Invalid(
                    "package contains too many files".into(),
                ));
            }
            let declared = entry.size();
            let remaining = self.max_unpacked_bytes.saturating_sub(unpacked_bytes);
            if declared > remaining {
                return Err(PluginError::Invalid(
                    "package exceeds unpacked size limit".into(),
                ));
            }
            let mut contents = Self::entry_buffer(declared);
            entry
                .take(declared.saturating_add(1))
                .read_to_end(&mut contents)
                .map_err(|_error| {
                    PluginError::Invalid(format!(
                        "invalid tar contents: {error}",
                        error = "<redacted>"
                    ))
                })?;
            if contents.len() as u64 != declared {
                return Err(PluginError::Invalid(format!(
                    "tar size does not match contents for {path}"
                )));
            }
            unpacked_bytes = unpacked_bytes.saturating_add(contents.len() as u64);
            files.insert(path, contents);
        }
        let manifest = files
            .remove("manifest.json")
            .ok_or_else(|| PluginError::Invalid("package is missing manifest.json".into()))?;
        let manifest: PluginPackageManifest = serde_json::from_slice(&manifest)?;
        manifest.validate()?;
        Ok((manifest, files))
    }

    pub(crate) fn install_manifest(
        &self,
        manifest: &PluginPackageManifest,
        files: &BTreeMap<String, Vec<u8>>,
    ) -> Result<PathBuf, PluginError> {
        manifest.validate()?;
        verify_manifest_files(manifest, files, self.max_files, self.max_unpacked_bytes)?;
        let content = serde_json::to_vec(&(manifest, files))?;
        let digest = format!("sha256:{}", hex::encode(Sha256::digest(content)));
        self.install_manifest_from_registry(manifest, files, "local_unverified", &digest)
    }

    pub(crate) fn install_manifest_from_registry(
        &self,
        manifest: &PluginPackageManifest,
        files: &BTreeMap<String, Vec<u8>>,
        registry_id: &str,
        artifact_digest: &str,
    ) -> Result<PathBuf, PluginError> {
        manifest.validate()?;
        let package = PluginVersionRef::new(
            manifest.package_id.clone(),
            manifest.version.clone(),
            if manifest.lane == PluginArtifactLane::Wasm {
                "wasm32-wasi".to_owned()
            } else {
                manifest.target_triple.clone()
            },
        )?;
        let _lock = self.lock_root()?;
        if let Err(error) =
            verify_manifest_files(manifest, files, self.max_files, self.max_unpacked_bytes)
        {
            self.record_rejection(&package, artifact_digest, "manifest_verification_failed")?;
            return Err(error);
        }
        let destination = self.package_directory(&package);
        let installed = InstalledPackages::new(&self.root);
        let new_origin = match installed.reserve(&manifest.package_id, registry_id) {
            Ok(new_origin) => new_origin,
            Err(error) => {
                self.record_rejection(&package, artifact_digest, "registry_conflict")?;
                return Err(error);
            }
        };
        if destination.exists() {
            let matches_existing = self
                .verify_installed(&package)
                .and_then(|installed| {
                    Ok(serde_json::to_vec(&installed)? == serde_json::to_vec(manifest)?)
                })
                .unwrap_or(false);
            if matches_existing {
                self.ensure_install_metadata(&package, artifact_digest)?;
                return Ok(destination);
            }
            if new_origin {
                installed.release(&manifest.package_id)?;
            }
            self.record_rejection(&package, artifact_digest, "immutable_identity_conflict")?;
            return Err(PluginError::ImmutablePackageIdentity {
                package_id: manifest.package_id.clone(),
                version: manifest.version.clone(),
                target_triple: manifest.target_triple.clone(),
            });
        }
        match self.install_manifest_contents(manifest, files) {
            Ok(path) => {
                self.ensure_install_metadata(&package, artifact_digest)?;
                let ledger = PluginTransitionLedger::new(self.root.join(".transitions"));
                ledger.append(
                    package.clone(),
                    PluginTransitionState::Verified,
                    Some(artifact_digest.to_owned()),
                    "accepted",
                )?;
                ledger.append(
                    package,
                    PluginTransitionState::Installed,
                    Some(artifact_digest.to_owned()),
                    "accepted",
                )?;
                Ok(path)
            }
            Err(error) => {
                if new_origin {
                    installed.release(&manifest.package_id)?;
                }
                self.record_rejection(&package, artifact_digest, "installation_failed")?;
                Err(error)
            }
        }
    }

    /// Keeps another process from changing the installed packages at the same time.
    fn lock_root(&self) -> Result<InterprocessLock, PluginError> {
        fs::create_dir_all(&self.root)?;
        InterprocessLock::acquire(&self.root.join(".install.lock"))
    }

    fn record_rejection(
        &self,
        package: &PluginVersionRef,
        artifact_digest: &str,
        result: &str,
    ) -> Result<(), PluginError> {
        PluginTransitionLedger::new(self.root.join(".transitions")).append(
            package.clone(),
            PluginTransitionState::Rejected,
            Some(artifact_digest.to_owned()),
            result,
        )
    }

    fn install_manifest_contents(
        &self,
        manifest: &PluginPackageManifest,
        files: &BTreeMap<String, Vec<u8>>,
    ) -> Result<PathBuf, PluginError> {
        let destination = self
            .root
            .join(&manifest.package_id)
            .join(&manifest.version)
            .join(&manifest.target_triple);
        let nonce = Utc::now().timestamp_nanos_opt().unwrap_or_default();
        let mut staging = StagingDirectory::new(destination.with_file_name(format!(
            ".{}.{}.staging-{}-{}",
            manifest.version,
            manifest.target_triple,
            ProcessId(),
            nonce
        )));
        if staging.path().exists() {
            fs::remove_dir_all(staging.path())?;
        }
        fs::create_dir_all(staging.path())?;
        stage_files(staging.path(), files)?;
        if manifest.lane == PluginArtifactLane::Native {
            #[cfg(unix)]
            make_executable(staging.path(), &manifest.executable)?;
        }
        fs::write(
            staging.path().join("manifest.json"),
            serde_json::to_vec_pretty(manifest)?,
        )?;
        if let Some(parent) = destination.parent() {
            fs::create_dir_all(parent)?;
        }
        let backup = destination.with_file_name(format!(
            ".{}.{}.previous-{}-{}",
            manifest.version,
            manifest.target_triple,
            ProcessId(),
            nonce
        ));
        if destination.exists() {
            return Err(PluginError::ImmutablePackageIdentity {
                package_id: manifest.package_id.clone(),
                version: manifest.version.clone(),
                target_triple: manifest.target_triple.clone(),
            });
        }
        activate_atomically(&staging, &destination, &backup, false).map_err(|error| {
            if destination.exists() {
                PluginError::ImmutablePackageIdentity {
                    package_id: manifest.package_id.clone(),
                    version: manifest.version.clone(),
                    target_triple: manifest.target_triple.clone(),
                }
            } else {
                error
            }
        })?;
        staging.disarm();
        Ok(destination)
    }

    pub fn recover_interrupted_installs(&self) -> Result<PluginInstallRecovery, PluginError> {
        let mut recovery = PluginInstallRecovery::default();
        if !self.root.exists() {
            return Ok(recovery);
        }

        let _lock = self.lock_root()?;
        for package in fs::read_dir(&self.root)? {
            self.recover_package_install(&package?, &mut recovery)?;
        }
        Ok(recovery)
    }

    fn recover_package_install(
        &self,
        package: &fs::DirEntry,
        recovery: &mut PluginInstallRecovery,
    ) -> Result<(), PluginError> {
        let package_type = package.file_type()?;
        if !package_type.is_dir() || package_type.is_symlink() {
            return Ok(());
        }
        let package_id = package.file_name().to_string_lossy().into_owned();
        if validate_path_component(&package_id, "package_id").is_err() {
            return Ok(());
        }

        for version in fs::read_dir(package.path())? {
            self.recover_version_entry(&package_id, &version?, recovery)?;
        }
        Ok(())
    }

    fn recover_version_entry(
        &self,
        package_id: &str,
        version: &fs::DirEntry,
        recovery: &mut PluginInstallRecovery,
    ) -> Result<(), PluginError> {
        let version_type = version.file_type()?;
        if !version_type.is_dir() || version_type.is_symlink() {
            return Ok(());
        }
        let version_name = version.file_name().to_string_lossy().into_owned();
        if Version::parse(&version_name).is_err() {
            return Ok(());
        }
        self.recover_version(package_id, &version_name, &version.path(), recovery)
    }

    fn recover_version(
        &self,
        package_id: &str,
        version_name: &str,
        version_path: &Path,
        recovery: &mut PluginInstallRecovery,
    ) -> Result<(), PluginError> {
        let mut staging = Vec::new();
        let mut previous = Vec::new();
        for candidate in fs::read_dir(version_path)? {
            let candidate = candidate?;
            let candidate_type = candidate.file_type()?;
            if !candidate_type.is_dir() || candidate_type.is_symlink() {
                continue;
            }
            let name = candidate.file_name().to_string_lossy().into_owned();
            if let Some(target) = interrupted_target(version_name, &name, ".staging-") {
                staging.push((target, candidate.path()));
            } else if let Some(target) = interrupted_target(version_name, &name, ".previous-") {
                previous.push((target, candidate.path()));
            }
        }

        for (target_triple, backup) in previous {
            self.recover_previous_version(
                package_id,
                version_name,
                &target_triple,
                &backup,
                version_path,
                recovery,
            )?;
        }

        for (_, directory) in staging {
            fs::remove_dir_all(directory)?;
            recovery.removed_staging += 1;
        }
        Ok(())
    }

    fn recover_previous_version(
        &self,
        package_id: &str,
        version_name: &str,
        target_triple: &str,
        backup: &Path,
        version_path: &Path,
        recovery: &mut PluginInstallRecovery,
    ) -> Result<(), PluginError> {
        let Ok(reference) = PluginVersionRef::new(
            package_id.to_owned(),
            version_name.to_owned(),
            target_triple.to_owned(),
        ) else {
            return Ok(());
        };
        let destination = version_path.join(target_triple);
        if !destination.exists() {
            if self.verify_directory(backup, &reference).is_ok() {
                fs::rename(backup, &destination)?;
                recovery.restored_previous.push(reference);
            }
        } else if self.verify_directory(&destination, &reference).is_ok() {
            fs::remove_dir_all(backup)?;
            recovery.removed_previous += 1;
        }
        Ok(())
    }

    pub fn verify_installed(
        &self,
        package: &PluginVersionRef,
    ) -> Result<PluginPackageManifest, PluginError> {
        let directory = self.package_directory(package);
        match self.verify_directory(&directory, package) {
            Ok(manifest) => Ok(manifest),
            Err(error) => {
                PluginTransitionLedger::new(self.root.join(".transitions")).append(
                    package.clone(),
                    PluginTransitionState::Quarantined,
                    self.installed_metadata(package)
                        .ok()
                        .map(|metadata| metadata.artifact_digest),
                    "verification_failed",
                )?;
                Err(error)
            }
        }
    }

    pub fn verified_installed_package(
        &self,
        package: &PluginVersionRef,
    ) -> Result<VerifiedInstalledPlugin, PluginError> {
        let manifest = self.verify_installed(package)?;
        let metadata = self.installed_metadata(package)?;
        let executable_digest = manifest
            .files
            .get(&manifest.executable)
            .cloned()
            .ok_or_else(|| PluginError::Invalid("plugin executable digest is missing".into()))?;
        let descriptor_digest = DescriptorDigest::from_descriptors(&manifest.operators)
            .map_err(PluginError::Serialization)?
            .as_str()
            .to_owned();
        let permissions_hash = manifest.permissions_hash()?;
        let registry_id = InstalledPackages::new(&self.root).registry_id(&package.package_id)?;

        Ok(VerifiedInstalledPlugin {
            package: package.clone(),
            source_revision: manifest.provenance.source_revision.clone(),
            manifest,
            artifact_digest: metadata.artifact_digest,
            executable_digest,
            descriptor_digest,
            permissions_hash,
            registry_id,
        })
    }

    pub fn verified_installed_native_with_receipt(
        &self,
        package: &PluginVersionRef,
    ) -> Result<(VerifiedInstalledPlugin, VerifiedPluginInstall), PluginError> {
        let installed = self.verified_installed_package(package)?;
        if installed.manifest().lane != PluginArtifactLane::Native {
            return Err(PluginError::Invalid(
                "only verified native packages can create a sidecar install receipt".into(),
            ));
        }
        let executable_path = self.verified_executable_path(package)?;
        let receipt = VerifiedPluginInstall::from_verified_package(
            executable_path,
            installed.executable_digest().to_owned(),
            installed.descriptor_digest().to_owned(),
            package.package_id.clone(),
            package.version.clone(),
            package.target_triple.clone(),
            installed.artifact_digest().to_owned(),
        );
        Ok((installed, receipt))
    }

    pub fn verified_installed_wasm_component_with_receipt(
        &self,
        package: &PluginVersionRef,
    ) -> Result<(VerifiedInstalledPlugin, PathBuf, VerifiedPluginInstall), PluginError> {
        let installed = self.verified_installed_package(package)?;
        if installed.manifest().lane != PluginArtifactLane::Wasm {
            return Err(PluginError::Invalid(
                "only verified Wasm packages can create a component install receipt".into(),
            ));
        }
        let component_path = self.verified_executable_path(package)?;
        let receipt = VerifiedPluginInstall::from_verified_package(
            component_path.clone(),
            installed.executable_digest().to_owned(),
            installed.descriptor_digest().to_owned(),
            package.package_id.clone(),
            package.version.clone(),
            package.target_triple.clone(),
            installed.artifact_digest().to_owned(),
        );
        Ok((installed, component_path, receipt))
    }

    pub fn verified_executable_path(
        &self,
        package: &PluginVersionRef,
    ) -> Result<PathBuf, PluginError> {
        let manifest = self.verify_installed(package)?;
        Ok(self.package_directory(package).join(manifest.executable))
    }

    fn package_directory(&self, package: &PluginVersionRef) -> PathBuf {
        let target = if package.target_triple == "wasm32-wasi" {
            None
        } else {
            Some(package.target_triple.as_str())
        };
        let directory = self.root.join(&package.package_id).join(&package.version);
        target.map_or(directory.clone(), |target| directory.join(target))
    }

    fn package_metadata_path(&self, package: &PluginVersionRef) -> PathBuf {
        self.root
            .join(".metadata")
            .join(&package.package_id)
            .join(&package.version)
            .join(format!("{}.json", package.target_triple))
    }

    fn ensure_install_metadata(
        &self,
        package: &PluginVersionRef,
        artifact_digest: &str,
    ) -> Result<(), PluginError> {
        let destination = self.package_metadata_path(package);
        if destination.exists() {
            let metadata: InstalledPackageMetadata =
                serde_json::from_slice(&fs::read(&destination)?)?;
            if metadata.schema != "flektor.plugin-install-metadata/v1"
                || metadata.package != *package
                || metadata.artifact_digest.trim().is_empty()
            {
                return Err(PluginError::Invalid(
                    "installed plugin metadata is invalid".into(),
                ));
            }
            return Ok(());
        }
        let parent = destination
            .parent()
            .ok_or_else(|| PluginError::Invalid("plugin metadata path is invalid".into()))?;
        fs::create_dir_all(parent)?;
        let metadata = InstalledPackageMetadata {
            schema: "flektor.plugin-install-metadata/v1".into(),
            package: package.clone(),
            artifact_digest: artifact_digest.to_owned(),
        };
        let bytes = serde_json::to_vec(&metadata)?;
        let nonce = Utc::now().timestamp_nanos_opt().unwrap_or_default();
        let temporary = destination.with_extension(format!("{nonce}.tmp"));
        let mut file = fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temporary, &destination)?;
        #[cfg(unix)]
        fs::File::open(parent)?.sync_all()?;
        Ok(())
    }

    fn installed_metadata(
        &self,
        package: &PluginVersionRef,
    ) -> Result<InstalledPackageMetadata, PluginError> {
        let path = self.package_metadata_path(package);
        let bytes = fs::read(&path).map_err(|error| {
            if error.kind() == IoErrorKind::NotFound {
                PluginError::InstalledArtifactDigestUnavailable
            } else {
                PluginError::Io(error)
            }
        })?;
        let metadata: InstalledPackageMetadata = serde_json::from_slice(&bytes)?;
        if metadata.schema != "flektor.plugin-install-metadata/v1"
            || metadata.package != *package
            || !metadata.artifact_digest.starts_with("sha256:")
        {
            return Err(PluginError::Invalid(
                "installed plugin metadata is invalid".into(),
            ));
        }
        Ok(metadata)
    }

    pub fn uninstall<Q: PinUsageQuery>(
        &self,
        package: &PluginVersionRef,
        pin_usage: &Q,
    ) -> Result<(), PluginError> {
        self.verify_installed(package)?;
        let _lock = self.lock_root()?;
        let metadata = self.installed_metadata(package)?;
        let pin = PackagePinIdentity {
            package: package.clone(),
            artifact_digest: metadata.artifact_digest,
        };
        let active = pin_usage
            .active_executions(&pin)
            .map_err(|_| PluginError::PinUsageUnavailable)?;
        if !active.is_empty() {
            return Err(PluginError::PackagePinned {
                package_id: package.package_id.clone(),
                version: package.version.clone(),
                active_executions: active.len(),
            });
        }
        fs::remove_dir_all(self.package_directory(package))?;
        let metadata_path = self.package_metadata_path(package);
        fs::remove_file(&metadata_path)?;
        Self::remove_empty_parent(metadata_path.parent());
        let version_path = self
            .package_directory(package)
            .parent()
            .map(Path::to_path_buf);
        Self::remove_empty_parent(version_path.as_deref());
        InstalledPackages::new(&self.root).release(&package.package_id)?;
        Ok(())
    }

    fn remove_empty_parent(parent: Option<&Path>) {
        if let Some(parent) = parent
            && fs::read_dir(parent).is_ok_and(|mut entries| entries.next().is_none())
        {
            let _ = fs::remove_dir(parent);
        }
    }

    pub fn list_installed(&self) -> Result<Vec<InstalledPlugin>, PluginError> {
        if !self.root.exists() {
            return Ok(Vec::new());
        }
        let mut installed = Vec::new();
        for package_entry in fs::read_dir(&self.root)? {
            let package_entry = package_entry?;
            if !package_entry.file_type()?.is_dir() {
                continue;
            }
            let package_id = package_entry.file_name().to_string_lossy().into_owned();
            if validate_path_component(&package_id, "package_id").is_err() {
                continue;
            }
            for version_entry in fs::read_dir(package_entry.path())? {
                let version_entry = version_entry?;
                if !version_entry.file_type()?.is_dir() {
                    continue;
                }
                let version = version_entry.file_name().to_string_lossy().into_owned();
                if Version::parse(&version).is_err() {
                    continue;
                }
                let version_path = version_entry.path();
                let mut targets = Vec::new();
                if version_path.join("manifest.json").is_file() {
                    targets.push("wasm32-wasi".to_owned());
                } else {
                    for target_entry in fs::read_dir(&version_path)? {
                        let target_entry = target_entry?;
                        if target_entry.file_type()?.is_dir() {
                            targets.push(target_entry.file_name().to_string_lossy().into_owned());
                        }
                    }
                }
                for target_triple in targets {
                    let package =
                        PluginVersionRef::new(package_id.clone(), version.clone(), target_triple)?;
                    if self.verify_installed(&package).is_err() {
                        continue;
                    }
                    let manifest_path = self.package_directory(&package).join("manifest.json");
                    let installed_at = fs::metadata(manifest_path)
                        .and_then(|metadata| metadata.modified())
                        .map(DateTime::<Utc>::from)
                        .unwrap_or_else(|_| Utc::now());
                    installed.push(InstalledPlugin {
                        package,
                        state: PluginState::Verified,
                        active: false,
                        pinned: false,
                        installed_at,
                    });
                }
            }
        }
        installed.sort_by(|left, right| left.package.cmp(&right.package));
        Ok(installed)
    }

    fn verify_directory(
        &self,
        directory: &Path,
        package: &PluginVersionRef,
    ) -> Result<PluginPackageManifest, PluginError> {
        let metadata = fs::symlink_metadata(directory).map_err(|_error| {
            PluginError::Invalid(format!(
                "installed package is unavailable: {error}",
                error = "<redacted>"
            ))
        })?;
        if !metadata.file_type().is_dir() || metadata.file_type().is_symlink() {
            return Err(PluginError::Invalid(
                "installed package root must be a regular directory".into(),
            ));
        }
        let manifest_path = directory.join("manifest.json");
        let manifest_metadata = fs::symlink_metadata(&manifest_path).map_err(|_error| {
            PluginError::Invalid(format!(
                "installed package is missing manifest.json: {error}",
                error = "<redacted>"
            ))
        })?;
        if !manifest_metadata.file_type().is_file() || manifest_metadata.file_type().is_symlink() {
            return Err(PluginError::Invalid(
                "installed package manifest must be a regular file".into(),
            ));
        }
        let manifest: PluginPackageManifest = serde_json::from_slice(&fs::read(&manifest_path)?)?;
        manifest.validate()?;
        let target_matches = manifest.target_triple == package.target_triple
            || (manifest.lane == PluginArtifactLane::Wasm
                && manifest.target_triple.is_empty()
                && package.target_triple == "wasm32-wasi");
        if manifest.package_id != package.package_id
            || manifest.version != package.version
            || !target_matches
        {
            return Err(PluginError::Invalid(
                "installed manifest does not match its registry identity".into(),
            ));
        }
        let mut files = BTreeMap::new();
        collect_installed_files(directory, directory, &mut files)?;
        if files.len() != manifest.files.len() {
            return Err(PluginError::Invalid(
                "installed package files do not match the manifest exactly".into(),
            ));
        }
        for (relative, bytes) in files {
            let expected = manifest.files.get(&relative).ok_or_else(|| {
                PluginError::Invalid(format!(
                    "installed file is absent from manifest: {relative}",
                    relative = "<redacted>"
                ))
            })?;
            let actual = format!("sha256:{}", hex::encode(Sha256::digest(bytes)));
            if expected != &actual {
                return Err(PluginError::Invalid(format!(
                    "installed file digest mismatch: {relative}",
                    relative = "<redacted>"
                )));
            }
        }
        Ok(manifest)
    }
}

fn interrupted_target(version: &str, name: &str, marker: &str) -> Option<String> {
    let prefix = format!(".{version}.");
    let target = name.strip_prefix(&prefix)?.split_once(marker)?.0;
    if target.is_empty() || !name.starts_with(&format!("{prefix}{target}{marker}")) {
        return None;
    }
    validate_path_component(target, "target_triple")
        .ok()
        .map(|()| target.to_owned())
}

fn collect_installed_files(
    root: &Path,
    directory: &Path,
    files: &mut BTreeMap<String, Vec<u8>>,
) -> Result<(), PluginError> {
    for entry in fs::read_dir(directory)? {
        let entry = entry?;
        let path = entry.path();
        let metadata = fs::symlink_metadata(&path)?;
        if metadata.file_type().is_symlink() {
            return Err(PluginError::Invalid(format!(
                "installed package contains a symlink: {}",
                "<redacted>"
            )));
        }
        if metadata.file_type().is_dir() {
            collect_installed_files(root, &path, files)?;
            continue;
        }
        if !metadata.file_type().is_file() {
            return Err(PluginError::Invalid(format!(
                "installed package contains a non-regular file: {}",
                "<redacted>"
            )));
        }
        let relative = path
            .strip_prefix(root)
            .map_err(|_| PluginError::Invalid("installed package path escaped its root".into()))?
            .to_str()
            .ok_or_else(|| PluginError::Invalid("installed paths must be valid UTF-8".into()))?
            .replace(PathMAINSEPARATOR, "/");
        if relative == "manifest.json" {
            continue;
        }
        validate_relative_path(&relative)?;
        if files.insert(relative, fs::read(path)?).is_some() {
            return Err(PluginError::Invalid(format!(
                "installed package contains a duplicate path: {relative}",
                relative = "<redacted>"
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::PluginInstaller;

    #[test]
    fn archive_entry_initial_reservation_is_bounded() {
        // Arrange
        let declared_size = PluginInstaller::MAX_INITIAL_ENTRY_CAPACITY * 4096;

        // Act
        let buffer = PluginInstaller::entry_buffer(declared_size);

        // Assert
        assert_eq!(
            buffer.capacity(),
            PluginInstaller::MAX_INITIAL_ENTRY_CAPACITY as usize
        );
    }

    #[test]
    fn fuzzing_installer_rejects_archives_over_its_compressed_size_limit() {
        let installer = PluginInstaller::for_fuzzing();
        let archive = vec![0; (PluginInstaller::FUZZ_MAX_COMPRESSED_BYTES + 1) as usize];

        assert!(installer.unpack_for_fuzzing(&archive).is_err());
    }
}
