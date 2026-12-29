use crate::plugin_manager::manager::{
    ConsentDisclosure, ConsentPlatform, PluginConsent, PluginConsentKey, PluginError,
};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process;

#[derive(Clone, Debug)]
pub struct PluginConsentStore {
    root: PathBuf,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct PluginConsentRecord {
    schema: String,
    consent: PluginConsent,
}

impl PluginConsentStore {
    const SCHEMA: &'static str = "flektor.plugin-consent/v1";
    const MAX_RECORDS: usize = 4096;

    #[must_use]
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    pub fn find(
        &self,
        registry: &str,
        key: &PluginConsentKey,
        platform: ConsentPlatform,
    ) -> Result<Option<PluginConsent>, PluginError> {
        let records = self.records()?;
        Ok(records
            .into_iter()
            .filter(|consent| {
                consent.registry == registry && &consent.key == key && consent.platform == platform
            })
            .max_by_key(|consent| consent.approved_at))
    }

    /// Finds the newest approval that lets this machine run a component for `target_triple`.
    ///
    /// An approval that lacks the isolation disclosure of the target does not count, so the user is
    /// asked again.
    pub fn find_component(
        &self,
        registry: &str,
        key: &PluginConsentKey,
        component_grants_sha256: &str,
        target_triple: &str,
    ) -> Result<Option<PluginConsent>, PluginError> {
        let platform = ConsentPlatform::current();
        let disclosure = ConsentDisclosure::for_this_host(target_triple);
        Ok(self
            .records()?
            .into_iter()
            .filter(|consent| {
                consent.registry == registry
                    && &consent.key == key
                    && consent.component_grants_sha256.as_deref() == Some(component_grants_sha256)
                    && consent.platform == platform
                    && consent.disclosure == disclosure
            })
            .max_by_key(|consent| consent.approved_at))
    }

    pub fn find_component_grants(
        &self,
        registry: &str,
        key: &PluginConsentKey,
        component_grants_sha256: &str,
        platform: ConsentPlatform,
    ) -> Result<Option<PluginConsent>, PluginError> {
        Ok(self
            .records()?
            .into_iter()
            .filter(|consent| {
                consent.registry == registry
                    && &consent.key == key
                    && consent.component_grants_sha256.as_deref() == Some(component_grants_sha256)
                    && consent.platform == platform
            })
            .max_by_key(|consent| consent.approved_at))
    }

    pub fn save(&self, consent: &PluginConsent) -> Result<(), PluginError> {
        fs::create_dir_all(&self.root)?;
        let records = self.records()?;
        if records.len() >= Self::MAX_RECORDS {
            return Err(PluginError::Invalid(
                "plugin consent store reached its record limit".into(),
            ));
        }
        let record = PluginConsentRecord {
            schema: Self::SCHEMA.into(),
            consent: consent.clone(),
        };
        let bytes = serde_json::to_vec(&record)?;
        let digest = hex::encode(Sha256::digest(&bytes));
        let nonce = Utc::now().timestamp_nanos_opt().unwrap_or_default();
        let name = format!("consent-{digest}-{}-{nonce}.json", process::id());
        let destination = self.root.join(name);
        let temporary = self.root.join(format!(
            ".{}.tmp",
            destination
                .file_name()
                .unwrap_or_default()
                .to_string_lossy()
        ));
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temporary, &destination)?;
        sync_directory(&self.root)?;
        Ok(())
    }

    fn records(&self) -> Result<Vec<PluginConsent>, PluginError> {
        if !self.root.exists() {
            return Ok(Vec::new());
        }
        let mut paths = fs::read_dir(&self.root)?
            .filter_map(Result::ok)
            .filter(|entry| entry.file_type().is_ok_and(|kind| kind.is_file()))
            .map(|entry| entry.path())
            .filter(|path| {
                path.extension()
                    .is_some_and(|extension| extension == "json")
            })
            .collect::<Vec<_>>();
        paths.sort();
        if paths.len() > Self::MAX_RECORDS {
            return Err(PluginError::Invalid(
                "plugin consent store contains too many records".into(),
            ));
        }
        paths
            .into_iter()
            .map(|path| Self::read_record(&path))
            .collect()
    }

    fn read_record(path: &Path) -> Result<PluginConsent, PluginError> {
        let record: PluginConsentRecord = serde_json::from_slice(&fs::read(path)?)?;
        if record.schema != Self::SCHEMA {
            return Err(PluginError::Invalid(
                "plugin consent record schema is unsupported".into(),
            ));
        }
        Ok(record.consent)
    }
}

fn sync_directory(path: &Path) -> Result<(), PluginError> {
    #[cfg(unix)]
    fs::File::open(path)?.sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

#[cfg(test)]
mod tests {
    use crate::plugin_manager::manager::{
        ConsentDisclosure, ConsentPlatform, PluginConsent, PluginConsentKey, PluginConsentStore,
    };
    use std::env::temp_dir as EnvTempDir;
    use std::fs;
    use std::process::id as ProcessId;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn consent_store_persists_registry_platform_actor_time_and_key() {
        // Arrange
        let root = EnvTempDir().join(format!(
            "flektor-plugin-consent-{}-{}",
            ProcessId(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let store = PluginConsentStore::new(&root);
        let key = PluginConsentKey::new("demo", 1, format!("sha256:{}", "a".repeat(64))).unwrap();
        let consent = PluginConsent::approved_for_install(
            key.clone(),
            "registry-a",
            None,
            "local-operator",
            ConsentPlatform::current(),
        )
        .unwrap();

        // Act
        store.save(&consent).unwrap();
        let loaded = store
            .find("registry-a", &key, ConsentPlatform::current())
            .unwrap()
            .unwrap();
        let _ = fs::remove_dir_all(&root);

        // Assert
        assert_eq!(loaded.key, key);
        assert_eq!(loaded.registry, "registry-a");
        assert_eq!(loaded.actor, "local-operator");
        assert_eq!(loaded.platform, ConsentPlatform::current());
        assert_eq!(loaded.approved_at, consent.approved_at);
    }

    #[test]
    fn consent_lookup_requires_matching_registry_major_permissions_and_platform() {
        // Arrange
        let root = EnvTempDir().join(format!(
            "flektor-plugin-consent-key-{}-{}",
            ProcessId(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let store = PluginConsentStore::new(&root);
        let permissions_hash = format!("sha256:{}", "a".repeat(64));
        let key = PluginConsentKey::new("demo", 1, permissions_hash).unwrap();
        let platform = ConsentPlatform::current();
        let other_platform = if platform == ConsentPlatform::Linux {
            ConsentPlatform::Macos
        } else {
            ConsentPlatform::Linux
        };
        let consent = PluginConsent::approved_for_install(
            key.clone(),
            "registry-a",
            None,
            "local-operator",
            platform,
        )
        .unwrap();
        store.save(&consent).unwrap();
        let changed_permissions =
            PluginConsentKey::new("demo", 1, format!("sha256:{}", "b".repeat(64))).unwrap();
        let changed_major =
            PluginConsentKey::new("demo", 2, format!("sha256:{}", "a".repeat(64))).unwrap();

        // Act
        let matching = store.find("registry-a", &key, platform).unwrap();
        let different_registry = store.find("registry-b", &key, platform).unwrap();
        let different_platform = store.find("registry-a", &key, other_platform).unwrap();
        let different_permissions = store
            .find("registry-a", &changed_permissions, platform)
            .unwrap();
        let different_major = store.find("registry-a", &changed_major, platform).unwrap();
        let _ = fs::remove_dir_all(&root);

        // Assert
        assert!(matching.is_some());
        assert!(different_registry.is_none());
        assert!(different_platform.is_none());
        assert!(different_permissions.is_none());
        assert!(different_major.is_none());
    }

    #[test]
    fn an_approval_without_the_disclosure_of_the_target_is_asked_again() {
        // Arrange
        let directory = tempfile::tempdir().expect("consent directory");
        let store = PluginConsentStore::new(directory.path());
        let key = PluginConsentKey::new("demo", 1, format!("sha256:{}", "a".repeat(64)))
            .expect("consent key");
        let grants = format!("sha256:{}", "b".repeat(64));
        let target = match ConsentPlatform::current() {
            ConsentPlatform::Windows => "x86_64-pc-windows-msvc",
            _ => "aarch64-apple-darwin",
        };
        let approval =
            PluginConsent::approved_for_component(key.clone(), "registry-a", &grants, target)
                .expect("component approval");
        let undisclosed = PluginConsent {
            disclosure: None,
            ..approval.clone()
        };

        // Act
        store.save(&undisclosed).expect("save the old approval");
        let before = store
            .find_component("registry-a", &key, &grants, target)
            .expect("find the old approval");
        store.save(&approval).expect("save the new approval");
        let after = store
            .find_component("registry-a", &key, &grants, target)
            .expect("find the new approval");

        // Assert
        let disclosure = ConsentDisclosure::for_this_host(target);
        assert_eq!(before.is_some(), disclosure.is_none());
        assert_eq!(after.map(|consent| consent.disclosure), Some(disclosure));
    }

    #[test]
    fn a_target_of_another_platform_records_no_disclosure() {
        // Arrange
        let foreign = match ConsentPlatform::current() {
            ConsentPlatform::Windows => "aarch64-apple-darwin",
            _ => "x86_64-pc-windows-msvc",
        };

        // Act
        let disclosures = [foreign, "x86_64-unknown-linux-gnu", "wasm32-wasip2"]
            .map(ConsentDisclosure::for_this_host);

        // Assert
        assert_eq!(disclosures, [None; 3]);
    }
}
