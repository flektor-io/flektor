use crate::plugin_manager::manager::{PluginError, PluginVersionRef};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::env::var;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PluginTransitionState {
    Installed,
    Verified,
    Rejected,
    Quarantined,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PluginTransition {
    schema: String,
    pub package: PluginVersionRef,
    pub state: PluginTransitionState,
    pub actor: String,
    pub occurred_at: DateTime<Utc>,
    pub digest: Option<String>,
    pub result: String,
}

#[derive(Clone, Debug)]
pub struct PluginTransitionLedger {
    root: PathBuf,
}

impl PluginTransitionLedger {
    const SCHEMA: &'static str = "flektor.plugin-transition/v1";
    const MAX_RECORDS: usize = 8192;

    #[must_use]
    pub fn new(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    pub fn append(
        &self,
        package: PluginVersionRef,
        state: PluginTransitionState,
        digest: Option<String>,
        result: impl Into<String>,
    ) -> Result<(), PluginError> {
        fs::create_dir_all(&self.root)?;
        let record = PluginTransition {
            schema: Self::SCHEMA.into(),
            package,
            state,
            actor: Self::actor(),
            occurred_at: Utc::now(),
            digest,
            result: result.into(),
        };
        let bytes = serde_json::to_vec(&record)?;
        let paths = Self::record_paths(&self.root)?;
        if paths.len() >= Self::MAX_RECORDS {
            return Err(PluginError::Invalid(
                "plugin transition ledger reached its record limit".into(),
            ));
        }
        let digest = hex::encode(Sha256::digest(&bytes));
        let nonce = record.occurred_at.timestamp_nanos_opt().unwrap_or_default();
        let destination = self.root.join(format!(
            "transition-{nonce}-{}-{digest}.json",
            process::id()
        ));
        let temporary = self
            .root
            .join(format!(".transition-{}-{nonce}.tmp", process::id()));
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&temporary)?;
        file.write_all(&bytes)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&temporary, &destination)?;
        Self::sync_directory(&self.root)?;
        Ok(())
    }

    pub fn records(&self) -> Result<Vec<PluginTransition>, PluginError> {
        Self::record_paths(&self.root)?
            .into_iter()
            .map(|path| Self::read_record(&path))
            .collect()
    }

    #[expect(
        clippy::disallowed_methods,
        reason = "Local plugin-manager audit records name the operating-system user that ran the command."
    )]
    fn actor() -> String {
        var("USER")
            .or_else(|_| var("USERNAME"))
            .ok()
            .filter(|actor| !actor.trim().is_empty())
            .unwrap_or_else(|| "unknown".into())
    }

    fn record_paths(root: &Path) -> Result<Vec<PathBuf>, PluginError> {
        if !root.exists() {
            return Ok(Vec::new());
        }
        let mut paths = fs::read_dir(root)?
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
                "plugin transition ledger contains too many records".into(),
            ));
        }
        Ok(paths)
    }

    fn read_record(path: &Path) -> Result<PluginTransition, PluginError> {
        let record: PluginTransition = serde_json::from_slice(&fs::read(path)?)?;
        if record.schema != Self::SCHEMA {
            return Err(PluginError::Invalid(
                "plugin transition ledger schema is unsupported".into(),
            ));
        }
        Ok(record)
    }

    fn sync_directory(path: &Path) -> Result<(), PluginError> {
        #[cfg(unix)]
        fs::File::open(path)?.sync_all()?;
        #[cfg(not(unix))]
        let _ = path;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::plugin_manager::manager::{
        PluginTransitionLedger, PluginTransitionState, PluginVersionRef,
    };
    use std::env::temp_dir as EnvTempDir;
    use std::fs;
    use std::process::id as ProcessId;
    use std::time::{SystemTime, UNIX_EPOCH};

    #[test]
    fn transition_ledger_appends_installation_and_verification_metadata() {
        // Arrange
        let root = EnvTempDir().join(format!(
            "flektor-plugin-transitions-{}-{}",
            ProcessId(),
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let ledger = PluginTransitionLedger::new(&root);
        let package = PluginVersionRef::new("demo", "1.0.0", "x86_64-unknown-linux-gnu").unwrap();
        let digest = format!("sha256:{}", "a".repeat(64));

        // Act
        ledger
            .append(
                package.clone(),
                PluginTransitionState::Verified,
                Some(digest.clone()),
                "accepted",
            )
            .unwrap();
        ledger
            .append(
                package.clone(),
                PluginTransitionState::Installed,
                Some(digest.clone()),
                "accepted",
            )
            .unwrap();
        let records = ledger.records().unwrap();
        let _ = fs::remove_dir_all(&root);

        // Assert
        assert_eq!(records.len(), 2);
        assert_eq!(records[0].package, package);
        assert_eq!(records[0].state, PluginTransitionState::Verified);
        assert_eq!(records[0].digest.as_deref(), Some(digest.as_str()));
        assert_eq!(records[0].result, "accepted");
        assert!(!records[0].actor.is_empty());
        assert!(records[0].occurred_at <= records[1].occurred_at);
        assert_eq!(records[1].state, PluginTransitionState::Installed);
    }
}
