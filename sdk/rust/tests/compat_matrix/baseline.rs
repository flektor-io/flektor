//! Layout and integrity manifest of the frozen compatibility baseline.
//!
//! Every fixture under `contracts/1.0.0/fixtures/compat/baseline/` is listed in `manifest.json`
//! with its SHA-256 digest. A fixture may change only through a documented re-baseline that
//! regenerates the files and the manifest together, so an unrecorded edit fails verification.

use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};

use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_json::{from_slice, to_vec_pretty};
use sha2::{Digest, Sha256};

/// One frozen fixture of the baseline.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Fixture {
    NegotiateTranscript,
    RegisterTranscript,
    StartTranscript,
    ResultTranscript,
    Wit,
    Envelopes,
}

impl Fixture {
    pub const ALL: [Self; 6] = [
        Self::NegotiateTranscript,
        Self::RegisterTranscript,
        Self::StartTranscript,
        Self::ResultTranscript,
        Self::Wit,
        Self::Envelopes,
    ];

    #[must_use]
    pub const fn relative_path(self) -> &'static str {
        match self {
            Self::NegotiateTranscript => "transcripts/negotiate.json",
            Self::RegisterTranscript => "transcripts/register.json",
            Self::StartTranscript => "transcripts/start.json",
            Self::ResultTranscript => "transcripts/result.json",
            Self::Wit => "code/wit-1.0.0/node.wit",
            Self::Envelopes => "code/envelopes/envelopes.json",
        }
    }
}

/// Directory holding a copy of the baseline fixtures.
#[derive(Clone, Debug)]
pub struct BaselineDir {
    root: PathBuf,
}

impl BaselineDir {
    pub const RELATIVE: &'static str = "contracts/1.0.0/fixtures/compat/baseline";
    const MANIFEST: &'static str = "manifest.json";

    /// The committed baseline inside the repository.
    #[must_use]
    pub fn frozen() -> Self {
        Self::at(
            Path::new(env!("CARGO_MANIFEST_DIR"))
                .join("../../")
                .join(Self::RELATIVE),
        )
    }

    #[must_use]
    pub fn at(root: impl Into<PathBuf>) -> Self {
        Self { root: root.into() }
    }

    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    #[must_use]
    pub fn path(&self, fixture: Fixture) -> PathBuf {
        self.root.join(fixture.relative_path())
    }

    pub fn read_bytes(&self, fixture: Fixture) -> io::Result<Vec<u8>> {
        fs::read(self.path(fixture))
    }

    pub fn read_text(&self, fixture: Fixture) -> io::Result<String> {
        fs::read_to_string(self.path(fixture))
    }

    pub fn read_json<T: DeserializeOwned>(&self, fixture: Fixture) -> io::Result<T> {
        from_slice(&self.read_bytes(fixture)?).map_err(io::Error::other)
    }

    pub fn write(&self, fixture: Fixture, bytes: &[u8]) -> io::Result<()> {
        let path = self.path(fixture);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        fs::write(path, bytes)
    }

    pub fn write_text_file(&self, relative: &str, bytes: &[u8]) -> io::Result<()> {
        fs::write(self.root.join(relative), bytes)
    }

    pub fn write_json<T: Serialize>(&self, fixture: Fixture, value: &T) -> io::Result<()> {
        let mut bytes = to_vec_pretty(value).map_err(io::Error::other)?;
        bytes.push(b'\n');
        self.write(fixture, &bytes)
    }

    pub fn read_manifest(&self) -> io::Result<BaselineManifest> {
        from_slice(&fs::read(self.root.join(Self::MANIFEST))?).map_err(io::Error::other)
    }

    pub fn write_manifest(&self, manifest: &BaselineManifest) -> io::Result<()> {
        let mut bytes = to_vec_pretty(manifest).map_err(io::Error::other)?;
        bytes.push(b'\n');
        fs::write(self.root.join(Self::MANIFEST), bytes)
    }

    /// Copies every listed fixture and the manifest into `target`.
    pub fn copy_to(&self, target: &Path) -> io::Result<Self> {
        let copy = Self::at(target);
        for fixture in Fixture::ALL {
            copy.write(fixture, &self.read_bytes(fixture)?)?;
        }
        fs::copy(self.root.join(Self::MANIFEST), target.join(Self::MANIFEST))?;
        Ok(copy)
    }

    fn files(&self) -> io::Result<BTreeSet<String>> {
        let mut files = BTreeSet::new();
        let mut pending = vec![self.root.clone()];
        while let Some(directory) = pending.pop() {
            for entry in fs::read_dir(&directory)? {
                let path = entry?.path();
                if path.is_dir() {
                    pending.push(path);
                } else if let Ok(relative) = path.strip_prefix(&self.root) {
                    files.insert(relative.to_string_lossy().replace('\\', "/"));
                }
            }
        }
        files.remove(Self::MANIFEST);
        Ok(files)
    }
}

/// `manifest.json`: the fixtures of a baseline and their SHA-256 digests.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BaselineManifest {
    pub schema_version: u32,
    pub contract_version: String,
    pub reason: String,
    pub migration_guide: Option<String>,
    pub fixtures: Vec<ManifestEntry>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ManifestEntry {
    pub path: String,
    pub sha256: String,
}

/// A difference between a baseline directory and its manifest.
#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ManifestMismatch {
    Missing { path: String },
    Modified { path: String },
    Unlisted { path: String },
}

impl BaselineManifest {
    pub const SCHEMA_VERSION: u32 = 1;

    /// Hashes the fixtures currently stored in `dir`.
    pub fn compute(
        dir: &BaselineDir,
        reason: impl Into<String>,
        migration_guide: Option<String>,
    ) -> io::Result<Self> {
        let fixtures = Fixture::ALL
            .into_iter()
            .map(|fixture| {
                Ok(ManifestEntry {
                    path: fixture.relative_path().to_owned(),
                    sha256: Self::digest(&dir.read_bytes(fixture)?),
                })
            })
            .collect::<io::Result<_>>()?;
        Ok(Self {
            schema_version: Self::SCHEMA_VERSION,
            contract_version: "1.0.0".to_owned(),
            reason: reason.into(),
            migration_guide,
            fixtures,
        })
    }

    /// Lists every fixture that is missing, modified, or present without a manifest entry.
    pub fn verify(&self, dir: &BaselineDir) -> io::Result<Vec<ManifestMismatch>> {
        let mut mismatches = Vec::new();
        let mut unlisted = dir.files()?;
        for entry in &self.fixtures {
            unlisted.remove(&entry.path);
            match fs::read(dir.root().join(&entry.path)) {
                Ok(bytes) if Self::digest(&bytes) == entry.sha256 => {}
                Ok(_) => mismatches.push(ManifestMismatch::Modified {
                    path: entry.path.clone(),
                }),
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    mismatches.push(ManifestMismatch::Missing {
                        path: entry.path.clone(),
                    });
                }
                Err(error) => return Err(error),
            }
        }
        mismatches.extend(
            unlisted
                .into_iter()
                .map(|path| ManifestMismatch::Unlisted { path }),
        );
        Ok(mismatches)
    }

    fn digest(bytes: &[u8]) -> String {
        format!("sha256:{}", hex::encode(Sha256::digest(bytes)))
    }
}
