//! Commands for connector authors: create, test, validate, and package one local project.

use std::collections::BTreeMap;
use std::env::consts::EXE_SUFFIX;
use std::fs::{self, OpenOptions};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use clap::{Args, Subcommand};
use flektor_host::plugin_manager::{
    ComponentBootstrap, NativePluginPackageInput, OperatorDescriptor, PluginInstaller,
    PluginPackageManifest, PluginPermissions, PluginProvenance,
};
use flektor_plugin_sdk::{ComponentExecutionPolicy, SidecarPackageManifest};
use serde::Deserialize;
use serde::de::DeserializeOwned;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::process::Command;
use tokio::time::timeout;

use crate::commands::plugin::{manifest_summary, run_sidecar};
use crate::operation_error::OperationError;

const PROJECT_FILE: &str = "flektor-plugin.json";
const BUILDER: &str = "flektorctl plugin package";
const METADATA_ARGUMENT: &str = "--flektor-package-metadata";
const METADATA_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_PACKAGE_ID_BYTES: usize = 64;
/// The Rust packages that a project resolves from a source checkout, with their directories.
const SOURCE_PACKAGES: [(&str, &str); 6] = [
    ("flektor-contracts", "engine/host-api"),
    ("flektor-core", "engine/core"),
    ("flektor-host", "hosting"),
    ("flektor-plugin-sdk", "plugins/api"),
    ("flektor-runtime", "engine/runtime"),
    ("flektor-sdk", "sdk/rust"),
];

#[derive(Clone, Debug, Subcommand)]
pub enum PluginAuthorCommand {
    /// Create a connector project in a new directory
    Init(PluginInitArgs),
    /// Run the project fixtures against the built executable
    Test(PluginProjectArgs),
    /// Check the identity, descriptors, and permissions of the built executable
    Validate(PluginProjectArgs),
    /// Write a local, unsigned package archive
    Package(PluginPackageArgs),
}

impl PluginAuthorCommand {
    /// Runs the command on local files only. It does not read a context or contact a Host.
    pub async fn execute(self) -> Result<Value, OperationError> {
        match self {
            Self::Init(args) => args.run(),
            Self::Test(args) => args.test().await,
            Self::Validate(args) => args.validate().await,
            Self::Package(args) => args.package().await,
        }
    }

    pub const fn name(&self) -> &'static str {
        match self {
            Self::Init(_) => "plugin init",
            Self::Test(_) => "plugin test",
            Self::Validate(_) => "plugin validate",
            Self::Package(_) => "plugin package",
        }
    }
}

#[derive(Clone, Debug, Args)]
pub struct PluginInitArgs {
    /// Directory to create. It must not exist or must be empty
    pub directory: PathBuf,
    /// Package identity in lowercase letters, digits, and hyphens [default: the directory name]
    #[arg(long)]
    pub package_id: Option<String>,
    /// Flektor source checkout that supplies packages that are not in a registry
    #[arg(long, value_name = "CHECKOUT")]
    pub sdk_source: Option<PathBuf>,
}

#[derive(Clone, Debug, Args)]
pub struct PluginProjectArgs {
    /// Project directory that contains flektor-plugin.json
    pub directory: PathBuf,
    /// Built executable [default: the release build in the project target directory]
    #[arg(long)]
    pub executable: Option<PathBuf>,
}

#[derive(Clone, Debug, Args)]
pub struct PluginPackageArgs {
    #[command(flatten)]
    pub project: PluginProjectArgs,
    /// Directory for the archive
    #[arg(long, value_name = "DIRECTORY")]
    pub out: PathBuf,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ProjectFile {
    engine_compatibility: String,
    protocol_compatibility: String,
    permissions: PluginPermissions,
    provenance: ProjectProvenance,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ProjectProvenance {
    source_revision: String,
    repository: String,
}

/// The identity that the executable reports about itself.
#[derive(Deserialize)]
struct ReleaseMetadata {
    manifest: SidecarPackageManifest,
    operators: Vec<OperatorDescriptor>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FixtureFile {
    operator: String,
    cases: Vec<FixtureCase>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct FixtureCase {
    name: String,
    input: Value,
    #[serde(default)]
    output: Option<Value>,
    #[serde(default)]
    error_code: Option<String>,
}

/// A project whose executable was inspected and matches its declaration.
struct InspectedProject {
    manifest: PluginPackageManifest,
    files: BTreeMap<String, Vec<u8>>,
    executable: PathBuf,
    descriptors_digest: String,
}

impl FixtureCase {
    fn accepts(&self, complete: Option<&[u8]>, fail: Option<&[u8]>) -> bool {
        match (&self.output, &self.error_code, complete, fail) {
            (Some(expected), None, Some(actual), None) => {
                serde_json::from_slice::<Value>(actual).is_ok_and(|actual| actual == *expected)
            }
            (None, Some(expected), None, Some(actual)) => serde_json::from_slice::<Value>(actual)
                .is_ok_and(|actual| actual["code"].as_str() == Some(expected)),
            _ => false,
        }
    }
}

impl PluginInitArgs {
    fn run(&self) -> Result<Value, OperationError> {
        let name = self
            .directory
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default();
        let package_id = self.package_id.as_deref().unwrap_or(name);
        if !Self::is_package_id(package_id) {
            return Err(OperationError::Usage(
                "the package id must start with a letter and use lowercase letters, digits, and hyphens; set --package-id",
            ));
        }
        let patch = self
            .sdk_source
            .as_deref()
            .map(Self::source_patch)
            .transpose()?;
        Self::create_empty_directory(&self.directory)?;
        let namespace = format!("example.{}", package_id.replace('-', "_"));
        let render = |template: &str| {
            template
                .replace("\r\n", "\n")
                .replace("@OPERATOR_NAMESPACE@", &namespace.to_uppercase())
                .replace("@PACKAGE_ID@", package_id)
                .replace("@NAMESPACE@", &namespace)
                .replace("@SDK_VERSION@", env!("CARGO_PKG_VERSION"))
        };
        let mut cargo = render(include_str!("../../templates/connector/Cargo.toml.txt"));
        cargo.push_str(&patch.unwrap_or_default());
        let files = [
            ("Cargo.toml", cargo),
            (
                "src/main.rs",
                render(include_str!("../../templates/connector/main.rs.txt")),
            ),
            (
                PROJECT_FILE,
                render(include_str!(
                    "../../templates/connector/flektor-plugin.json"
                )),
            ),
            (
                "fixtures/echo.json",
                render(include_str!("../../templates/connector/fixtures.json")),
            ),
            (
                "README.md",
                render(include_str!("../../templates/connector/README.md.txt")),
            ),
            (".gitignore", "/target\n/dist\n".to_owned()),
        ];
        for (path, content) in &files {
            AuthorFiles::write_new(&self.directory.join(path), content.as_bytes())?;
        }
        Ok(json!({
            "project": self.directory,
            "packageId": package_id,
            "files": files.iter().map(|(path, _)| *path).collect::<Vec<_>>(),
            "source": if self.sdk_source.is_some() { "checkout" } else { "registry" },
        }))
    }

    fn is_package_id(value: &str) -> bool {
        value.len() <= MAX_PACKAGE_ID_BYTES
            && value.starts_with(|first: char| first.is_ascii_lowercase())
            && !value.ends_with('-')
            && !value.contains("--")
            && value
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
    }

    fn source_patch(checkout: &Path) -> Result<String, OperationError> {
        let checkout = checkout
            .canonicalize()
            .map_err(|source| OperationError::io(checkout, source))?;
        let mut patch = String::from("\n[patch.crates-io]\n");
        for (name, directory) in SOURCE_PACKAGES {
            let path = checkout.join(directory);
            if !path.join("Cargo.toml").is_file() {
                return Err(OperationError::Usage(
                    "--sdk-source must name the root of a Flektor source checkout",
                ));
            }
            // JSON string escapes are also valid in a TOML basic string.
            let path = path.to_string_lossy();
            let path = json!(path.strip_prefix(r"\\?\").unwrap_or(&path));
            patch.push_str(&format!("{name} = {{ path = {path} }}\n"));
        }
        Ok(patch)
    }

    fn create_empty_directory(directory: &Path) -> Result<(), OperationError> {
        fs::create_dir_all(directory).map_err(|source| OperationError::io(directory, source))?;
        let mut entries =
            fs::read_dir(directory).map_err(|source| OperationError::io(directory, source))?;
        if entries.next().is_some() {
            return Err(OperationError::Usage(
                "the project directory is not empty; existing files are never replaced",
            ));
        }
        Ok(())
    }
}

impl PluginProjectArgs {
    async fn validate(&self) -> Result<Value, OperationError> {
        let project = self.inspect().await?;
        let mut summary = manifest_summary(&project.manifest, &project.executable);
        summary["valid"] = json!(true);
        Ok(summary)
    }

    async fn test(&self) -> Result<Value, OperationError> {
        let project = self.inspect().await?;
        let fixtures = Self::read_fixtures(&self.directory.join("fixtures"))?;
        let calls = fixtures
            .iter()
            .flat_map(|fixture| {
                fixture
                    .cases
                    .iter()
                    .map(|case| (fixture.operator.clone(), case.input.clone()))
            })
            .collect::<Vec<_>>();
        if calls.is_empty() {
            return Err(OperationError::checks_failed(
                "NO_FIXTURES",
                "the project has no fixture cases",
            ));
        }
        let digest = project.manifest.files[&project.manifest.executable].clone();
        let session = run_sidecar(&project.manifest, project.executable, digest, &calls)
            .await
            .map_err(|error| match error {
                // The process is the author's own, so its failure is shown instead of redacted.
                OperationError::Sidecar { detail } => {
                    OperationError::checks_failed("SIDECAR_FAILED", &detail)
                }
                other => other,
            })?;
        if session.descriptors_sha256 != project.descriptors_digest {
            return Err(OperationError::checks_failed(
                "DESCRIPTOR_MISMATCH",
                "the running process describes other operators than its package metadata",
            ));
        }
        let cases = fixtures.iter().flat_map(|fixture| &fixture.cases);
        let failed = cases
            .zip(&session.responses)
            .filter(|(case, response)| {
                !case.accepts(response.complete.as_deref(), response.fail.as_deref())
            })
            .map(|(case, _)| case.name.as_str())
            .collect::<Vec<_>>();
        let report =
            json!({"cases": calls.len(), "passed": calls.len() - failed.len(), "failed": failed});
        if failed.is_empty() {
            Ok(report)
        } else {
            Err(OperationError::PluginChecks { checks: report })
        }
    }

    async fn inspect(&self) -> Result<InspectedProject, OperationError> {
        let declaration: ProjectFile = AuthorFiles::read_json(&self.directory.join(PROJECT_FILE))?;
        let executable = match &self.executable {
            Some(path) => path.clone(),
            None => self.default_executable()?,
        };
        let executable = executable
            .canonicalize()
            .map_err(|source| OperationError::io(&executable, source))?;
        let metadata = ReleaseMetadata::read(&executable).await?;
        let packaged_name = format!("bin/{}{EXE_SUFFIX}", metadata.manifest.identity.package_id);
        let (manifest, files) =
            PluginPackageManifest::native_from_executable(NativePluginPackageInput {
                package_id: metadata.manifest.identity.package_id,
                version: metadata.manifest.identity.package_version,
                target_triple: ComponentBootstrap::host_target().map_err(OperationError::from)?,
                executable: packaged_name,
                executable_path: executable.clone(),
                execution_profile: ComponentExecutionPolicy::TrustedNative,
                engine_compatibility: declaration.engine_compatibility,
                protocol_compatibility: declaration.protocol_compatibility,
                permissions: declaration.permissions,
                capabilities: metadata.manifest.capabilities.into_iter().collect(),
                operators: metadata.operators,
                provenance: PluginProvenance::new(
                    declaration.provenance.source_revision,
                    declaration.provenance.repository,
                    BUILDER,
                )
                .map_err(OperationError::package_invalid)?,
            })
            .map_err(OperationError::package_invalid)?;
        manifest
            .permissions_hash()
            .map_err(OperationError::package_invalid)?;
        if manifest.operators.is_empty() {
            return Err(OperationError::checks_failed(
                "NO_OPERATORS",
                "the package has no operators",
            ));
        }
        Ok(InspectedProject {
            manifest,
            files,
            executable,
            descriptors_digest: metadata.manifest.operator_descriptors_digest,
        })
    }

    fn default_executable(&self) -> Result<PathBuf, OperationError> {
        let canonical = self
            .directory
            .canonicalize()
            .map_err(|source| OperationError::io(&self.directory, source))?;
        let release = canonical.join("target").join("release");
        let mut found = fs::read_dir(&release)
            .into_iter()
            .flatten()
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| Self::is_executable_candidate(path));
        match (found.next(), found.next()) {
            (Some(path), None) => Ok(path),
            (None, _) => Err(OperationError::Usage(
                "no release build was found in the project; run cargo build --release or set --executable",
            )),
            (Some(_), Some(_)) => Err(OperationError::Usage(
                "the project has more than one release executable; set --executable",
            )),
        }
    }

    #[cfg(windows)]
    fn is_executable_candidate(path: &Path) -> bool {
        path.is_file() && path.extension().is_some_and(|extension| extension == "exe")
    }

    #[cfg(not(windows))]
    fn is_executable_candidate(path: &Path) -> bool {
        use std::os::unix::fs::PermissionsExt;

        path.extension().is_none()
            && path.metadata().is_ok_and(|metadata| {
                metadata.is_file() && metadata.permissions().mode() & 0o111 != 0
            })
    }

    fn read_fixtures(directory: &Path) -> Result<Vec<FixtureFile>, OperationError> {
        let mut paths = fs::read_dir(directory)
            .map_err(|source| OperationError::io(directory, source))?
            .map(|entry| entry.map(|entry| entry.path()))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|source| OperationError::io(directory, source))?;
        paths.retain(|path| {
            path.extension()
                .is_some_and(|extension| extension == "json")
        });
        paths.sort();
        paths
            .iter()
            .map(|path| AuthorFiles::read_json(path))
            .collect()
    }
}

impl PluginPackageArgs {
    async fn package(&self) -> Result<Value, OperationError> {
        let project = self.project.inspect().await?;
        let manifest = &project.manifest;
        let archive = manifest
            .encode_tar_zst(&project.files)
            .map_err(OperationError::from)?;
        // The installer applies its own limits, so an archive that it refuses is never written.
        let read_back = PluginInstaller::new(&self.out)
            .inspect_tar_zst(&archive)
            .map_err(OperationError::from)?;
        fs::create_dir_all(&self.out).map_err(|source| OperationError::io(&self.out, source))?;
        let path = self.out.join(format!(
            "{}-{}-{}.tar.zst",
            manifest.package_id, manifest.version, manifest.target_triple
        ));
        AuthorFiles::write_new(&path, &archive)?;
        Ok(json!({
            "archive": path,
            "sha256": format!("sha256:{}", hex::encode(Sha256::digest(&archive))),
            "signed": false,
            "package": manifest_summary(&read_back, &project.executable),
        }))
    }
}

impl ReleaseMetadata {
    async fn read(executable: &Path) -> Result<Self, OperationError> {
        let output = Command::new(executable)
            .arg(METADATA_ARGUMENT)
            .stdin(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true)
            .output();
        let output = timeout(METADATA_TIMEOUT, output)
            .await
            .map_err(|_elapsed| {
                OperationError::checks_failed(
                    "METADATA_TIMEOUT",
                    "the executable did not print its package metadata in time",
                )
            })?
            .map_err(|source| OperationError::io(executable, source))?;
        if !output.status.success() {
            return Err(OperationError::checks_failed(
                "METADATA_FAILED",
                "the executable failed while it printed its package metadata",
            ));
        }
        serde_json::from_slice(&output.stdout).map_err(|_error| {
            OperationError::checks_failed(
                "METADATA_INVALID",
                "the executable did not print Flektor package metadata",
            )
        })
    }
}

/// Files that an author command reads or creates. An existing file is never replaced.
struct AuthorFiles;

impl AuthorFiles {
    fn read_json<T: DeserializeOwned>(path: &Path) -> Result<T, OperationError> {
        let bytes = fs::read(path).map_err(|source| OperationError::io(path, source))?;
        serde_json::from_slice(&bytes).map_err(|source| OperationError::Json {
            path: path.to_path_buf(),
            source,
        })
    }

    fn write_new(path: &Path, bytes: &[u8]) -> Result<(), OperationError> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).map_err(|source| OperationError::io(parent, source))?;
        }
        let mut file = match OpenOptions::new().write(true).create_new(true).open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {
                return Err(OperationError::Usage(
                    "the output file already exists; existing files are never replaced",
                ));
            }
            Err(source) => return Err(OperationError::io(path, source)),
        };
        file.write_all(bytes)
            .map_err(|source| OperationError::io(path, source))
    }
}
