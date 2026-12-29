use std::collections::BTreeSet;
use std::fs::{self, File};
use std::io::{self, Read};
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

use flektor_plugin_sdk::{OperatorError, sha256_hex};
use flektor_shell::ShellConfig;
use serde::Deserialize;
use serde_json::json;
use sha2::{Digest, Sha256};

const MAX_ALLOWED_EXECUTABLES: usize = 128;
const MAX_PROCESSES: u32 = 256;
const MAX_MEMORY_MB: u64 = 16 * 1024;
const MAX_CONCURRENT: u32 = 256;
const DEFAULT_MAX_PROCESSES: u32 = 64;
const DEFAULT_MAX_MEMORY_MB: u64 = 512;
const DEFAULT_MAX_CONCURRENT: u32 = 1;

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ShellProviderProfileInput {
    allowed_executables: Vec<AllowedExecutableInput>,
    #[serde(default = "default_max_processes")]
    max_processes: u32,
    #[serde(default = "default_max_memory_mb")]
    max_memory_mb: u64,
    #[serde(default = "default_max_concurrent")]
    max_concurrent: u32,
    #[serde(default = "default_hermetic_network")]
    hermetic_network: bool,
}

#[derive(Clone, Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct AllowedExecutableInput {
    path: PathBuf,
    #[serde(default)]
    sha256: Option<String>,
}

#[derive(Clone, Debug)]
pub(crate) struct ShellProviderProfile {
    executables: Vec<AllowedExecutable>,
    #[cfg(target_os = "linux")]
    max_processes: u32,
    #[cfg(target_os = "linux")]
    max_memory_mb: u64,
    max_concurrent: u32,
    hermetic_network: bool,
    #[cfg(not(target_os = "linux"))]
    development_mode: bool,
    unshare_path: Option<PathBuf>,
}

#[derive(Clone, Debug)]
struct AllowedExecutable {
    path: PathBuf,
    #[cfg_attr(
        not(unix),
        expect(dead_code, reason = "Only Unix starts a process by it.")
    )]
    declared: PathBuf,
    sha256: Option<String>,
}

impl ShellProviderProfile {
    pub(crate) fn parse(
        value: serde_json::Value,
        development_mode: bool,
    ) -> Result<Self, OperatorError> {
        #[cfg(target_os = "linux")]
        let _ = development_mode;

        let input = serde_json::from_value::<ShellProviderProfileInput>(value)
            .map_err(|_| Self::invalid_profile())?;
        if input.allowed_executables.is_empty()
            || input.allowed_executables.len() > MAX_ALLOWED_EXECUTABLES
            || input.max_processes == 0
            || input.max_processes > MAX_PROCESSES
            || input.max_memory_mb == 0
            || input.max_memory_mb > MAX_MEMORY_MB
            || input.max_concurrent == 0
            || input.max_concurrent > MAX_CONCURRENT
        {
            return Err(Self::invalid_profile());
        }

        #[cfg(not(target_os = "linux"))]
        if !development_mode {
            return Err(OperatorError::new(
                "EXTERNAL_POLICY_DENIED",
                "the Shell runner requires Linux process enforcement",
            ));
        }

        let mut seen = BTreeSet::new();
        let mut executables = Vec::with_capacity(input.allowed_executables.len());
        for executable in input.allowed_executables {
            if !executable.path.is_absolute()
                || executable
                    .sha256
                    .as_deref()
                    .is_some_and(|digest| !Self::valid_digest(digest))
            {
                return Err(Self::invalid_profile());
            }
            let path = fs::canonicalize(&executable.path).map_err(|_| Self::invalid_profile())?;
            let metadata = fs::metadata(&path).map_err(|_| Self::invalid_profile())?;
            if !metadata.is_file() || !seen.insert(path.clone()) || !Self::is_executable(&metadata)
            {
                return Err(Self::invalid_profile());
            }
            let allowed = AllowedExecutable {
                path,
                declared: executable.path,
                sha256: executable.sha256,
            };
            allowed.verify_digest()?;
            executables.push(allowed);
        }

        #[cfg(target_os = "linux")]
        let unshare_path = if input.hermetic_network {
            let path = ["/usr/bin/unshare", "/bin/unshare"]
                .into_iter()
                .find_map(|candidate| fs::canonicalize(candidate).ok())
                .ok_or_else(|| {
                    OperatorError::new(
                        "EXTERNAL_CAPABILITY_UNAVAILABLE",
                        "the configured hermetic Shell launcher is unavailable",
                    )
                })?;
            let metadata = fs::metadata(&path).map_err(|_| Self::invalid_profile())?;
            if !metadata.is_file() || !Self::is_executable(&metadata) {
                return Err(Self::invalid_profile());
            }
            Some(path)
        } else {
            None
        };
        #[cfg(not(target_os = "linux"))]
        let unshare_path = None;

        #[cfg(not(target_os = "linux"))]
        if development_mode {
            tracing::warn!(
                event = "shell_provider_development_enforcement_unavailable",
                connector = "shell",
                "Shell profile is running without Linux process enforcement"
            );
        }

        Ok(Self {
            executables,
            #[cfg(target_os = "linux")]
            max_processes: input.max_processes,
            #[cfg(target_os = "linux")]
            max_memory_mb: input.max_memory_mb,
            max_concurrent: input.max_concurrent,
            hermetic_network: input.hermetic_network,
            #[cfg(not(target_os = "linux"))]
            development_mode,
            unshare_path,
        })
    }

    pub(crate) fn resolve_executable(&self, command: &str) -> Result<PathBuf, OperatorError> {
        let requested = Path::new(command);
        if !requested.is_absolute() {
            return Err(Self::policy_denied());
        }
        let path = fs::canonicalize(requested).map_err(|_| Self::policy_denied())?;
        let Some(executable) = self.executables.iter().find(|item| item.path == path) else {
            return Err(Self::policy_denied());
        };
        executable.verify_digest()?;
        Ok(path)
    }

    /// The path the operator allowlisted. Multi-call binaries such as BusyBox read their program
    /// name from it, so a request must not choose that name.
    #[cfg(unix)]
    pub(crate) fn declared_path<'a>(&'a self, canonical: &'a Path) -> &'a Path {
        self.executables
            .iter()
            .find(|item| item.path == canonical)
            .map_or(canonical, |item| item.declared.as_path())
    }

    pub(crate) fn journal_fingerprint(
        &self,
        config: &ShellConfig,
    ) -> Result<String, OperatorError> {
        let executable_path = self.resolve_executable(&config.command)?;
        let executable = self
            .executables
            .iter()
            .find(|executable| executable.path == executable_path)
            .ok_or_else(Self::policy_denied)?;
        let executable_digest = AllowedExecutable::digest_file(&executable.path)
            .map_err(|_| Self::invalid_profile())?;
        let fingerprint_material = {
            let base = json!({
            "config": config,
            "executableDigest": executable_digest,
            "hermeticNetwork": self.hermetic_network,
            });
            #[cfg(target_os = "linux")]
            {
                let mut material = base;
                material["maxProcesses"] = json!(self.max_processes());
                material["maxMemoryMb"] = json!(self.max_memory_mb());
                material
            }
            #[cfg(not(target_os = "linux"))]
            {
                base
            }
        };
        let bytes =
            serde_json::to_vec(&fingerprint_material).map_err(|_| Self::invalid_profile())?;
        Ok(format!("sha256:{}", sha256_hex(&bytes)))
    }

    #[cfg(target_os = "linux")]
    pub(crate) const fn max_processes(&self) -> u32 {
        self.max_processes
    }

    #[cfg(target_os = "linux")]
    pub(crate) const fn max_memory_mb(&self) -> u64 {
        self.max_memory_mb
    }

    pub(crate) const fn max_concurrent(&self) -> u32 {
        self.max_concurrent
    }

    pub(crate) const fn hermetic_network(&self) -> bool {
        self.hermetic_network
    }

    #[cfg(not(target_os = "linux"))]
    pub(crate) const fn development_mode(&self) -> bool {
        self.development_mode
    }

    pub(crate) fn unshare_path(&self) -> Option<&Path> {
        self.unshare_path.as_deref()
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn execution_paths(&self) -> impl Iterator<Item = &Path> {
        self.executables
            .iter()
            .map(|executable| executable.path.as_path())
            .chain(self.unshare_path.as_deref())
    }

    fn valid_digest(value: &str) -> bool {
        value.strip_prefix("sha256:").is_some_and(|digest| {
            digest.len() == 64
                && digest
                    .bytes()
                    .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        })
    }

    fn invalid_profile() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_POLICY_DENIED",
            "Shell provider profile is invalid",
        )
    }

    fn policy_denied() -> OperatorError {
        OperatorError::new(
            "EXTERNAL_POLICY_DENIED",
            "Shell executable is outside the Host allowlist",
        )
    }

    #[cfg(unix)]
    fn is_executable(metadata: &fs::Metadata) -> bool {
        metadata.permissions().mode() & 0o111 != 0
    }

    #[cfg(not(unix))]
    fn is_executable(_metadata: &fs::Metadata) -> bool {
        true
    }
}

impl AllowedExecutable {
    fn verify_digest(&self) -> Result<(), OperatorError> {
        let Some(expected) = &self.sha256 else {
            return Ok(());
        };
        let actual =
            Self::digest_file(&self.path).map_err(|_| ShellProviderProfile::policy_denied())?;
        if &actual == expected {
            Ok(())
        } else {
            Err(ShellProviderProfile::policy_denied())
        }
    }

    fn digest_file(path: &Path) -> io::Result<String> {
        let mut file = File::open(path)?;
        let mut buffer = [0_u8; 64 * 1024];
        let mut digest = Sha256::new();
        loop {
            let read = file.read(&mut buffer)?;
            if read == 0 {
                break;
            }
            digest.update(&buffer[..read]);
        }
        const HEX: &[u8; 16] = b"0123456789abcdef";
        let mut encoded = String::with_capacity("sha256:".len() + 64);
        encoded.push_str("sha256:");
        for byte in digest.finalize() {
            encoded.push(char::from(HEX[usize::from(byte >> 4)]));
            encoded.push(char::from(HEX[usize::from(byte & 0x0f)]));
        }
        Ok(encoded)
    }
}

const fn default_max_processes() -> u32 {
    DEFAULT_MAX_PROCESSES
}

const fn default_max_memory_mb() -> u64 {
    DEFAULT_MAX_MEMORY_MB
}

const fn default_max_concurrent() -> u32 {
    DEFAULT_MAX_CONCURRENT
}

const fn default_hermetic_network() -> bool {
    true
}

#[cfg(test)]
mod tests {
    use super::{AllowedExecutable, ShellProviderProfile};
    use serde_json::json;
    use std::env::current_exe as EnvCurrentExe;
    use std::path::PathBuf;

    fn profile(path: &PathBuf) -> serde_json::Value {
        json!({
            "allowedExecutables": [{"path": path}],
            "hermeticNetwork": false
        })
    }

    #[test]
    fn profile_accepts_an_absolute_executable_allowlist() {
        // Arrange
        let executable = EnvCurrentExe().expect("test executable path");

        // Act
        let result = ShellProviderProfile::parse(profile(&executable), true);

        // Assert
        assert!(result.is_ok());
    }

    #[test]
    fn profile_accepts_a_matching_executable_digest() {
        // Arrange
        let executable = EnvCurrentExe().expect("test executable path");
        let digest = AllowedExecutable::digest_file(&executable).expect("executable digest");
        let mut input = profile(&executable);
        input["allowedExecutables"][0]["sha256"] = json!(digest);

        // Act
        let result = ShellProviderProfile::parse(input, true);

        // Assert
        assert!(result.is_ok());
        assert!(
            result
                .expect("valid digest profile")
                .resolve_executable(executable.to_str().expect("UTF-8 executable path"))
                .is_ok()
        );
    }

    #[test]
    fn profile_rejects_a_relative_executable_path() {
        // Arrange
        let profile = json!({
            "allowedExecutables": [{"path": "bin/tool"}],
            "hermeticNetwork": false
        });

        // Act
        let result = ShellProviderProfile::parse(profile, true);

        // Assert
        assert_eq!(
            result.expect_err("relative path is rejected").code,
            "EXTERNAL_POLICY_DENIED"
        );
    }

    #[test]
    fn profile_rejects_an_invalid_digest() {
        // Arrange
        let executable = EnvCurrentExe().expect("test executable path");
        let mut profile = profile(&executable);
        profile["allowedExecutables"][0]["sha256"] = json!("sha256:invalid");

        // Act
        let result = ShellProviderProfile::parse(profile, true);

        // Assert
        assert_eq!(
            result.expect_err("invalid digest is rejected").code,
            "EXTERNAL_POLICY_DENIED"
        );
    }

    #[test]
    fn profile_rejects_a_digest_that_does_not_match_the_executable() {
        // Arrange
        let executable = EnvCurrentExe().expect("test executable path");
        let mut profile = profile(&executable);
        profile["allowedExecutables"][0]["sha256"] = json!(format!("sha256:{}", "0".repeat(64)));

        // Act
        let result = ShellProviderProfile::parse(profile, true);

        // Assert
        assert_eq!(
            result.expect_err("mismatched digest is rejected").code,
            "EXTERNAL_POLICY_DENIED"
        );
    }

    #[test]
    fn command_outside_the_host_allowlist_is_rejected() {
        // Arrange
        let executable = EnvCurrentExe().expect("test executable path");
        let profile =
            ShellProviderProfile::parse(profile(&executable), true).expect("valid test profile");

        // Act
        let result = profile.resolve_executable("/bin/sh");

        // Assert
        assert_eq!(
            result.expect_err("unlisted executable is denied").code,
            "EXTERNAL_POLICY_DENIED"
        );
    }

    #[cfg(not(target_os = "linux"))]
    #[test]
    fn development_profile_keeps_hermetic_mode_fail_closed_without_a_launcher() {
        // Arrange
        let executable = EnvCurrentExe().expect("test executable path");
        let input = json!({
            "allowedExecutables": [{"path": executable}],
            "hermeticNetwork": true
        });

        // Act
        let profile = ShellProviderProfile::parse(input, true)
            .expect("development mode permits an unsupported runner profile");

        // Assert
        assert!(profile.hermetic_network());
        assert!(profile.unshare_path().is_none());
    }

    #[cfg(not(target_os = "linux"))]
    #[test]
    fn non_development_profile_rejects_unsupported_shell_runner() {
        // Arrange
        let executable = EnvCurrentExe().expect("test executable path");
        let input = profile(&executable);

        // Act
        let result = ShellProviderProfile::parse(input, false);

        // Assert
        assert_eq!(
            result
                .expect_err("production profile requires Linux enforcement")
                .code,
            "EXTERNAL_POLICY_DENIED"
        );
    }
}
