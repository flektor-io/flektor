use std::fs::{self, OpenOptions, Permissions};
use std::io::Write;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::PathBuf;
use std::str;

use flektor_docker::DockerConfig;
use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};
use serde_json::{Value, json};
use tempfile::{Builder, TempDir};
use zeroize::Zeroizing;

use crate::provider_docker::engine::DockerLogs;

#[derive(Debug)]
pub(crate) struct SecretFileSet {
    _directory: TempDir,
    files: Vec<SecretFile>,
    values: Vec<Zeroizing<Vec<u8>>>,
}

#[derive(Debug)]
struct SecretFile {
    name: String,
    source: PathBuf,
}

impl SecretFileSet {
    pub(crate) fn prepare(
        config: &DockerConfig,
        resolver: &dyn SecretHandleResolver,
    ) -> Result<Self, OperatorError> {
        let directory = Builder::new()
            .prefix("flektor-docker-")
            .tempdir()
            .map_err(|_| Self::delivery_failed())?;
        fs::set_permissions(directory.path(), Permissions::from_mode(0o700))
            .map_err(|_| Self::delivery_failed())?;
        let mut files = Self {
            _directory: directory,
            files: Vec::with_capacity(config.secret_environment.len()),
            values: Vec::with_capacity(config.secret_environment.len()),
        };
        for (name, reference) in &config.secret_environment {
            let handle = reference
                .strip_prefix("@secret.")
                .ok_or_else(Self::secret_invalid)?;
            let value = Zeroizing::new(
                resolver
                    .resolve(handle)
                    .map_err(|_| Self::delivery_failed())?,
            );
            str::from_utf8(&value).map_err(|_| Self::secret_invalid())?;
            files.write(name, &value)?;
            files.values.push(value);
        }
        Ok(files)
    }

    pub(crate) fn bind_mounts(&self) -> Vec<Value> {
        self.files
            .iter()
            .map(|secret| {
                json!({
                    "Type": "bind",
                    "Source": secret.source,
                    "Target": secret.target(),
                    "ReadOnly": true
                })
            })
            .collect()
    }

    pub(crate) fn environment(&self) -> Vec<String> {
        self.files
            .iter()
            .map(|secret| format!("{}_FILE={}", secret.name, secret.target()))
            .collect()
    }

    pub(crate) fn targets(&self) -> impl Iterator<Item = String> + '_ {
        self.files.iter().map(SecretFile::target)
    }

    pub(crate) fn redact(&self, logs: &mut DockerLogs) {
        for secret in &self.values {
            if secret.is_empty() {
                continue;
            }
            Self::redact_stream(&mut logs.stdout, secret);
            Self::redact_stream(&mut logs.stderr, secret);
        }
    }

    fn redact_stream(output: &mut [u8], secret: &[u8]) {
        if secret.len() <= output.len() {
            for start in 0..=output.len() - secret.len() {
                if output[start..start + secret.len()] == secret[..] {
                    output[start..start + secret.len()].fill(b'*');
                }
            }
        }
        let partial_length = (1..secret.len().min(output.len() + 1))
            .rev()
            .find(|length| output[output.len() - length..] == secret[..*length]);
        if let Some(length) = partial_length {
            let start = output.len() - length;
            output[start..].fill(b'*');
        }
    }

    fn write(&mut self, name: &str, value: &[u8]) -> Result<(), OperatorError> {
        let source = self
            ._directory
            .path()
            .join(format!("secret-{}", self.files.len()));
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o400)
            .open(&source)
            .map_err(|_| Self::delivery_failed())?;
        // The container user is not the Host user and has no capability to skip file permissions, so
        // the file is readable. The private directory around it keeps other Host users out.
        file.write_all(value)
            .and_then(|()| file.set_permissions(Permissions::from_mode(0o444)))
            .map_err(|_| Self::delivery_failed())?;
        drop(file);
        self.files.push(SecretFile {
            name: name.to_owned(),
            source,
        });
        Ok(())
    }

    fn delivery_failed() -> OperatorError {
        OperatorError::new(
            "FLEKTOR.DOCKER.SECRET_DELIVERY_FAILED",
            "Docker secret file delivery failed",
        )
    }

    fn secret_invalid() -> OperatorError {
        OperatorError::new("FLEKTOR.DOCKER.SECRET_INVALID", "Docker secret is invalid")
    }
}

impl SecretFile {
    fn target(&self) -> String {
        format!("/run/secrets/{}", self.name)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::fs;
    use std::os::unix::fs::PermissionsExt;

    use flektor_docker::{DockerConfig, PullPolicy};
    use flektor_plugin_sdk::{OperatorError, SecretHandleResolver};

    use super::SecretFileSet;
    use crate::provider_docker::engine::DockerLogs;

    const SECRET_SENTINEL: &str = "docker-secret-sentinel-7d69e22f";

    #[derive(Default)]
    struct Secrets(BTreeMap<String, Vec<u8>>);

    impl SecretHandleResolver for Secrets {
        fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
            self.0
                .get(handle)
                .cloned()
                .ok_or_else(|| OperatorError::new("TEST.SECRET_MISSING", "secret is missing"))
        }
    }

    fn config() -> DockerConfig {
        DockerConfig {
            image: "alpine@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                .into(),
            args: Vec::new(),
            command: Vec::new(),
            environment: BTreeMap::new(),
            secret_environment: BTreeMap::from([("TOKEN".into(), "@secret.token".into())]),
            pull_policy: PullPolicy::Never,
            daemon_socket: Some("/var/run/docker.sock".into()),
            memory_bytes: 1024 * 1024,
            cpu_nano_cpus: 500_000_000,
            pids_limit: 16,
            writable_bytes: 1024 * 1024,
            mounts: Vec::new(),
            network_mode: Default::default(),
            timeout_ms: 1000,
            max_output_bytes: 1024,
        }
    }

    #[test]
    fn a_private_directory_holds_the_readable_secrets_and_only_file_paths_are_exposed() {
        // Arrange
        let mut secrets = Secrets::default();
        secrets
            .0
            .insert("token".into(), SECRET_SENTINEL.as_bytes().into());

        // Act
        let files = SecretFileSet::prepare(&config(), &secrets).expect("private files");
        let mounts = files.bind_mounts();
        let environment = files.environment();

        // Assert
        let file_path = mounts[0]["Source"].as_str().expect("source path");
        let file_permissions = fs::metadata(file_path)
            .expect("secret file metadata")
            .permissions()
            .mode()
            & 0o777;
        let directory_permissions = fs::metadata(files._directory.path())
            .expect("secret directory metadata")
            .permissions()
            .mode()
            & 0o777;
        assert_eq!(file_permissions, 0o444);
        assert_eq!(directory_permissions, 0o700);
        assert_eq!(environment, ["TOKEN_FILE=/run/secrets/TOKEN"]);
        assert!(mounts[0]["ReadOnly"].as_bool().expect("read-only mount"));
        assert!(
            !environment
                .iter()
                .any(|value| value.contains(SECRET_SENTINEL))
        );
        assert_eq!(
            fs::read(file_path).expect("secret file"),
            SECRET_SENTINEL.as_bytes()
        );
    }

    #[test]
    fn unresolved_secret_is_redacted_and_removes_partial_directory() {
        // Arrange
        let secrets = Secrets::default();
        let config = config();

        // Act
        let result = SecretFileSet::prepare(&config, &secrets);

        // Assert
        let error = result.expect_err("missing secret");
        assert_eq!(error.code, "FLEKTOR.DOCKER.SECRET_DELIVERY_FAILED");
        assert!(!error.message.contains("token"));
    }

    #[test]
    fn collected_logs_replace_resolved_secret_bytes() {
        // Arrange
        let mut secrets = Secrets::default();
        secrets
            .0
            .insert("token".into(), SECRET_SENTINEL.as_bytes().into());
        let files = SecretFileSet::prepare(&config(), &secrets).expect("secret file");
        let mut logs = DockerLogs {
            stdout: SECRET_SENTINEL.as_bytes().to_vec(),
            stderr: format!("prefix:{SECRET_SENTINEL}:suffix").into_bytes(),
            stdout_truncated: false,
            stderr_truncated: false,
        };

        // Act
        files.redact(&mut logs);

        // Assert
        assert!(!String::from_utf8_lossy(&logs.stdout).contains(SECRET_SENTINEL));
        assert!(!String::from_utf8_lossy(&logs.stderr).contains(SECRET_SENTINEL));
        assert_eq!(logs.stdout, vec![b'*'; SECRET_SENTINEL.len()]);
    }

    #[test]
    fn truncated_secret_prefix_is_redacted_at_the_output_boundary() {
        // Arrange
        let mut secrets = Secrets::default();
        secrets
            .0
            .insert("token".into(), SECRET_SENTINEL.as_bytes().into());
        let files = SecretFileSet::prepare(&config(), &secrets).expect("secret file");
        let partial_length = SECRET_SENTINEL.len() - 3;
        let mut logs = DockerLogs {
            stdout: SECRET_SENTINEL.as_bytes()[..partial_length].to_vec(),
            stderr: Vec::new(),
            stdout_truncated: true,
            stderr_truncated: false,
        };

        // Act
        files.redact(&mut logs);

        // Assert
        assert_eq!(logs.stdout, vec![b'*'; partial_length]);
        assert!(logs.stdout_truncated);
    }
}
