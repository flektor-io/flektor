use std::env::current_exe as EnvCurrentExe;
use std::ffi::{OsStr, OsString};
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::time::Duration;

use serde::Deserialize;
use serde::Serialize;
#[cfg(not(flektor_embedded))]
use serde::de::DeserializeOwned;
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, Command};
use tokio::time::{Instant, timeout, timeout_at};

const MAX_PROCESS_FRAME_BYTES: usize = 1024 * 1024;

#[derive(Debug, Error)]
pub enum ManagedHostProcessError {
    #[error("managed Host process could not be started")]
    Spawn,
    #[error("managed Host process bootstrap could not be written")]
    Bootstrap,
    #[error("managed Host process startup timed out")]
    StartupTimeout,
    #[error("managed Host process exited before readiness")]
    ExitedBeforeReady,
    #[error("managed Host process readiness could not be read")]
    ReadinessRead,
    #[error("managed Host process readiness is invalid")]
    ReadinessInvalid,
    #[error("managed Host process shutdown failed")]
    Shutdown,
    #[error("managed Host executable could not be located")]
    ExecutableMissing,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub struct ManagedHostProcessReadiness {
    pub protocol: String,
    pub version: String,
    pub endpoint: String,
    #[serde(default)]
    pub http_endpoint: Option<String>,
    #[serde(default)]
    pub token: Option<String>,
}

pub struct ManagedHostProcess {
    child: Child,
    stdin: Option<ChildStdin>,
    readiness: ManagedHostProcessReadiness,
}

impl ManagedHostProcess {
    pub async fn spawn_json<T: Serialize>(
        executable: &Path,
        arguments: &[&str],
        bootstrap: &T,
        expected_protocol: &str,
        expected_version: &str,
        startup_timeout: Duration,
    ) -> Result<Self, ManagedHostProcessError> {
        let mut child = Command::new(executable)
            .args(arguments)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .map_err(|_| ManagedHostProcessError::Spawn)?;
        let startup = Self::read_readiness(
            &mut child,
            bootstrap,
            expected_protocol,
            expected_version,
            startup_timeout,
        )
        .await;
        match startup {
            Ok((stdin, readiness)) => Ok(Self {
                child,
                stdin: Some(stdin),
                readiness,
            }),
            Err(error) => {
                let _ = child.start_kill();
                let _ = child.wait().await;
                Err(error)
            }
        }
    }

    async fn read_readiness<T: Serialize>(
        child: &mut Child,
        bootstrap: &T,
        expected_protocol: &str,
        expected_version: &str,
        startup_timeout: Duration,
    ) -> Result<(ChildStdin, ManagedHostProcessReadiness), ManagedHostProcessError> {
        let mut stdin = child
            .stdin
            .take()
            .ok_or(ManagedHostProcessError::Bootstrap)?;
        let bootstrap =
            serde_json::to_vec(bootstrap).map_err(|_| ManagedHostProcessError::Bootstrap)?;
        if bootstrap.len() > MAX_PROCESS_FRAME_BYTES {
            return Err(ManagedHostProcessError::Bootstrap);
        }
        stdin
            .write_all(&bootstrap)
            .await
            .map_err(|_| ManagedHostProcessError::Bootstrap)?;
        stdin
            .write_all(b"\n")
            .await
            .map_err(|_| ManagedHostProcessError::Bootstrap)?;
        stdin
            .flush()
            .await
            .map_err(|_| ManagedHostProcessError::Bootstrap)?;
        let stdout = child
            .stdout
            .take()
            .ok_or(ManagedHostProcessError::ReadinessRead)?;
        let mut stdout = BufReader::new(stdout).take((MAX_PROCESS_FRAME_BYTES + 1) as u64);
        let mut line = Vec::new();
        let deadline = Instant::now() + startup_timeout;
        let mut buffer = [0_u8; 4096];
        loop {
            let read = timeout_at(deadline, stdout.read(&mut buffer))
                .await
                .map_err(|_| ManagedHostProcessError::StartupTimeout)?
                .map_err(|_| ManagedHostProcessError::ReadinessRead)?;
            if read == 0 {
                if line.is_empty() {
                    return Err(ManagedHostProcessError::ExitedBeforeReady);
                }
                return Err(ManagedHostProcessError::ReadinessInvalid);
            }
            let bytes = &buffer[..read];
            if let Some(end) = bytes.iter().position(|byte| *byte == b'\n') {
                if line.len().saturating_add(end) > MAX_PROCESS_FRAME_BYTES {
                    return Err(ManagedHostProcessError::ReadinessInvalid);
                }
                line.extend_from_slice(&bytes[..end]);
                break;
            }
            line.extend_from_slice(bytes);
            if line.len() > MAX_PROCESS_FRAME_BYTES {
                return Err(ManagedHostProcessError::ReadinessInvalid);
            }
        }
        let readiness = serde_json::from_slice::<ManagedHostProcessReadiness>(&line)
            .map_err(|_| ManagedHostProcessError::ReadinessInvalid)?;
        if readiness.protocol != expected_protocol
            || readiness.version != expected_version
            || readiness.endpoint.is_empty()
        {
            return Err(ManagedHostProcessError::ReadinessInvalid);
        }
        Ok((stdin, readiness))
    }

    pub fn readiness(&self) -> &ManagedHostProcessReadiness {
        &self.readiness
    }

    pub async fn shutdown(
        mut self,
        shutdown_timeout: Duration,
    ) -> Result<(), ManagedHostProcessError> {
        let write_result = if let Some(mut stdin) = self.stdin.take() {
            let frame = br#"{"command":"shutdown"}
"#;
            match stdin.write_all(frame).await {
                Ok(()) => stdin.flush().await,
                Err(error) => Err(error),
            }
        } else {
            Ok(())
        };
        if write_result.is_err() {
            let _ = self.child.start_kill();
            let _ = self.child.wait().await;
            return Err(ManagedHostProcessError::Shutdown);
        }
        match timeout(shutdown_timeout, self.child.wait()).await {
            Ok(Ok(status)) if status.success() => Ok(()),
            Ok(Ok(_)) => Err(ManagedHostProcessError::Shutdown),
            Ok(Err(_)) => Err(ManagedHostProcessError::Shutdown),
            Err(_) => {
                self.child
                    .start_kill()
                    .map_err(|_| ManagedHostProcessError::Shutdown)?;
                self.child
                    .wait()
                    .await
                    .map_err(|_| ManagedHostProcessError::Shutdown)?;
                Err(ManagedHostProcessError::Shutdown)
            }
        }
    }

    pub fn locate_engine_host(
        configured_path: Option<&OsStr>,
    ) -> Result<PathBuf, ManagedHostProcessError> {
        locate_executable(configured_path, "flektor-engine-host")
    }

    #[cfg(not(flektor_embedded))]
    pub fn locate_cli_host(
        configured_path: Option<&OsStr>,
    ) -> Result<PathBuf, ManagedHostProcessError> {
        locate_executable(configured_path, "flektorctl")
    }
}

impl Drop for ManagedHostProcess {
    fn drop(&mut self) {
        let _ = self.child.start_kill();
    }
}

#[cfg(not(flektor_embedded))]
pub fn decode_frame<T: DeserializeOwned>(frame: &[u8]) -> Result<T, ManagedHostProcessError> {
    if frame.len() > MAX_PROCESS_FRAME_BYTES {
        return Err(ManagedHostProcessError::Bootstrap);
    }
    serde_json::from_slice(frame).map_err(|_| ManagedHostProcessError::Bootstrap)
}

/// Directories searched upward from the current executable; covers Cargo layouts that place test
/// executables under `build/<package>/<hash>/out` beside the profile directory.
const EXECUTABLE_SEARCH_DEPTH: usize = 5;

fn locate_executable(
    configured_path: Option<&OsStr>,
    executable_name: &str,
) -> Result<PathBuf, ManagedHostProcessError> {
    if let Some(path) = configured_path {
        let path = PathBuf::from(path);
        return path
            .is_file()
            .then_some(path)
            .ok_or(ManagedHostProcessError::ExecutableMissing);
    }
    let name = executable_file_name(executable_name);
    let current = EnvCurrentExe().map_err(|_| ManagedHostProcessError::ExecutableMissing)?;
    for directory in current.ancestors().skip(1).take(EXECUTABLE_SEARCH_DEPTH) {
        let candidate = directory.join(&name);
        if candidate.is_file() {
            return Ok(candidate);
        }
    }
    Err(ManagedHostProcessError::ExecutableMissing)
}

fn executable_file_name(name: &str) -> OsString {
    if cfg!(windows) {
        format!("{name}.exe").into()
    } else {
        name.into()
    }
}
