#[cfg(unix)]
use std::fs::Permissions as FsPermissions;
use std::fs::canonicalize as FsCanonicalize;
use std::fs::create_dir as FsCreateDir;
#[cfg(unix)]
use std::fs::set_permissions as FsSetPermissions;
use std::fs::symlink_metadata as FsSymlinkMetadata;
use std::io::ErrorKind as IoErrorKind;
use std::path::{Component, Path, PathBuf};
use std::process::{ExitStatus, Stdio};
use std::time::Duration;
use std::time::Instant as TimeInstant;

use flektor_plugin_sdk::{
    CancellationContext, ConnectorErrorKind, OperatorError, SecretHandleResolver,
};
use flektor_shell::{ShellConfig, ShellOutput};
use serde_json::json;
use tokio::io::AsyncRead;
use tokio::process::{Child, Command};
use tokio::time::{Instant, sleep_until, timeout};

#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;

#[cfg(target_os = "linux")]
use flektor_plugin_sdk::sandbox_linux::{Generation, PreparedEnforcement};
#[cfg(target_os = "linux")]
use tokio::time::sleep;

use super::{CapturedOutput, read_limited, redact_captured_output};
use crate::provider_shell::profile::ShellProviderProfile;

const PROCESS_TERMINATION_TIMEOUT: Duration = Duration::from_secs(2);
#[cfg(target_os = "linux")]
const PROCESS_EMPTY_POLL: Duration = Duration::from_millis(10);
#[cfg(target_os = "linux")]
const HERMETIC_PROBE_TIMEOUT: Duration = Duration::from_secs(2);

pub(crate) struct ShellRunner;

struct Interruption<'a> {
    cancellation: &'a CancellationContext,
    deadline: Instant,
}

impl ShellRunner {
    pub(crate) async fn run(
        config: &ShellConfig,
        profile: &ShellProviderProfile,
        secrets: &dyn SecretHandleResolver,
        cancellation: &CancellationContext,
        invocation_deadline: Option<TimeInstant>,
    ) -> Result<ShellOutput, OperatorError> {
        config.validate()?;
        if cancellation.is_cancelled() {
            return Err(ShellRunner::external_error(
                "EXTERNAL_CANCELLED",
                "external operation was cancelled before launch",
                ConnectorErrorKind::Cancelled,
            ));
        }

        let executable = profile.resolve_executable(&config.command)?;
        let directory = ShellRunner::private_directory()?;
        let root = FsCanonicalize(directory.path()).map_err(|_| {
            ShellRunner::capability_unavailable("private Shell working directory is unavailable")
        })?;
        let working_directory =
            ShellRunner::working_directory(&root, config.working_directory.as_deref())?;

        let mut secret_values = Vec::with_capacity(config.secret_environment.len());
        let mut secret_environment = Vec::with_capacity(config.secret_environment.len());
        for (name, reference) in &config.secret_environment {
            let handle = reference
                .strip_prefix("@secret.")
                .ok_or_else(|| ShellRunner::policy_denied("Shell secret reference is invalid"))?;
            let value = secrets.resolve(handle).map_err(|_| {
                ShellRunner::external_error(
                    "EXTERNAL_AUTH_FAILED",
                    "Shell secret could not be resolved",
                    ConnectorErrorKind::Authentication,
                )
            })?;
            let text = String::from_utf8(value.clone()).map_err(|_| {
                ShellRunner::policy_denied("Shell secret environment value is not UTF-8")
            })?;
            secret_values.push(value);
            secret_environment.push((name.as_str(), text));
        }

        if profile.hermetic_network() {
            ShellRunner::verify_hermetic_launcher(profile).await?;
        }

        let launched_executable = profile.unshare_path().unwrap_or(&executable);
        let mut command = Command::new(launched_executable);
        if profile.hermetic_network() {
            command.args(["--user", "--map-root-user", "--net", "--"]);
            command.arg(&executable);
        } else {
            #[cfg(unix)]
            command.arg0(profile.declared_path(&executable));
        }
        command
            .args(&config.args)
            .env_clear()
            .envs(&config.environment)
            .envs(secret_environment)
            .current_dir(&working_directory)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);
        #[cfg(unix)]
        command.process_group(0);

        #[cfg(target_os = "linux")]
        let allowed_executables = profile
            .execution_paths()
            .map(Path::to_path_buf)
            .collect::<Vec<_>>();
        #[cfg(target_os = "linux")]
        let prepared = PreparedEnforcement::prepare_shell(
            "shell",
            profile.max_memory_mb(),
            profile.max_processes(),
            &working_directory,
            &allowed_executables,
        )
        .map_err(|_| {
            ShellRunner::capability_unavailable("Linux process enforcement is unavailable")
        })?;
        #[cfg(target_os = "linux")]
        prepared.install_in_child(&mut command);
        #[cfg(not(target_os = "linux"))]
        if !profile.development_mode() {
            return Err(ShellRunner::capability_unavailable(
                "Linux process enforcement is unavailable",
            ));
        }

        let mut child = command.spawn().map_err(|_| {
            if profile.hermetic_network() {
                ShellRunner::capability_unavailable("hermetic Shell launcher could not be started")
            } else {
                ShellRunner::external_error(
                    "EXTERNAL_SPAWN_FAILED",
                    "allowlisted Shell command could not be started",
                    ConnectorErrorKind::Transient,
                )
            }
        })?;
        #[cfg(target_os = "linux")]
        let generation = prepared.commit();

        let Some(stdout) = child.stdout.take() else {
            return Err(ShellRunner::stop_after_setup_failure(
                &mut child,
                "Shell stdout capture is unavailable",
                #[cfg(target_os = "linux")]
                &generation,
            )
            .await);
        };
        let Some(stderr) = child.stderr.take() else {
            return Err(ShellRunner::stop_after_setup_failure(
                &mut child,
                "Shell stderr capture is unavailable",
                #[cfg(target_os = "linux")]
                &generation,
            )
            .await);
        };

        let operation_deadline = Instant::now() + Duration::from_millis(config.timeout_ms);
        let deadline = invocation_deadline.map_or(operation_deadline, |deadline| {
            Instant::from_std(deadline).min(operation_deadline)
        });
        let collected = ShellRunner::collect_until(
            &mut child,
            stdout,
            stderr,
            config.max_output_bytes,
            &secret_values,
            Interruption {
                cancellation,
                deadline,
            },
            #[cfg(target_os = "linux")]
            &generation,
        )
        .await;

        #[cfg(target_os = "linux")]
        if collected.is_err() {
            if !generation.is_empty().unwrap_or(false) {
                return Err(ShellRunner::outcome_uncertain());
            }
            // A shell that retries a refused fork only ends at the deadline.
            let limit_exceeded = collected
                .as_ref()
                .is_err_and(|error| error.code == "EXTERNAL_TIMEOUT")
                && generation.limits_exceeded().unwrap_or(false);
            generation.cleanup();
            if limit_exceeded {
                return Err(ShellRunner::limit_exceeded());
            }
        }
        let (status, stdout, stderr) = collected?;

        #[cfg(target_os = "linux")]
        {
            let limit_exceeded = match generation.limits_exceeded() {
                Ok(limit_exceeded) => limit_exceeded,
                Err(_) => {
                    if ShellRunner::terminate_generation_children(&generation).await {
                        generation.cleanup();
                    }
                    return Err(ShellRunner::outcome_uncertain());
                }
            };
            if !ShellRunner::terminate_generation_children(&generation).await {
                return Err(ShellRunner::outcome_uncertain());
            }
            generation.cleanup();
            if limit_exceeded {
                return Err(ShellRunner::limit_exceeded());
            }
        }

        let (stdout, stdout_truncated) =
            redact_captured_output(stdout, config.max_output_bytes, &secret_values);
        let (stderr, stderr_truncated) =
            redact_captured_output(stderr, config.max_output_bytes, &secret_values);
        let output = ShellOutput {
            exit_code: status.code(),
            success: status.success(),
            stdout_truncated,
            stderr_truncated,
            stdout: Self::output_text(&stdout, config.max_output_bytes),
            stderr: Self::output_text(&stderr, config.max_output_bytes),
        };
        if !status.success() {
            let mut error = ShellRunner::external_error(
                "EXTERNAL_REMOTE_FAILED",
                "allowlisted Shell command returned a non-zero exit status",
                ConnectorErrorKind::Terminal,
            );
            if let Some(exit_code) = status.code() {
                error.details.insert("exitCode".into(), json!(exit_code));
            }
            return Err(error);
        }
        Ok(output)
    }

    fn private_directory() -> Result<tempfile::TempDir, OperatorError> {
        let directory = tempfile::Builder::new()
            .prefix("flektor-shell-")
            .tempdir()
            .map_err(|_| {
                Self::capability_unavailable("private Shell working directory is unavailable")
            })?;
        #[cfg(unix)]
        FsSetPermissions(directory.path(), FsPermissions::from_mode(0o700)).map_err(|_| {
            Self::capability_unavailable("private Shell working directory is unavailable")
        })?;
        Ok(directory)
    }

    fn working_directory(root: &Path, configured: Option<&str>) -> Result<PathBuf, OperatorError> {
        let Some(configured) = configured.filter(|path| !path.is_empty()) else {
            return Ok(root.to_path_buf());
        };
        let relative = Path::new(configured);
        if relative.is_absolute()
            || relative.components().any(|component| {
                matches!(
                    component,
                    Component::ParentDir | Component::RootDir | Component::Prefix(_)
                )
            })
        {
            return Err(Self::policy_denied(
                "Shell working directory must remain inside the private invocation directory",
            ));
        }
        let mut canonical = root.to_path_buf();
        for component in relative.components() {
            let Component::Normal(name) = component else {
                continue;
            };
            let candidate = canonical.join(name);
            match FsSymlinkMetadata(&candidate) {
                Ok(metadata) if metadata.file_type().is_symlink() || !metadata.is_dir() => {
                    return Err(Self::policy_denied(
                        "Shell working directory cannot contain symlinks or files",
                    ));
                }
                Ok(_) => {}
                Err(error) if error.kind() == IoErrorKind::NotFound => {
                    FsCreateDir(&candidate).map_err(|_| {
                        Self::policy_denied("Shell working directory could not be created")
                    })?;
                }
                Err(_) => {
                    return Err(Self::policy_denied(
                        "Shell working directory could not be inspected",
                    ));
                }
            }
            canonical = FsCanonicalize(candidate).map_err(|_| {
                Self::policy_denied("Shell working directory could not be resolved")
            })?;
            if !canonical.starts_with(root) {
                return Err(Self::policy_denied(
                    "Shell working directory escaped the private invocation directory",
                ));
            }
        }
        Ok(canonical)
    }

    async fn collect_until(
        child: &mut Child,
        stdout: impl AsyncRead + Unpin,
        stderr: impl AsyncRead + Unpin,
        maximum: usize,
        secrets: &[Vec<u8>],
        interruption: Interruption<'_>,
        #[cfg(target_os = "linux")] generation: &Generation,
    ) -> Result<(ExitStatus, CapturedOutput, CapturedOutput), OperatorError> {
        let Interruption {
            cancellation,
            deadline,
        } = interruption;
        enum CollectionEvent {
            Complete(Result<(ExitStatus, CapturedOutput, CapturedOutput), OperatorError>),
            Cancelled,
            TimedOut,
        }

        let event = {
            let collect = Self::collect_output(child, stdout, stderr, maximum, secrets);
            tokio::pin!(collect);
            tokio::select! {
                biased;
                () = cancellation.cancelled() => CollectionEvent::Cancelled,
                () = sleep_until(deadline) => CollectionEvent::TimedOut,
                result = &mut collect => CollectionEvent::Complete(result),
            }
        };

        match event {
            CollectionEvent::Complete(Ok(result)) => Ok(result),
            CollectionEvent::Complete(Err(error)) => {
                if Self::terminate_process_tree(
                    child,
                    #[cfg(target_os = "linux")]
                    Some(generation),
                )
                .await
                {
                    Err(error)
                } else {
                    Err(Self::outcome_uncertain())
                }
            }
            CollectionEvent::Cancelled => {
                if Self::terminate_process_tree(
                    child,
                    #[cfg(target_os = "linux")]
                    Some(generation),
                )
                .await
                {
                    Err(Self::external_error(
                        "EXTERNAL_CANCELLED",
                        "external operation was cancelled after process termination",
                        ConnectorErrorKind::Cancelled,
                    ))
                } else {
                    Err(Self::outcome_uncertain())
                }
            }
            CollectionEvent::TimedOut => {
                if Self::terminate_process_tree(
                    child,
                    #[cfg(target_os = "linux")]
                    Some(generation),
                )
                .await
                {
                    Err(Self::external_error(
                        "EXTERNAL_TIMEOUT",
                        "external operation exceeded its deadline",
                        ConnectorErrorKind::Timeout,
                    ))
                } else {
                    Err(Self::outcome_uncertain())
                }
            }
        }
    }

    async fn collect_output(
        child: &mut Child,
        stdout: impl AsyncRead + Unpin,
        stderr: impl AsyncRead + Unpin,
        maximum: usize,
        secrets: &[Vec<u8>],
    ) -> Result<(ExitStatus, CapturedOutput, CapturedOutput), OperatorError> {
        let (status, stdout, stderr) = tokio::join!(
            child.wait(),
            read_limited(stdout, maximum, secrets),
            read_limited(stderr, maximum, secrets)
        );
        let status =
            status.map_err(|_| Self::capability_unavailable("Shell process wait failed"))?;
        Ok((status, stdout?, stderr?))
    }

    async fn terminate_process_tree(
        child: &mut Child,
        #[cfg(target_os = "linux")] generation: Option<&Generation>,
    ) -> bool {
        #[cfg(unix)]
        let process_group = if let Some(pid) = child.id() {
            Self::signal_process_group(pid).await
        } else {
            true
        };
        #[cfg(not(unix))]
        let process_group = child.start_kill().is_ok();

        #[cfg(target_os = "linux")]
        let cgroup_terminated =
            generation.is_none_or(|generation| generation.terminate_all().is_ok());
        #[cfg(not(target_os = "linux"))]
        let cgroup_terminated = true;
        let reaped = timeout(PROCESS_TERMINATION_TIMEOUT, child.wait())
            .await
            .is_ok_and(|result| result.is_ok());
        #[cfg(target_os = "linux")]
        let empty = if let Some(generation) = generation {
            Self::wait_for_empty(generation).await
        } else {
            true
        };
        #[cfg(all(unix, not(target_os = "linux")))]
        let empty = if let Some(pid) = child.id() {
            Self::process_group_is_empty(pid).await
        } else {
            process_group
        };
        #[cfg(not(any(unix, target_os = "linux")))]
        let empty = false;

        #[cfg(target_os = "linux")]
        {
            let _ = process_group;
            cgroup_terminated && reaped && empty
        }
        #[cfg(not(target_os = "linux"))]
        {
            process_group && cgroup_terminated && reaped && empty
        }
    }

    #[cfg(unix)]
    async fn signal_process_group(pid: u32) -> bool {
        let group = format!("-{pid}");
        Command::new("/bin/kill")
            .args(["-KILL", group.as_str()])
            .status()
            .await
            .is_ok_and(|status| status.success())
    }

    #[cfg(all(unix, not(target_os = "linux")))]
    async fn process_group_is_empty(pid: u32) -> bool {
        let group = format!("-{pid}");
        Command::new("/bin/kill")
            .args(["-0", group.as_str()])
            .status()
            .await
            .is_ok_and(|status| !status.success())
    }

    #[cfg(target_os = "linux")]
    async fn terminate_generation_children(generation: &Generation) -> bool {
        match generation.is_empty() {
            Ok(true) => true,
            Ok(false) => {
                generation.terminate_all().is_ok() && Self::wait_for_empty(generation).await
            }
            Err(_) => false,
        }
    }

    #[cfg(target_os = "linux")]
    async fn wait_for_empty(generation: &Generation) -> bool {
        let deadline = Instant::now() + PROCESS_TERMINATION_TIMEOUT;
        loop {
            match generation.is_empty() {
                Ok(true) => return true,
                Ok(false) if Instant::now() < deadline => sleep(PROCESS_EMPTY_POLL).await,
                Ok(false) | Err(_) => return false,
            }
        }
    }

    #[cfg(target_os = "linux")]
    async fn verify_hermetic_launcher(profile: &ShellProviderProfile) -> Result<(), OperatorError> {
        let launcher = profile.unshare_path().ok_or_else(|| {
            Self::capability_unavailable("hermetic Shell launcher is not configured")
        })?;
        let true_path = ["/usr/bin/true", "/bin/true"]
            .into_iter()
            .find(|path| Path::new(path).is_file())
            .ok_or_else(|| Self::capability_unavailable("hermetic Shell probe is unavailable"))?;
        let mut probe = Command::new(launcher);
        probe
            .args(["--user", "--map-root-user", "--net", "--", true_path])
            .env_clear()
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        #[cfg(unix)]
        probe.process_group(0);
        let mut child = probe
            .spawn()
            .map_err(|_| Self::capability_unavailable("hermetic Shell launcher is unavailable"))?;
        match timeout(HERMETIC_PROBE_TIMEOUT, child.wait()).await {
            Ok(Ok(status)) if status.success() => Ok(()),
            Ok(Ok(_)) => Err(Self::capability_unavailable(
                "hermetic Shell network namespace is unavailable",
            )),
            Ok(Err(_)) => Err(Self::capability_unavailable(
                "hermetic Shell launcher failed during preflight",
            )),
            Err(_) => {
                let terminated = Self::terminate_process_tree(
                    &mut child,
                    #[cfg(target_os = "linux")]
                    None,
                )
                .await;
                if terminated {
                    Err(Self::capability_unavailable(
                        "hermetic Shell launcher exceeded its preflight deadline",
                    ))
                } else {
                    Err(Self::outcome_uncertain())
                }
            }
        }
    }

    #[cfg(not(target_os = "linux"))]
    async fn verify_hermetic_launcher(
        _profile: &ShellProviderProfile,
    ) -> Result<(), OperatorError> {
        Err(Self::capability_unavailable(
            "hermetic Shell networking is unavailable on this platform",
        ))
    }

    fn output_text(bytes: &[u8], maximum: usize) -> String {
        let mut output = String::from_utf8_lossy(&bytes[..bytes.len().min(maximum)]).into_owned();
        while output.len() > maximum {
            output.pop();
        }
        output
    }

    async fn stop_after_setup_failure(
        child: &mut Child,
        message: &'static str,
        #[cfg(target_os = "linux")] generation: &Generation,
    ) -> OperatorError {
        #[cfg(target_os = "linux")]
        let terminated = Self::terminate_process_tree(child, Some(generation)).await;
        #[cfg(not(target_os = "linux"))]
        let terminated = Self::terminate_process_tree(child).await;
        if terminated {
            #[cfg(target_os = "linux")]
            generation.cleanup();
            Self::capability_unavailable(message)
        } else {
            Self::outcome_uncertain()
        }
    }

    fn external_error(
        code: &'static str,
        message: &'static str,
        kind: ConnectorErrorKind,
    ) -> OperatorError {
        OperatorError::new(code, message).with_kind(kind)
    }

    fn capability_unavailable(message: &'static str) -> OperatorError {
        Self::external_error(
            "EXTERNAL_CAPABILITY_UNAVAILABLE",
            message,
            ConnectorErrorKind::NotFound,
        )
    }

    fn policy_denied(message: &'static str) -> OperatorError {
        Self::external_error(
            "EXTERNAL_POLICY_DENIED",
            message,
            ConnectorErrorKind::Policy,
        )
    }

    #[cfg(target_os = "linux")]
    fn limit_exceeded() -> OperatorError {
        Self::external_error(
            "EXTERNAL_LIMIT_EXCEEDED",
            "Shell process exceeded a configured process or memory limit",
            ConnectorErrorKind::RateLimited,
        )
    }

    fn outcome_uncertain() -> OperatorError {
        Self::external_error(
            "EXTERNAL_OUTCOME_UNCERTAIN",
            "Shell process termination could not be confirmed",
            ConnectorErrorKind::Transient,
        )
    }
}

#[cfg(test)]
#[cfg(unix)]
mod tests {
    use super::{ShellProviderProfile, ShellRunner};
    use flektor_hosting_testkit::RedactionProbe;
    use flektor_plugin_sdk::{CancellationContext, OperatorError, SecretHandleResolver};
    use flektor_shell::ShellConfig;
    use serde_json::json;
    use std::collections::BTreeMap;
    #[cfg(target_os = "linux")]
    use std::env::{current_exe as EnvCurrentExe, var_os as EnvVarOs};
    use std::fs;
    #[cfg(target_os = "linux")]
    use std::hint::black_box as HintBlackBox;
    #[cfg(target_os = "linux")]
    use std::net::TcpListener as NetTcpListener;
    use std::os::unix::fs::PermissionsExt;
    use std::os::unix::fs::symlink as OsUnixFsSymlink;
    use std::path::{Path, PathBuf};
    #[cfg(not(target_os = "linux"))]
    use std::process::Command as FixtureCommand;
    #[cfg(target_os = "linux")]
    use std::process::id as ProcessId;
    use std::time::Duration;
    #[cfg(not(target_os = "linux"))]
    use tokio::task::yield_now as TaskYieldNow;
    use tokio::time::sleep as TimeSleep;
    use tokio::time::timeout as TimeTimeout;

    struct TestSecrets;

    impl SecretHandleResolver for TestSecrets {
        fn resolve(&self, handle: &str) -> Result<Vec<u8>, OperatorError> {
            match handle {
                "TOKEN" => Ok(b"sensitive-shell-value".to_vec()),
                _ => Err(OperatorError::new(
                    "SECRET_NOT_FOUND",
                    "missing test secret",
                )),
            }
        }
    }

    struct ShortSecret;

    impl SecretHandleResolver for ShortSecret {
        fn resolve(&self, _handle: &str) -> Result<Vec<u8>, OperatorError> {
            Ok(b"x".to_vec())
        }
    }

    #[cfg(target_os = "linux")]
    struct ProcessProbe;

    #[cfg(target_os = "linux")]
    impl ProcessProbe {
        fn token(label: &str) -> String {
            format!("flektor-shell-fixture-{label}-{}", ProcessId())
        }

        async fn find(token: &str) -> u32 {
            TimeTimeout(Duration::from_secs(5), async {
                loop {
                    if let Some(pid) = Self::scan(token) {
                        break pid;
                    }
                    TimeSleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("fixture process appears")
        }

        fn scan(token: &str) -> Option<u32> {
            fs::read_dir("/proc").ok()?.flatten().find_map(|entry| {
                let pid = entry.file_name().to_str()?.parse::<u32>().ok()?;
                let command_line = fs::read(entry.path().join("cmdline")).ok()?;
                command_line
                    .split(|byte| *byte == 0)
                    .any(|argument| argument == token.as_bytes())
                    .then_some(pid)
            })
        }

        fn command_line(pid: u32) -> String {
            let bytes =
                fs::read(format!("/proc/{pid}/cmdline")).expect("read fixture command line");
            String::from_utf8_lossy(&bytes).replace('\0', " ")
        }

        fn working_directory(pid: u32) -> PathBuf {
            fs::read_link(format!("/proc/{pid}/cwd")).expect("read fixture working directory")
        }

        fn is_running(pid: u32) -> bool {
            fs::read_to_string(format!("/proc/{pid}/stat")).is_ok_and(|status| {
                status
                    .rsplit_once(") ")
                    .is_some_and(|(_, rest)| !rest.starts_with('Z'))
            })
        }
    }

    fn profile(executables: &[&Path], hermetic_network: bool) -> ShellProviderProfile {
        profile_with_limits(executables, hermetic_network, 8, 128)
    }

    fn profile_with_limits(
        executables: &[&Path],
        hermetic_network: bool,
        max_processes: u32,
        max_memory_mb: u64,
    ) -> ShellProviderProfile {
        ShellProviderProfile::parse(
            json!({
                "allowedExecutables": executables
                    .iter()
                    .map(|path| json!({"path": path}))
                    .collect::<Vec<_>>(),
                "maxProcesses": max_processes,
                "maxMemoryMb": max_memory_mb,
                "hermeticNetwork": hermetic_network
            }),
            true,
        )
        .expect("valid test profile")
    }

    fn config(args: &[&str]) -> ShellConfig {
        ShellConfig {
            command: "/bin/sh".into(),
            args: args.iter().map(|arg| (*arg).to_owned()).collect(),
            working_directory: Some("workspace".into()),
            environment: BTreeMap::from([("PATH".into(), "/bin".into())]),
            secret_environment: BTreeMap::new(),
            timeout_ms: 2_000,
            max_output_bytes: 1024,
        }
    }

    #[cfg(not(target_os = "linux"))]
    fn create_fifo(path: &Path) {
        let executable = ["/usr/bin/mkfifo", "/bin/mkfifo"]
            .into_iter()
            .find(|candidate| Path::new(candidate).is_file())
            .expect("mkfifo fixture utility");
        let status = FixtureCommand::new(executable)
            .arg(path)
            .status()
            .expect("create FIFO fixture");
        assert!(status.success());
    }

    #[tokio::test]
    async fn runner_preserves_argv_redacts_secrets_and_removes_private_directory() {
        // Arrange
        let shell = PathBuf::from("/bin/sh");
        let profile = profile(&[&shell], false);
        let injection_directory = tempfile::tempdir().expect("injection fixture directory");
        let injection_marker = injection_directory.path().join("injected");
        let payload = format!("; touch {}", injection_marker.display());
        let redaction_probe = RedactionProbe::new(["sensitive-shell-value"]);
        let mut config = config(&[
            "-c",
            "printf '%s' \"$1\"; printf '%s' \"$TOKEN\" >&2; pwd",
            "shell-fixture",
            &payload,
        ]);
        config
            .secret_environment
            .insert("TOKEN".into(), "@secret.TOKEN".into());
        config.working_directory = Some("workspace".into());

        // Act
        let output = ShellRunner::run(
            &config,
            &profile,
            &TestSecrets,
            &CancellationContext::default(),
            None,
        )
        .await
        .expect("allowlisted command completes");

        // Assert
        assert!(output.success);
        assert!(output.stdout.starts_with(&payload));
        assert!(output.stderr.contains("*****"));
        assert!(!output.stderr.contains("sensitive-shell-value"));
        assert!(redaction_probe.assert_absent(&output).is_ok());
        let working_directory = PathBuf::from(output.stdout[payload.len()..].trim());
        assert!(!working_directory.exists());
        assert!(!injection_marker.exists());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn runner_keeps_secret_values_out_of_process_arguments() {
        // Arrange
        let shell = PathBuf::from("/bin/sh");
        let profile = profile(&[&shell], false);
        let token = ProcessProbe::token("secret-arguments");
        let redaction_probe = RedactionProbe::new(["sensitive-shell-value"]);
        let mut config = config(&[
            "-c",
            "while [ ! -e release ]; do :; done; printf '%s' \"$TOKEN\"",
            &token,
        ]);
        config
            .secret_environment
            .insert("TOKEN".into(), "@secret.TOKEN".into());
        let task_config = config.clone();
        let task_profile = profile.clone();
        let runner = tokio::spawn(async move {
            ShellRunner::run(
                &task_config,
                &task_profile,
                &TestSecrets,
                &CancellationContext::default(),
                None,
            )
            .await
        });

        // Act
        let pid = ProcessProbe::find(&token).await;
        let command_line = ProcessProbe::command_line(pid);
        let process_is_redacted = redaction_probe.assert_absent(&command_line);
        fs::write(ProcessProbe::working_directory(pid).join("release"), b"")
            .expect("release the fixture process");
        let output = TimeTimeout(Duration::from_secs(5), runner)
            .await
            .expect("Shell runner completes after release")
            .expect("Shell runner task completes")
            .expect("Shell command succeeds");
        let output_is_redacted = redaction_probe.assert_absent(&output);

        // Assert
        assert!(command_line.contains(&token));
        assert!(process_is_redacted.is_ok());
        assert!(output_is_redacted.is_ok());
        assert_eq!(output.stdout, "*****");
    }

    #[tokio::test]
    async fn runner_truncates_both_output_streams_without_materializing_excess() {
        // Arrange
        let shell = PathBuf::from("/bin/sh");
        let profile = profile(&[&shell], false);
        let mut config = config(&["-c", "printf abcdef; printf 123456 >&2"]);
        config.max_output_bytes = 3;

        // Act
        let output = ShellRunner::run(
            &config,
            &profile,
            &TestSecrets,
            &CancellationContext::default(),
            None,
        )
        .await
        .expect("allowlisted command completes");

        // Assert
        assert_eq!(output.stdout, "abc");
        assert_eq!(output.stderr, "123");
        assert!(output.stdout_truncated);
        assert!(output.stderr_truncated);
    }

    #[tokio::test]
    async fn runner_does_not_report_truncation_for_exactly_capped_output() {
        let shell = PathBuf::from("/bin/sh");
        let profile = profile(&[&shell], false);
        let mut config = config(&["-c", "printf abc; printf xyz >&2"]);
        config.max_output_bytes = 3;

        let output = ShellRunner::run(
            &config,
            &profile,
            &TestSecrets,
            &CancellationContext::default(),
            None,
        )
        .await
        .expect("exactly capped output completes");

        assert_eq!(output.stdout, "abc");
        assert_eq!(output.stderr, "xyz");
        assert!(!output.stdout_truncated);
        assert!(!output.stderr_truncated);
    }

    #[tokio::test]
    async fn runner_reports_truncation_when_redaction_expands_output() {
        // Arrange
        let shell = PathBuf::from("/bin/sh");
        let profile = profile(&[&shell], false);
        let mut config = config(&["-c", "printf '%s' \"$TOKEN\""]);
        config.max_output_bytes = 3;
        config
            .secret_environment
            .insert("TOKEN".into(), "@secret.TOKEN".into());

        // Act
        let output = ShellRunner::run(
            &config,
            &profile,
            &ShortSecret,
            &CancellationContext::default(),
            None,
        )
        .await
        .expect("allowlisted command completes");

        // Assert
        assert_eq!(output.stdout, "***");
        assert!(output.stdout_truncated);
    }

    #[tokio::test]
    async fn runner_drains_large_stdout_and_stderr_without_blocking_the_child() {
        let shell = PathBuf::from("/bin/sh");
        let profile = profile(&[&shell], false);
        let script = "set -e; i=0; while [ \"$i\" -lt 20000 ]; do printf 1234567890; printf abcdefghij >&2; i=$((i + 1)); done; printf done";
        let mut config = config(&["-c", script]);
        config.timeout_ms = 10_000;
        config.max_output_bytes = 3;

        let output = ShellRunner::run(
            &config,
            &profile,
            &TestSecrets,
            &CancellationContext::default(),
            None,
        )
        .await
        .expect("large output is drained and command exits");

        assert!(output.success);
        assert_eq!(output.stdout, "123");
        assert_eq!(output.stderr, "abc");
        assert!(output.stdout_truncated);
        assert!(output.stderr_truncated);
    }

    #[tokio::test]
    async fn runner_redacts_a_secret_that_crosses_the_visible_output_limit() {
        let shell = PathBuf::from("/bin/sh");
        let profile = profile(&[&shell], false);
        let mut config = config(&["-c", "printf '1234567%sTAIL' \"$TOKEN\""]);
        config.max_output_bytes = 8;
        config
            .secret_environment
            .insert("TOKEN".into(), "@secret.TOKEN".into());

        let output = ShellRunner::run(
            &config,
            &profile,
            &TestSecrets,
            &CancellationContext::default(),
            None,
        )
        .await
        .expect("command completes");

        assert_eq!(output.stdout, "1234567*");
        assert!(output.stdout_truncated);
        assert!(!output.stdout.contains("sensitive"));
    }

    #[tokio::test]
    async fn runner_maps_nonzero_exit_to_remote_failure_with_exit_code() {
        // Arrange
        let shell = PathBuf::from("/bin/sh");
        let profile = profile(&[&shell], false);
        let mut config = config(&["-c", "printf '%s' \"$TOKEN\" >&2; exit 23"]);
        config
            .secret_environment
            .insert("TOKEN".into(), "@secret.TOKEN".into());
        let redaction_probe = RedactionProbe::new(["sensitive-shell-value"]);

        // Act
        let error = ShellRunner::run(
            &config,
            &profile,
            &TestSecrets,
            &CancellationContext::default(),
            None,
        )
        .await
        .expect_err("nonzero exit is an external failure");

        // Assert
        assert_eq!(error.code, "EXTERNAL_REMOTE_FAILED");
        assert_eq!(error.details.get("exitCode"), Some(&json!(23)));
        assert!(redaction_probe.assert_absent(&error).is_ok());
    }

    #[tokio::test]
    async fn runner_does_not_inherit_host_environment() {
        // Arrange
        let shell = PathBuf::from("/bin/sh");
        let profile = profile(&[&shell], false);
        let mut config = config(&["-c", "printf '%s:%s' \"${HOME-unset}\" \"$DECLARED\""]);
        config.environment = BTreeMap::from([("DECLARED".into(), "expected".into())]);

        // Act
        let output = ShellRunner::run(
            &config,
            &profile,
            &TestSecrets,
            &CancellationContext::default(),
            None,
        )
        .await
        .expect("allowlisted command completes with declared environment");

        // Assert
        assert_eq!(output.stdout, "unset:expected");
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn runner_names_the_program_by_its_allowlisted_path() {
        // Arrange
        let directory = tempfile::tempdir().expect("fixture directory");
        let declared = directory.path().join("sh");
        OsUnixFsSymlink("/bin/sh", &declared).expect("link the shell");
        let profile = profile(&[&declared], false);
        let mut config = config(&["-c", "printf '%s' \"$0\""]);
        config.command = "/bin/sh".into();

        // Act
        let output = ShellRunner::run(
            &config,
            &profile,
            &TestSecrets,
            &CancellationContext::default(),
            None,
        )
        .await
        .expect("allowlisted command completes");

        // Assert
        assert_eq!(output.stdout, declared.to_string_lossy());
    }

    #[tokio::test]
    async fn runner_maps_exec_format_failure_to_spawn_error() {
        // Arrange
        let directory = tempfile::tempdir().expect("fixture directory");
        let executable = directory.path().join("invalid-executable");
        fs::write(&executable, b"#!/flektor-shell-missing-interpreter\n")
            .expect("write executable fixture");
        fs::set_permissions(&executable, fs::Permissions::from_mode(0o700))
            .expect("make fixture executable");
        let profile = profile(&[&executable], false);
        let mut config = config(&[]);
        config.command = executable.to_string_lossy().into_owned();

        // Act
        let error = ShellRunner::run(
            &config,
            &profile,
            &TestSecrets,
            &CancellationContext::default(),
            None,
        )
        .await
        .expect_err("invalid executable format fails to spawn");

        // Assert
        #[cfg(target_os = "linux")]
        assert_eq!(error.code, "EXTERNAL_CAPABILITY_UNAVAILABLE");
        #[cfg(not(target_os = "linux"))]
        assert_eq!(error.code, "EXTERNAL_SPAWN_FAILED");
    }

    #[cfg(not(target_os = "linux"))]
    #[tokio::test]
    async fn runner_stops_the_process_group_on_timeout() {
        // Arrange
        let shell = PathBuf::from("/bin/sh");
        let profile = profile(&[&shell], false);
        let working_directory_file = tempfile::tempdir().expect("test output directory");
        let working_directory_capture = working_directory_file.path().join("cwd.txt");
        let wait_fifo = working_directory_file.path().join("wait");
        create_fifo(&wait_fifo);
        let mut config = config(&[
            "-c",
            "pwd > \"$2\"; read -r _ < \"$1\"",
            "shell-fixture",
            wait_fifo.to_str().expect("UTF-8 FIFO path"),
            working_directory_capture.to_str().expect("UTF-8 test path"),
        ]);
        config.timeout_ms = 250;

        // Act
        let error = ShellRunner::run(
            &config,
            &profile,
            &TestSecrets,
            &CancellationContext::default(),
            None,
        )
        .await
        .expect_err("timeout terminates process group");

        // Assert
        assert_eq!(error.code, "EXTERNAL_TIMEOUT");
        let private_working_directory = fs::read_to_string(working_directory_capture)
            .expect("runner created the private working directory");
        assert!(!Path::new(private_working_directory.trim()).exists());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn runner_stops_the_process_group_on_timeout() {
        // Arrange
        let shell = PathBuf::from("/bin/sh");
        let profile = profile(&[&shell], false);
        let token = ProcessProbe::token("timeout");
        let mut config = config(&["-c", "while :; do :; done", &token]);
        config.timeout_ms = 1_500;
        let task_config = config.clone();
        let task_profile = profile.clone();
        let runner = tokio::spawn(async move {
            ShellRunner::run(
                &task_config,
                &task_profile,
                &TestSecrets,
                &CancellationContext::default(),
                None,
            )
            .await
        });

        // Act
        let pid = ProcessProbe::find(&token).await;
        let private_working_directory = ProcessProbe::working_directory(pid);
        let error = TimeTimeout(Duration::from_secs(5), runner)
            .await
            .expect("timed out runner completes")
            .expect("runner task completes")
            .expect_err("timeout terminates process group");

        // Assert
        assert_eq!(error.code, "EXTERNAL_TIMEOUT");
        assert!(!private_working_directory.exists());
        assert!(!ProcessProbe::is_running(pid));
    }

    #[cfg(not(target_os = "linux"))]
    #[tokio::test]
    async fn runner_stops_the_process_group_on_cancellation() {
        // Arrange
        let shell = PathBuf::from("/bin/sh");
        let profile = profile(&[&shell], false);
        let working_directory_file = tempfile::tempdir().expect("test output directory");
        let working_directory_capture = working_directory_file.path().join("cwd.txt");
        let child_started = working_directory_file.path().join("child-started");
        let child_survived = working_directory_file.path().join("child-survived");
        let config = config(&[
            "-c",
            "pwd > \"$2\"; /bin/sh -c 'printf started > \"$1\"; sleep 1; printf survived > \"$3\"' shell-child \"$1\" \"$2\" \"$3\" & child=$!; wait \"$child\"",
            "shell-fixture",
            child_started.to_str().expect("UTF-8 marker path"),
            working_directory_capture.to_str().expect("UTF-8 test path"),
            child_survived.to_str().expect("UTF-8 marker path"),
        ]);
        let cancellation = CancellationContext::default();
        let task_config = config.clone();
        let task_profile = profile.clone();
        let task_cancellation = cancellation.clone();
        let runner = tokio::spawn(async move {
            ShellRunner::run(
                &task_config,
                &task_profile,
                &TestSecrets,
                &task_cancellation,
                None,
            )
            .await
        });

        // Act
        TimeTimeout(Duration::from_secs(3), async {
            loop {
                if child_started.is_file() {
                    break;
                }
                TaskYieldNow().await;
            }
        })
        .await
        .expect("shell and child process have started");
        cancellation.cancel();
        let error = TimeTimeout(Duration::from_secs(3), runner)
            .await
            .expect("cancelled runner completes")
            .expect("runner task completes")
            .expect_err("cancellation terminates process group");
        TimeSleep(Duration::from_millis(1_100)).await;

        // Assert
        assert_eq!(error.code, "EXTERNAL_CANCELLED");
        assert!(child_started.is_file());
        assert!(
            !child_survived.exists(),
            "descendant must not run its post-cancellation action"
        );
        let private_working_directory = fs::read_to_string(working_directory_capture)
            .expect("runner created the private working directory");
        assert!(!Path::new(private_working_directory.trim()).exists());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn runner_stops_the_process_group_on_cancellation() {
        // Arrange
        let shell = PathBuf::from("/bin/sh");
        let profile = profile(&[&shell], false);
        let token = ProcessProbe::token("cancellation");
        let child_token = format!("child-{token}");
        let config = config(&[
            "-c",
            "/bin/sh -c 'while :; do :; done' \"child-$1\"; :",
            "shell-fixture",
            &token,
        ]);
        let cancellation = CancellationContext::default();
        let task_config = config.clone();
        let task_profile = profile.clone();
        let task_cancellation = cancellation.clone();
        let runner = tokio::spawn(async move {
            ShellRunner::run(
                &task_config,
                &task_profile,
                &TestSecrets,
                &task_cancellation,
                None,
            )
            .await
        });

        // Act
        let parent_pid = ProcessProbe::find(&token).await;
        let child_pid = ProcessProbe::find(&child_token).await;
        let private_working_directory = ProcessProbe::working_directory(parent_pid);
        cancellation.cancel();
        let error = TimeTimeout(Duration::from_secs(5), runner)
            .await
            .expect("cancelled runner completes")
            .expect("runner task completes")
            .expect_err("cancellation terminates process group");
        TimeSleep(Duration::from_millis(200)).await;

        // Assert
        assert_eq!(error.code, "EXTERNAL_CANCELLED");
        assert!(!ProcessProbe::is_running(parent_pid));
        assert!(!ProcessProbe::is_running(child_pid));
        assert!(!private_working_directory.exists());
    }

    #[cfg(not(target_os = "linux"))]
    #[tokio::test]
    async fn hermetic_network_mode_fails_typed_when_unavailable() {
        // Arrange
        let shell = PathBuf::from("/bin/sh");
        let profile = profile(&[&shell], true);
        let config = config(&["-c", "printf should-not-run"]);

        // Act
        let error = ShellRunner::run(
            &config,
            &profile,
            &TestSecrets,
            &CancellationContext::default(),
            None,
        )
        .await
        .expect_err("hermetic networking never silently degrades");

        // Assert
        assert_eq!(error.code, "EXTERNAL_CAPABILITY_UNAVAILABLE");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn memory_limit_fixture() {
        // Arrange
        if EnvVarOs("FLEKTOR_SHELL_MEMORY_LIMIT_FIXTURE").is_none() {
            return;
        }

        // Act
        let mut allocation = vec![0_u8; 256 * 1024 * 1024];
        allocation.fill(1);

        // Assert
        HintBlackBox(allocation);
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn runner_reports_memory_limit_exceeded() {
        // Arrange
        let executable = EnvCurrentExe().expect("test executable path");
        let profile = profile_with_limits(&[&executable], false, 8, 64);
        let mut config = config(&[
            "--exact",
            "runner::tests::memory_limit_fixture",
            "--nocapture",
        ]);
        config.command = executable.to_string_lossy().into_owned();
        config.environment =
            BTreeMap::from([("FLEKTOR_SHELL_MEMORY_LIMIT_FIXTURE".into(), "1".into())]);
        config.timeout_ms = 10_000;

        // Act
        let result = ShellRunner::run(
            &config,
            &profile,
            &TestSecrets,
            &CancellationContext::default(),
            None,
        )
        .await;

        // Assert
        assert_eq!(
            result
                .expect_err("memory cgroup records the memory limit")
                .code,
            "EXTERNAL_LIMIT_EXCEEDED"
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn runner_reports_process_limit() {
        // Arrange
        let shell = PathBuf::from("/bin/sh");
        let process_profile = profile_with_limits(&[&shell], false, 1, 128);
        let process_config = config(&["-c", ": & wait"]);

        // Act
        let process_result = ShellRunner::run(
            &process_config,
            &process_profile,
            &TestSecrets,
            &CancellationContext::default(),
            None,
        )
        .await;

        // Assert
        assert_eq!(
            process_result
                .expect_err("pids cgroup records the process limit")
                .code,
            "EXTERNAL_LIMIT_EXCEEDED"
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn runner_reports_a_process_limit_hit_before_the_deadline() {
        // Arrange: the child cannot fork, and the parent outlives the deadline.
        let shell = PathBuf::from("/bin/sh");
        let process_profile = profile_with_limits(&[&shell], false, 2, 128);
        let process_config = config(&["-c", "/bin/sh -c ': & wait'; while :; do :; done"]);

        // Act
        let result = ShellRunner::run(
            &process_config,
            &process_profile,
            &TestSecrets,
            &CancellationContext::default(),
            None,
        )
        .await;

        // Assert
        assert_eq!(
            result.expect_err("the deadline ends the loop").code,
            "EXTERNAL_LIMIT_EXCEEDED"
        );
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn hermetic_network_blocks_local_connections_or_fails_closed() {
        // Arrange
        let bash = PathBuf::from("/bin/bash");
        let listener = NetTcpListener::bind(("127.0.0.1", 0)).expect("local listener");
        let port = listener.local_addr().expect("listener address").port();
        let network_profile = match ShellProviderProfile::parse(
            json!({
                "allowedExecutables": [{"path": bash}],
                "hermeticNetwork": true
            }),
            true,
        ) {
            Ok(profile) => profile,
            Err(error) => {
                assert_eq!(error.code, "EXTERNAL_CAPABILITY_UNAVAILABLE");
                return;
            }
        };
        let mut network_config = config(&[
            "-c",
            "if : > /dev/tcp/127.0.0.1/$1 2>/dev/null; then printf connected; else printf blocked; fi",
            "bash-fixture",
            &port.to_string(),
        ]);
        network_config.command = bash.to_string_lossy().into_owned();

        // Act
        let network_result = ShellRunner::run(
            &network_config,
            &network_profile,
            &TestSecrets,
            &CancellationContext::default(),
            None,
        )
        .await;

        // Assert
        match network_result {
            Ok(output) => assert_eq!(output.stdout, "blocked"),
            Err(error) if error.code == "EXTERNAL_REMOTE_FAILED" => {
                assert!(!format!("{error:?}").contains("connected"));
            }
            Err(error) => {
                assert_eq!(error.code, "EXTERNAL_CAPABILITY_UNAVAILABLE");
                assert!(
                    error.message.contains("cgroup")
                        || error.message.contains("hermetic Shell")
                        || error.message.contains("Linux process enforcement")
                );
            }
        }
        drop(listener);
    }

    #[test]
    fn working_directory_rejects_parent_paths_and_symlink_escapes() {
        // Arrange
        let root = tempfile::tempdir().expect("private root");
        let outside = tempfile::tempdir().expect("outside directory");
        OsUnixFsSymlink(outside.path(), root.path().join("escape")).expect("symlink fixture");

        // Act
        let parent = ShellRunner::working_directory(root.path(), Some("../outside"));
        let symlink = ShellRunner::working_directory(root.path(), Some("escape/created"));

        // Assert
        assert_eq!(
            parent.expect_err("parent traversal is denied").code,
            "EXTERNAL_POLICY_DENIED"
        );
        assert_eq!(
            symlink.expect_err("symlink escape is denied").code,
            "EXTERNAL_POLICY_DENIED"
        );
        assert!(!outside.path().join("created").exists());
    }

    #[test]
    fn private_temp_directory_uses_owner_only_permissions() {
        // Arrange
        let directory = ShellRunner::private_directory().expect("private temp directory");

        // Act
        let mode = fs::metadata(directory.path())
            .expect("directory metadata")
            .permissions()
            .mode()
            & 0o777;

        // Assert
        assert_eq!(mode, 0o700);
    }
}
