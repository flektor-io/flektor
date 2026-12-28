#![cfg(feature = "plugin-host")]

use std::env;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitStatus, Stdio, id};
use std::thread;
use std::time::{Duration, Instant};

use flektor_host::plugin_host::{
    PluginConfig, PluginProcessSupervisor, PluginSecurityMode, SupervisorConfig,
};
use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System, UpdateKind};
use uuid::Uuid;

const ROOT_ENV: &str = "FLEKTOR_SIDECAR_CRASH_ROOT";
const HOST_HELPER_ENV: &str = "FLEKTOR_SIDECAR_CRASH_HOST_HELPER";
const SIDECAR_HELPER_ENV: &str = "FLEKTOR_SIDECAR_CRASH_SIDECAR_HELPER";
const HELPER_TIMEOUT: Duration = Duration::from_secs(5);

struct CrashWorkspace {
    root: PathBuf,
}

impl CrashWorkspace {
    fn new() -> io::Result<Self> {
        let root = env::temp_dir().join(format!("flektor-sidecar-crash-{}", Uuid::new_v4()));
        fs::create_dir_all(&root)?;
        Ok(Self { root })
    }
}

impl Drop for CrashWorkspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

struct HostFixtureProcess {
    child: Child,
}

impl HostFixtureProcess {
    fn new(child: Child) -> Self {
        Self { child }
    }

    fn terminate(&mut self) -> io::Result<()> {
        self.child.kill()
    }

    fn wait(&mut self) -> io::Result<ExitStatus> {
        self.child.wait()
    }
}

impl Drop for HostFixtureProcess {
    fn drop(&mut self) {
        match self.child.try_wait() {
            Ok(Some(_)) => {}
            Ok(None) | Err(_) => {
                let _ = self.child.kill();
                let _ = self.child.wait();
            }
        }
    }
}

struct CrashTestHarness;

impl CrashTestHarness {
    fn spawn_host_helper(root: &Path) -> io::Result<HostFixtureProcess> {
        Ok(HostFixtureProcess::new(
            Command::new(env::current_exe()?)
                .arg("--exact")
                .arg("host_process_fixture")
                .arg("--nocapture")
                .env(HOST_HELPER_ENV, "1")
                .env(ROOT_ENV, root)
                .env("RUST_TEST_THREADS", "1")
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()?,
        ))
    }

    fn marker_path(root: &Path, name: &str) -> PathBuf {
        root.join(name)
    }

    fn sidecar_working_directories(root: &Path) -> io::Result<Vec<PathBuf>> {
        let directories = fs::read_dir(root)?
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| {
                path.is_dir()
                    && path
                        .file_name()
                        .and_then(|name| name.to_str())
                        .is_some_and(|name| name.starts_with("flektor-plugin-sidecar-crash-"))
            })
            .collect::<Vec<_>>();
        Ok(directories)
    }

    fn wait_for_markers(root: &Path) -> io::Result<u32> {
        let host_ready = Self::marker_path(root, "host-ready");
        let host_error = Self::marker_path(root, "host-start-error");
        let deadline = Instant::now() + HELPER_TIMEOUT;
        while Instant::now() < deadline {
            if host_error.is_file() {
                let error = fs::read_to_string(host_error)?;
                return Err(io::Error::new(io::ErrorKind::PermissionDenied, error));
            }
            if host_ready.is_file() {
                for working_directory in Self::sidecar_working_directories(root)? {
                    let sidecar_pid = working_directory.join("sidecar-process-id");
                    if sidecar_pid.is_file() {
                        let pid = fs::read_to_string(sidecar_pid)?
                            .parse::<u32>()
                            .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
                        return Ok(pid);
                    }
                }
            }
            thread::yield_now();
        }
        Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "host and sidecar fixtures did not become ready",
        ))
    }

    fn process_is_running(pid: u32) -> bool {
        let pid = Pid::from_u32(pid);
        let Ok(mut system) = System::new() else {
            return true;
        };
        system.refresh_processes_specifics(
            ProcessesToUpdate::Some(&[pid]),
            true,
            ProcessRefreshKind::nothing().with_exe(UpdateKind::Always),
        );
        system.process(pid).is_some()
    }

    fn wait_for_process_exit(pid: u32) -> bool {
        let deadline = Instant::now() + HELPER_TIMEOUT;
        while Instant::now() < deadline {
            if !Self::process_is_running(pid) {
                return true;
            }
            thread::yield_now();
        }
        !Self::process_is_running(pid)
    }
}

#[tokio::test]
#[ignore = "run in the three-platform nightly matrix"]
async fn host_crash_leaves_no_sidecars_or_directories_after_sweep() {
    if env::var_os(SIDECAR_HELPER_ENV).is_some() {
        return;
    }

    // Arrange
    let workspace = CrashWorkspace::new().expect("temporary crash workspace");
    let mut host =
        CrashTestHarness::spawn_host_helper(&workspace.root).expect("host fixture process");
    let sidecar_pid =
        CrashTestHarness::wait_for_markers(&workspace.root).expect("host and sidecar readiness");
    assert!(CrashTestHarness::process_is_running(sidecar_pid));

    // Act
    host.terminate()
        .expect("terminate host with an unhandled process kill");
    let host_status = host.wait().expect("wait for killed host process");
    let process_exited_before_sweep = if cfg!(target_os = "linux") {
        CrashTestHarness::wait_for_process_exit(sidecar_pid)
    } else {
        false
    };
    let plugin_executable = workspace.root.join("missing-plugin-executable");
    let mut sweep_plugin = PluginConfig::new("sweep-trigger", plugin_executable.clone());
    sweep_plugin.working_directory = Some(workspace.root.clone());
    let sweeper = PluginProcessSupervisor::new_with_security_mode(
        SupervisorConfig {
            plugins: vec![sweep_plugin],
        },
        [plugin_executable],
        PluginSecurityMode::AllowUnverifiedInDevelopment,
    )
    .expect("construct stale-process sweeper");
    let sweep_result = sweeper.start().await;
    let process_exited = CrashTestHarness::wait_for_process_exit(sidecar_pid);
    let process_cleaned = if cfg!(target_os = "linux") {
        process_exited_before_sweep
    } else {
        process_exited
    };
    let directories = CrashTestHarness::sidecar_working_directories(&workspace.root)
        .expect("read sidecar directories");

    // Assert
    assert!(!host_status.success());
    assert!(sweep_result.is_err());
    assert!(
        process_cleaned,
        "sidecar process {sidecar_pid} remains alive"
    );
    assert!(
        directories.is_empty(),
        "orphan directories remain: {directories:?}"
    );
}

#[tokio::test]
async fn host_process_fixture() {
    if env::var_os(HOST_HELPER_ENV).is_none() {
        return;
    }

    // Arrange
    let root: PathBuf = env::var_os(ROOT_ENV).expect("crash workspace path").into();
    let mut plugin = PluginConfig::new(
        "sidecar-crash",
        env::current_exe().expect("test executable"),
    );
    plugin.working_directory = Some(root.clone());
    plugin
        .environment
        .insert(SIDECAR_HELPER_ENV.into(), "1".into());
    plugin
        .environment
        .insert("RUST_TEST_THREADS".into(), "1".into());
    let supervisor = PluginProcessSupervisor::new_with_security_mode(
        SupervisorConfig {
            plugins: vec![plugin],
        },
        [env::current_exe().expect("test executable")],
        PluginSecurityMode::AllowUnverifiedInDevelopment,
    )
    .expect("construct host fixture supervisor");

    // Act
    let start_result = supervisor.start().await;

    // Assert
    if let Err(error) = &start_result {
        fs::write(
            CrashTestHarness::marker_path(&root, "host-start-error"),
            format!("{error:?}"),
        )
        .expect("publish host fixture startup error");
    }
    assert!(
        start_result.is_ok(),
        "host fixture could not start sidecar: {start_result:?}"
    );
    fs::write(
        CrashTestHarness::marker_path(&root, "host-ready"),
        id().to_string(),
    )
    .expect("publish host fixture readiness");
    loop {
        thread::park_timeout(Duration::from_secs(60));
    }
}

#[test]
fn sidecar_process_fixture() {
    if env::var_os(SIDECAR_HELPER_ENV).is_none() {
        return;
    }

    // Arrange
    let pid_path = env::current_dir()
        .expect("sidecar working directory")
        .join("sidecar-process-id");

    // Act
    let pid = id();
    fs::write(&pid_path, pid.to_string()).expect("publish sidecar fixture pid");

    // Assert
    assert_eq!(
        fs::read_to_string(pid_path).expect("read sidecar fixture pid"),
        pid.to_string()
    );
    loop {
        thread::park_timeout(Duration::from_secs(60));
    }
}
