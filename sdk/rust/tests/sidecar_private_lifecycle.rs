#![cfg(all(feature = "plugin-host", target_os = "linux"))]
#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

mod multiuser;

use std::env;
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Command, Output as ProcessOutput, id as ProcessId};
use std::thread;
use std::time::{Duration, Instant};

use flektor_host::plugin_host::{
    PluginConfig, PluginProcessSupervisor, PluginSecurityMode, SupervisorConfig, SupervisorError,
};
use multiuser::MultiuserFixture;
use sha2::{Digest, Sha256};
use sysinfo::{Pid, ProcessRefreshKind, ProcessesToUpdate, System, UpdateKind};
use uuid::Uuid;

const SIDECAR_HELPER_ENV: &str = "FLEKTOR_SEC01_SIDECAR_HELPER";
const HELPER_TIMEOUT: Duration = Duration::from_secs(10);

struct Workspace {
    root: PathBuf,
}

impl Workspace {
    fn new() -> Self {
        let root = env::temp_dir().join(format!("flektor-sec01-{}", Uuid::new_v4()));
        fs::create_dir(&root).expect("create security test root");
        fs::set_permissions(&root, fs::Permissions::from_mode(0o755))
            .expect("make the security test root private for each umask");
        Self { root }
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = fs::set_permissions(&self.root, fs::Permissions::from_mode(0o700));
        let _ = fs::remove_dir_all(&self.root);
    }
}

fn is_sidecar_child() -> bool {
    env::var_os(SIDECAR_HELPER_ENV).is_some()
}

fn plugin_supervisor(root: Option<&Path>, executable: PathBuf) -> PluginProcessSupervisor {
    let bytes = fs::read(&executable).expect("read test executable");
    let mut plugin = PluginConfig::new("private-lifecycle", executable.clone());
    plugin.sha256 = Some(format!("sha256:{}", hex::encode(Sha256::digest(bytes))));
    plugin.working_directory = root.map(Path::to_path_buf);
    plugin
        .environment
        .insert(SIDECAR_HELPER_ENV.into(), "1".into());
    plugin
        .environment
        .insert("RUST_TEST_THREADS".into(), "1".into());
    PluginProcessSupervisor::new_with_security_mode(
        SupervisorConfig {
            plugins: vec![plugin],
        },
        [executable],
        PluginSecurityMode::AllowUnverifiedInDevelopment,
    )
    .expect("construct sidecar supervisor")
}

fn root_supervisor(root: Option<&Path>) -> PluginProcessSupervisor {
    let missing_executable = env::temp_dir().join(format!(
        "flektor-sec01-missing-executable-{}",
        Uuid::new_v4()
    ));
    let mut plugin = PluginConfig::new("private-lifecycle", missing_executable.clone());
    plugin.working_directory = root.map(Path::to_path_buf);
    PluginProcessSupervisor::new_with_security_mode(
        SupervisorConfig {
            plugins: vec![plugin],
        },
        [missing_executable],
        PluginSecurityMode::AllowUnverifiedInDevelopment,
    )
    .expect("construct root validation supervisor")
}

fn sidecar_pid(root: &Path) -> u32 {
    let marker = "sidecar-process-id";
    let deadline = Instant::now() + HELPER_TIMEOUT;
    while Instant::now() < deadline {
        let directories = fs::read_dir(root)
            .expect("read configured sidecar root")
            .filter_map(Result::ok)
            .map(|entry| entry.path())
            .filter(|path| {
                path.file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| name.starts_with("flektor-plugin-private-lifecycle-"))
            });
        for directory in directories {
            let marker_path = directory.join(marker);
            if let Ok(value) = fs::read_to_string(marker_path)
                && let Ok(pid) = value.parse()
            {
                return pid;
            }
        }
        thread::yield_now();
    }
    panic!("sidecar process fixture did not publish its pid");
}

fn process_details(pid: u32) -> (u64, PathBuf) {
    let pid = Pid::from_u32(pid);
    let mut system = System::new().expect("initialize process metadata");
    system.refresh_processes_specifics(
        ProcessesToUpdate::Some(&[pid]),
        true,
        ProcessRefreshKind::nothing().with_exe(UpdateKind::Always),
    );
    let process = system.process(pid).expect("victim process metadata");
    let executable = process.exe().expect("victim executable");
    let stat = fs::read_to_string(format!("/proc/{pid}/stat")).expect("victim process stat");
    let start_ticks = stat
        .rsplit_once(')')
        .and_then(|(_, fields)| fields.split_ascii_whitespace().nth(19))
        .and_then(|value| value.parse().ok())
        .expect("victim start time");
    (
        start_ticks,
        executable
            .canonicalize()
            .unwrap_or_else(|_| executable.to_path_buf()),
    )
}

fn combined_output(output: &ProcessOutput) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

#[tokio::test]
async fn other_user_cannot_learn_the_launch_token_from_the_parent_listing_records_or_command_line()
{
    if is_sidecar_child() {
        return;
    }
    let Some(attacker) = MultiuserFixture::create() else {
        return;
    };
    assert!(
        attacker
            .attacker_name()
            .starts_with("flektor-sec-attacker-")
    );

    let workspace = Workspace::new();
    let executable = env::current_exe().expect("test executable");
    let supervisor = plugin_supervisor(Some(&workspace.root), executable);
    supervisor.start().await.expect("start verified sidecar");
    let token = supervisor
        .launch_token("private-lifecycle")
        .await
        .expect("launch token");
    let pid = sidecar_pid(&workspace.root);
    let pid_argument = pid.to_string();
    let record = fs::read_dir(&workspace.root)
        .expect("read sidecar root")
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|path| path.extension().and_then(|value| value.to_str()) == Some("pid"))
        .expect("sidecar registry record");

    let listing = attacker.run_as_attacker(&["ls", "-la", workspace.root.to_str().unwrap()]);
    let record_contents = attacker.run_as_attacker(&["cat", record.to_str().unwrap()]);
    let command_line = attacker.run_as_attacker(&["ps", "-o", "args=", "-p", &pid_argument]);
    let outputs = [
        combined_output(&listing),
        combined_output(&record_contents),
        combined_output(&command_line),
    ];
    supervisor
        .stop(Duration::from_secs(1))
        .await
        .expect("stop verified sidecar");

    assert!(listing.status.success(), "parent listing failed");
    assert!(
        outputs.iter().all(|output| !output.contains(&token)),
        "launch token appeared in an attacker-visible output"
    );
}

#[tokio::test]
async fn other_user_cannot_plant_a_record_that_makes_startup_signal_the_victim() {
    if is_sidecar_child() {
        return;
    }
    let Some(mut attacker) = MultiuserFixture::create() else {
        return;
    };
    let victim_pid = attacker.victim_child().id();
    let (start_time, executable) = process_details(victim_pid);

    let default_supervisor = root_supervisor(None);
    let default_result = default_supervisor.start().await;
    let uid = Command::new("id")
        .arg("-u")
        .output()
        .expect("read effective uid")
        .stdout;
    let uid = String::from_utf8_lossy(&uid).trim().to_owned();
    let default_root = env::temp_dir().join(format!("flektor-sidecars-{uid}"));
    let default_probe = default_root.join("attacker-write-probe");
    let _ = fs::remove_file(&default_probe);
    let default_write = attacker.run_as_attacker(&["touch", default_probe.to_str().unwrap()]);
    let _ = fs::remove_file(default_probe);

    let workspace = Workspace::new();
    fs::set_permissions(&workspace.root, fs::Permissions::from_mode(0o777))
        .expect("make explicit test root shared");
    let working_directory = workspace.root.join("flektor-plugin-victim-forged");
    let record_path = workspace.root.join("victim-forged.pid");
    let forged_record = serde_json::json!({
        "version": 2,
        "plugin_id": "victim",
        "pid": victim_pid,
        "boot_id": fs::read_to_string("/proc/sys/kernel/random/boot_id")
            .expect("current boot id")
            .trim(),
        "start_time": start_time,
        "executable": executable,
        "working_directory": &working_directory,
        "owner_pid": u32::MAX,
        "owner_start_time": 0,
    })
    .to_string();
    let plant = attacker.run_as_attacker(&[
        "sh",
        "-c",
        "mkdir \"$1\" && printf '%s' \"$2\" > \"$3\"",
        "sh",
        working_directory.to_str().unwrap(),
        &forged_record,
        record_path.to_str().unwrap(),
    ]);
    let shared_supervisor = root_supervisor(Some(&workspace.root));
    let start_result = shared_supervisor.start().await;
    let victim_alive = attacker
        .victim_child()
        .try_wait()
        .expect("check victim process")
        .is_none();

    assert!(matches!(
        default_result,
        Err(SupervisorError::MissingExecutable(_))
    ));
    assert!(!default_write.status.success());
    assert!(
        plant.status.success(),
        "attacker could not create the forged fixture"
    );
    assert!(matches!(
        start_result,
        Err(SupervisorError::InvalidConfig(message))
            if message == "plugin working directory root is not private"
    ));
    assert!(victim_alive, "startup signaled the victim process");
}

#[tokio::test]
async fn a_shared_tmp_root_is_rejected_with_a_static_message() {
    if is_sidecar_child() {
        return;
    }
    let supervisor = root_supervisor(Some(&env::temp_dir()));

    let result = supervisor.start().await;

    assert!(matches!(
        result,
        Err(SupervisorError::InvalidConfig(message))
            if message == "plugin working directory root is not private"
    ));
}

#[test]
fn sidecar_process_fixture() {
    if !is_sidecar_child() {
        return;
    }
    let marker = env::current_dir()
        .expect("sidecar working directory")
        .join("sidecar-process-id");
    fs::write(marker, ProcessId().to_string()).expect("publish sidecar process id");
    loop {
        thread::park_timeout(Duration::from_secs(60));
    }
}
