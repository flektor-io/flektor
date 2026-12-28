#![cfg(unix)]

use std::fs;
use std::path::Path;
use std::process::Command;
use std::time::Duration;
use tokio::time::timeout as TimeTimeout;

use flektor_host::managed_host_process::{ManagedHostProcess, ManagedHostProcessError};
use serde_json::json;
use tokio::task::yield_now;

#[tokio::test]
async fn cancelling_startup_drops_the_child_process() {
    let directory = tempfile::tempdir().expect("temporary process directory");
    let pid_path = directory
        .path()
        .join("child.pid")
        .to_string_lossy()
        .into_owned();
    let startup = tokio::spawn(async move {
        let bootstrap = json!({});
        let arguments = [
            "-c",
            "printf '%s\\n' \"$$\" > \"$1\"; IFS= read -r bootstrap; while :; do :; done",
            "--",
            pid_path.as_str(),
        ];
        ManagedHostProcess::spawn_json(
            Path::new("/bin/sh"),
            &arguments,
            &bootstrap,
            "test.protocol.v1",
            "1",
            Duration::from_secs(30),
        )
        .await
    });

    let pid = TimeTimeout(Duration::from_secs(2), async {
        loop {
            if let Ok(value) = fs::read_to_string(directory.path().join("child.pid"))
                && let Ok(pid) = value.trim().parse::<u32>()
            {
                break pid;
            }
            yield_now().await;
        }
    })
    .await
    .expect("child process starts before timeout");
    startup.abort();
    assert!(matches!(
        startup.await,
        Err(error) if error.is_cancelled()
    ));

    let pid = pid.to_string();
    TimeTimeout(Duration::from_secs(2), async {
        loop {
            let status = Command::new("/bin/sh")
                .args(["-c", "kill -0 \"$1\" 2>/dev/null", "--", pid.as_str()])
                .status()
                .expect("check child PID");
            if !status.success() {
                break;
            }
            yield_now().await;
        }
    })
    .await
    .expect("cancelled Host startup leaves no child process");
}

#[tokio::test]
async fn reports_a_nonzero_child_exit_during_shutdown() {
    let arguments = [
        "-c",
        "IFS= read -r bootstrap; printf '{\"protocol\":\"test.protocol.v1\",\"version\":\"1\",\"endpoint\":\"http://127.0.0.1:1\"}\\n'; IFS= read -r command; exit 23",
    ];
    let process = ManagedHostProcess::spawn_json(
        Path::new("/bin/sh"),
        &arguments,
        &json!({}),
        "test.protocol.v1",
        "1",
        Duration::from_secs(1),
    )
    .await
    .expect("child reports readiness");

    assert!(matches!(
        process.shutdown(Duration::from_secs(1)).await,
        Err(ManagedHostProcessError::Shutdown)
    ));
}
