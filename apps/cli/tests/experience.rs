//! Runs `flektorctl` as a user does, against the Host that `flektorctl dev` starts.

mod support;

use std::env::temp_dir as EnvTempDir;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::thread::sleep as ThreadSleep;
use std::time::{Duration, Instant};

use serde_json::Value;
use uuid::Uuid;

use support::TestExpect;

const READY_TIMEOUT: Duration = Duration::from_secs(30);

struct Dev {
    directory: PathBuf,
    process: Child,
}

impl Dev {
    fn start() -> Self {
        let directory = EnvTempDir().join(format!("flektorctl-experience-{}", Uuid::new_v4()));
        fs::create_dir_all(&directory).test_expect("test directory");
        let process = command(&directory)
            .args([
                "dev",
                "--grpc-bind",
                "127.0.0.1:0",
                "--http-bind",
                "127.0.0.1:0",
            ])
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .test_expect("start dev");
        let dev = Self { directory, process };
        let started = Instant::now();
        while !dev.run(&["context", "show", "dev"]).status.success() {
            assert!(
                started.elapsed() < READY_TIMEOUT,
                "dev did not become ready"
            );
            ThreadSleep(Duration::from_millis(50));
        }
        dev
    }

    fn run(&self, arguments: &[&str]) -> Output {
        command(&self.directory)
            .args(["--context", "dev"])
            .args(arguments)
            .stdin(Stdio::null())
            .output()
            .test_expect("run flektorctl")
    }

    fn json(&self, arguments: &[&str]) -> Value {
        let output = self.run(&[&["--output", "json"], arguments].concat());
        let errors = String::from_utf8_lossy(&output.stderr);
        serde_json::from_slice(&output.stdout).test_expect(&format!("JSON output; {errors}"))
    }

    fn workflow(&self, name: &str, text: &str) -> String {
        let path = self.directory.join(name);
        fs::write(&path, text).test_expect("write workflow");
        path.to_string_lossy().into_owned()
    }
}

impl Drop for Dev {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
        let _ = fs::remove_dir_all(&self.directory);
    }
}

fn command(directory: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_flektorctl"));
    command.arg("--config").arg(directory.join("config.yaml"));
    for name in [
        "CONTEXT",
        "ENDPOINT",
        "TOKEN",
        "ORGANIZATION",
        "PROJECT",
        "ENVIRONMENT",
    ] {
        command.env_remove(["FLEKTOR_", name].concat());
    }
    command
}

const GREETING: &str = r#"
apiVersion: "1.0.0"
workflow: {id: greeting, entry: [greet]}
nodes:
  - {id: greet, operation: core.mapping, input: {ok: true}}
"#;

const REJECTED: &str = r#"
apiVersion: "1.0.0"
workflow: {id: rejected, entry: [check]}
nodes:
  - {id: check, operation: core.assert, input: {condition: false}}
"#;

const WAITING: &str = r#"
apiVersion: "1.0.0"
workflow: {id: waiting, entry: [approve]}
nodes:
  - {id: approve, operation: core.delay, input: {durationMs: 60000}}
"#;

#[test]
fn a_new_user_can_start_list_and_follow_an_execution() {
    // Arrange
    let dev = Dev::start();
    let workflow = dev.workflow("greeting.yaml", GREETING);

    // Act
    let started = dev.json(&["execution", "start", &workflow, "--id", "greeting-1"]);
    let listed = dev.json(&["execution", "list"]);
    let waited = dev.json(&["execution", "wait", "@latest"]);
    let watched = dev.run(&["execution", "watch", "@latest", "--output", "json"]);
    let explained = dev.run(&["execution", "explain", "@latest"]);
    let timeline = dev.run(&["execution", "timeline", "@latest", "--follow"]);
    let doctor = dev.json(&["doctor"]);

    // Assert
    assert_eq!(started["data"]["status"], "succeeded");
    let id = &started["data"]["execution"]["execution"]["executionId"];
    assert_eq!(
        &listed["data"]["executions"][0]["execution"]["executionId"],
        id
    );
    assert_eq!(waited["data"]["status"], "succeeded");
    assert_eq!(watched.status.code(), Some(0));
    let events = String::from_utf8_lossy(&watched.stdout);
    let last: Value = serde_json::from_str(events.lines().last().test_expect("event"))
        .test_expect("one event on each line");
    assert_eq!(last["data"]["terminal"]["status"], "succeeded");
    assert_eq!(explained.status.code(), Some(0), "{explained:?}");
    assert_eq!(timeline.status.code(), Some(0), "{timeline:?}");
    assert_eq!(doctor["data"]["healthy"], true, "{doctor}");
}

#[test]
fn an_execution_that_fails_has_its_own_exit_code_and_still_prints_the_result() {
    // Arrange
    let dev = Dev::start();
    let workflow = dev.workflow("rejected.yaml", REJECTED);

    // Act
    let output = dev.run(&["--output", "json", "execution", "start", &workflow]);

    // Assert
    assert_eq!(output.status.code(), Some(8));
    let result: Value = serde_json::from_slice(&output.stdout).test_expect("JSON result");
    assert_eq!(result["data"]["status"], "failed");
}

#[test]
fn a_script_must_approve_a_cancellation_and_a_wait_can_time_out() {
    // Arrange
    let dev = Dev::start();
    let workflow = dev.workflow("waiting.yaml", WAITING);
    let started = dev.run(&[
        "execution",
        "start",
        &workflow,
        "--detach",
        "--output",
        "name",
    ]);
    assert!(started.status.success(), "{started:?}");
    let id = String::from_utf8_lossy(&started.stdout).trim().to_owned();

    // Act
    let waited = dev.run(&["--timeout", "300ms", "execution", "wait", &id]);
    let refused = dev.run(&["execution", "cancel", &id, "--use-current-revision"]);
    let error = dev.run(&["--output", "json", "execution", "get", "missing"]);
    let approved = dev.run(&[
        "execution",
        "cancel",
        &id,
        "--use-current-revision",
        "--yes",
    ]);

    // Assert
    assert_eq!(waited.status.code(), Some(6), "{waited:?}");
    assert_eq!(refused.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&refused.stderr).contains("--yes"));
    assert!(refused.stdout.is_empty());
    assert_eq!(error.status.code(), Some(3));
    let envelope: Value = serde_json::from_slice(&error.stderr).test_expect("JSON error");
    assert_eq!(envelope["error"]["code"], "EXECUTION_NOT_FOUND");
    assert_eq!(approved.status.code(), Some(0), "{approved:?}");
}

#[test]
fn every_supported_shell_gets_a_completion_script() {
    // Arrange
    let directory = EnvTempDir();

    // Act and assert
    for shell in ["bash", "zsh", "fish", "powershell"] {
        let output = command(&directory)
            .args(["completion", shell])
            .output()
            .test_expect("completion");
        assert!(output.status.success());
        assert!(String::from_utf8_lossy(&output.stdout).contains("flektorctl"));
    }
}
