use flektor_sdk::{ExecutionStatus, Flektor, HostPanicStrategy, Isolation, Scope};
use serde_json::json;
use std::io::{BufRead, BufReader, Write};
use std::process::{Command, Stdio};

#[tokio::test]
async fn rust_sdk_starts_a_managed_host_in_a_child_process() {
    let host = Flektor::builder(Scope::new("managed-process-test", "rust-sdk", "test"))
        .isolation(Isolation::Process)
        .build()
        .await
        .expect("process-isolated Host starts");

    assert!(host.endpoint().is_some());
    let registration = host
        .register(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "managed-process-test", "entry": ["finish"]},
            "nodes": [{"id": "finish", "operation": "core.end", "input": {"answer": 42}}]
        }))
        .await
        .expect("workflow registers in the child Host");
    let result = host
        .run(&registration, json!({}))
        .await
        .expect("workflow runs in the child Host");
    assert_eq!(result.status, ExecutionStatus::Succeeded);
    assert_eq!(result.output, Some(json!({"answer": 42})));

    let status = host
        .diagnostics()
        .host_status_with_runtime_safety()
        .await
        .expect("child Host returns runtime safety status");
    assert_eq!(status.panic_strategy, HostPanicStrategy::Unwind);

    host.close().await.expect("child Host closes gracefully");
}

#[test]
fn loopback_child_drains_when_its_parent_closes_stdin() {
    let executable = env!("CARGO_BIN_EXE_flektor-engine-host");
    let mut child = Command::new(executable)
        .arg("__managed-loopback-host")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("managed Host child starts");
    let mut stdin = child.stdin.take().expect("managed Host child stdin");
    stdin
        .write_all(b"{}\n")
        .expect("managed Host bootstrap is written");
    stdin.flush().expect("managed Host bootstrap is flushed");
    let mut readiness = String::new();
    BufReader::new(child.stdout.take().expect("managed Host child stdout"))
        .read_line(&mut readiness)
        .expect("managed Host readiness is received");
    let readiness: serde_json::Value =
        serde_json::from_str(&readiness).expect("managed Host readiness is valid JSON");
    assert_eq!(readiness["protocol"], "flektor.loopback-host.v1");
    assert_eq!(readiness["version"], "1");
    if cfg!(feature = "service") {
        let allocator = if cfg!(all(feature = "alloc-jemalloc", target_os = "linux")) {
            "jemalloc"
        } else {
            "system"
        };
        assert_eq!(readiness["allocator"], allocator);
    } else {
        assert!(readiness.get("allocator").is_none());
    }

    drop(stdin);
    let status = child
        .wait()
        .expect("managed Host child exits after parent EOF");

    assert!(status.success());
}
