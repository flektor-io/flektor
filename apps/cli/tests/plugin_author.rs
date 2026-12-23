#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]

use std::env::consts::EXE_SUFFIX;
use std::env::temp_dir as EnvTempDir;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Output, id as ProcessId};

use serde_json::Value;

/// A directory with a space in its name, removed when the test ends.
struct Workspace(PathBuf);

impl Workspace {
    fn new(name: &str) -> Self {
        let root = EnvTempDir().join(format!("flektor author {name} {}", ProcessId()));
        let _ = fs::remove_dir_all(&root);
        fs::create_dir_all(&root).expect("create the workspace");
        Self(root)
    }

    fn run(&self, arguments: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_flektorctl"))
            .args(["--output", "json"])
            .args(arguments)
            .current_dir(&self.0)
            .env_remove("FLEKTOR_ORGANIZATION")
            .output()
            .expect("run flektorctl")
    }

    fn succeed(&self, arguments: &[&str]) -> Value {
        let output = self.run(arguments);
        assert!(output.status.success(), "{arguments:?}: {output:?}");
        let response: Value = serde_json::from_slice(&output.stdout).expect("JSON output");
        response["data"].clone()
    }

    fn fail(&self, arguments: &[&str]) -> String {
        let output = self.run(arguments);
        assert!(!output.status.success(), "{arguments:?}: {output:?}");
        String::from_utf8(output.stderr).expect("UTF-8 diagnostics")
    }
}

impl Drop for Workspace {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn checkout() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

#[test]
fn a_new_project_is_complete_and_never_replaced() {
    let workspace = Workspace::new("init");

    let created = workspace.succeed(&["plugin", "init", "my-echo"]);
    let project = workspace.0.join("my-echo");
    let main = fs::read_to_string(project.join("src/main.rs")).expect("main source");
    let cargo = fs::read_to_string(project.join("Cargo.toml")).expect("Cargo manifest");
    fs::write(project.join("src/main.rs"), "changed by the author").expect("author change");
    let repeated = workspace.fail(&["plugin", "init", "my-echo"]);

    assert_eq!(created["packageId"], "my-echo");
    assert_eq!(created["source"], "registry");
    for file in created["files"].as_array().expect("file list") {
        let path = project.join(file.as_str().expect("file name"));
        let content = fs::read_to_string(&path).expect("created file");
        assert!(!content.contains("@PACKAGE_ID@") && !content.contains("NAMESPACE@"));
    }
    assert!(main.contains("EXAMPLE.MY_ECHO:ECHO"));
    assert!(!cargo.contains("[patch.crates-io]"));
    assert!(repeated.contains("existing files are never replaced"));
    assert_eq!(
        fs::read_to_string(project.join("src/main.rs")).expect("main source"),
        "changed by the author"
    );
}

#[test]
fn an_invalid_package_id_creates_nothing() {
    let workspace = Workspace::new("invalid id");

    for name in ["Upper", "1st", "with space", "under_score"] {
        let message = workspace.fail(&["plugin", "init", name]);

        assert!(message.contains("--package-id"), "{name}: {message}");
        assert!(!workspace.0.join(name).exists(), "{name}");
    }
}

#[test]
fn a_project_that_is_not_built_reports_the_missing_executable() {
    let workspace = Workspace::new("not built");
    workspace.succeed(&["plugin", "init", "my-echo"]);

    for command in ["validate", "test"] {
        let message = workspace.fail(&["plugin", command, "my-echo"]);

        assert!(
            message.contains("cargo build --release"),
            "{command}: {message}"
        );
    }
}

/// Builds the created project as an author does, from the locked dependencies of this checkout.
#[test]
#[ignore = "compiles the SDK in release mode for an external project"]
fn a_created_project_builds_passes_its_fixtures_and_packages_the_same_bytes() {
    let workspace = Workspace::new("complete");
    let source = checkout();
    let source_text = source.to_str().expect("UTF-8 checkout path");
    workspace.succeed(&["plugin", "init", "my-echo", "--sdk-source", source_text]);
    let project = workspace.0.join("my-echo");
    fs::copy(source.join("Cargo.lock"), project.join("Cargo.lock")).expect("copy the lock file");
    let target = project.join("target");
    let build = Command::new(env!("CARGO"))
        .args(["build", "--release", "--offline"])
        .current_dir(&project)
        .env("CARGO_TARGET_DIR", &target)
        .status()
        .expect("run cargo");
    assert!(build.success());

    let validated = workspace.succeed(&["plugin", "validate", "my-echo"]);
    let tested = workspace.succeed(&["plugin", "test", "my-echo"]);
    workspace.succeed(&["plugin", "package", "my-echo", "--out", "one"]);
    workspace.succeed(&["plugin", "package", "my-echo", "--out", "two"]);
    let repeated = workspace.fail(&["plugin", "package", "my-echo", "--out", "one"]);
    let archive = |directory: &str| {
        let entry = fs::read_dir(workspace.0.join(directory))
            .expect("package directory")
            .next()
            .expect("one archive")
            .expect("archive entry");
        entry.path()
    };
    let bytes = fs::read(archive("one")).expect("first archive");

    assert_eq!(validated["packageId"], "my-echo");
    assert_eq!(tested["passed"], 2);
    assert!(
        target
            .join(format!("release/my-echo{EXE_SUFFIX}"))
            .is_file()
    );
    assert_eq!(bytes, fs::read(archive("two")).expect("second archive"));
    assert!(repeated.contains("existing files are never replaced"));

    // Other platforms require a person to accept that a native process is not isolated.
    #[cfg(target_os = "linux")]
    {
        let hash = validated["permissionsHash"].as_str().expect("hash");
        let first = archive("one");
        let first = first.to_str().expect("UTF-8 archive path");
        let installed = workspace.succeed(&[
            "--organization",
            "author",
            "plugin",
            "install",
            first,
            "--root",
            "installed",
            "--accept-permissions-hash",
            hash,
        ]);
        let ran = workspace.succeed(&[
            "--organization",
            "author",
            "plugin",
            "run",
            installed["path"].as_str().expect("installed path"),
            "--operator",
            "EXAMPLE.MY_ECHO:ECHO",
            "--input",
            r#"{"value":"installed"}"#,
        ]);
        let output: Vec<u8> =
            serde_json::from_value(ran["response"]["complete"].clone()).expect("output bytes");
        assert_eq!(output, br#"{"value":"installed"}"#);
    }

    let fixtures = project.join("fixtures/echo.json");
    let changed = fs::read_to_string(&fixtures).expect("fixtures").replace(
        r#""output": { "value": "hello" }"#,
        r#""output": { "value": "other" }"#,
    );
    fs::write(&fixtures, changed).expect("change the expected value");
    let failed = workspace.fail(&["plugin", "test", "my-echo"]);
    assert!(failed.contains("returns the value"), "{failed}");
}
