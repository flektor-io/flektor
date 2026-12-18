use std::error::Error;
use std::path::PathBuf;
use std::process::Command;

use serde_json::Value;

struct WorkspaceMetadata(Value);

impl WorkspaceMetadata {
    fn load() -> Result<Self, Box<dyn Error>> {
        let workspace_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../..");
        let output = Command::new("cargo")
            .args(["metadata", "--no-deps", "--format-version", "1"])
            .current_dir(workspace_root)
            .output()?;
        if !output.status.success() {
            return Err(String::from_utf8_lossy(&output.stderr).into_owned().into());
        }
        Ok(Self(serde_json::from_slice(&output.stdout)?))
    }

    fn console(&self) -> Option<&Value> {
        self.0["packages"]
            .as_array()?
            .iter()
            .find(|package| package["name"] == "flektor-console")
    }

    fn packages(&self) -> Option<&Vec<Value>> {
        self.0["packages"].as_array()
    }

    fn is_workspace_member(&self, package_id: &Value) -> bool {
        self.0["workspace_members"]
            .as_array()
            .is_some_and(|members| members.iter().any(|member| member == package_id))
    }
}

#[test]
fn console_is_independent_and_its_absence_does_not_change_host_or_sdk() -> Result<(), Box<dyn Error>>
{
    // Arrange
    let metadata = WorkspaceMetadata::load()?;
    let console = metadata
        .console()
        .ok_or("console workspace package is missing")?;

    // Act
    let workspace_member = metadata.is_workspace_member(&console["id"]);
    let publishable = console["publish"] == Value::Bool(true);
    let dependencies = metadata
        .packages()
        .ok_or("workspace package list is missing")?
        .iter()
        .filter(|package| package["name"] != "flektor-console")
        .filter_map(|package| {
            package["dependencies"]
                .as_array()
                .map(|dependencies| (package, dependencies))
        })
        .flat_map(|(package, dependencies)| {
            dependencies
                .iter()
                .filter(|dependency| dependency["name"] == "flektor-console")
                .map(move |dependency| (package, dependency))
        })
        .collect::<Vec<_>>();
    let production_reverse_dependencies = dependencies
        .iter()
        .filter(|(_, dependency)| dependency["kind"] != "dev")
        .count();
    let test_reverse_dependencies = dependencies
        .iter()
        .filter(|(_, dependency)| dependency["kind"] == "dev")
        .map(|(package, _)| package["name"].as_str().unwrap_or_default())
        .collect::<Vec<_>>();

    // Assert
    assert!(workspace_member);
    assert!(!publishable);
    assert_eq!(production_reverse_dependencies, 0);
    assert_eq!(test_reverse_dependencies, ["flektor-app-playground"]);
    Ok(())
}

#[test]
fn console_depends_on_no_infrastructure_adapters() -> Result<(), Box<dyn Error>> {
    // Arrange
    let metadata = WorkspaceMetadata::load()?;
    let console = metadata
        .console()
        .ok_or("console workspace package is missing")?;
    let allowed_dependencies = [
        "axum",
        "bytes",
        "futures",
        "flektor-host",
        "flektor-contracts",
        "http",
        "prost-types",
        "reqwest",
        "serde",
        "serde_json",
        "thiserror",
        "tokio",
        "tonic",
        "tower",
        "url",
    ];

    // Act
    let dependencies = console["dependencies"]
        .as_array()
        .ok_or("console dependency list is missing")?;
    let unexpected: Vec<&str> = dependencies
        .iter()
        .filter_map(|dependency| dependency["name"].as_str())
        .filter(|name| !allowed_dependencies.contains(name))
        .collect();

    // Assert
    assert!(
        unexpected.is_empty(),
        "unexpected console dependencies: {unexpected:?}"
    );
    Ok(())
}
