use std::env::var_os as EnvVarOs;
use std::process::Command;

#[test]
fn lite_feature_tree_excludes_full_engine_dependencies() {
    // Arrange
    let manifest = concat!(env!("CARGO_MANIFEST_DIR"), "/Cargo.toml");
    let cargo = EnvVarOs("CARGO").unwrap_or_else(|| "cargo".into());

    // Act
    let output = Command::new(cargo)
        .args([
            "tree",
            "--manifest-path",
            manifest,
            "--no-default-features",
            "--features",
            "lite",
            "--edges",
            "normal",
            "--locked",
        ])
        .output()
        .expect("cargo tree starts");
    let tree = String::from_utf8_lossy(&output.stdout);

    // Assert
    assert!(output.status.success(), "cargo tree failed: {tree}");
    for forbidden in [
        "flektor-contracts v",
        "fasteval v",
        "chrono v",
        "sha2 v",
        "base64 v",
        "hex v",
        "serde_json v",
    ] {
        assert!(
            !tree.contains(forbidden),
            "lite dependency tree includes {forbidden}: {tree}"
        );
    }
}
