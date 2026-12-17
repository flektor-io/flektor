use flektor_sdk::authoring::Workflow;
use serde_json::{Value, json};
use std::fs;
use std::path::{Path, PathBuf};

const DEFINITION_DIFF_FIXTURE: &str = "authoring-definition-diff.json";

#[test]
fn authoring_fixtures_have_identical_structural_reports() {
    // Arrange
    let actual = fixture_reports();

    let expected: Vec<Value> =
        serde_json::from_str(include_str!("fixtures/authoring-parity.golden.json"))
            .expect("parse graph report golden");

    // Assert
    assert_eq!(actual, expected);
}

#[expect(
    clippy::expect_used,
    reason = "The parity test requires the repository's checked-in contract fixtures and golden corpus to be valid."
)]
fn fixture_reports() -> Vec<Value> {
    let fixture_directory =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../../contracts/1.0.0/fixtures");
    let mut fixture_paths = fs::read_dir(&fixture_directory)
        .expect("read contract fixtures")
        .map(|entry| entry.expect("fixture entry").path())
        .filter(|path| {
            path.is_file()
                && path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .is_some_and(|name| {
                        name.starts_with("authoring-") && name != DEFINITION_DIFF_FIXTURE
                    })
                && matches!(
                    path.extension().and_then(|value| value.to_str()),
                    Some("json" | "yaml")
                )
        })
        .collect::<Vec<PathBuf>>();
    fixture_paths.sort();

    let mut reports = Vec::new();
    for path in fixture_paths {
        let name = path
            .file_name()
            .and_then(|value| value.to_str())
            .expect("UTF-8 fixture name");
        let bytes = fs::read(&path).expect("read authoring fixture");
        if name == "authoring-structural.json" {
            let corpus: Value = serde_json::from_slice(&bytes).expect("parse structural corpus");
            let cases = corpus["documents"]
                .as_array()
                .expect("structural corpus documents");
            for case in cases {
                let case_name = case["name"].as_str().expect("structural case name");
                let document =
                    serde_json::to_vec(&case["document"]).expect("serialize structural document");
                reports.push(json!({
                    "case": format!("{name}#{case_name}"),
                    "report": report_value(&document),
                }));
            }
        } else {
            reports.push(json!({
                "case": name,
                "report": report_value(&bytes),
            }));
        }
    }
    reports
}

fn report_value(bytes: &[u8]) -> Value {
    let report = match Workflow::parse(bytes) {
        Ok(document) => document.validate(),
        Err(report) => report,
    };
    json!({
        "structuralOnly": report.structural_only,
        "diagnostics": report.diagnostics,
    })
}
