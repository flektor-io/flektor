//! Keeps the resource limit examples in `docs/getting-started/resource-limits.md` true.
#![cfg(feature = "runtime")]

use std::error::Error;
use std::fs;
use std::path::Path;

use flektor_sdk::client::{HostOptions, LimitOptions};
use flektor_sdk::host::LimitSet;
use serde_json::{Map, Value, from_str, from_value, json, to_value};

const FIXTURE: &str = include_str!("fixtures/effective-limits.json");
const GUIDE: &str = "../../docs/getting-started/resource-limits.md";
const HOST_OPTIONS_SCHEMA: &str = "../../contracts/1.0.0/schemas/host-options.schema.json";
const INTERNAL_FIELDS: [&str; 3] = [
    "backlogWarnAfterMs",
    "backlogPauseAdmissionAfterMs",
    "traceCaptureBytes",
];
const PARENTS: [(&str, &str); 14] = [
    ("documentBytes", "transportBytes"),
    ("viewBytes", "transportBytes"),
    ("eventBytes", "transportBytes"),
    ("replayPageBytes", "transportBytes"),
    ("stateBytes", "viewBytes"),
    ("metadataBytes", "viewBytes"),
    ("timelineEntryBytes", "viewBytes"),
    ("traceCaptureBytes", "viewBytes"),
    ("hydratedOutputBytes", "viewBytes"),
    ("stateValueBytes", "stateBytes"),
    ("variablesBytes", "stateBytes"),
    ("sharedStateValueBytes", "stateValueBytes"),
    ("sharedStateKeys", "stateKeys"),
    ("secretValueBytes", "secretTotalBytes"),
];

type Outcome<T> = Result<T, Box<dyn Error>>;

fn fixture() -> Outcome<Value> {
    Ok(from_str(FIXTURE)?)
}

fn repository_file(path: &str) -> Outcome<String> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join(path);
    Ok(fs::read_to_string(path)?.replace("\r\n", "\n"))
}

fn object(value: &Value) -> Outcome<&Map<String, Value>> {
    Ok(value.as_object().ok_or("expected a JSON object")?)
}

/// Applies the named fields to the default limit set, as a Rust struct update would.
fn limits(overrides: &Value) -> Outcome<LimitSet> {
    let mut set = to_value(LimitSet::default())?;
    for (name, value) in object(overrides)? {
        set[name] = value.clone();
    }
    Ok(from_value(set)?)
}

fn selected(set: &LimitSet, names: &Value) -> Outcome<Value> {
    let set = to_value(set)?;
    Ok(Value::Object(
        object(names)?
            .keys()
            .map(|name| (name.clone(), set[name].clone()))
            .collect::<Map<_, _>>(),
    ))
}

/// Returns the JSON block that follows `<!-- example: name -->` in the guide.
fn guide_example(guide: &str, name: &str) -> Outcome<Value> {
    let marker = format!("<!-- example: {name} -->\n```json\n");
    let (_, rest) = guide.split_once(&marker).ok_or("guide shows the example")?;
    let (block, _) = rest.split_once("```").ok_or("example block is closed")?;
    Ok(from_str(block)?)
}

/// Returns the message of the error that Host options report for these limits.
fn host_options_error(requested: LimitSet) -> Option<String> {
    HostOptions::builder()
        .limits(LimitOptions::default().with_limits(Some(requested)))
        .build()
        .err()
        .map(|error| error.to_string())
}

#[test]
fn the_guide_shows_the_tested_examples() -> Outcome<()> {
    // Arrange
    let guide = repository_file(GUIDE)?;

    for (name, expected) in object(&fixture()?)? {
        // Act
        let shown = guide_example(&guide, name)?;

        // Assert
        assert_eq!(&shown, expected, "{name}");
    }
    Ok(())
}

#[test]
fn the_documented_defaults_are_the_current_defaults() -> Outcome<()> {
    // Arrange
    let expected = &fixture()?["defaults"];

    // Act
    let actual = selected(&LimitSet::default(), expected)?;

    // Assert
    assert_eq!(&actual, expected);
    Ok(())
}

#[test]
fn normalization_produces_the_documented_effective_values() -> Outcome<()> {
    for name in ["clamped", "raised"] {
        // Arrange
        let example = &fixture()?[name];

        // Act
        let effective = limits(&example["requested"])?.normalize()?;

        // Assert
        assert_eq!(
            selected(&effective, &example["effective"])?,
            example["effective"],
            "{name}"
        );
    }
    Ok(())
}

#[test]
fn raising_only_the_child_changes_nothing() -> Outcome<()> {
    // Arrange
    let mut requested = fixture()?["clamped"]["requested"].clone();
    requested["stateValueBytes"] = json!(9_000);

    // Act
    let effective = limits(&requested)?.normalize()?;

    // Assert
    assert_eq!(effective.state_value_bytes, 1_000);
    Ok(())
}

#[test]
fn every_documented_parent_caps_its_child() -> Outcome<()> {
    let guide = repository_file(GUIDE)?;
    for (child, parent) in PARENTS {
        // Arrange
        let requested = json!({ parent: 1_000, child: 5_000 });

        // Act
        let effective = to_value(limits(&requested)?.normalize()?)?;

        // Assert
        assert_eq!(effective[child], effective[parent], "{child}");
        assert!(
            guide.contains(&format!("| `{child}` | `{parent}` |")),
            "{child}"
        );
    }
    Ok(())
}

#[test]
fn normalization_rejects_the_documented_invalid_requests() -> Outcome<()> {
    for name in ["eventBelowView", "equalThresholds"] {
        // Arrange
        let example = &fixture()?[name];

        // Act
        let error = limits(&example["requested"])?
            .normalize()
            .err()
            .map(|error| error.to_string());

        // Assert
        assert_eq!(error.as_deref(), example["error"].as_str(), "{name}");
    }
    Ok(())
}

#[test]
fn host_options_reject_the_documented_invalid_requests() -> Outcome<()> {
    for name in ["eventBelowView", "equalThresholds"] {
        // Arrange
        let requested = limits(&fixture()?[name]["requested"])?;

        // Act
        let error = host_options_error(requested);

        // Assert
        assert_eq!(
            error.as_deref(),
            Some("invalid host configuration field: hostConfig.runtime"),
            "{name}"
        );
    }
    Ok(())
}

#[test]
fn host_options_accept_the_documented_valid_requests() -> Outcome<()> {
    for name in ["clamped", "raised"] {
        // Arrange
        let requested = limits(&fixture()?[name]["requested"])?;

        // Act
        let error = host_options_error(requested);

        // Assert
        assert_eq!(error, None, "{name}");
    }
    Ok(())
}

#[test]
fn the_examples_use_the_published_option_names() -> Outcome<()> {
    // Arrange
    let schema: Value = from_str(&repository_file(HOST_OPTIONS_SCHEMA)?)?;
    let published = object(&schema["$defs"]["limitSet"]["properties"])?;

    // Act
    let examples = fixture()?;
    let named = object(&examples)?
        .values()
        .flat_map(|example| {
            [example, &example["requested"], &example["effective"]]
                .into_iter()
                .filter_map(Value::as_object)
                .flat_map(Map::keys)
                .cloned()
                .collect::<Vec<_>>()
        })
        .filter(|name| !["requested", "effective", "error"].contains(&name.as_str()))
        .collect::<Vec<_>>();

    // Assert
    for name in named {
        assert_eq!(
            published.contains_key(&name),
            !INTERNAL_FIELDS.contains(&name.as_str()),
            "{name}"
        );
    }
    Ok(())
}

#[test]
fn a_partial_limit_object_falls_back_to_observe_mode() -> Outcome<()> {
    // Arrange
    let partial = json!({ "documentBytes": 4_096 });

    // Act
    let set: LimitSet = from_value(partial)?;

    // Assert
    assert_eq!(to_value(set)?["mode"], "observe");
    Ok(())
}

#[test]
fn a_second_normalization_changes_neither_the_values_nor_the_mode() -> Outcome<()> {
    for name in ["clamped", "raised"] {
        for mode in ["observe", "enforce"] {
            // Arrange
            let mut requested = fixture()?[name]["requested"].clone();
            requested["mode"] = json!(mode);
            let effective = limits(&requested)?.normalize()?;

            // Act
            let again = effective.clone().normalize()?;

            // Assert
            assert_eq!(again, effective, "{name} {mode}");
            assert_eq!(to_value(again)?["mode"], mode, "{name}");
        }
    }
    Ok(())
}
