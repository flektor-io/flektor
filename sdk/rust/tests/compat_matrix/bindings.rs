//! Frozen Code/Wasm binding surfaces: WIT `flektor:node@1.0.0` and binary envelopes.
//!
//! Each surface is stored as the baseline exposed it. The current bindings must still accept
//! every frozen fixture; they may add declarations, primitives, and fields, but never remove or
//! change a frozen one.

use std::collections::BTreeSet;
use std::io;

use flektor_sdk::code::shared_core::{EnvelopeCodec, descriptor_json, envelope_fixtures};
use serde::{Deserialize, Serialize};
use serde_json::{Value, from_str, json};

use crate::baseline::{BaselineDir, Fixture};

/// Declarations of a C header or WIT file, with comments and layout removed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Declarations(BTreeSet<String>);

impl Declarations {
    /// Collects the non-comment, whitespace-normalized lines of a WIT file.
    #[must_use]
    pub fn from_wit(text: &str) -> Self {
        Self(
            text.lines()
                .map(|line| line.split("//").next().unwrap_or_default())
                .map(|line| line.split_whitespace().collect::<Vec<_>>().join(" "))
                .filter(|line| !line.is_empty())
                .collect(),
        )
    }

    /// Returns the frozen declarations that the current surface no longer provides.
    #[must_use]
    pub fn missing_from<'a>(&'a self, current: &Self) -> Vec<&'a str> {
        self.0
            .iter()
            .filter(|declaration| !current.0.contains(*declaration))
            .map(String::as_str)
            .collect()
    }

    #[must_use]
    pub fn contains(&self, declaration: &str) -> bool {
        self.0.contains(declaration)
    }

    #[must_use]
    pub fn current_wit() -> Self {
        Self::from_wit(include_str!("../../../../plugins/host/wit/node.wit"))
    }
}

/// Writes the binding fixtures from the current sources into a baseline directory.
pub struct BindingFreezer<'a> {
    dir: &'a BaselineDir,
}

impl<'a> BindingFreezer<'a> {
    const WIT: &'static str = include_str!("../../../../plugins/host/wit/node.wit");

    #[must_use]
    pub fn new(dir: &'a BaselineDir) -> Self {
        Self { dir }
    }

    pub fn freeze(&self) -> io::Result<()> {
        self.dir.write(Fixture::Wit, Self::WIT.as_bytes())?;
        self.dir
            .write_json(Fixture::Envelopes, &EnvelopeSet::current())
    }
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct EnvelopeFixture {
    pub name: String,
    pub hex: String,
}

/// Frozen envelope encodings and the primitive descriptor they were produced with.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EnvelopeSet {
    pub descriptor: Value,
    pub fixtures: Vec<EnvelopeFixture>,
}

impl EnvelopeSet {
    #[must_use]
    pub fn current() -> Self {
        Self {
            descriptor: from_str(&descriptor_json()).expect("descriptor is JSON"),
            fixtures: envelope_fixtures()
                .into_iter()
                .map(|(name, bytes)| EnvelopeFixture {
                    name: name.to_owned(),
                    hex: hex::encode(bytes),
                })
                .collect(),
        }
    }

    /// Decodes every frozen fixture and checks it re-encodes to the same bytes.
    pub fn round_trip_failures(&self) -> Vec<String> {
        let codec = EnvelopeCodec::new(usize::MAX);
        self.fixtures
            .iter()
            .filter_map(|fixture| {
                let bytes = hex::decode(&fixture.hex).ok()?;
                let reencoded = codec
                    .decode(&bytes)
                    .and_then(|envelope| codec.encode(&envelope));
                match reencoded {
                    Ok(encoded) if encoded == bytes => None,
                    Ok(_) => Some(format!("{} re-encodes differently", fixture.name)),
                    Err(error) => Some(format!("{} is unreadable: {error}", fixture.name)),
                }
            })
            .collect()
    }

    /// Frozen fixtures whose bytes the current encoder no longer produces.
    pub fn missing_from(&self, current: &Self) -> Vec<&str> {
        self.fixtures
            .iter()
            .filter(|fixture| !current.fixtures.contains(fixture))
            .map(|fixture| fixture.name.as_str())
            .collect()
    }

    /// Frozen primitives and notify fields that the current descriptor changed or dropped.
    pub fn descriptor_regressions(&self, current: &Self) -> Vec<String> {
        let mut regressions = Vec::new();
        for key in ["version", "envelopeVersion", "kinds", "notifyFields"] {
            if self.descriptor.get(key) != current.descriptor.get(key) {
                regressions.push(format!("descriptor {key} changed"));
            }
        }
        let primitives = |set: &Self| {
            set.descriptor["primitives"]
                .as_array()
                .cloned()
                .unwrap_or_default()
        };
        let now = primitives(current);
        regressions.extend(
            primitives(self)
                .into_iter()
                .filter(|primitive| !now.contains(primitive))
                .map(|primitive| format!("primitive {} changed", primitive["name"])),
        );
        regressions
    }
}

#[tokio::test]
async fn wit_1_0_0_fixtures_are_readable_by_current_bindings() {
    // Arrange
    let dir = BaselineDir::frozen();
    let frozen = Declarations::from_wit(&dir.read_text(Fixture::Wit).unwrap());

    // Act
    let missing = frozen.missing_from(&Declarations::current_wit());

    // Assert
    assert!(frozen.contains("package flektor:node@1.0.0;"));
    assert!(
        missing.is_empty(),
        "WIT declarations removed or changed: {missing:?}"
    );
}

#[tokio::test]
async fn code_envelopes_are_readable_by_current_bindings() {
    // Arrange
    let frozen: EnvelopeSet = BaselineDir::frozen().read_json(Fixture::Envelopes).unwrap();
    let current = EnvelopeSet::current();

    // Act
    let unreadable = frozen.round_trip_failures();
    let missing = frozen.missing_from(&current);
    let regressions = frozen.descriptor_regressions(&current);

    // Assert
    assert!(!frozen.fixtures.is_empty());
    assert!(
        unreadable.is_empty(),
        "frozen envelopes unreadable: {unreadable:?}"
    );
    assert!(
        missing.is_empty(),
        "current encoder diverges from: {missing:?}"
    );
    assert!(
        regressions.is_empty(),
        "envelope descriptor regressed: {regressions:?}"
    );
}

#[tokio::test]
async fn mutated_envelope_primitive_is_reported_as_a_regression() {
    // Arrange
    let frozen = EnvelopeSet::current();
    let mut current = frozen.clone();
    current.descriptor["primitives"][0] = json!({"id": 1, "name": "run", "fields": []});

    // Act
    let regressions = frozen.descriptor_regressions(&current);

    // Assert
    assert_eq!(regressions.len(), 1);
}
