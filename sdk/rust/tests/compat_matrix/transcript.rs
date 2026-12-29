//! Frozen Connect-JSON exchanges between a baseline client and a baseline Host.
//!
//! A transcript records one request and its response with the contract fields as they crossed
//! the wire. Values that legitimately differ between runs (generated ids, timestamps, durations)
//! are masked only at the JSON pointers the transcript declares; a declared path may never reach
//! a scope, version, status, code, or error field, so those always compare exactly. The contract
//! digest is declared variable in the negotiation exchange because the replay always presents the
//! digest of the Host under test; its mismatch policy is covered by the negotiation tests.

use std::fmt;
use std::io;

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::baseline::{BaselineDir, Fixture};

/// JSON pointer, rooted at `/request` or `/response`, whose value varies between runs.
#[derive(Clone, Debug, Deserialize, Eq, PartialEq, Serialize)]
#[serde(try_from = "String", into = "String")]
pub struct NormalizedPath(String);

impl NormalizedPath {
    const MASK: &'static str = "<normalized>";
    const PROTECTED: [&'static str; 5] = ["scope", "version", "status", "code", "error"];

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    fn within(&self, root: &str) -> Option<&str> {
        self.0.strip_prefix(root)
    }
}

impl TryFrom<String> for NormalizedPath {
    type Error = String;

    fn try_from(path: String) -> Result<Self, Self::Error> {
        if !(path.starts_with("/request/") || path.starts_with("/response/body/")) {
            return Err(format!(
                "normalized path {path} must start with /request/ or /response/body/"
            ));
        }
        let protected = path.split('/').skip(1).any(|segment| {
            let segment = segment.to_ascii_lowercase();
            Self::PROTECTED
                .iter()
                .any(|protected| segment.contains(protected))
        });
        if protected {
            return Err(format!(
                "normalized path {path} reaches a scope, version, status, code, or error field"
            ));
        }
        Ok(Self(path))
    }
}

impl From<NormalizedPath> for String {
    fn from(path: NormalizedPath) -> Self {
        path.0
    }
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TranscriptResponse {
    pub status: u16,
    pub body: Value,
}

/// One frozen request/response exchange.
#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Transcript {
    pub method: String,
    pub request: Value,
    pub response: TranscriptResponse,
    #[serde(default)]
    pub normalize: Vec<NormalizedPath>,
}

impl Transcript {
    /// Returns `request` with the declared request paths masked.
    #[must_use]
    pub fn normalized_request(&self, request: &Value) -> Value {
        self.masked(request, "/request")
    }

    /// Returns `body` with the declared response paths masked.
    #[must_use]
    pub fn normalized_response(&self, body: &Value) -> Value {
        self.masked(body, "/response/body")
    }

    /// Compares a request sent by the current client with the frozen one; any added, removed,
    /// or changed field outside the declared paths is a semantic difference.
    pub fn compare_request(&self, actual: &Value) -> Result<(), SemanticDiff> {
        SemanticDiff::exact(
            &self.normalized_request(&self.request),
            &self.normalized_request(actual),
            "/request",
        )
    }

    /// Compares a response produced by the current Host with the frozen one. Every frozen field
    /// must be present with the same value; fields the baseline client never read may be added.
    pub fn compare_response(&self, actual: &TranscriptResponse) -> Result<(), SemanticDiff> {
        if actual.status != self.response.status {
            return Err(SemanticDiff {
                path: "/response/status".to_owned(),
                expected: Value::from(self.response.status),
                actual: Some(Value::from(actual.status)),
            });
        }
        SemanticDiff::contained(
            &self.normalized_response(&self.response.body),
            &self.normalized_response(&actual.body),
            "/response/body",
        )
    }

    fn masked(&self, value: &Value, root: &str) -> Value {
        let mut value = value.clone();
        for pointer in self.normalize.iter().filter_map(|path| path.within(root)) {
            if let Some(target) = value.pointer_mut(pointer) {
                *target = Value::from(NormalizedPath::MASK);
            }
        }
        value
    }
}

/// The four frozen exchanges of one workflow run, in protocol order.
#[derive(Clone, Debug, PartialEq)]
pub struct TranscriptSet {
    pub negotiate: Transcript,
    pub register: Transcript,
    pub start: Transcript,
    pub result: Transcript,
}

impl TranscriptSet {
    pub fn load(dir: &BaselineDir) -> io::Result<Self> {
        Ok(Self {
            negotiate: dir.read_json(Fixture::NegotiateTranscript)?,
            register: dir.read_json(Fixture::RegisterTranscript)?,
            start: dir.read_json(Fixture::StartTranscript)?,
            result: dir.read_json(Fixture::ResultTranscript)?,
        })
    }

    pub fn store(&self, dir: &BaselineDir) -> io::Result<()> {
        dir.write_json(Fixture::NegotiateTranscript, &self.negotiate)?;
        dir.write_json(Fixture::RegisterTranscript, &self.register)?;
        dir.write_json(Fixture::StartTranscript, &self.start)?;
        dir.write_json(Fixture::ResultTranscript, &self.result)
    }
}

/// First semantic difference between a frozen value and the current one.
#[derive(Clone, Debug, PartialEq)]
pub struct SemanticDiff {
    pub path: String,
    pub expected: Value,
    pub actual: Option<Value>,
}

impl SemanticDiff {
    fn exact(expected: &Value, actual: &Value, path: &str) -> Result<(), Self> {
        if let (Value::Object(expected), Value::Object(actual)) = (expected, actual)
            && let Some(added) = actual.keys().find(|key| !expected.contains_key(*key))
        {
            return Err(Self {
                path: format!("{path}/{added}"),
                expected: Value::Null,
                actual: actual.get(added).cloned(),
            });
        }
        Self::walk(expected, actual, path, Self::exact)
    }

    fn contained(expected: &Value, actual: &Value, path: &str) -> Result<(), Self> {
        Self::walk(expected, actual, path, Self::contained)
    }

    fn walk(
        expected: &Value,
        actual: &Value,
        path: &str,
        nested: fn(&Value, &Value, &str) -> Result<(), Self>,
    ) -> Result<(), Self> {
        match (expected, actual) {
            (Value::Object(expected), Value::Object(actual)) => {
                expected.iter().try_for_each(|(key, value)| {
                    let child = format!("{path}/{key}");
                    match actual.get(key) {
                        Some(found) => nested(value, found, &child),
                        None => Err(Self {
                            path: child,
                            expected: value.clone(),
                            actual: None,
                        }),
                    }
                })
            }
            (Value::Array(expected), Value::Array(actual)) if expected.len() == actual.len() => {
                expected
                    .iter()
                    .zip(actual)
                    .enumerate()
                    .try_for_each(|(index, (value, found))| {
                        nested(value, found, &format!("{path}/{index}"))
                    })
            }
            _ if expected == actual => Ok(()),
            _ => Err(Self {
                path: path.to_owned(),
                expected: expected.clone(),
                actual: Some(actual.clone()),
            }),
        }
    }
}

impl fmt::Display for SemanticDiff {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.actual {
            Some(actual) => write!(
                formatter,
                "{}: expected {}, found {}",
                self.path, self.expected, actual
            ),
            None => write!(
                formatter,
                "{}: expected {}, missing",
                self.path, self.expected
            ),
        }
    }
}
