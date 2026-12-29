//! Reading the documents that commands take as files or arguments.

use std::ffi::OsStr;
use std::fs;
use std::path::Path;

use flektor_sdk::Workflow;
use serde_json::Value;
use uuid::Uuid;

use crate::operation_error::{OperationError, WorkflowFinding};

/// Whether the file name says that the document is YAML.
pub fn is_yaml(path: &Path) -> bool {
    path.extension()
        .and_then(OsStr::to_str)
        .is_some_and(|extension| {
            extension.eq_ignore_ascii_case("yaml") || extension.eq_ignore_ascii_case("yml")
        })
}

pub fn read_json_file(path: &Path) -> Result<Value, OperationError> {
    let bytes = fs::read(path).map_err(|source| OperationError::io(path, source))?;
    serde_json::from_slice(&bytes).map_err(|source| OperationError::json(path, source))
}

/// Reads a workflow document and reports a syntax error with its position.
pub fn read_workflow_bytes(path: &Path) -> Result<Vec<u8>, OperationError> {
    let bytes = fs::read(path).map_err(|source| OperationError::io(path, source))?;
    if is_yaml(path) {
        serde_norway::from_slice::<serde_norway::Value>(&bytes).map_err(|error| {
            OperationError::Yaml {
                path: path.to_path_buf(),
                position: (&error).into(),
            }
        })?;
    } else {
        serde_json::from_slice::<Value>(&bytes)
            .map_err(|source| OperationError::json(path, source))?;
    }
    Ok(bytes)
}

pub fn read_workflow(path: &Path) -> Result<Workflow, OperationError> {
    let bytes = read_workflow_bytes(path)?;
    Workflow::parse(&bytes).map_err(|report| OperationError::InvalidWorkflow {
        path: path.to_path_buf(),
        findings: report
            .diagnostics
            .into_iter()
            .map(|diagnostic| WorkflowFinding {
                code: diagnostic.code,
                pointer: diagnostic.path,
            })
            .collect(),
    })
}

/// Reads a definition to send to a Host. JSON goes unchanged, so the Host reports its findings.
pub fn read_definition(path: &Path) -> Result<Value, OperationError> {
    if is_yaml(path) {
        return Ok(read_workflow(path)?.json());
    }
    read_json_file(path)
}

pub fn parse_json(text: &str, label: &'static str) -> Result<Value, OperationError> {
    serde_json::from_str(text).map_err(|error| OperationError::json_argument(label, &error))
}

pub fn new_id(prefix: &str) -> String {
    [prefix, "-", &Uuid::new_v4().to_string()].concat()
}
