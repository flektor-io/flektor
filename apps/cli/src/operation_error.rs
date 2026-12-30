use std::fmt::Result as FmtResult;
use std::fmt::{Display, Formatter};
use std::io::{Error as IoError, ErrorKind as IoErrorKind};
use std::path::{Path, PathBuf};

use flektor_decision_table::DecisionTableCoverageError;
use flektor_host::managed_host_process::ManagedHostProcessError;
use flektor_host::plugin_manager::PluginError;
use flektor_sdk::host::HostStorageError;
use serde_json::error::Category as JsonCategory;
use serde_json::{Value, json};
use thiserror::Error;
use tonic::Code;

use crate::admin_client::HostAdminClientError;
use crate::client::ControlClientError;
use crate::host_error::{CliExitCode, HostRpcFailure};

/// A failed command.
///
/// Every variant prints only text written in this crate plus names, paths and positions. Text that
/// comes from another layer can quote user values, so it is classified instead of printed.
#[derive(Debug, Error)]
pub enum OperationError {
    #[error("{0}")]
    Usage(&'static str),
    #[error("context \"{name}\" does not exist")]
    ContextNotFound { name: String, names: Vec<String> },
    #[error("context \"{name}\" is defined more than once")]
    DuplicateContext { name: String },
    #[error("context \"{name}\" already exists and was not created by flektorctl dev")]
    ContextExists { name: String },
    #[error("context \"{name}\" is in use by another flektorctl dev")]
    ContextInUse { name: String },
    #[error("context \"{name}\" requires an endpoint")]
    ContextEndpointMissing { name: String },
    #[error("environment variable {variable} is not set or is not a valid credential")]
    CredentialVariable { variable: String },
    /// Storage errors never carry connection values.
    #[error(transparent)]
    Storage(#[from] HostStorageError),
    /// Plugin errors redact package contents and I/O details themselves.
    #[error(transparent)]
    Plugin(#[from] PluginError),
    /// Every message of the managed process error is fixed text.
    #[error(transparent)]
    LocalHost(#[from] ManagedHostProcessError),
    #[error(fmt = fmt_io)]
    Io {
        path: PathBuf,
        #[source]
        source: IoError,
    },
    #[error(fmt = fmt_json)]
    Json {
        path: PathBuf,
        #[source]
        source: serde_json::Error,
    },
    #[error(fmt = fmt_yaml)]
    Yaml {
        path: PathBuf,
        position: DocumentPosition,
    },
    #[error("{label} is not valid JSON{position}")]
    JsonArgument {
        label: &'static str,
        position: DocumentPosition,
    },
    #[error(fmt = fmt_workflow)]
    InvalidWorkflow {
        path: PathBuf,
        findings: Vec<WorkflowFinding>,
    },
    #[error("{operation} was rejected with {code}")]
    Rejected {
        operation: &'static str,
        code: String,
    },
    /// The detail belongs to the plugin process. Only its author sees it.
    #[error("the plugin process failed its startup or protocol checks")]
    Sidecar { detail: String },
    #[error("{}", failure.safe_message())]
    HostRpc { failure: Box<HostRpcFailure> },
    #[error("the Host is not reachable")]
    HostUnavailable,
    #[error("the Host did not accept the configured credentials")]
    Unauthorized,
    #[error("no token is configured for the Host")]
    TokenMissing,
    #[error("no administration endpoint is configured")]
    AdminEndpointMissing,
    #[error("no administration token is configured")]
    AdminTokenMissing,
    #[error("operator \"{name}\" is not in the catalog")]
    OperatorNotFound { name: String, names: Vec<String> },
    #[error("no execution has started in this scope")]
    NoExecutions,
    /// The selected context starts a Host that ends with the command, or none is selected.
    #[error("this command needs a running Host")]
    HostRequired,
    #[error("the execution did not finish in time")]
    WaitTimeout { resume: Option<String> },
    #[error("the wait stopped before the execution finished")]
    WaitInterrupted { resume: Option<String> },
    #[error("the event stream ended before the execution finished")]
    StreamEnded,
    #[error("the CLI could not process the Host response")]
    Internal,
    #[error("the command result could not be written")]
    Output,
    /// The reader closed the pipe, for example `flektorctl execution watch <id> | head`.
    #[error("the output was closed")]
    OutputClosed,
    #[error("no change was made")]
    Declined,
    #[error("workflow definition is outside the canonical JSON profile")]
    InvalidWorkflowDigest,
    #[error(transparent)]
    DecisionTableCoverage { source: DecisionTableCoverageError },
    #[error("component bytes are unavailable from the selected sources")]
    ComponentUnavailable,
    #[error("component registry trust verification failed")]
    ComponentTrust,
    #[error("component metadata is incompatible with the project or target")]
    ComponentIncompatible,
    #[error("component project, lock, or cache validation failed")]
    ComponentInvalid,
    /// The names come from the signed package, not from the project file.
    #[error("component {package_id} needs permissions that the project does not grant")]
    ComponentPermissionsMissing { package_id: String, missing: Value },
    #[error("the permissions of {} component(s) are not accepted on this machine", grants.len())]
    ComponentConsentRequired {
        grants: Vec<String>,
        /// The machine gives no isolation, so a hash is not enough.
        needs_terminal: bool,
    },
    #[error("JSONPath did not match a value")]
    JsonPathNotFound,
    /// The author's own package failed its checks. The report is JSON without input values.
    #[error("{checks}")]
    PluginChecks { checks: Value },
}

/// The code and document pointer of one validation finding, without its value.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WorkflowFinding {
    pub code: String,
    pub pointer: String,
}

/// Where a document stops being valid. Parser messages can quote values, so only this is kept.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub struct DocumentPosition(Option<(usize, usize)>);

impl DocumentPosition {
    pub const fn new(line: usize, column: usize) -> Self {
        Self(Some((line, column)))
    }
}

impl Display for DocumentPosition {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        match self.0 {
            Some((line, column)) if line > 0 => {
                formatter.write_str(" at line ")?;
                Display::fmt(&line, formatter)?;
                formatter.write_str(", column ")?;
                Display::fmt(&column, formatter)
            }
            _ => Ok(()),
        }
    }
}

impl From<&serde_json::Error> for DocumentPosition {
    fn from(error: &serde_json::Error) -> Self {
        Self::new(error.line(), error.column())
    }
}

impl From<&serde_norway::Error> for DocumentPosition {
    fn from(error: &serde_norway::Error) -> Self {
        error.location().map_or_else(Self::default, |location| {
            Self::new(location.line(), location.column())
        })
    }
}

fn fmt_io(path: &Path, source: &IoError, formatter: &mut Formatter<'_>) -> FmtResult {
    formatter.write_str("cannot access ")?;
    Display::fmt(&path.display(), formatter)?;
    formatter.write_str(": ")?;
    formatter.write_str(match source.kind() {
        IoErrorKind::NotFound => "not found",
        IoErrorKind::PermissionDenied => "permission denied",
        IoErrorKind::AlreadyExists => "already exists",
        IoErrorKind::IsADirectory => "it is a directory",
        IoErrorKind::NotADirectory => "it is not a directory",
        IoErrorKind::InvalidData => "its contents are not valid text",
        IoErrorKind::StorageFull => "the disk is full",
        _ => "the operating system rejected the operation",
    })
}

fn fmt_json(path: &Path, source: &serde_json::Error, formatter: &mut Formatter<'_>) -> FmtResult {
    formatter.write_str(match source.classify() {
        JsonCategory::Eof => "unexpected end of JSON in ",
        JsonCategory::Data => "unexpected JSON structure in ",
        JsonCategory::Io | JsonCategory::Syntax => "invalid JSON in ",
    })?;
    Display::fmt(&path.display(), formatter)?;
    Display::fmt(&DocumentPosition::from(source), formatter)
}

fn fmt_yaml(path: &Path, position: &DocumentPosition, formatter: &mut Formatter<'_>) -> FmtResult {
    formatter.write_str("invalid YAML in ")?;
    Display::fmt(&path.display(), formatter)?;
    Display::fmt(position, formatter)
}

fn fmt_workflow(
    path: &Path,
    findings: &[WorkflowFinding],
    formatter: &mut Formatter<'_>,
) -> FmtResult {
    formatter.write_str("workflow definition ")?;
    Display::fmt(&path.display(), formatter)?;
    formatter.write_str(" is invalid")?;
    for finding in findings {
        formatter.write_str("\n  ")?;
        formatter.write_str(&finding.code)?;
        if !finding.pointer.is_empty() {
            formatter.write_str(" at ")?;
            formatter.write_str(&finding.pointer)?;
        }
    }
    Ok(())
}

impl OperationError {
    pub(crate) fn io(path: &Path, source: IoError) -> Self {
        Self::Io {
            path: path.to_path_buf(),
            source,
        }
    }

    pub(crate) fn json(path: &Path, source: serde_json::Error) -> Self {
        Self::Json {
            path: path.to_path_buf(),
            source,
        }
    }

    pub(crate) fn json_argument(label: &'static str, source: &serde_json::Error) -> Self {
        Self::JsonArgument {
            label,
            position: source.into(),
        }
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "Error adapters are passed directly to map_err"
    )]
    pub(crate) fn sidecar(error: impl ToString) -> Self {
        Self::Sidecar {
            detail: error.to_string(),
        }
    }

    pub(crate) fn checks_failed(code: &str, message: &str) -> Self {
        Self::PluginChecks {
            checks: json!({"valid": false, "code": code, "message": message}),
        }
    }

    #[expect(
        clippy::needless_pass_by_value,
        reason = "Error adapters are passed directly to map_err"
    )]
    pub(crate) fn package_invalid(error: impl ToString) -> Self {
        Self::checks_failed("PACKAGE_INVALID", &error.to_string())
    }

    pub fn exit_code(&self) -> CliExitCode {
        match self {
            Self::Usage(_)
            | Self::DuplicateContext { .. }
            | Self::ContextExists { .. }
            | Self::ContextInUse { .. }
            | Self::HostRequired
            | Self::AdminEndpointMissing
            | Self::ContextEndpointMissing { .. }
            | Self::CredentialVariable { .. }
            | Self::Storage(_)
            | Self::Plugin(_)
            | Self::Io { .. }
            | Self::Json { .. }
            | Self::Yaml { .. }
            | Self::JsonArgument { .. }
            | Self::InvalidWorkflow { .. }
            | Self::Rejected { .. }
            | Self::Sidecar { .. }
            | Self::ComponentIncompatible
            | Self::ComponentInvalid
            | Self::ComponentPermissionsMissing { .. }
            | Self::ComponentConsentRequired { .. }
            | Self::InvalidWorkflowDigest
            | Self::DecisionTableCoverage { .. }
            | Self::JsonPathNotFound
            | Self::PluginChecks { .. } => CliExitCode::Usage,
            Self::OutputClosed => CliExitCode::Success,
            Self::Declined => CliExitCode::Usage,
            Self::ContextNotFound { .. } | Self::OperatorNotFound { .. } | Self::NoExecutions => {
                CliExitCode::NotFound
            }
            Self::ComponentUnavailable
            | Self::LocalHost(_)
            | Self::HostUnavailable
            | Self::WaitTimeout { .. }
            | Self::WaitInterrupted { .. }
            | Self::StreamEnded => CliExitCode::Unavailable,
            Self::ComponentTrust => CliExitCode::Conflict,
            Self::HostRpc { failure } => failure.exit_code(),
            Self::Unauthorized | Self::TokenMissing | Self::AdminTokenMissing => {
                CliExitCode::Unauthorized
            }
            Self::Internal | Self::Output => CliExitCode::Internal,
        }
    }

    /// A stable identifier for scripts. Host failures keep the code that the Host sent.
    pub fn code(&self) -> &str {
        match self {
            Self::Usage(_) => "USAGE",
            Self::ContextNotFound { .. } => "CONTEXT_NOT_FOUND",
            Self::OperatorNotFound { .. } => "OPERATOR_NOT_FOUND",
            Self::NoExecutions => "EXECUTION_NOT_FOUND",
            Self::DuplicateContext { .. } | Self::ContextEndpointMissing { .. } => {
                "CONTEXT_INVALID"
            }
            Self::CredentialVariable { .. } => "CREDENTIAL_UNAVAILABLE",
            Self::Storage(_) => "STORAGE_FAILED",
            Self::Plugin(_) => "PLUGIN_FAILED",
            Self::LocalHost(_) => "LOCAL_HOST_FAILED",
            Self::Io { .. } => "FILE_UNAVAILABLE",
            Self::Json { .. } | Self::Yaml { .. } | Self::JsonArgument { .. } => "DOCUMENT_INVALID",
            Self::InvalidWorkflow { .. } | Self::InvalidWorkflowDigest => "WORKFLOW_INVALID",
            Self::Rejected { code, .. } => code,
            Self::Sidecar { .. } => "PLUGIN_PROCESS_FAILED",
            Self::HostRpc { failure } => failure
                .error
                .as_ref()
                .map_or("HOST_OPERATION_FAILED", |error| error.code.as_str()),
            Self::HostUnavailable => "HOST_UNAVAILABLE",
            Self::Unauthorized => "UNAUTHORIZED",
            Self::TokenMissing | Self::AdminTokenMissing => "CREDENTIAL_MISSING",
            Self::AdminEndpointMissing => "ADMIN_ENDPOINT_MISSING",
            Self::HostRequired => "HOST_REQUIRED",
            Self::WaitTimeout { .. } => "WAIT_TIMEOUT",
            Self::WaitInterrupted { .. } => "WAIT_INTERRUPTED",
            Self::StreamEnded => "STREAM_ENDED",
            Self::ContextExists { .. } | Self::ContextInUse { .. } => "CONTEXT_CONFLICT",
            Self::Internal => "HOST_RESPONSE_INVALID",
            Self::Output | Self::OutputClosed => "OUTPUT_FAILED",
            Self::Declined => "DECLINED",
            Self::DecisionTableCoverage { .. } => "DECISION_TABLE_INVALID",
            Self::ComponentUnavailable => "COMPONENT_UNAVAILABLE",
            Self::ComponentTrust => "COMPONENT_UNTRUSTED",
            Self::ComponentIncompatible => "COMPONENT_INCOMPATIBLE",
            Self::ComponentInvalid => "COMPONENT_INVALID",
            Self::ComponentPermissionsMissing { .. } => "COMPONENT_PERMISSIONS_MISSING",
            Self::ComponentConsentRequired { .. } => "COMPONENT_CONSENT_REQUIRED",
            Self::JsonPathNotFound => "JSONPATH_NOT_FOUND",
            Self::PluginChecks { .. } => "PLUGIN_CHECKS_FAILED",
        }
    }

    /// What to do next, when the failure has one likely fix.
    pub fn hint(&self) -> Option<String> {
        Some(match self {
            Self::ContextNotFound { names, .. } if names.is_empty() => {
                "No contexts are defined.\nCreate one: flektorctl context set <name> --type grpc --endpoint <url>".into()
            }
            Self::ContextNotFound { names, .. } => format!(
                "Available contexts: {}\nSelect one: flektorctl context use <name>",
                names.join(", ")
            ),
            Self::OperatorNotFound { names, .. } if names.is_empty() => {
                "List them: flektorctl operator list".into()
            }
            Self::OperatorNotFound { names, .. } => {
                ["Similar operators: ", &names.join(", ")].concat()
            }
            Self::ContextEndpointMissing { .. } => {
                "Add it with --endpoint, for example --endpoint http://127.0.0.1:50051".into()
            }
            Self::InvalidWorkflow { .. } => {
                "See every finding: flektorctl workflow validate <file>".into()
            }
            Self::Sidecar { .. } => {
                "If this is your plugin, run: flektorctl plugin test <project>".into()
            }
            Self::ComponentPermissionsMissing { missing, .. } => {
                format!("Add them to \"permissions\" in the project file: {missing}")
            }
            Self::ComponentConsentRequired {
                needs_terminal: true,
                ..
            } => "Run the same command once in a terminal, read the permissions and answer \"y\". This machine keeps the answer.".into(),
            Self::ComponentConsentRequired { grants, .. } => {
                let mut hint = String::from("If you accept the permissions shown above, add:");
                for hash in grants {
                    hint.push_str(" --accept-grants-hash ");
                    hint.push_str(hash);
                }
                hint
            }
            Self::HostUnavailable => {
                "Check the endpoint with: flektorctl doctor\nStart a local Host with: flektorctl dev"
                    .into()
            }
            Self::ContextExists { .. } | Self::ContextInUse { .. } => {
                "Choose another name: flektorctl dev --context-name <name>".into()
            }
            Self::HostRequired => {
                "Start one: flektorctl dev\nThen run this command with: --context dev".into()
            }
            Self::AdminEndpointMissing => {
                "Pass --admin-endpoint, set FLEKTOR_ADMIN_ENDPOINT, or store it with: flektorctl context set <name> --admin-endpoint <url>".into()
            }
            Self::AdminTokenMissing => {
                "Pass --admin-token-file, set FLEKTOR_ADMIN_AUTH_TOKEN, or store it with: flektorctl context set <name> --admin-token-file <path>".into()
            }
            Self::WaitTimeout { resume: Some(resume) }
            | Self::WaitInterrupted { resume: Some(resume) } => {
                ["The execution continues.\nWait again: ", resume].concat()
            }
            Self::Unauthorized | Self::TokenMissing => {
                "Set FLEKTOR_TOKEN, pass --token-file, or store a token with: flektorctl context set <name> --token-file <path>".into()
            }
            Self::HostRpc { failure } if failure.grpc_code == Code::Unauthenticated => {
                "The Host does not know this token. Store a valid one: flektorctl context set <name> --token-file <path>".into()
            }
            Self::HostRpc { failure } if failure.grpc_code == Code::PermissionDenied => {
                "The token is valid, but it has no permission for this command or organization.".into()
            }
            Self::HostRpc { failure } if failure.is_missing_index() => {
                "This Host keeps no index of its executions.\nSee the newest ones: flektorctl execution list".into()
            }
            _ => return None,
        })
    }

    pub fn to_json(&self, command: &str) -> Value {
        json!({
            "schemaVersion": 1,
            "command": command,
            "error": {
                "code": self.code(),
                "message": self.to_string(),
                "hint": self.hint(),
                "exitCode": self.exit_code().as_u8(),
            },
        })
    }
}

impl From<ControlClientError> for OperationError {
    fn from(error: ControlClientError) -> Self {
        match error {
            ControlClientError::Rpc { failure } => Self::HostRpc { failure },
            ControlClientError::Endpoint => {
                Self::Usage("the endpoint is invalid; use a URL such as http://127.0.0.1:50051")
            }
            ControlClientError::Transport => Self::HostUnavailable,
            ControlClientError::Metadata => Self::Unauthorized,
            ControlClientError::MissingExecution | ControlClientError::Serialization => {
                Self::Internal
            }
            ControlClientError::InvalidWorkflowDigest => Self::InvalidWorkflowDigest,
            #[cfg(not(feature = "code"))]
            ControlClientError::CodeUnavailable => {
                Self::Usage("the Code extension is not enabled in this build")
            }
        }
    }
}

impl From<HostAdminClientError> for OperationError {
    fn from(error: HostAdminClientError) -> Self {
        match error {
            HostAdminClientError::Rpc(failure) => Self::HostRpc { failure },
            HostAdminClientError::Endpoint => {
                Self::Usage("the administrative endpoint is invalid; check --admin-endpoint")
            }
            HostAdminClientError::Transport => Self::HostUnavailable,
            HostAdminClientError::Metadata => Self::Unauthorized,
            HostAdminClientError::Snapshot
            | HostAdminClientError::EgressPolicy
            | HostAdminClientError::RolloutPolicy => {
                Self::Usage("the administrative request contains an invalid configuration document")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Error as IoError, ErrorKind as IoErrorKind};
    use std::path::Path;

    use serde_json::Value;

    use crate::host_error::CliExitCode;
    use crate::operation_error::OperationError;

    #[test]
    fn json_failures_show_the_position_and_never_the_value() {
        // Arrange
        let argument =
            serde_json::from_str::<Value>("{\"password\": hunter2}").expect_err("unquoted value");
        let document = serde_json::from_str::<u32>("\"hunter2\"").expect_err("wrong type");

        // Act
        let argument = OperationError::json_argument("--input", &argument).to_string();
        let document = OperationError::json(Path::new("order.json"), document).to_string();

        // Assert
        assert_eq!(argument, "--input is not valid JSON at line 1, column 14");
        assert!(document.starts_with("unexpected JSON structure in order.json at line 1"));
        assert!(!argument.contains("hunter2") && !document.contains("hunter2"));
    }

    #[test]
    fn io_failures_name_the_path_and_cause_without_the_system_text() {
        // Arrange
        let source = IoError::new(IoErrorKind::NotFound, "private detail");

        // Act
        let message = OperationError::io(Path::new("missing.json"), source).to_string();

        // Assert
        assert_eq!(message, "cannot access missing.json: not found");
    }

    #[test]
    fn unknown_context_lists_the_available_ones_in_text_and_json() {
        // Arrange
        let error = OperationError::ContextNotFound {
            name: "prod".into(),
            names: vec!["dev".into(), "staging".into()],
        };

        // Act
        let report = error.to_json("context use");

        // Assert
        assert_eq!(error.to_string(), "context \"prod\" does not exist");
        assert_eq!(error.exit_code(), CliExitCode::NotFound);
        assert_eq!(report["error"]["code"], "CONTEXT_NOT_FOUND");
        assert_eq!(report["error"]["exitCode"], 3);
        assert!(
            report["error"]["hint"]
                .as_str()
                .is_some_and(|hint| hint.contains("dev, staging"))
        );
    }

    #[test]
    fn plugin_process_details_stay_out_of_the_message() {
        // Arrange and act
        let error = OperationError::sidecar("token=private");

        // Assert
        assert!(!error.to_string().contains("private"));
    }
}
