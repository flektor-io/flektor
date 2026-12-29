use std::fmt::Result as FmtResult;
use std::fmt::{Display, Formatter};
use std::sync::OnceLock;

use serde::Deserialize;
use tonic::{Code, Status};

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[repr(u8)]
pub enum CliExitCode {
    Success = 0,
    Usage = 1,
    Unauthorized = 2,
    NotFound = 3,
    Conflict = 4,
    Uncertain = 5,
    Unavailable = 6,
    Internal = 7,
    /// The command worked, but the execution it waited for did not succeed.
    ExecutionFailed = 8,
}

impl CliExitCode {
    pub const fn as_u8(self) -> u8 {
        self as u8
    }
}

/// One RPC and whether a lost response can hide a committed change.
///
/// Both constructors force each call site to choose, so a new RPC cannot default to a read.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct RpcOperation {
    name: &'static str,
    mutation: bool,
}

impl RpcOperation {
    pub const fn read(name: &'static str) -> Self {
        Self {
            name,
            mutation: false,
        }
    }

    pub const fn mutation(name: &'static str) -> Self {
        Self {
            name,
            mutation: true,
        }
    }

    pub const fn name(self) -> &'static str {
        self.name
    }

    pub const fn is_mutation(self) -> bool {
        self.mutation
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct HostRpcFailure {
    pub operation: RpcOperation,
    pub grpc_code: Code,
    pub error: Option<HostErrorEnvelope>,
    pub receipt_query: Option<String>,
    pub command_id: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct HostErrorEnvelope {
    pub scope: String,
    pub code: String,
    pub category: String,
    pub retryable: bool,
}

#[derive(Deserialize)]
struct ErrorCatalog {
    errors: Vec<ErrorCatalogEntry>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ErrorCatalogEntry {
    scope: String,
    code: String,
    description: String,
    recommended_action: String,
}

impl HostRpcFailure {
    pub fn from_status(operation: RpcOperation, status: &Status) -> Self {
        let error = status
            .metadata()
            .get_bin("flektor-error-bin")
            .and_then(|value| value.to_bytes().ok())
            .and_then(|bytes| serde_json::from_slice::<HostErrorEnvelope>(&bytes).ok());
        Self {
            operation,
            grpc_code: status.code(),
            error,
            receipt_query: None,
            command_id: None,
        }
    }

    pub fn with_receipt_query(mut self, query: String) -> Self {
        self.receipt_query = Some(query);
        self
    }

    pub fn with_command_id(mut self, command_id: String) -> Self {
        self.command_id = Some(command_id);
        self
    }

    pub fn exit_code(&self) -> CliExitCode {
        match self.grpc_code {
            Code::Unauthenticated | Code::PermissionDenied => return CliExitCode::Unauthorized,
            Code::NotFound => return CliExitCode::NotFound,
            Code::Aborted | Code::AlreadyExists | Code::FailedPrecondition => {
                return CliExitCode::Conflict;
            }
            Code::InvalidArgument => return CliExitCode::Usage,
            _ => {}
        }
        match self.error.as_ref().map(|error| error.category.as_str()) {
            Some("authorization") => CliExitCode::Unauthorized,
            Some("not_found") => CliExitCode::NotFound,
            Some("conflict") => CliExitCode::Conflict,
            Some("validation") => CliExitCode::Usage,
            Some("unavailable" | "timeout" | "cancelled" | "retry") => CliExitCode::Unavailable,
            Some("internal") => CliExitCode::Internal,
            Some(_) => CliExitCode::Internal,
            None => match self.grpc_code {
                Code::Unavailable | Code::DeadlineExceeded | Code::Cancelled | Code::Unknown
                    if self.operation.is_mutation() =>
                {
                    CliExitCode::Uncertain
                }
                Code::Unavailable
                | Code::DeadlineExceeded
                | Code::ResourceExhausted
                | Code::Cancelled => CliExitCode::Unavailable,
                _ => CliExitCode::Internal,
            },
        }
    }

    /// Whether the Host keeps no index of its executions.
    pub fn is_missing_index(&self) -> bool {
        self.error
            .as_ref()
            .is_some_and(|error| error.code == "VISIBILITY_UNAVAILABLE")
    }

    pub fn safe_message(&self) -> String {
        if self.may_have_committed() {
            return match self.receipt_query.as_deref() {
                Some(query) => format!(
                    "The Host response was lost and the mutation may have committed. Do not repeat it before querying the receipt: `{query}`."
                ),
                None => match self.command_id.as_deref() {
                    Some(command_id) => format!(
                        "The Host response was lost and the mutation may have committed (command id `{command_id}`). Do not repeat it; this operation has no receipt lookup command in the current protocol."
                    ),
                    None => "The Host response was lost and the mutation may have committed. Do not repeat it; this operation has no receipt lookup command in the current protocol.".into(),
                },
            };
        }
        let Some(error) = self.error.as_ref() else {
            if matches!(self.grpc_code, Code::Cancelled | Code::DeadlineExceeded) {
                return format!(
                    "The Host did not answer {} in time. Use --timeout to wait longer.",
                    self.operation.name()
                );
            }
            return format!(
                "Host operation {} failed with {:?}.",
                self.operation.name(),
                self.grpc_code
            );
        };
        if let Some(entry) = error_catalog_entry(&error.scope, &error.code) {
            return format!(
                "{}: {}. {}",
                error.code,
                entry.description.trim_end_matches('.'),
                entry.recommended_action
            );
        }
        format!(
            "Host operation {} failed with {}.",
            self.operation.name(),
            error.code
        )
    }

    pub const fn may_have_committed(&self) -> bool {
        self.operation.is_mutation()
            && self.error.is_none()
            && matches!(
                self.grpc_code,
                Code::Unavailable | Code::DeadlineExceeded | Code::Cancelled | Code::Unknown
            )
    }
}

impl Display for HostRpcFailure {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> FmtResult {
        formatter.write_str(&self.safe_message())
    }
}

fn error_catalog_entry(scope: &str, code: &str) -> Option<&'static ErrorCatalogEntry> {
    static CATALOG: OnceLock<Option<ErrorCatalog>> = OnceLock::new();
    CATALOG
        .get_or_init(|| {
            serde_json::from_str(include_str!("../../../contracts/1.0.0/errors.json")).ok()
        })
        .as_ref()?
        .errors
        .iter()
        .find(|entry| entry.scope == scope && entry.code == code)
}

#[cfg(test)]
mod tests {
    use tonic::Code;

    use crate::host_error::{CliExitCode, HostErrorEnvelope, HostRpcFailure, RpcOperation};

    #[test]
    fn grpc_failures_map_to_documented_exit_codes() {
        // Arrange
        let cases = [
            (Code::Unauthenticated, CliExitCode::Unauthorized),
            (Code::PermissionDenied, CliExitCode::Unauthorized),
            (Code::NotFound, CliExitCode::NotFound),
            (Code::Aborted, CliExitCode::Conflict),
            (Code::InvalidArgument, CliExitCode::Usage),
            (Code::ResourceExhausted, CliExitCode::Unavailable),
            (Code::Internal, CliExitCode::Internal),
        ];

        // Act
        let actual = cases.map(|(grpc_code, _)| HostRpcFailure {
            operation: RpcOperation::read("ControlService.QueryExecutions"),
            grpc_code,
            error: None,
            receipt_query: None,
            command_id: None,
        });

        // Assert
        for ((_, expected), failure) in cases.into_iter().zip(actual) {
            assert_eq!(failure.exit_code(), expected);
        }
    }

    #[test]
    fn lost_mutation_response_is_uncertain_but_host_unavailability_is_retryable() {
        // Arrange
        let lost_response = HostRpcFailure {
            operation: RpcOperation::mutation("ControlService.SubmitControl"),
            grpc_code: Code::DeadlineExceeded,
            error: None,
            receipt_query: Some(
                "flektorctl execution receipt execution-1 control-command-1".into(),
            ),
            command_id: Some("control-command-1".into()),
        };
        let known_unavailable = HostRpcFailure {
            operation: RpcOperation::mutation("ControlService.ApplyMigration"),
            grpc_code: Code::Unavailable,
            error: Some(HostErrorEnvelope {
                scope: "engine".into(),
                code: "MIGRATION_NOT_AVAILABLE".into(),
                category: "unavailable".into(),
                retryable: true,
            }),
            receipt_query: None,
            command_id: Some("migration-command-1".into()),
        };

        // Act
        let lost_code = lost_response.exit_code();
        let unavailable_code = known_unavailable.exit_code();

        // Assert
        assert_eq!(lost_code, CliExitCode::Uncertain);
        assert_eq!(unavailable_code, CliExitCode::Unavailable);
        assert!(lost_response.may_have_committed());
        assert!(
            lost_response
                .safe_message()
                .contains("flektorctl execution receipt execution-1 control-command-1")
        );
        assert!(!known_unavailable.may_have_committed());
    }

    #[test]
    fn uncertain_mutation_without_receipt_lookup_preserves_its_command_id() {
        // Arrange
        let failure = HostRpcFailure {
            operation: RpcOperation::mutation("ControlService.ApplyMigration"),
            grpc_code: Code::DeadlineExceeded,
            error: None,
            receipt_query: None,
            command_id: Some("schedule-create-7".into()),
        };

        // Act
        let message = failure.safe_message();

        // Assert
        assert_eq!(failure.exit_code(), CliExitCode::Uncertain);
        assert!(message.contains("schedule-create-7"));
        assert!(message.contains("no receipt lookup command"));
    }

    #[test]
    fn batch_recovery_mutations_treat_lost_responses_as_uncertain_receipts() {
        // Arrange
        let operations = [
            RpcOperation::mutation("ControlService.ApplyBatch"),
            RpcOperation::mutation("ControlService.PauseBatch"),
            RpcOperation::mutation("ControlService.ResumeBatch"),
            RpcOperation::mutation("ControlService.CancelBatch"),
        ];
        let failures = operations.map(|operation| HostRpcFailure {
            operation,
            grpc_code: Code::DeadlineExceeded,
            error: None,
            receipt_query: Some(
                "flektorctl execution batch status --command-id 'batch '\\''command'".into(),
            ),
            command_id: Some("batch 'command".into()),
        });

        // Act
        let results = failures
            .into_iter()
            .map(|failure| (failure.exit_code(), failure.safe_message()))
            .collect::<Vec<_>>();

        // Assert
        assert!(
            results
                .iter()
                .all(|(code, _)| *code == CliExitCode::Uncertain)
        );
        assert!(results.iter().all(|(_, message)| {
            message.contains("flektorctl execution batch status --command-id 'batch '\\''command'")
        }));
    }

    #[test]
    fn safe_host_error_uses_catalog_text_without_transport_message() {
        // Arrange
        let failure = HostRpcFailure {
            operation: RpcOperation::mutation("ControlService.ApplyMigration"),
            grpc_code: Code::Unavailable,
            error: Some(HostErrorEnvelope {
                scope: "engine".into(),
                code: "MIGRATION_NOT_AVAILABLE".into(),
                category: "unavailable".into(),
                retryable: true,
            }),
            receipt_query: None,
            command_id: None,
        };

        // Act
        let message = failure.safe_message();

        // Assert
        assert!(message.contains("MIGRATION_NOT_AVAILABLE"));
        assert!(!message.contains("ApplyMigration"));
        assert!(!message.contains("token"));
    }
}
