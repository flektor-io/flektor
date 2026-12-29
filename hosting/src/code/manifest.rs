use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

use flektor_contracts::domain::error::CoreError;
use flektor_contracts::domain::runtime::VersionRange;
use flektor_contracts::domain::utils::{Component, JsonMap};

const MAX_CODE_HANDLERS: usize = 256;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Language and version used to build a Code workflow artifact.
pub struct SdkIdentity {
    /// Programming language identifier used by the SDK.
    pub language: String,
    /// SDK version used to build the artifact.
    pub version: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Content type and optional schema for one handler payload.
pub struct PayloadDescriptor {
    /// MIME type used to encode the payload.
    pub content_type: String,
    /// JSON Schema describing the payload shape.
    #[serde(default)]
    pub schema: JsonMap,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Kind of message handler declared in a Code workflow manifest.
pub enum HandlerKind {
    /// Main entrypoint that executes the workflow.
    #[default]
    WorkflowMain,
    /// Asynchronous notification handler that does not return a result.
    Signal,
    /// Read-only query handler.
    Query,
    /// Validated state-changing update handler.
    Update,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
/// Concurrency policy for invocations of one handler.
pub enum HandlerConcurrency {
    /// Serializes invocations for the same workflow key.
    #[default]
    PerKey,
    /// Allows multiple invocations for the same workflow key to overlap.
    Concurrent,
    /// Allows concurrent read-only invocations.
    ReadOnly,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Contract metadata for one Code workflow message handler.
pub struct HandlerManifest {
    /// Stable handler name within the workflow.
    pub name: String,
    /// Kind of request handled by this entry.
    pub kind: HandlerKind,
    /// Input payload contract.
    pub input: PayloadDescriptor,
    /// Output payload contract.
    pub output: PayloadDescriptor,
    /// Concurrency policy used when invoking the handler.
    #[serde(default)]
    pub concurrency: HandlerConcurrency,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
/// Versioned protocol and handler contract for a Code workflow artifact.
pub struct CodeWorkflowManifest {
    /// Protocol versions accepted by the workflow.
    pub protocol: VersionRange,
    /// SDK language and version that created the workflow.
    pub sdk: SdkIdentity,
    /// Application-defined workflow code version.
    pub code_version: String,
    /// Main and message handlers exported by the workflow.
    pub handlers: Vec<HandlerManifest>,
    /// Runtime capabilities required by the workflow.
    #[serde(default)]
    pub capabilities: BTreeSet<String>,
    /// Code-only command names included in the artifact digest.
    #[serde(default)]
    pub commands: BTreeSet<String>,
}

impl CodeWorkflowManifest {
    /// Validates handler identities, payload metadata, protocol range, and reserved commands.
    pub fn validate(&self) -> Result<(), CoreError> {
        if self.handlers.is_empty() {
            return Err(CoreError::InvalidCommand {
                reason: "code manifest requires handlers".into(),
            });
        }
        if self.handlers.len() > MAX_CODE_HANDLERS {
            return Err(CoreError::InvalidCommand {
                reason: format!("code manifest exceeds the {MAX_CODE_HANDLERS} handler limit"),
            });
        }
        let mut names = BTreeSet::new();
        let mut mains = 0;
        for handler in &self.handlers {
            Component::validate_bounded(&handler.name, "handler name", 256)?;
            if !names.insert(handler.name.clone()) {
                return Err(CoreError::InvalidCommand {
                    reason: "code manifest handler names must be unique and non-empty".into(),
                });
            }
            if handler.input.content_type.trim().is_empty()
                || handler.output.content_type.trim().is_empty()
            {
                return Err(CoreError::InvalidCommand {
                    reason: format!("handler {} has an empty content type", handler.name),
                });
            }
            if handler.kind == HandlerKind::WorkflowMain {
                mains += 1;
                if handler.name != "run" {
                    return Err(CoreError::InvalidCommand {
                        reason: "the v1 workflow main handler must be named run".into(),
                    });
                }
            }
        }
        if mains != 1 {
            return Err(CoreError::InvalidCommand {
                reason: "code manifest requires exactly one run handler".into(),
            });
        }
        if !self.protocol.is_valid() {
            return Err(CoreError::InvalidCommand {
                reason: "code manifest protocol range is invalid".into(),
            });
        }
        if !self.commands.contains("version") {
            return Err(CoreError::InvalidCommand {
                reason: "code manifest must reserve the version command".into(),
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use crate::code::manifest::{
        CodeWorkflowManifest, HandlerConcurrency, HandlerKind, HandlerManifest, MAX_CODE_HANDLERS,
        PayloadDescriptor, SdkIdentity,
    };
    use flektor_contracts::domain::error::CoreError;
    use flektor_contracts::domain::runtime::VersionRange;
    fn manifest(handlers: Vec<HandlerManifest>) -> CodeWorkflowManifest {
        CodeWorkflowManifest {
            protocol: VersionRange::v1(),
            sdk: SdkIdentity {
                language: "rust".into(),
                version: "1".into(),
            },
            code_version: "1".into(),
            handlers,
            capabilities: Default::default(),
            commands: ["version".into()].into(),
        }
    }

    fn handler(name: &str, kind: HandlerKind) -> HandlerManifest {
        HandlerManifest {
            name: name.into(),
            kind,
            input: PayloadDescriptor {
                content_type: "application/json".into(),
                schema: Default::default(),
            },
            output: PayloadDescriptor {
                content_type: "application/json".into(),
                schema: Default::default(),
            },
            concurrency: HandlerConcurrency::default(),
        }
    }

    #[test]
    fn a_handler_with_an_empty_content_type_is_rejected() {
        // Arrange
        let broken = manifest(vec![HandlerManifest {
            name: "run".into(),
            kind: HandlerKind::WorkflowMain,
            input: PayloadDescriptor {
                content_type: "  ".into(),
                schema: Default::default(),
            },
            output: PayloadDescriptor {
                content_type: "application/json".into(),
                schema: Default::default(),
            },
            concurrency: HandlerConcurrency::PerKey,
        }]);

        // Act
        let result = broken.validate();

        // Assert
        assert!(matches!(result, Err(CoreError::InvalidCommand { .. })));
    }

    #[test]
    fn a_manifest_needs_exactly_one_run_handler() {
        // Arrange
        let signal_only = manifest(vec![HandlerManifest {
            name: "notify".into(),
            kind: HandlerKind::Signal,
            input: PayloadDescriptor {
                content_type: "application/json".into(),
                schema: Default::default(),
            },
            output: PayloadDescriptor {
                content_type: "application/json".into(),
                schema: Default::default(),
            },
            concurrency: HandlerConcurrency::Concurrent,
        }]);

        // Act
        let result = signal_only.validate();

        // Assert
        assert!(matches!(result, Err(CoreError::InvalidCommand { .. })));
    }

    #[test]
    fn the_handler_defaults_are_the_main_workflow_handler_per_key() {
        // Arrange
        let kind = HandlerKind::default();
        let concurrency = HandlerConcurrency::default();

        // Act
        let kind_encoded = serde_json::to_value(kind).expect("serialize");
        let concurrency_encoded = serde_json::to_value(concurrency).expect("serialize");

        // Assert
        assert_eq!(kind, HandlerKind::WorkflowMain);
        assert_eq!(concurrency, HandlerConcurrency::PerKey);
        assert_eq!(kind_encoded, serde_json::json!("workflow_main"));
        assert_eq!(concurrency_encoded, serde_json::json!("per_key"));
    }

    #[test]
    fn code_manifest_accepts_one_valid_run_handler_and_rejects_invalid_shapes() {
        // Arrange
        let valid = manifest(vec![handler("run", HandlerKind::WorkflowMain)]);

        // Act
        let result = valid.validate();
        let empty = manifest(Vec::new()).validate();
        let wrong_main = manifest(vec![handler("main", HandlerKind::WorkflowMain)]).validate();
        let duplicate = manifest(vec![
            handler("run", HandlerKind::WorkflowMain),
            handler("run", HandlerKind::Query),
        ])
        .validate();
        // Assert
        assert!(result.is_ok());
        assert!(empty.is_err());
        assert!(wrong_main.is_err());
        assert!(duplicate.is_err());
    }

    #[test]
    fn code_manifest_rejects_unbounded_handler_lists_and_names() {
        // Arrange
        let mut handlers = vec![handler("run", HandlerKind::WorkflowMain)];
        handlers.extend(
            (0..MAX_CODE_HANDLERS)
                .map(|index| handler(&format!("handler_{index}"), HandlerKind::Query)),
        );
        let too_many_handlers = manifest(handlers);
        let oversized_name = manifest(vec![
            handler("run", HandlerKind::WorkflowMain),
            handler(&"h".repeat(257), HandlerKind::Signal),
        ]);

        // Act
        let too_many_result = too_many_handlers.validate();
        let oversized_name_result = oversized_name.validate();

        // Assert
        assert!(matches!(
            too_many_result,
            Err(CoreError::InvalidCommand { reason: message }) if message.contains("handler limit")
        ));
        assert!(matches!(
            oversized_name_result,
            Err(CoreError::InvalidCommand { .. })
        ));
    }
}
