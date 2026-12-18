use crate::application::validate::WorkflowDocumentValidationExt;
use crate::domain::error::CoreError;
use crate::domain::workflow::WorkflowDocument;

/// An authoring representation accepted by the high-level runtime facade.
///
/// All variants normalize to a canonical `WorkflowDocument` and pass
/// document validation before registration or execution.
///
/// # Invariants
///
/// - JSON and YAML parsing failures are reported before runtime admission.
/// - Canonicalization occurs before downstream definition hashing.
/// - Invalid input is never silently repaired into a different workflow.
///
/// # Errors
///
/// [`WorkflowSource::normalize`] returns [`CoreError`] for malformed source,
/// canonicalization failures, or workflow validation failures.
///
/// # Examples
///
/// ```no_run
/// use flektor_host::host::WorkflowSource;
/// use flektor_contracts::domain::workflow::WorkflowDocument;
///
/// fn normalize(document: WorkflowDocument) -> Result<WorkflowDocument, Box<dyn std::error::Error>> {
///     WorkflowSource::Document(document).normalize().map_err(Into::into)
/// }
/// ```
#[derive(Clone, Debug)]
#[allow(clippy::large_enum_variant)] // Preserve the allocation-free direct-document source path.
pub enum WorkflowSource {
    /// An already parsed workflow document.
    Document(WorkflowDocument),
    /// A workflow encoded as JSON text.
    Json(String),
    /// A workflow encoded as YAML text.
    Yaml(String),
}

impl WorkflowSource {
    /// Parses and validates this source as a canonical workflow document.
    pub fn normalize(self) -> Result<WorkflowDocument, CoreError> {
        let mut document = match self {
            Self::Document(document) => document,
            Self::Json(value) => {
                WorkflowDocument::from_json_str(&value).map_err(|_error| CoreError::Message {
                    message: format!("invalid workflow JSON: {error}", error = "<redacted>"),
                })?
            }
            #[cfg(feature = "yaml")]
            Self::Yaml(value) => {
                WorkflowDocument::from_yaml_str(&value).map_err(|_error| CoreError::Message {
                    message: format!("invalid workflow YAML: {error}", error = "<redacted>"),
                })?
            }
            #[cfg(not(feature = "yaml"))]
            Self::Yaml(_) => {
                return Err(CoreError::InvalidCommand {
                    reason: "YAML authoring requires the `yaml` feature".into(),
                });
            }
        };
        document
            .canonicalize_authoring()
            .map_err(|_error| CoreError::Message {
                message: format!(
                    "workflow canonicalization failed: {error}",
                    error = "<redacted>"
                ),
            })?;
        document
            .validate()
            .map_err(|report| CoreError::Validation(Box::new(report)))?;
        Ok(document)
    }
}
