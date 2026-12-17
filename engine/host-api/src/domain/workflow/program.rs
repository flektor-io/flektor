use serde::{Deserialize, Serialize};

use crate::domain::runtime::PinnedProtocol;
use crate::domain::workflow::{WorkflowDocument, WorkflowRegistration};

/// Executable artifact owned by Graph or by an installed workflow extension.
///
/// Extension artifacts remain opaque to Core. Their canonical bytes and digest live in the
/// registration's `DefinitionArtifact`; Core routes them by the internal owner key.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[allow(clippy::large_enum_variant)] // Keep Graph documents inline; boxing allocates on every Graph registration.
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum WorkflowProgram {
    Graph { document: WorkflowDocument },
    Extension { owner_key: String },
}

impl WorkflowProgram {
    pub fn owner_key(&self) -> &str {
        match self {
            Self::Graph { .. } => "graph",
            Self::Extension { owner_key } => owner_key,
        }
    }
}

/// Durable pin to a registered workflow artifact selected for execution.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecutionProgramRef {
    pub owner_key: String,
    pub workflow_revision: String,
    #[serde(default)]
    pub protocol: Option<PinnedProtocol>,
}

impl ExecutionProgramRef {
    pub fn from_registration(
        registration: &WorkflowRegistration,
        protocol: Option<PinnedProtocol>,
    ) -> Self {
        Self {
            owner_key: registration.program.owner_key().to_owned(),
            workflow_revision: registration.artifact.digest.to_string(),
            protocol,
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::ProductScope;
    use crate::domain::utils::Version;
    use crate::domain::workflow::{
        DefinitionArtifact, DefinitionProvenance, WorkflowDocument, WorkflowRegistration,
    };
    use crate::domain::workflow::{ExecutionProgramRef, WorkflowProgram};
    use serde_json::json;

    fn document() -> WorkflowDocument {
        WorkflowDocument::from_test_value(json!({
            "workflow": {"id": "orders", "entry": ["start"]},
            "nodes": [{"id": "start", "operation": "mapping"}]
        }))
    }

    fn registration(
        program: WorkflowProgram,
        artifact: DefinitionArtifact,
    ) -> WorkflowRegistration {
        WorkflowRegistration {
            scope: ProductScope::new("org", "project", "prod").expect("scope"),
            definition_id: "orders".into(),
            version: Version::init(),
            version_tag: None,
            source_ref: None,
            artifact,
            lifecycle: Default::default(),
            program,
            invocation_triggers: Vec::new(),
            migration_map: None,
        }
    }

    #[test]
    fn graph_program_has_the_graph_owner_key() {
        let document = document();
        let program = WorkflowProgram::Graph {
            document: document.clone(),
        };

        assert_eq!(program.owner_key(), "graph");
    }

    #[test]
    fn extension_program_keeps_its_artifact_owner_opaque() {
        let owner_key = "example-extension".to_string();
        let program = WorkflowProgram::Extension {
            owner_key: owner_key.clone(),
        };
        let encoded = serde_json::to_value(&program).expect("serialize");
        let decoded: WorkflowProgram = serde_json::from_value(encoded.clone()).expect("decode");

        assert_eq!(encoded["kind"], json!("extension"));
        assert_eq!(decoded, program);
        assert_eq!(decoded.owner_key(), owner_key);
    }

    #[test]
    fn execution_program_ref_pins_owner_and_artifact_digest() {
        let bytes = br#"{"workflow":"opaque"}"#.to_vec();
        let artifact = DefinitionArtifact::stage(bytes, DefinitionProvenance::local());
        let registration = registration(
            WorkflowProgram::Extension {
                owner_key: "example-extension".into(),
            },
            artifact,
        );

        let reference = ExecutionProgramRef::from_registration(&registration, None);

        assert_eq!(reference.owner_key, "example-extension");
        assert_eq!(
            reference.workflow_revision,
            registration.artifact.digest.to_string()
        );
        assert_eq!(reference.protocol, None);
    }

    #[test]
    fn graph_execution_program_ref_uses_the_graph_owner() {
        let document = document();
        let artifact =
            DefinitionArtifact::from_workflow_document(&document, DefinitionProvenance::local());
        let registration = registration(WorkflowProgram::Graph { document }, artifact);

        let reference = ExecutionProgramRef::from_registration(&registration, None);

        assert_eq!(reference.owner_key, "graph");
    }
}
