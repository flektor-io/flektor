use crate::domain::error::CoreError;
use crate::domain::workflow::WorkflowRegistration;
use serde::{Deserialize, Serialize};
use thiserror::Error;

pub const WORKFLOW_REGISTRY_SCHEMA_VERSION: u32 = 1;

#[derive(Debug, Error)]
pub enum WorkflowRegistryRecordError {
    #[error("unsupported workflow registry schema {actual}")]
    UnsupportedSchema { actual: u32 },
    #[error(transparent)]
    RegistrationInvalid(#[from] CoreError),
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WorkflowRegistryRecord {
    pub schema_version: u32,
    pub registration: WorkflowRegistration,
}

impl WorkflowRegistryRecord {
    pub fn new(registration: WorkflowRegistration) -> Self {
        Self {
            schema_version: WORKFLOW_REGISTRY_SCHEMA_VERSION,
            registration,
        }
    }

    pub fn validate(&self) -> Result<(), WorkflowRegistryRecordError> {
        if self.schema_version != WORKFLOW_REGISTRY_SCHEMA_VERSION {
            return Err(WorkflowRegistryRecordError::UnsupportedSchema {
                actual: self.schema_version,
            });
        }
        self.registration
            .validate()
            .map_err(WorkflowRegistryRecordError::RegistrationInvalid)
    }
}

impl From<WorkflowRegistryRecordError> for CoreError {
    fn from(error: WorkflowRegistryRecordError) -> Self {
        Self::Store {
            reason: error.to_string(),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::context::ProductScope;
    use crate::domain::utils::Version;
    use crate::domain::workflow::{
        DefinitionArtifact, DefinitionProvenance, WorkflowDocument, WorkflowProgram,
        WorkflowRegistration,
    };
    use crate::domain::workflow::{
        WORKFLOW_REGISTRY_SCHEMA_VERSION, WorkflowRegistryRecord, WorkflowRegistryRecordError,
    };
    use serde_json::json;

    fn registration() -> WorkflowRegistration {
        let document = WorkflowDocument::from_test_value(&json!({
            "workflow": {"id": "orders", "entry": ["start"]},
            "nodes": [{"id": "start", "operation": "mapping"}]
        }));
        WorkflowRegistration {
            scope: ProductScope::new("org", "project", "prod").expect("scope"),
            definition_id: "orders".into(),
            version: Version::init(),
            version_tag: Some("production".into()),
            source_ref: None,
            artifact: DefinitionArtifact::from_workflow_document(
                &document,
                DefinitionProvenance::local(),
            ),
            lifecycle: Default::default(),
            program: WorkflowProgram::Graph { document },
            invocation_triggers: Vec::new(),
            migration_map: None,
        }
    }

    #[test]
    fn registry_record_round_trips_through_canonical_json() {
        let record = WorkflowRegistryRecord::new(registration());

        let encoded = serde_json::to_vec(&record).expect("record serialization");
        let decoded: WorkflowRegistryRecord =
            serde_json::from_slice(&encoded).expect("record deserialization");

        assert_eq!(decoded, record);
        assert!(decoded.validate().is_ok());
    }

    #[test]
    fn registry_record_rejects_an_unknown_schema_version() {
        let mut record = WorkflowRegistryRecord::new(registration());
        record.schema_version = WORKFLOW_REGISTRY_SCHEMA_VERSION + 1;

        let result = record.validate();

        assert!(matches!(
            result,
            Err(WorkflowRegistryRecordError::UnsupportedSchema { actual })
                if actual == WORKFLOW_REGISTRY_SCHEMA_VERSION + 1
        ));
    }
}
