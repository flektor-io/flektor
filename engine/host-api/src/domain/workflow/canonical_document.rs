use std::ops::Deref;

use crate::domain::workflow::WorkflowDocument;

#[derive(Debug, Clone, PartialEq)]
pub struct CanonicalWorkflowDocument {
    document: WorkflowDocument,
}

impl CanonicalWorkflowDocument {
    pub fn document(&self) -> &WorkflowDocument {
        &self.document
    }

    pub fn into_document(self) -> WorkflowDocument {
        self.document
    }
}

impl Deref for CanonicalWorkflowDocument {
    type Target = WorkflowDocument;

    fn deref(&self) -> &Self::Target {
        &self.document
    }
}

impl WorkflowDocument {
    pub fn into_canonical(mut self) -> Result<CanonicalWorkflowDocument, String> {
        WorkflowDocument::canonicalize_document(&mut self)?;
        self.guard_canonical_shape()?;
        if let Some(_reason) = self.api_version.rejection_reason() {
            return Err(format!(
                "API version '{}': {reason}",
                self.api_version,
                reason = "<redacted>"
            ));
        }
        Ok(CanonicalWorkflowDocument { document: self })
    }
}

impl TryFrom<WorkflowDocument> for CanonicalWorkflowDocument {
    type Error = String;

    fn try_from(document: WorkflowDocument) -> Result<Self, Self::Error> {
        document.into_canonical()
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::utils::{MAX_NODES, Version};
    use crate::domain::workflow::{CanonicalWorkflowDocument, WorkflowDocument};
    use serde_json::json;

    use crate::domain::node::NodeDefinition;

    fn document() -> WorkflowDocument {
        WorkflowDocument::from_test_value(json!({
            "workflow": {"id": "orders", "entry": ["start"]},
            "nodes": [{"id": "start", "operation": "mapping"}]
        }))
    }

    #[test]
    fn a_valid_document_becomes_canonical_and_exposes_its_inner_document() {
        // Arrange
        let document = document();

        // Act
        let canonical = document.clone().into_canonical().expect("canonical");

        // Assert
        assert_eq!(canonical.document().workflow.id, "orders");
        assert_eq!(canonical.nodes.len(), 1);
        assert_eq!(canonical.into_document().workflow.id, "orders");
    }

    #[test]
    fn try_from_delegates_to_into_canonical() {
        // Arrange
        let document = document();

        // Act
        let canonical = CanonicalWorkflowDocument::try_from(document).expect("canonical");

        // Assert
        assert_eq!(canonical.workflow.id, "orders");
    }

    #[test]
    fn an_unsupported_api_version_is_rejected() {
        // Arrange
        let mut document = document();
        document.api_version = Version::new(9, 0, 0);

        // Act
        let result = document.into_canonical();

        // Assert
        assert!(result.is_err_and(|error| error.contains("API version")));
    }

    #[test]
    fn a_document_over_the_node_limit_fails_its_shape_guard() {
        // Arrange
        let mut document = document();
        document.nodes = (0..=MAX_NODES)
            .map(|index| NodeDefinition {
                id: format!("node-{index}"),
                ..NodeDefinition::default()
            })
            .collect();

        // Act
        let result = document.into_canonical();

        // Assert
        assert!(result.is_err_and(|error| error.contains("nodes")));
    }

    #[test]
    fn the_canonical_document_compares_and_clones_by_value() {
        // Arrange
        let canonical = document().into_canonical().expect("canonical");

        // Act
        let cloned = canonical.clone();

        // Assert
        assert_eq!(cloned, canonical);
        assert!(format!("{canonical:?}").contains("CanonicalWorkflowDocument"));
    }
}
