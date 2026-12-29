//! Local and catalog-aware workflow validation.
//!
//! Validation distinguishes authoring diagnostics from the stronger
//! guarantees represented by [`ValidatedDocument`]. Cross-workflow and
//! deployment-wide checks remain the responsibility of higher layers.

mod authoring;
mod budget;
mod cache_contract;
mod catalog;
mod collaboration;
mod context;
mod cross;
mod deep;
mod document;
mod event;
mod expressions;
mod metric_policy;
mod outcome;
mod readiness;
mod response_node;
mod saga;
mod validated_document;
mod walk;

mod definition;
mod incremental;
mod node;

pub use authoring::{
    AffectedRegion, IncrementalValidationResult, IncrementalValidator, ValidationIssueView,
};
pub use budget::BudgetValidator;
pub use cache_contract::CacheContractValidator;
pub use collaboration::{
    CollaborativeDocument, CollaborativeMerger, DocumentOperation, DocumentOperationKind,
    MergeConflict, MergeConflictKind,
};
pub use deep::DeepValidator;
pub use definition::DefinitionValidator;
pub use document::WorkflowDocumentValidationExt;
pub use event::EventValidator;
pub use saga::SagaValidator;
pub use validated_document::{
    CanonicalWorkflowDocumentIntoValidatedExt, ValidatedDocument, ValidatedDocumentCache,
    ValidationCacheStats, WorkflowDocumentIntoValidatedExt,
};

#[doc(hidden)]
pub fn contains_secret_reference(value: &serde_json::Value) -> bool {
    walk::contains_secret_reference(value)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::contains_secret_reference;

    #[test]
    fn contains_secret_reference_scans_nested_values() {
        assert!(contains_secret_reference(&json!({
            "input": ["plain", {"credential": "@secret.API_TOKEN"}]
        })));
        assert!(!contains_secret_reference(&json!({"input": ["plain", 42]})));
    }
}
