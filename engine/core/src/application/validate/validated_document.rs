use std::collections::BTreeMap;
use std::ops::Deref;

use crate::contracts::ports::OperatorRegistry;
use crate::domain::error::{ValidationIssue, ValidationReport};
use crate::domain::node::HookMoment;
use crate::domain::utils::ENGINE_VERSION;
use crate::domain::workflow::{
    CanonicalWorkflowDocument, DocumentHash, LimitMode, LimitSet, ResolvedConsts, SchemaLimits,
    SchemaValidator, WorkflowDocument,
};
use crate::domain_expressions::{WorkflowConstResolution, WorkflowTemplateExpansion};
use crate::validate::DefinitionValidator;
use crate::validate::document::WorkflowDocumentValidationExt;
use serde::{Serialize, Serializer};

type CompiledSchemaValidators = (
    Option<SchemaValidator>,
    BTreeMap<String, SchemaValidator>,
    BTreeMap<HookMoment, SchemaValidator>,
);

#[derive(Debug, Clone, PartialEq)]
/// A workflow document validated against a specific operator catalog.
///
/// The wrapper contains precompiled schema validators and resolved constants
/// derived from its document. Its definition hash is the canonical document
/// hash; the catalog fingerprint identifies the validation environment and is
/// deliberately tracked separately.
///
/// # Invariants
///
/// - Construction is available through [`WorkflowDocumentIntoValidatedExt`]
///   and succeeds only after local and catalog-aware validation.
/// - Serialization preserves the underlying [`WorkflowDocument`] wire shape;
///   the cached validators and fingerprints are not serialized.
/// - A value validated against one operator catalog must not be reused as
///   evidence for another catalog.
/// - The definition hash identifies the canonical document; the catalog
///   fingerprint identifies the validation environment.
///
/// # Errors
///
/// [`WorkflowDocumentIntoValidatedExt::into_validated`] returns a structured
/// [`ValidationReport`] for canonicalization or definition errors. This type
/// itself has no fallible accessors.
///
/// # Examples
///
/// ```
/// use flektor_core::application::operators::BuiltinOperators;
/// use flektor_core::application::validate::WorkflowDocumentIntoValidatedExt;
/// use flektor_contracts::domain::workflow::WorkflowDocument;
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let registry = BuiltinOperators::with_builtins()?;
/// let document = WorkflowDocument::from_json_str(
///     r#"{"api_version":"1.0.0","workflow":{"id":"demo","entry":["start"]},
///         "nodes":[{"id":"start","operation":"mapping","input":{}}]}"#,
/// )?;
/// let validated = document.into_validated(&registry)?;
/// assert!(!validated.definition_hash().is_empty());
/// # Ok(())
/// # }
/// ```
pub struct ValidatedDocument {
    document: WorkflowDocument,
    definition_hash: String,
    catalog_fingerprint: String,
    consts: ResolvedConsts,
    input_validator: Option<SchemaValidator>,
    output_validators: BTreeMap<String, SchemaValidator>,
    hook_output_validators: BTreeMap<HookMoment, SchemaValidator>,
}

mod cache;
pub use cache::{ValidatedDocumentCache, ValidationCacheStats};

impl Serialize for ValidatedDocument {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        self.document.serialize(serializer)
    }
}

impl ValidatedDocument {
    pub fn document(&self) -> &WorkflowDocument {
        &self.document
    }

    pub fn definition_hash(&self) -> &str {
        &self.definition_hash
    }

    pub(crate) fn catalog_fingerprint(&self) -> &str {
        &self.catalog_fingerprint
    }

    pub fn into_document(self) -> WorkflowDocument {
        self.document
    }

    pub fn resolved_consts(&self) -> &ResolvedConsts {
        &self.consts
    }

    pub fn input_validator(&self) -> Option<&SchemaValidator> {
        self.input_validator.as_ref()
    }

    pub fn output_validator(&self, node: &str) -> Option<&SchemaValidator> {
        self.output_validators.get(node)
    }

    pub fn hook_output_validator(&self, moment: HookMoment) -> Option<&SchemaValidator> {
        self.hook_output_validators.get(&moment)
    }
}

impl Deref for ValidatedDocument {
    type Target = WorkflowDocument;

    fn deref(&self) -> &Self::Target {
        self.document()
    }
}

pub trait WorkflowDocumentIntoValidatedExt {
    fn into_validated(
        self,
        registry: &dyn OperatorRegistry,
    ) -> Result<ValidatedDocument, ValidationReport>;
}

impl WorkflowDocumentIntoValidatedExt for WorkflowDocument {
    fn into_validated(
        self,
        registry: &dyn OperatorRegistry,
    ) -> Result<ValidatedDocument, ValidationReport> {
        self.into_canonical()
            .map_err(canonicalization_report)?
            .into_validated(registry)
    }
}

fn canonicalization_report(error: String) -> ValidationReport {
    ValidationReport::new(vec![ValidationIssue::error(
        "document",
        "not_canonical",
        error,
    )])
}

pub trait CanonicalWorkflowDocumentIntoValidatedExt {
    fn into_validated(
        self,
        registry: &dyn OperatorRegistry,
    ) -> Result<ValidatedDocument, ValidationReport>;
}

impl CanonicalWorkflowDocumentIntoValidatedExt for CanonicalWorkflowDocument {
    fn into_validated(
        self,
        registry: &dyn OperatorRegistry,
    ) -> Result<ValidatedDocument, ValidationReport> {
        let source = CanonicalWorkflowDocument::into_document(self);
        let document = source
            .expand_templates(&LimitSet::default().with_mode(LimitMode::Enforce))
            .map_err(ValidationReport::new)?;
        let report = ValidationReport::new(DefinitionValidator::collect_definition_issues(
            &document, registry,
        ));
        if report.valid {
            let consts = document
                .resolve_consts(&LimitSet::default().with_mode(LimitMode::Enforce))
                .map_err(ValidationReport::new)?;
            let (input_validator, output_validators, hook_output_validators) =
                compile_schema_validators(&document)?;
            let definition_hash = DocumentHash::definition_hash(&document).map_err(|error| {
                ValidationReport::new(vec![ValidationIssue::error(
                    "document",
                    "definition_hash_failed",
                    error.to_string(),
                )])
            })?;
            Ok(ValidatedDocument {
                document,
                definition_hash,
                catalog_fingerprint: registry.catalog_fingerprint(),
                consts,
                input_validator,
                output_validators,
                hook_output_validators,
            })
        } else {
            Err(report)
        }
    }
}

impl TryFrom<WorkflowDocument> for ValidatedDocument {
    type Error = ValidationReport;

    fn try_from(document: WorkflowDocument) -> Result<Self, Self::Error> {
        Self::try_from(document.into_canonical().map_err(canonicalization_report)?)
    }
}

impl TryFrom<CanonicalWorkflowDocument> for ValidatedDocument {
    type Error = ValidationReport;

    fn try_from(canonical: CanonicalWorkflowDocument) -> Result<Self, Self::Error> {
        let limits = LimitSet::default().with_mode(LimitMode::Enforce);

        let document = canonical
            .into_document()
            .expand_templates(&limits)
            .map_err(ValidationReport::new)?;

        document.validate()?;

        let consts = document
            .resolve_consts(&limits)
            .map_err(ValidationReport::new)?;

        let (input_validator, output_validators, hook_output_validators) =
            compile_schema_validators(&document)?;

        let definition_hash = DocumentHash::definition_hash(&document).map_err(|error| {
            ValidationReport::new(vec![ValidationIssue::error(
                "document",
                "definition_hash_failed",
                error.to_string(),
            )])
        })?;

        Ok(Self {
            document,
            definition_hash,
            catalog_fingerprint: ENGINE_VERSION.to_string(),
            consts,
            input_validator,
            output_validators,
            hook_output_validators,
        })
    }
}

fn compile_schema_validators(
    document: &WorkflowDocument,
) -> Result<CompiledSchemaValidators, ValidationReport> {
    let limits = SchemaLimits::default();

    let input_validator = document
        .workflow
        .input_schema
        .as_ref()
        .map(|schema| SchemaValidator::compile(schema, limits))
        .transpose()
        .map_err(ValidationReport::new)?;

    let output_validators = document
        .nodes
        .iter()
        .filter_map(|act| act.output_schema.as_ref().map(|s| (&act.id, s)))
        .map(|(name, schema)| {
            let validator = SchemaValidator::compile(schema, limits)?;
            Ok((name.clone(), validator))
        })
        .collect::<Result<BTreeMap<_, _>, _>>()
        .map_err(ValidationReport::new)?;

    let hook_output_validators = document
        .hooks
        .iter()
        .filter_map(|(moment, hook)| hook.output_schema.as_ref().map(|s| (moment, s)))
        .map(|(moment, schema)| {
            let validator = SchemaValidator::compile(schema, limits)?;
            Ok((moment, validator))
        })
        .collect::<Result<BTreeMap<_, _>, _>>()
        .map_err(ValidationReport::new)?;

    Ok((input_validator, output_validators, hook_output_validators))
}

#[cfg(test)]
mod tests {
    use crate::contracts::ports::{BuiltinRegistry, OperatorRegistry};
    use crate::domain::workflow::WorkflowDocument;
    use crate::operators::BuiltinOperators;
    use crate::validate::validated_document::{ValidatedDocument, ValidatedDocumentCache};
    use std::sync::Arc;

    #[test]
    fn try_from_establishes_the_wrapper_and_deref() {
        // Arrange
        let document = WorkflowDocument::from_json_str(
            r#"{
                "api_version": "1.0.0",
                "workflow": {"id": "test", "entry": ["start"]},
                "nodes": [{
                    "id": "start",
                    "operation": "mapping",
                    "input": {}
                }]
            }"#,
        )
        .expect("document");
        // Act
        let validated = ValidatedDocument::try_from(document.clone()).expect("valid document");

        // Assert
        assert_eq!(validated.document(), &document);
        assert_eq!(validated.nodes.len(), 1);
        assert_eq!(validated.into_document(), document);
    }

    #[test]
    fn failed_conversion_returns_structured_report() {
        // Arrange
        let document = WorkflowDocument::default();
        // Act
        let error =
            ValidatedDocument::try_from(document).expect_err("empty document must be rejected");
        // Assert
        assert_eq!(error.issues[0].path, "nodes");
        assert_eq!(error.issues[0].code, "empty_nodes");
    }

    #[test]
    fn validation_cache_is_keyed_by_definition_hash() {
        // Arrange
        let document = WorkflowDocument::from_json_str(
            r#"{
                "api_version": "1.0.0",
                "workflow": {"id": "cached", "event_schema": {"type": "object"}, "entry": ["start"]},
                "nodes": [{
                    "id": "start",
                    "operation": "mapping",
                    "input": {}
                }]
            }"#,
        )
        .expect("document");
        let registry = builtin_registry();
        let cache = ValidatedDocumentCache::new(2);
        let first = cache
            .get_or_validate(&document, &registry)
            .expect("valid document");
        // Act
        let second = cache
            .get_or_validate_with_hash(&document, first.definition_hash(), &registry)
            .expect("cached document");

        // Assert
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(cache.stats().misses, 1);
        assert_eq!(cache.stats().hits, 1);
        assert_eq!(cache.stats().entries, 1);
    }

    fn builtin_registry() -> BuiltinRegistry {
        let registry = BuiltinRegistry::new();
        BuiltinOperators::install_into(&registry).expect("built-ins");
        registry
    }

    #[test]
    fn validation_cache_separates_distinct_catalogs() {
        // Arrange
        let document = WorkflowDocument::from_json_str(
            r#"{
                "api_version": "1.0.0",
                "workflow": {"id": "cached", "event_schema": {"type": "object"}, "entry": ["start"]},
                "nodes": [{
                    "id": "start",
                    "operation": "mapping",
                    "input": {}
                }]
            }"#,
        )
        .expect("document");

        let full = builtin_registry();
        // Act
        let empty = BuiltinRegistry::new();
        // Assert
        assert_ne!(
            OperatorRegistry::catalog_fingerprint(&full),
            OperatorRegistry::catalog_fingerprint(&empty),
            "an empty catalog must not fingerprint like the built-in one"
        );

        let cache = ValidatedDocumentCache::new(4);
        cache
            .get_or_validate(&document, &full)
            .expect("valid against the built-in catalog");
        cache
            .get_or_validate(&document, &empty)
            .expect_err("unknown operator must be rejected");
        assert_eq!(cache.stats().misses, 2);
        assert_eq!(cache.stats().hits, 0);
    }
}
