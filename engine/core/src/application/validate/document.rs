use crate::contracts::ports::ExpressionFunctionPort;
use crate::domain::error::{ValidationIssue, ValidationReport};
use crate::domain::node::Operation;
use crate::domain::workflow::{
    DEFAULT_MAX_DEFER_FAN_OUT, Endpoint, LimitMode, LimitSet, SchemaValidator, WorkflowDocument,
};
use crate::domain_expressions::{WorkflowConstResolution, WorkflowTemplateExpansion};
use crate::expressions::{AtReference, FunctionResolver, ReferenceKind};
use crate::validate::expressions::ExpressionSyntaxValidator;
use crate::validate::outcome::OutcomeValidator;
use crate::validate::readiness::{ReadinessValidator, ValidationReadinessIndex};
use std::collections::BTreeSet as CollectionsBTreeSet;
use std::collections::HashSet;

struct DocumentValidator;

pub trait WorkflowDocumentValidationExt {
    fn validate(&self) -> Result<(), ValidationReport>;

    /// Validates that every declared application function has a matching Host implementation.
    fn validate_expression_functions(
        &self,
        resolver: &dyn FunctionResolver,
        async_port: Option<&dyn ExpressionFunctionPort>,
    ) -> Result<(), ValidationReport>;
}

impl WorkflowDocumentValidationExt for WorkflowDocument {
    fn validate(&self) -> Result<(), ValidationReport> {
        let expanded = if self.node_templates.is_empty() {
            None
        } else {
            Some(
                match self.expand_templates(&LimitSet::default().with_mode(LimitMode::Enforce)) {
                    Ok(document) => document,
                    Err(template_issues) => return Err(ValidationReport::new(template_issues)),
                },
            )
        };
        let document = expanded.as_ref().unwrap_or(self);
        let mut issues = Vec::new();

        if let Some(snapshot) = &document.event_catalog {
            if let Err(error) = snapshot.validate() {
                issues.push(ValidationIssue::error(
                    "event_catalog",
                    error.code(),
                    error.to_string(),
                ));
            } else {
                issues.extend(snapshot.catalog.validate_document_bindings(document));
            }
        }

        issues.extend(SchemaValidator::validate_declared_schemas(document));

        let resolved =
            match document.resolve_consts(&LimitSet::default().with_mode(LimitMode::Enforce)) {
                Ok(resolved) => Some(resolved),
                Err(const_issues) => {
                    issues.extend(const_issues);
                    None
                }
            };
        if let Some(resolved) = resolved {
            issues.extend(document.validate_const_references(&resolved));
        }

        if let Some(reason) = self.api_version.rejection_reason() {
            issues.push(ValidationIssue::error(
                "api_version",
                "unsupported_api_version",
                format!("API version '{}': {reason}", self.api_version),
            ));
        }

        if document.nodes.is_empty() {
            issues.push(ValidationIssue::error(
                "nodes",
                "empty_nodes",
                "nodes must include at least one node",
            ));
        }

        if document.workflow.entry.is_empty() {
            issues.push(ValidationIssue::error(
                "workflow.entry",
                "missing_entry",
                "workflow.entry must declare at least one node",
            ));
        }
        for (index, entry) in document.workflow.entry.iter().enumerate() {
            if !document.nodes.iter().any(|node| &node.id == entry) {
                issues.push(ValidationIssue::error(
                    format!("workflow.entry[{index}]"),
                    "unknown_entry",
                    format!("workflow.entry references undeclared node \"{entry}\""),
                ));
            }
        }

        DocumentValidator::validate_node_identities(document, &mut issues);
        DocumentValidator::validate_workflow_settings(document, &mut issues);
        DocumentValidator::validate_defers(document, &mut issues);
        DocumentValidator::validate_hooks(document, &mut issues);
        DocumentValidator::validate_outcome_references(document, &mut issues);
        DocumentValidator::validate_response_node(document, &mut issues);

        if issues.is_empty() {
            Ok(())
        } else {
            Err(ValidationReport::new(issues))
        }
    }

    fn validate_expression_functions(
        &self,
        resolver: &dyn FunctionResolver,
        async_port: Option<&dyn ExpressionFunctionPort>,
    ) -> Result<(), ValidationReport> {
        let issues = self
            .functions
            .iter()
            .enumerate()
            .filter(|(_, function)| {
                !resolver.supports(function)
                    && !async_port.is_some_and(|port| port.supports(function))
            })
            .map(|(index, _)| {
                ValidationIssue::error(
                    format!("functions[{index}]"),
                    "FLEKTOR.EXPR.FUNCTION_UNREGISTERED",
                    "the Host does not have the declared expression function registered",
                )
            })
            .collect::<Vec<_>>();
        if issues.is_empty() {
            Ok(())
        } else {
            Err(ValidationReport::new(issues))
        }
    }
}

impl DocumentValidator {
    fn validate_node_identities(document: &WorkflowDocument, issues: &mut Vec<ValidationIssue>) {
        let mut seen_names = HashSet::new();
        for (i, node) in document.nodes.iter().enumerate() {
            if node.id.is_empty() {
                issues.push(ValidationIssue::error(
                    format!("nodes[{i}].id"),
                    "required",
                    format!("node at index {i} has an empty id"),
                ));
            } else if !seen_names.insert(&node.id) {
                issues.push(ValidationIssue::error(
                    format!("nodes[{i}].id"),
                    "duplicate_id",
                    format!("id \"{}\" is duplicated", node.id),
                ));
            }

            if let Some(selector) = &node.placement
                && let Err(error) = selector.validate()
            {
                issues.push(ValidationIssue::error(
                    format!("nodes[{i}].placement"),
                    "invalid_worker_selector",
                    error.to_string(),
                ));
            }
            if let Some(dispatch) = &node.dispatch
                && let Err(error) = dispatch.validate()
            {
                issues.push(ValidationIssue::error(
                    format!("nodes[{i}].dispatch"),
                    "invalid_node_dispatch",
                    error.to_string(),
                ));
            }
        }
        let readiness = ValidationReadinessIndex::build(&document.nodes, &document.edges);
        let node_ids = document
            .nodes
            .iter()
            .map(|node| node.id.as_str())
            .collect::<HashSet<_>>();
        for (index, edge) in document.edges.iter().enumerate() {
            Self::validate_edge_endpoint(
                &edge.from,
                &format!("edges[{index}].from"),
                &node_ids,
                issues,
            );
            Self::validate_edge_endpoint(
                &edge.to,
                &format!("edges[{index}].to"),
                &node_ids,
                issues,
            );
        }
        for (node_id, formula) in &readiness {
            if let Err((path, code, message)) =
                ReadinessValidator::validate(formula, &format!("edges[{node_id}]"))
            {
                issues.push(ValidationIssue::error(path, code, message));
            }
        }
        for (path, id) in ReadinessValidator::duplicate_ids(&readiness) {
            issues.push(ValidationIssue::error(
                path,
                "duplicate_trigger_id",
                format!("trigger id \"{id}\" must be unique within the document"),
            ));
        }
    }

    fn validate_edge_endpoint(
        endpoint: &Endpoint,
        path: &str,
        node_ids: &HashSet<&str>,
        issues: &mut Vec<ValidationIssue>,
    ) {
        match endpoint {
            Endpoint::Node(node) => {
                if !node_ids.contains(node.as_str()) {
                    issues.push(ValidationIssue::error(
                        path,
                        "unknown_edge_node",
                        "edge references a node that is not declared",
                    ));
                }
            }
            Endpoint::Reference(reference) => {
                if !node_ids.contains(reference.node.as_str()) {
                    issues.push(ValidationIssue::error(
                        format!("{path}.node"),
                        "unknown_edge_node",
                        "edge references a node that is not declared",
                    ));
                }
            }
            Endpoint::All(group) => {
                for (index, child) in group.all.iter().enumerate() {
                    Self::validate_edge_endpoint(
                        child,
                        &format!("{path}.all[{index}]"),
                        node_ids,
                        issues,
                    );
                }
            }
            Endpoint::Any(group) => {
                for (index, child) in group.any.iter().enumerate() {
                    Self::validate_edge_endpoint(
                        child,
                        &format!("{path}.any[{index}]"),
                        node_ids,
                        issues,
                    );
                }
            }
        }
    }

    fn validate_workflow_settings(document: &WorkflowDocument, issues: &mut Vec<ValidationIssue>) {
        if let Some(selector) = &document.workflow.placement
            && let Err(error) = selector.validate()
        {
            issues.push(ValidationIssue::error(
                "workflow.placement",
                "invalid_worker_selector",
                error.to_string(),
            ));
        }

        if let Some(queue) = &document.workflow.queue
            && queue.trim().is_empty()
        {
            issues.push(ValidationIssue::error(
                "workflow.queue",
                "invalid_named_queue",
                "workflow queue reference must not be empty",
            ));
        }
        if let Some(max_fan_out) = document.workflow.max_fan_out
            && (max_fan_out == 0 || max_fan_out > DEFAULT_MAX_DEFER_FAN_OUT)
        {
            issues.push(ValidationIssue::error(
                "workflow.maxFanOut",
                "invalid_defer_fan_out",
                format!(
                    "workflow maxFanOut must be between 1 and {}",
                    DEFAULT_MAX_DEFER_FAN_OUT
                ),
            ));
        }

        if let Some(policy) = &document.workflow.policies.circuit_breaker {
            let path = "workflow.policies.circuitBreaker";
            if let Err(error) = policy.validate() {
                issues.push(ValidationIssue::error(
                    path,
                    "invalid_workflow_circuit_breaker_policy",
                    error.to_string(),
                ));
            }
            if let Some(key) = &policy.key {
                Self::validate_workflow_policy_expression(
                    key,
                    &format!("{path}.key"),
                    &[ReferenceKind::Event, ReferenceKind::Context],
                    issues,
                );
            }
            if let Some(failure_when) = &policy.failure_when {
                Self::validate_workflow_policy_expression(
                    failure_when,
                    &format!("{path}.failureWhen"),
                    &[ReferenceKind::Outcome],
                    issues,
                );
            }
            if let (Some(output), Some(schema)) = (
                policy
                    .on_open
                    .as_ref()
                    .and_then(|open_policy| open_policy.output.as_ref()),
                document.workflow.output_schema.as_ref(),
            ) {
                issues.extend(SchemaValidator::validate_instance(
                    schema,
                    output,
                    &format!("{path}.onOpen.output"),
                ));
            }
        }
    }

    fn validate_workflow_policy_expression(
        value: &serde_json::Value,
        path: &str,
        allowed_references: &[ReferenceKind],
        issues: &mut Vec<ValidationIssue>,
    ) {
        if let Err((error_path, message)) = ExpressionSyntaxValidator::validate(value, path) {
            issues.push(ValidationIssue::error(
                error_path,
                "invalid_workflow_circuit_breaker_expression",
                message,
            ));
            return;
        }
        if let Some((reference_path, reference)) =
            Self::find_disallowed_policy_reference(value, path, allowed_references)
        {
            issues.push(ValidationIssue::error(
                reference_path,
                "invalid_workflow_circuit_breaker_reference",
                format!(
                    "reference {reference} is not available in this circuit-breaker expression"
                ),
            ));
        }
    }

    fn find_disallowed_policy_reference(
        value: &serde_json::Value,
        path: &str,
        allowed_references: &[ReferenceKind],
    ) -> Option<(String, String)> {
        match value {
            serde_json::Value::String(reference) if AtReference::is_at_reference(reference) => {
                let parsed = AtReference::parse(reference).ok()?;
                (!allowed_references.contains(&parsed.kind))
                    .then(|| (path.to_string(), reference.to_string()))
            }
            serde_json::Value::Array(values) => {
                values.iter().enumerate().find_map(|(index, item)| {
                    Self::find_disallowed_policy_reference(
                        item,
                        &format!("{path}[{index}]"),
                        allowed_references,
                    )
                })
            }
            serde_json::Value::Object(values) => values.iter().find_map(|(key, item)| {
                Self::find_disallowed_policy_reference(
                    item,
                    &format!("{path}.{key}"),
                    allowed_references,
                )
            }),
            _ => None,
        }
    }

    fn validate_defers(document: &WorkflowDocument, issues: &mut Vec<ValidationIssue>) {
        let max_fan_out = document
            .workflow
            .max_fan_out
            .unwrap_or(DEFAULT_MAX_DEFER_FAN_OUT);
        if document.defers.len() > max_fan_out as usize {
            issues.push(ValidationIssue::error(
                "defers",
                "defer_fan_out_limit_exceeded",
                format!(
                    "workflow declares {} defers, over the maxFanOut limit {max_fan_out}",
                    document.defers.len()
                ),
            ));
        }
        let mut ids = CollectionsBTreeSet::new();
        for (index, defer) in document.defers.iter().enumerate() {
            if let Err(error) = defer.validate() {
                issues.push(ValidationIssue::error(
                    format!("defers[{index}]"),
                    "invalid_defer",
                    error.to_string(),
                ));
            }
            if !ids.insert(&defer.id) {
                issues.push(ValidationIssue::error(
                    format!("defers[{index}].id"),
                    "duplicate_defer_id",
                    format!("defer id \"{}\" is duplicated", defer.id),
                ));
            }
        }
    }

    fn validate_hooks(document: &WorkflowDocument, issues: &mut Vec<ValidationIssue>) {
        for (moment, hook) in document.hooks.iter() {
            let path = format!("hooks.{moment:?}").to_ascii_lowercase();
            if hook.operation == Operation::End {
                issues.push(ValidationIssue::error(
                    format!("{path}.operation"),
                    "hook_end_not_allowed",
                    "an END operator cannot be used as a lifecycle hook",
                ));
            }
            if hook.compensate_with().is_some() {
                issues.push(ValidationIssue::error(
                    format!("{path}.policies.compensate_with"),
                    "hook_compensation_not_allowed",
                    "lifecycle hooks cannot declare saga compensation",
                ));
            }
        }
    }

    fn validate_outcome_references(document: &WorkflowDocument, issues: &mut Vec<ValidationIssue>) {
        for (index, node) in document.nodes.iter().enumerate() {
            if OutcomeValidator::contains_reference(&serde_json::Value::Object(node.input.clone()))
            {
                issues.push(ValidationIssue::error(
                    format!("nodes[{index}].input"),
                    "outcome_reference_outside_hook",
                    "@outcome is only available inside lifecycle hooks",
                ));
            }
        }
    }

    fn validate_response_node(document: &WorkflowDocument, issues: &mut Vec<ValidationIssue>) {
        let Some(ref response_node) = document.workflow.response_node else {
            return;
        };
        if !document.nodes.iter().any(|n| &n.id == response_node) {
            issues.push(ValidationIssue::error(
                "workflow.response_node",
                "unknown_response_node",
                format!("workflow references non-existent node '{response_node}' as response_node"),
            ));
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::domain::node::{LifecycleHooks, NodeDefinition, Operation};
    use crate::domain::utils::Version;
    use crate::domain::workflow::{Workflow, WorkflowDocument};
    use crate::validate::document::WorkflowDocumentValidationExt;
    use std::collections::BTreeMap;

    #[test]
    fn validation_rejects_documents_without_nodes() {
        // Arrange
        let doc = WorkflowDocument {
            api_version: Version::new(1, 0, 0),
            workflow: Workflow {
                id: "test".to_string(),
                entry: vec!["step".to_string()],
                ..Default::default()
            },
            event_catalog: None,
            consts: Vec::new(),
            tools: BTreeMap::new(),
            functions: Vec::new(),
            defers: Vec::new(),
            handlers: Vec::new(),
            hooks: LifecycleHooks::default(),
            node_templates: BTreeMap::new(),
            nodes: vec![],
            edges: Vec::new(),
            edges_exhaustive: None,
        };
        // Act
        let result = doc.validate();
        // Assert
        assert!(result.is_err());
        let report = result.unwrap_err();
        assert_eq!(report.issues[0].code, "empty_nodes");
        assert_eq!(report.issues[0].path, "nodes");
    }

    #[test]
    fn validation_rejects_unsupported_api_versions() {
        // Arrange
        let doc = WorkflowDocument {
            api_version: Version::new(2, 0, 0),
            workflow: Workflow {
                id: "test".to_string(),
                entry: vec!["step".to_string()],
                ..Default::default()
            },
            event_catalog: None,
            consts: Vec::new(),
            tools: BTreeMap::new(),
            functions: Vec::new(),
            defers: Vec::new(),
            handlers: Vec::new(),
            hooks: LifecycleHooks::default(),
            node_templates: BTreeMap::new(),
            nodes: vec![NodeDefinition {
                id: "step".to_string(),
                operation: Operation::Custom("FLEKTOR.HTTP:REQUEST".into()),
                hermetic: false,
                type_declared: false,
                template: None,
                with: Default::default(),
                cancel_on: None,
                flow_control: None,
                breakpoint: None,
                acknowledge_duplicate_effects: false,
                input: Default::default(),
                preconditions: Vec::new(),
                policies: Default::default(),
                output_schema: None,
                cache: None,
                placement: None,
                dispatch: None,
                trace: None,
                metrics: None,
                respond: false,
            }],
            edges: Vec::new(),
            edges_exhaustive: None,
        };
        // Act
        let result = doc.validate();
        // Assert
        assert!(result.is_err());
        let message = &result.unwrap_err().issues[0].message;
        assert!(
            message.contains("Upgrade the engine"),
            "the message must state what to do; received: {message}"
        );
    }

    #[test]
    fn validation_rejects_duplicate_node_ids() {
        // Arrange
        let json = r#"{
        "api_version": "1.0.0",
        "workflow": { "id": "test", "entry": ["duplicate"] },
        "nodes": [
            { "id": "duplicate", "operation": "FLEKTOR.HTTP:REQUEST", "input": {} },
            { "id": "duplicate", "operation": "FLEKTOR.PYTHON:RUN", "input": {} }
        ]
    }"#;
        let doc = WorkflowDocument::from_json_str(json).unwrap();
        // Act
        let report = doc.validate().unwrap_err();
        // Assert
        assert!(
            report
                .issues
                .iter()
                .any(|issue| issue.code == "duplicate_id"),
            "{report:?}"
        );
    }

    #[test]
    fn validation_rejects_empty_node_ids() {
        // Arrange
        let json = r#"{
        "api_version": "1.0.0",
        "workflow": { "id": "test", "entry": [""] },
        "nodes": [
            {
                "id": "",
                "operation": "FLEKTOR.HTTP:REQUEST",
                "input": {}
            }
        ]
    }"#;
        let doc = WorkflowDocument::from_json_str(json).unwrap();
        // Act
        let report = doc.validate().unwrap_err();
        // Assert
        assert!(
            report.issues.iter().any(|issue| issue.code == "required"),
            "{report:?}"
        );
    }

    #[test]
    fn validation_rejects_unknown_entry_nodes() {
        // Arrange
        let json = r#"{
        "api_version": "1.0.0",
        "workflow": { "id": "test", "entry": ["missing"] },
        "nodes": [
            {
                "id": "step1",
                "operation": "FLEKTOR.HTTP:REQUEST",
                "input": {}
            }
        ]
    }"#;
        let doc = WorkflowDocument::from_json_str(json).unwrap();
        // Act
        let report = doc.validate().unwrap_err();
        // Assert
        assert!(
            report
                .issues
                .iter()
                .any(|issue| issue.code == "unknown_entry"),
            "{report:?}"
        );
    }

    #[test]
    fn validation_rejects_missing_workflow_entry() {
        // Arrange
        let json = r#"{
        "api_version": "1.0.0",
        "workflow": { "id": "test" },
        "nodes": [
            {
                "id": "step1",
                "operation": "FLEKTOR.HTTP:REQUEST",
                "input": {}
            }
        ]
    }"#;
        let doc = WorkflowDocument::from_json_str(json).unwrap();
        // Act
        let report = doc.validate().unwrap_err();
        // Assert
        assert!(
            report
                .issues
                .iter()
                .any(|issue| issue.code == "missing_entry"),
            "{report:?}"
        );
    }

    #[test]
    fn parsing_rejects_retired_node_triggers() {
        // Arrange
        let json = r#"{
        "api_version": "1.0.0",
        "workflow": { "id": "test", "entry": ["step1"] },
        "nodes": [
            {
                "id": "step1",
                "operation": "FLEKTOR.HTTP:REQUEST",
                "triggers": { "event": "workflow.started" },
                "input": {}
            }
        ]
    }"#;
        let error = WorkflowDocument::from_json_str(json).expect_err("legacy triggers rejected");
        assert!(error.to_string().contains("triggers_removed"), "{error}");
    }

    #[test]
    fn validation_rejects_unknown_response_nodes() {
        // Arrange
        let json = r#"{
        "api_version": "1.0.0",
        "workflow": {
            "id": "test",
            "response_node": "missing_node",
            "entry": ["step1"]
        },
        "nodes": [
            {
                "id": "step1",
                "operation": "FLEKTOR.HTTP:REQUEST",
                "input": {}
            }
        ]
    }"#;
        let doc = WorkflowDocument::from_json_str(json).unwrap();
        // Act
        let report = doc.validate().unwrap_err();
        // Assert
        assert!(
            report
                .issues
                .iter()
                .any(|issue| issue.code == "unknown_response_node"),
            "{report:?}"
        );
    }
}
