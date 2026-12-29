//! Validation of the steps declared inside control-node bodies.

use std::collections::BTreeSet;

use serde_json::Value;

use crate::domain::node::Operation;
use crate::semantic::authoring::{AuthoringDiagnostic, AuthoringNode, AuthoringWorkflow};

/// Node fields that a body step can declare. A body runs as part of its control node, so graph,
/// caching, and tracing policies belong to that node.
const STEP_FIELDS: [&str; 11] = [
    "id",
    "operation",
    "input",
    "timeout",
    "retries",
    "retry",
    "circuitBreaker",
    "hermetic",
    "acknowledgeDuplicateEffects",
    "placement",
    "dispatch",
];

impl AuthoringNode {
    /// Returns the engine operation that this node names, with or without the `core.` prefix.
    pub fn engine_operation(&self) -> Operation {
        Operation::from_kind(
            self.operation
                .strip_prefix("core.")
                .unwrap_or(&self.operation),
        )
    }

    /// Returns the ids of the steps that this node declares in its bodies, at any depth.
    pub fn body_step_ids(&self) -> BTreeSet<String> {
        self.input
            .as_object()
            .map(|input| self.engine_operation().nested_step_ids(input))
            .unwrap_or_default()
    }

    /// Returns the well-formed steps that run inside this node, at any depth, with their location.
    pub(crate) fn body_steps(&self) -> Vec<(String, Self)> {
        let mut steps = Vec::new();
        let input = self.input.as_object();
        for step in input
            .map(|input| self.engine_operation().nested_steps(input))
            .unwrap_or_default()
        {
            let Ok(child) = Self::from_body_step(step.value, &step.path) else {
                continue;
            };
            let children = child.body_steps();
            let path = step.path;
            steps.push((path.clone(), child));
            steps.extend(
                children
                    .into_iter()
                    .map(|(child, step)| (format!("{path}.{child}"), step)),
            );
        }
        steps
    }

    /// Reads a step declared inside a control-node body.
    ///
    /// # Errors
    ///
    /// Returns a diagnostic located at `path` when the step is not an object, uses a field that a
    /// body step does not support, or gives a supported field a value of the wrong type.
    pub(crate) fn from_body_step(
        value: &Value,
        path: &str,
    ) -> Result<Self, Box<AuthoringDiagnostic>> {
        let invalid = |path: String, reference: String| {
            Box::new(AuthoringDiagnostic {
                subject: value.get("id").and_then(Value::as_str).map(str::to_owned),
                reference: Some(reference),
                ..AuthoringDiagnostic::new("invalid_body_step", path)
            })
        };
        let Some(fields) = value.as_object() else {
            return Err(invalid(
                path.to_owned(),
                "A body step must be an object with id, operation, and input.".into(),
            ));
        };
        if let Some(field) = fields
            .keys()
            .find(|field| !STEP_FIELDS.contains(&field.as_str()))
        {
            return Err(invalid(
                format!("{path}.{field}"),
                format!("A body step supports: {}.", STEP_FIELDS.join(", ")),
            ));
        }
        for field in ["id", "operation"] {
            if fields.get(field).and_then(Value::as_str).is_none() {
                return Err(invalid(
                    format!("{path}.{field}"),
                    format!("A body step requires a string {field}."),
                ));
            }
        }
        serde_json::from_value(value.clone()).map_err(|_| {
            invalid(
                path.to_owned(),
                "A body step field has a value of the wrong type.".into(),
            )
        })
    }
}

impl AuthoringWorkflow {
    /// Validates the steps nested in a node, including steps nested in other steps.
    ///
    /// `scope` holds the node ids that are visible where the steps run.
    pub(super) fn validate_nested_steps(
        &self,
        node: &AuthoringNode,
        path: &str,
        scope: &BTreeSet<String>,
        diagnostics: &mut Vec<AuthoringDiagnostic>,
    ) {
        let Some(input) = node.input.as_object() else {
            return;
        };
        let operation = node.engine_operation();
        let mut scope = scope.clone();
        for step in operation.nested_steps(input) {
            let step_path = format!("{path}.{}", step.path);
            let child = match AuthoringNode::from_body_step(step.value, &step_path) {
                Ok(child) => child,
                Err(diagnostic) => {
                    if !diagnostics.contains(&diagnostic) {
                        diagnostics.push(*diagnostic);
                    }
                    continue;
                }
            };
            self.validate_node(&child, &step_path, &mut scope, diagnostics);
            self.validate_nested_steps(&child, &step_path, &scope, diagnostics);
        }
        if operation == Operation::Try {
            Self::validate_compensations(input, path, diagnostics);
        }
    }

    fn validate_compensations(
        input: &serde_json::Map<String, Value>,
        path: &str,
        diagnostics: &mut Vec<AuthoringDiagnostic>,
    ) {
        let body = input
            .get("body")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|step| step.get("id")?.as_str())
            .collect::<BTreeSet<_>>();
        let entries = input.get("compensate").and_then(Value::as_array);
        for (index, entry) in entries.into_iter().flatten().enumerate() {
            let entry_path = format!("{path}.input.compensate[{index}]");
            let target = entry.get("for").and_then(Value::as_str);
            if entry.get("with").is_none() || target.is_none() {
                let mut diagnostic = AuthoringDiagnostic::new("invalid_body_step", entry_path);
                diagnostic.reference = Some(
                    "A compensation names a body step in for and declares its undo step in with."
                        .into(),
                );
                diagnostics.push(diagnostic);
            } else if let Some(target) = target
                && !body.contains(target)
            {
                let mut diagnostic =
                    AuthoringDiagnostic::new("invalid_body_step", format!("{entry_path}.for"));
                diagnostic.subject = Some(target.to_owned());
                diagnostic.reference =
                    Some("A compensation must name a step of the same body.".into());
                diagnostics.push(diagnostic);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use crate::semantic::authoring::AuthoringWorkflow;
    use crate::semantic::contracts::ResourceLimits;

    fn located_codes(operation: &str, input: &Value) -> Vec<(String, String)> {
        let document: AuthoringWorkflow = serde_json::from_value(json!({
            "apiVersion": "1.0.0",
            "workflow": {"id": "steps", "entry": ["control"]},
            "nodes": [{"id": "control", "operation": operation, "input": input}]
        }))
        .expect("authoring document");
        document
            .validate(ResourceLimits::default())
            .into_iter()
            .map(|diagnostic| (diagnostic.code, diagnostic.path))
            .collect()
    }

    #[test]
    fn a_malformed_step_is_located_at_the_field_that_is_wrong() {
        // Arrange
        let cases = [
            (
                json!({"name": "a", "type": "MAPPING"}),
                "invalid_body_step",
                ".name",
            ),
            (json!({"id": "a"}), "invalid_body_step", ".operation"),
            (
                json!({"id": "", "operation": "core.mapping"}),
                "missing_node_id",
                ".id",
            ),
            (
                json!({"id": "control", "operation": "core.mapping"}),
                "duplicate_node_id",
                ".id",
            ),
            (
                json!({"id": "a", "operation": "core.mapping", "repeat": {}}),
                "invalid_body_step",
                ".repeat",
            ),
            (json!("a"), "invalid_body_step", ""),
        ];

        for (step, code, field) in cases {
            // Act
            let found = located_codes("core.while", &json!({"body": [step]}));

            // Assert
            let expected = (code.to_owned(), format!("nodes[0].input.body[0]{field}"));
            assert!(found.contains(&expected), "{expected:?} not in {found:?}");
        }
    }

    #[test]
    fn a_step_nested_in_another_step_reports_its_full_path() {
        // Arrange
        let input = json!({"body": [
            {"id": "inner", "operation": "core.for_each", "input": {"body": [{"id": "inner", "operation": "core.mapping"}]}}
        ]});

        // Act
        let found = located_codes("core.for_each", &input);

        // Assert
        let expected = (
            "duplicate_node_id".to_owned(),
            "nodes[0].input.body[0].input.body[0].id".to_owned(),
        );
        assert!(found.contains(&expected), "{found:?}");
    }

    #[test]
    fn a_compensation_must_name_a_body_step_and_declare_its_undo_step() {
        // Arrange
        let input = json!({
            "body": [{"id": "charge", "operation": "core.mapping"}],
            "compensate": [
                {"id": "refund", "operation": "core.mapping"},
                {"for": "missing", "with": {"id": "undo", "operation": "core.mapping"}},
                {"for": "charge", "with": {"id": "refund", "operation": "core.mapping"}}
            ]
        });

        // Act
        let found = located_codes("core.try", &input);

        // Assert
        let paths = found
            .iter()
            .filter(|(code, _)| code == "invalid_body_step")
            .map(|(_, path)| path.as_str())
            .collect::<Vec<_>>();
        assert_eq!(
            paths,
            [
                "nodes[0].input.compensate[0]",
                "nodes[0].input.compensate[1].for"
            ]
        );
    }
}
