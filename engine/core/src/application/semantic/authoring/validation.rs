//! Semantic validation and canonical authoring-document representation.

use std::sync::OnceLock;

use super::super::from_authoring::AuthoringConverter;
use crate::domain::node::Operation;
use crate::domain::workflow::{
    DEFAULT_MAX_DEFER_FAN_OUT, Edge, EdgeErrorFilter, EdgeOutcome, EventCatalog, MAX_TIMER_MS,
    MessageHandlerDefinition,
};
use crate::domain_expressions::InvocationTriggerExpressionValidation;
use crate::semantic::authoring::guardrails::{
    GUARDRAIL_RULE_SET, assign_rule_severity, is_suppressed, validate_configuration,
    validate_decision_lints, validate_loop_lints, validate_source_lints,
};
use crate::semantic::authoring::routing::{
    collect_let_references, collect_routing_leaves, edge_covers_outcome, endpoint_contains_node,
    endpoint_when_covers_error_status, when_covers_error_status,
};
use crate::semantic::authoring::{
    AuthoringDiagnostic, AuthoringNode, AuthoringWorkflow, SUPPORTED_AUTHORING_API_RANGE,
    is_supported_authoring_api_version,
};
use crate::semantic::catalog::OperationCatalog;
use crate::semantic::contracts::{LimitViolation, ResourceLimits};
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};

mod classifications;
mod nested_steps;
mod routing_lints;

use classifications::validate_data_classification;

impl AuthoringWorkflow {
    /// Returns workflow-declared guardrail diagnostics using the selected immutable rule set.
    pub fn validate_guardrails(&self) -> Vec<AuthoringDiagnostic> {
        static CATALOG: OnceLock<Option<OperationCatalog>> = OnceLock::new();
        let catalog = CATALOG.get_or_init(|| OperationCatalog::from_generated().ok());
        self.validate_guardrails_inner(catalog.as_ref())
    }

    /// Returns guardrail diagnostics using the supplied operation output schemas.
    pub fn validate_guardrails_with_catalog(
        &self,
        catalog: &OperationCatalog,
    ) -> Vec<AuthoringDiagnostic> {
        self.validate_guardrails_inner(Some(catalog))
    }

    fn validate_guardrails_inner(
        &self,
        catalog: Option<&OperationCatalog>,
    ) -> Vec<AuthoringDiagnostic> {
        if !self.fragments.is_empty() {
            return match self.expand_fragments() {
                Ok(expanded) => expanded.validate_guardrails_inner(catalog),
                Err(diagnostics) => diagnostics,
            };
        }
        let mut diagnostics = validate_configuration(self);
        diagnostics.extend(validate_decision_lints(self));
        diagnostics.extend(validate_source_lints(self));
        diagnostics.extend(validate_loop_lints(self));
        if self
            .workflow
            .guardrails
            .as_ref()
            .is_some_and(|configuration| configuration.rule_set == GUARDRAIL_RULE_SET)
        {
            diagnostics.extend(validate_data_classification(self, catalog));
        }
        if self
            .workflow
            .guardrails
            .as_ref()
            .is_some_and(|configuration| configuration.rule_set == GUARDRAIL_RULE_SET)
        {
            diagnostics.extend(self.graph_compaction_analysis().warnings.into_iter().map(
                |warning| {
                    let mut diagnostic = AuthoringDiagnostic::new(warning.code, warning.path);
                    diagnostic.subject = Some(warning.subject);
                    diagnostic.reference = Some(warning.suggestion);
                    diagnostic
                },
            ));
        }
        assign_rule_severity(self, &mut diagnostics);
        diagnostics.retain(|diagnostic| !is_suppressed(self, diagnostic));
        diagnostics
            .sort_by(|left, right| left.path.cmp(&right.path).then(left.code.cmp(&right.code)));
        diagnostics
    }

    pub fn validate(&self, limits: ResourceLimits) -> Vec<AuthoringDiagnostic> {
        if !self.fragments.is_empty() {
            return match self.expand_fragments() {
                Ok(expanded) => expanded.validate(limits),
                Err(diagnostics) => diagnostics,
            };
        }
        let mut diagnostics = Vec::new();
        if !is_supported_authoring_api_version(&self.api_version) {
            let mut diagnostic = AuthoringDiagnostic::new("unsupported_api_version", "apiVersion");
            diagnostic.reference = Some(format!(
                "Supported API versions: {SUPPORTED_AUTHORING_API_RANGE}."
            ));
            diagnostic.actual = Some(self.api_version.clone());
            diagnostics.push(diagnostic);
        }
        self.validate_event_catalog(&mut diagnostics);
        self.validate_invocation_triggers(&mut diagnostics);
        self.validate_defer_fan_out(&mut diagnostics);
        for (index, node) in self.nodes.iter().enumerate() {
            let Some(trace) = &node.trace else {
                continue;
            };
            if let Err(message) = trace.validate() {
                let mut diagnostic =
                    AuthoringDiagnostic::new("invalid_document", format!("nodes[{index}].trace"));
                diagnostic.reference = Some(message.into());
                diagnostics.push(diagnostic);
            }
            if trace.output.is_some() && node.engine_operation() == Operation::End {
                let mut diagnostic = AuthoringDiagnostic::new(
                    "invalid_document",
                    format!("nodes[{index}].trace.output"),
                );
                diagnostic.reference =
                    Some("trace output capture cannot be declared on an END node".into());
                diagnostics.push(diagnostic);
            }
        }
        let mut defer_ids = BTreeSet::new();
        for (index, defer) in self.defers.iter().enumerate() {
            if let Err(error) = defer.validate() {
                let mut diagnostic =
                    AuthoringDiagnostic::new("invalid_defer", format!("defers[{index}]"));
                diagnostic.reference = Some(error.to_string());
                diagnostics.push(diagnostic);
            }
            if !defer_ids.insert(&defer.id) {
                diagnostics.push(AuthoringDiagnostic::new(
                    "duplicate_defer_id",
                    format!("defers[{index}].id"),
                ));
            }
        }
        let mut handler_names = BTreeSet::new();
        for (index, handler) in self.handlers.iter().enumerate() {
            let path = format!("handlers[{index}]");
            if let Err(error) = handler.validate() {
                let mut diagnostic = AuthoringDiagnostic::new("invalid_message_handler", path);
                diagnostic.reference = Some(error.to_string());
                diagnostics.push(diagnostic);
            }
            if !handler_names.insert(handler.name()) {
                diagnostics.push(AuthoringDiagnostic::new(
                    "duplicate_message_handler",
                    format!("handlers[{index}].name"),
                ));
            }
            if let MessageHandlerDefinition::Signal { name, node, .. } = handler
                && !self.nodes.iter().any(|candidate| {
                    candidate.id == *node && candidate.operation.eq_ignore_ascii_case("wait_event")
                })
            {
                let mut diagnostic = AuthoringDiagnostic::new(
                    "invalid_signal_handler_node",
                    format!("handlers[{index}].node"),
                );
                diagnostic.subject = Some(format!("{name}: {node}"));
                diagnostics.push(diagnostic);
            }
        }
        if self.handlers.len() > 256 {
            let mut diagnostic =
                AuthoringDiagnostic::new("message_handler_limit_exceeded", "handlers");
            diagnostic.reference = Some("Maximum supported handlers: 256.".into());
            diagnostic.actual = Some(self.handlers.len().to_string());
            diagnostics.push(diagnostic);
        }
        for (name, pin) in &self.tools {
            if pin.name != *name {
                let mut diagnostic =
                    AuthoringDiagnostic::new("invalid_tool_pin", format!("tools[{name}]"));
                diagnostic.reference = Some(format!("Tool map key: {name}."));
                diagnostic.actual = Some(pin.name.clone());
                diagnostics.push(diagnostic);
            }
        }
        for (name, profile) in &self.retry_profiles {
            if name.trim().is_empty() || profile.max_attempts == 0 {
                diagnostics.push(AuthoringDiagnostic::new(
                    "invalid_retry_profile",
                    format!("retryProfiles[{name}]"),
                ));
            }
            if profile
                .backoff_multiplier
                .is_some_and(|multiplier| !multiplier.is_finite() || multiplier < 1.0)
            {
                diagnostics.push(AuthoringDiagnostic::new(
                    "invalid_retry_profile",
                    format!("retryProfiles[{name}].backoffMultiplier"),
                ));
            }
        }
        if self.workflow.id.trim().is_empty() {
            diagnostics.push(AuthoringDiagnostic::new(
                "missing_workflow_id",
                "workflow.id",
            ));
        }
        if self
            .workflow
            .timeout_ms
            .is_some_and(|timeout_ms| timeout_ms == 0 || timeout_ms > MAX_TIMER_MS)
        {
            let mut diagnostic =
                AuthoringDiagnostic::new("invalid_workflow_timeout", "workflow.timeoutMs");
            diagnostic.reference = Some(format!("Supported range: 1..={MAX_TIMER_MS} ms."));
            diagnostic.actual = self.workflow.timeout_ms.map(|value| value.to_string());
            diagnostics.push(diagnostic);
        }
        if self.nodes.len() > limits.max_nodes {
            diagnostics.push(Self::limit_diagnostic(
                "too_many_nodes",
                &LimitViolation::new("too_many_nodes", self.nodes.len(), limits.max_nodes),
            ));
        }
        let mut node_ids = BTreeSet::new();
        for (index, node) in self.nodes.iter().enumerate() {
            self.validate_node(
                node,
                &format!("nodes[{index}]"),
                &mut node_ids,
                &mut diagnostics,
            );
        }
        for (index, node) in self.nodes.iter().enumerate() {
            self.validate_nested_steps(
                node,
                &format!("nodes[{index}]"),
                &node_ids,
                &mut diagnostics,
            );
        }
        for (index, node) in self.nodes.iter().enumerate() {
            Self::validate_export(
                &node.input,
                &node_ids,
                &format!("nodes[{index}].input"),
                &mut diagnostics,
            );
        }
        Self::validate_edges(
            &self.edges,
            &node_ids,
            self.edges_exhaustive,
            &self.nodes,
            limits.max_edges,
            &mut diagnostics,
        );
        Self::validate_http_routing_lints(
            &self.nodes,
            &self.edges,
            &self.workflow,
            &mut diagnostics,
        );
        if self.workflow.entry.is_empty() {
            diagnostics.push(AuthoringDiagnostic::new("missing_entry", "workflow.entry"));
        }
        for (index, entry) in self.workflow.entry.iter().enumerate() {
            if !node_ids.contains(entry) {
                let mut diagnostic =
                    AuthoringDiagnostic::new("unknown_entry", format!("workflow.entry[{index}]"));
                diagnostic.subject = Some(entry.clone());
                diagnostics.push(diagnostic);
            }
        }
        if let Some(placement) = &self.workflow.placement
            && let Err(error) = placement.validate()
        {
            let mut diagnostic =
                AuthoringDiagnostic::new("invalid_worker_selector", "workflow.placement");
            diagnostic.reference = Some(error.to_string());
            diagnostics.push(diagnostic);
        }
        if let Some(queue) = &self.workflow.queue
            && queue.trim().is_empty()
        {
            diagnostics.push(AuthoringDiagnostic::new(
                "invalid_named_queue",
                "workflow.queue",
            ));
        }
        if let Some(consts) = &self.consts {
            let mut names = BTreeSet::new();
            for (index, entry) in consts.iter().enumerate() {
                if entry.len() != 1 {
                    let mut diagnostic =
                        AuthoringDiagnostic::new("invalid_const", format!("consts[{index}]"));
                    diagnostic.reference =
                        Some("Each const entry must have exactly one key.".into());
                    diagnostic.actual = Some(entry.len().to_string());
                    diagnostics.push(diagnostic);
                }
                if let Some(name) = entry.keys().next()
                    && !names.insert(name.clone())
                {
                    let mut diagnostic =
                        AuthoringDiagnostic::new("duplicate_const", format!("consts[{index}]"));
                    diagnostic.subject = Some(name.clone());
                    diagnostics.push(diagnostic);
                }
            }
        }
        Self::validate_lets(&self.lets, &mut diagnostics);
        for (index, include) in self.includes.iter().enumerate() {
            if include.reference.trim().is_empty() || include.bring.is_empty() {
                diagnostics.push(AuthoringDiagnostic::new(
                    "invalid_include",
                    format!("includes[{index}]"),
                ));
            }
            let mut sections = BTreeSet::new();
            for section in &include.bring {
                if !sections.insert(*section) {
                    diagnostics.push(AuthoringDiagnostic::new(
                        "duplicate_include_section",
                        format!("includes[{index}].bring"),
                    ));
                }
            }
        }
        diagnostics.extend(self.validate_guardrails());
        assign_rule_severity(self, &mut diagnostics);
        diagnostics.retain(|diagnostic| !is_suppressed(self, diagnostic));
        diagnostics
            .sort_by(|left, right| left.path.cmp(&right.path).then(left.code.cmp(&right.code)));
        diagnostics.truncate(limits.max_diagnostics);
        diagnostics
    }

    fn validate_node(
        &self,
        node: &AuthoringNode,
        path: &str,
        node_ids: &mut BTreeSet<String>,
        diagnostics: &mut Vec<AuthoringDiagnostic>,
    ) {
        if node.id.trim().is_empty() {
            diagnostics.push(AuthoringDiagnostic::new(
                "missing_node_id",
                format!("{path}.id"),
            ));
        } else if !node_ids.insert(node.id.clone()) {
            let mut diagnostic =
                AuthoringDiagnostic::new("duplicate_node_id", format!("{path}.id"));
            diagnostic.subject = Some(node.id.clone());
            diagnostics.push(diagnostic);
        }
        if node.operation.trim().is_empty() {
            diagnostics.push(AuthoringDiagnostic::new(
                "missing_operation",
                format!("{path}.operation"),
            ));
        }
        if let Some(selection) = &node.retry
            && !self.retry_profiles.contains_key(selection.profile.trim())
        {
            let mut diagnostic =
                AuthoringDiagnostic::new("unknown_retry_profile", format!("{path}.retry.profile"));
            diagnostic.subject = Some(selection.profile.clone());
            diagnostics.push(diagnostic);
        }
        if let Some(placement) = &node.placement
            && let Err(error) = placement.validate()
        {
            let mut diagnostic =
                AuthoringDiagnostic::new("invalid_worker_selector", format!("{path}.placement"));
            diagnostic.reference = Some(error.to_string());
            diagnostics.push(diagnostic);
        }
        if let Some(dispatch) = &node.dispatch
            && let Err(error) = dispatch.validate()
        {
            let mut diagnostic =
                AuthoringDiagnostic::new("invalid_node_dispatch", format!("{path}.dispatch"));
            diagnostic.reference = Some(error.to_string());
            diagnostics.push(diagnostic);
        }
        if let Some(compensation) = &node.compensate_with
            && compensation.trim().is_empty()
        {
            diagnostics.push(AuthoringDiagnostic::new(
                "invalid_compensation",
                format!("{path}.compensateWith"),
            ));
        }
    }

    fn validate_event_catalog(&self, diagnostics: &mut Vec<AuthoringDiagnostic>) {
        if let Some(catalog) = &self.event_catalog
            && let Err(error) = catalog.validate()
        {
            let mut diagnostic = AuthoringDiagnostic::new(error.code(), "eventCatalog");
            diagnostic.reference = Some(error.to_string());
            diagnostics.push(diagnostic);
        } else if self.event_catalog.is_some() {
            match AuthoringConverter::convert(self) {
                Ok(converted) => {
                    if let Some(snapshot) = &converted.event_catalog {
                        for issue in snapshot.catalog.validate_document_bindings(&converted) {
                            let mut diagnostic = AuthoringDiagnostic::new(issue.code, issue.path);
                            diagnostic.reference = Some(issue.message);
                            diagnostics.push(diagnostic);
                        }
                    }
                }
                Err(conversion_diagnostics) => diagnostics.extend(conversion_diagnostics),
            }
        } else {
            match AuthoringConverter::convert(self) {
                Ok(converted) => {
                    for (path, name) in EventCatalog::document_event_bindings(&converted) {
                        if !name.starts_with("node.") && !name.starts_with("__flektor_") {
                            let mut diagnostic =
                                AuthoringDiagnostic::new("missing_event_catalog", path);
                            diagnostic.subject = Some(name);
                            diagnostics.push(diagnostic);
                        }
                    }
                }
                Err(conversion_diagnostics) => diagnostics.extend(conversion_diagnostics),
            }
        }
    }

    fn validate_invocation_triggers(&self, diagnostics: &mut Vec<AuthoringDiagnostic>) {
        for (index, trigger) in self.workflow.invocation_triggers.iter().enumerate() {
            if let Err(error) = trigger.validate() {
                let mut diagnostic = AuthoringDiagnostic::new(
                    "invalid_document",
                    format!("workflow.invocationTriggers[{index}]"),
                );
                diagnostic.reference = Some(error.to_string());
                diagnostics.push(diagnostic);
            }
        }
    }

    fn validate_defer_fan_out(&self, diagnostics: &mut Vec<AuthoringDiagnostic>) {
        if let Some(max_fan_out) = self.workflow.max_fan_out
            && (max_fan_out == 0 || max_fan_out > DEFAULT_MAX_DEFER_FAN_OUT)
        {
            let mut diagnostic =
                AuthoringDiagnostic::new("invalid_defer_fan_out", "workflow.maxFanOut");
            diagnostic.reference = Some(format!(
                "Supported range: 1..={}",
                DEFAULT_MAX_DEFER_FAN_OUT
            ));
            diagnostic.actual = Some(max_fan_out.to_string());
            diagnostics.push(diagnostic);
        }
        if self.defers.len()
            > self
                .workflow
                .max_fan_out
                .unwrap_or(DEFAULT_MAX_DEFER_FAN_OUT) as usize
        {
            diagnostics.push(AuthoringDiagnostic::new(
                "defer_fan_out_limit_exceeded",
                "defers",
            ));
        }
    }

    #[expect(
        clippy::expect_used,
        reason = "The function's established invariants are: single let entry."
    )]
    fn validate_lets(lets: &[BTreeMap<String, Value>], diagnostics: &mut Vec<AuthoringDiagnostic>) {
        let mut declared = BTreeSet::new();
        for (index, entry) in lets.iter().enumerate() {
            let path = format!("lets[{index}]");
            if entry.len() != 1 {
                diagnostics.push(AuthoringDiagnostic::new("invalid_let", &path));
                continue;
            }
            let (name, value) = entry.iter().next().expect("single let entry");
            if name.trim().is_empty() {
                diagnostics.push(AuthoringDiagnostic::new("invalid_let", &path));
            }
            if !declared.insert(name.clone()) {
                diagnostics.push(AuthoringDiagnostic::new(
                    "duplicate_let",
                    format!("{path}.{name}"),
                ));
            }
            let mut references = Vec::new();
            collect_let_references(value, &mut references);
            for referenced in references {
                if !declared.contains(&referenced) {
                    let code = if lets[index + 1..]
                        .iter()
                        .any(|future| future.len() == 1 && future.contains_key(&referenced))
                    {
                        "let_forward_reference"
                    } else {
                        "unknown_let"
                    };
                    diagnostics.push(AuthoringDiagnostic::new(code, format!("{path}.{name}")));
                }
            }
        }
    }

    fn validate_export(
        input: &Value,
        node_ids: &BTreeSet<String>,
        path: &str,
        diagnostics: &mut Vec<AuthoringDiagnostic>,
    ) {
        let Some(export) = input.get("export").and_then(Value::as_object) else {
            return;
        };
        let default_source = export
            .get("from")
            .and_then(Value::as_str)
            .unwrap_or("local");
        if !matches!(default_source, "local" | "event" | "mixed") {
            diagnostics.push(AuthoringDiagnostic::new(
                "invalid_export",
                format!("{path}.export.from"),
            ));
        }
        let Some(entries) = export.get("nodes").and_then(Value::as_array) else {
            diagnostics.push(AuthoringDiagnostic::new(
                "invalid_export",
                format!("{path}.export.nodes"),
            ));
            return;
        };
        for (index, entry) in entries.iter().enumerate() {
            let (id, source) = match entry {
                Value::String(id) => (Some(id.as_str()), default_source),
                Value::Object(entry) => (
                    entry.get("id").and_then(Value::as_str),
                    entry
                        .get("from")
                        .and_then(Value::as_str)
                        .unwrap_or(default_source),
                ),
                _ => (None, default_source),
            };
            let Some(id) = id.filter(|id| !id.trim().is_empty()) else {
                diagnostics.push(AuthoringDiagnostic::new(
                    "invalid_export",
                    format!("{path}.export.nodes[{index}]"),
                ));
                continue;
            };
            if !matches!(source, "local" | "event") {
                diagnostics.push(AuthoringDiagnostic::new(
                    "invalid_export",
                    format!("{path}.export.nodes[{index}].from"),
                ));
            }
            if !node_ids.contains(id) {
                let mut diagnostic = AuthoringDiagnostic::new(
                    "unknown_export_node",
                    format!("{path}.export.nodes[{index}].id"),
                );
                diagnostic.subject = Some(id.to_owned());
                diagnostics.push(diagnostic);
            }
        }
    }

    pub(super) fn canonical_json(value: Value) -> Value {
        // serde_json preserves map insertion order here; sorting recursively
        // makes the byte representation independent of caller insertion order.
        match value {
            Value::Array(values) => {
                Value::Array(values.into_iter().map(Self::canonical_json).collect())
            }
            Value::Object(values) => Value::Object(
                values
                    .into_iter()
                    .map(|(key, value)| (key, Self::canonical_json(value)))
                    .collect::<BTreeMap<_, _>>()
                    .into_iter()
                    .collect(),
            ),
            value => value,
        }
    }

    pub(super) fn validate_edges(
        edges: &[Edge],
        node_ids: &BTreeSet<String>,
        edges_exhaustive: Option<bool>,
        nodes: &[AuthoringNode],
        max_edges: usize,
        diagnostics: &mut Vec<AuthoringDiagnostic>,
    ) {
        let mut seen = BTreeSet::new();
        let mut defaults_by_failed_source = BTreeMap::<String, usize>::new();
        let mut filtered_failed_sources = BTreeSet::new();
        for edge in edges.iter().filter(|edge| edge.error.is_some()) {
            let mut sources = Vec::new();
            collect_routing_leaves(&edge.from, edge.on, None, &mut sources);
            filtered_failed_sources.extend(
                sources
                    .into_iter()
                    .filter(|(_, outcome, _)| *outcome == EdgeOutcome::Failed)
                    .map(|(source, _, _)| source),
            );
        }
        let mut expanded_edges = 0usize;
        for (index, edge) in edges.iter().enumerate() {
            let path = format!("edges[{index}]");
            Self::validate_endpoint(&edge.from, &format!("{path}.from"), node_ids, diagnostics);
            Self::validate_endpoint(&edge.to, &format!("{path}.to"), node_ids, diagnostics);
            Self::validate_when(edge.when.as_ref(), &format!("{path}.when"), diagnostics);
            Self::validate_endpoint_when(&edge.from, &format!("{path}.from"), diagnostics);
            Self::validate_endpoint_when(&edge.to, &format!("{path}.to"), diagnostics);
            Self::validate_weighted_endpoint(
                &edge.from,
                &format!("{path}.from"),
                false,
                diagnostics,
            );
            Self::validate_weighted_endpoint(&edge.to, &format!("{path}.to"), true, diagnostics);
            if let Some(filter) = &edge.error {
                Self::validate_edge_error_filter(filter, &path, edge.on, diagnostics);
            }

            let mut sources = Vec::new();
            collect_routing_leaves(&edge.from, edge.on, None, &mut sources);
            for (source, outcome, _) in sources {
                if outcome != EdgeOutcome::Failed
                    || edge.error.is_some()
                    || !filtered_failed_sources.contains(&source)
                {
                    continue;
                }
                if defaults_by_failed_source.insert(source, index).is_some() {
                    diagnostics.push(AuthoringDiagnostic::new(
                        "duplicate_failure_edge_default",
                        format!("{path}.error"),
                    ));
                }
            }

            // Bound the logical cross-product before constructing any expanded
            // graph, so adversarial endpoint groups cannot force large allocs.
            expanded_edges = expanded_edges
                .saturating_add(edge.from.leaf_count().saturating_mul(edge.to.leaf_count()));
            if let Ok(value) = serde_json::to_value(edge) {
                let canonical = Self::canonical_json(value).to_string();
                if !seen.insert(canonical) {
                    diagnostics.push(AuthoringDiagnostic::new("duplicate_edge", path.clone()));
                }
            }
            Self::validate_exclusive_menu(&edge.to, edge.on, &path, diagnostics);
        }
        if expanded_edges > max_edges {
            diagnostics.push(Self::limit_diagnostic(
                "too_many_edges",
                &LimitViolation::new("too_many_edges", expanded_edges, max_edges),
            ));
        }

        for node in nodes {
            let is_http_envelope = node.operation.to_ascii_uppercase().contains("HTTP")
                && node
                    .input
                    .get("response")
                    .and_then(Value::as_object)
                    .and_then(|response| response.get("mode"))
                    .and_then(Value::as_str)
                    == Some("envelope");
            if !is_http_envelope || edges_exhaustive == Some(false) {
                continue;
            }
            let producer_edges = edges
                .iter()
                .filter(|edge| endpoint_contains_node(&edge.from, &node.id))
                .collect::<Vec<_>>();
            let failed_covered = producer_edges.iter().any(|edge| {
                edge_covers_outcome(&edge.from, &node.id, edge.on, EdgeOutcome::Failed)
            });
            let residual_errors_covered = producer_edges.iter().any(|edge| {
                edge_covers_outcome(&edge.from, &node.id, edge.on, EdgeOutcome::Succeeded)
                    && (edge.when.as_ref().is_none_or(when_covers_error_status)
                        || endpoint_when_covers_error_status(&edge.from)
                        || endpoint_when_covers_error_status(&edge.to))
            });
            if !failed_covered || !residual_errors_covered {
                diagnostics.push(AuthoringDiagnostic::new(
                    "http_edges_incomplete",
                    format!("nodes[{}].operation", node.id),
                ));
            }
        }
    }

    fn validate_edge_error_filter(
        filter: &EdgeErrorFilter,
        edge_path: &str,
        outcome: Option<EdgeOutcome>,
        diagnostics: &mut Vec<AuthoringDiagnostic>,
    ) {
        let path = format!("{edge_path}.error");
        if outcome != Some(EdgeOutcome::Failed) {
            diagnostics.push(AuthoringDiagnostic::new(
                "error_filter_on_non_failure_edge",
                path,
            ));
            return;
        }
        let has_value = filter
            .http_statuses
            .as_ref()
            .is_some_and(|values| !values.is_empty())
            || filter
                .error_codes
                .as_ref()
                .is_some_and(|values| !values.is_empty())
            || filter
                .transport_kinds
                .as_ref()
                .is_some_and(|values| !values.is_empty())
            || filter
                .domain_codes
                .as_ref()
                .is_some_and(|values| !values.is_empty());
        let has_blank_string = filter
            .error_codes
            .iter()
            .chain(filter.transport_kinds.iter())
            .chain(filter.domain_codes.iter())
            .flatten()
            .any(|value| value.trim().is_empty());
        if !has_value || has_blank_string {
            diagnostics.push(AuthoringDiagnostic::new(
                "invalid_error_filter",
                format!("{edge_path}.error"),
            ));
        }
    }

    pub(super) fn json_depth(value: &Value) -> usize {
        match value {
            Value::Array(values) => 1 + values.iter().map(Self::json_depth).max().unwrap_or(0),
            Value::Object(values) => 1 + values.values().map(Self::json_depth).max().unwrap_or(0),
            Value::Null | Value::Bool(_) | Value::Number(_) | Value::String(_) => 1,
        }
    }

    pub(super) fn limit_diagnostic(code: &str, violation: &LimitViolation) -> AuthoringDiagnostic {
        let mut diagnostic = AuthoringDiagnostic::new(code, "$");
        diagnostic.actual = Some(violation.measured.to_string());
        diagnostic.reference = Some(format!("Maximum supported value: {}.", violation.maximum));
        diagnostic
    }
}
