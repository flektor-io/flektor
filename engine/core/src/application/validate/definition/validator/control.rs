//! Validation helpers for control-flow node shapes and nested limits.

use crate::contracts::ports::{OperatorDescriptor, OperatorRegistry};
use crate::domain::error::IssueCollector;
use crate::domain::node::{ControlNode, NodeDefinition, Operation, RepeatPolicy, RetryPolicy};
use crate::domain::utils::MisspelledName;
use crate::expressions::{AtReference, ReferenceSet};
use crate::plan::control_flow::types::DEFAULT_CONCURRENCY;
use crate::validate::definition::{DefinitionValidator, retry_error_catalog};
use crate::validate::expressions::ExpressionSyntaxValidator;
use crate::validate::{expressions, walk};
use serde_json::Value;
use std::collections::BTreeSet;

impl<'a> DefinitionValidator<'a> {
    pub(super) fn check_node_kind(
        out: &mut IssueCollector,
        node: &NodeDefinition,
        path: &str,
        registry: &dyn OperatorRegistry,
    ) {
        let kind = node.execution_kind();
        if node.operation.is_control_node() || node.is_remote() || registry.contains_kind(&kind) {
            return;
        }
        let descriptors = registry.list_task_descriptors();
        let mut known = descriptors
            .iter()
            .map(|descriptor| descriptor.kind.as_str())
            .collect::<Vec<_>>();
        known.extend(ControlNode::ALL.map(ControlNode::kind));
        let hint = MisspelledName(node.operation.kind()).hint(known);
        let (code, message) = if let Some(extension_id) =
            OperatorDescriptor::extension_id_for_kind(&kind)
        {
            (
                "extension_not_installed",
                format!(
                    "operation \"{}\" requires extension \"{extension_id}\", which is not installed{hint}",
                    node.operation
                ),
            )
        } else {
            (
                "unknown_kind",
                format!("operation \"{}\" is not registered{hint}", node.operation),
            )
        };
        out.error(format!("{path}.operation"), code, message);
    }

    pub(super) fn check_retry_policy(out: &mut IssueCollector, path: &str, retries: &RetryPolicy) {
        if !(1..=10).contains(&retries.max_attempts) {
            out.error(
                format!("{path}.policies.retries.max_attempts"),
                "invalid_retry_policy",
                "policies.retries.max_attempts must be between 1 and 10",
            );
        }
        if retries.backoff_multiplier.is_some_and(|value| value < 1.0) {
            out.error(
                format!("{path}.policies.retries.backoff_multiplier"),
                "invalid_retry_policy",
                "policies.retries.backoff_multiplier must be >= 1",
            );
        }
        if let Some(entries) = &retries.non_retryable {
            let (codes, categories) = retry_error_catalog();
            for (index, entry) in entries.iter().enumerate() {
                let entry = entry.trim();
                let valid = entry
                    .strip_prefix("category:")
                    .map(|category| !category.is_empty() && categories.contains(category))
                    .unwrap_or_else(|| codes.contains(entry));
                if !valid {
                    out.error(
                        format!("{path}.policies.retries.non_retryable[{index}]"),
                        "invalid_retry_policy",
                        format!("unknown retry exclusion {entry:?}"),
                    );
                }
            }
        }
        if let Some(expression) = &retries.retry_if {
            let expression_path = format!("{path}.policies.retries.retry_if");
            if !AtReference::is_expression_object(expression) {
                out.error(
                    &expression_path,
                    "invalid_retry_policy",
                    format!("{expression_path} must be an expression object"),
                );
            } else if let Err((issue_path, message)) =
                ExpressionSyntaxValidator::validate_map(expression, &expression_path)
            {
                out.error(issue_path, "invalid_retry_policy", message);
            }
            if walk::contains_secret_reference(&Value::Object(expression.clone())) {
                out.error(
                    expression_path,
                    "invalid_retry_policy",
                    "retry_if cannot reference a secret",
                );
            }
        }
    }

    pub(super) fn check_repeat_policy(
        out: &mut IssueCollector,
        path: &str,
        node: &NodeDefinition,
        repeat: &RepeatPolicy,
    ) {
        let repeat_path = format!("{path}.policies.repeat");
        if let Err(message) = repeat.validate() {
            out.error(&repeat_path, "invalid_repeat_policy", message.to_string());
        }
        if node.operation == Operation::End {
            out.error(
                &repeat_path,
                "repeat_on_terminal_node",
                "repeat cannot be declared on an END node",
            );
        }
        let condition_path = format!("{repeat_path}.condition");
        if !AtReference::is_expression_object(&repeat.condition) {
            out.error(
                &condition_path,
                "invalid_expression",
                format!("{condition_path} must be an expression object"),
            );
        } else if let Err((issue_path, message)) =
            expressions::ExpressionSyntaxValidator::validate_map(&repeat.condition, &condition_path)
        {
            out.error(issue_path, "invalid_expression", message);
        }
        let raw = Value::Object(repeat.condition.clone());
        if walk::contains_secret_reference(&raw) {
            out.error(
                &condition_path,
                "invalid_secret_reference",
                format!("{condition_path} cannot reference a secret"),
            );
        }
        let mut references = ReferenceSet::default();
        references.collect_from_map(&repeat.condition);
        if !references.into_vec().into_iter().any(|reference| {
            reference == node.id || reference.starts_with(&format!("{}.", node.id))
        }) {
            out.warning(
                &condition_path,
                "repeat_condition_without_node_output",
                "repeat condition does not reference the node output",
            );
        }
    }

    pub(crate) fn collect_control_node_issues(
        out: &mut IssueCollector,
        node: &NodeDefinition,
        path: &str,
    ) {
        let input = &node.input;

        match node.operation {
            Operation::Lock => Self::collect_lock_issues(out, input, path),
            Operation::Signal => Self::collect_signal_issues(out, input, path),
            Operation::Promise => Self::collect_promise_issues(out, input, path),
            Operation::ForEach => Self::collect_for_each_issues(out, input, path),
            Operation::While => Self::collect_while_issues(out, input, path),
            Operation::Try => Self::collect_try_issues(out, input, path),
            Operation::ContinueAsNew => Self::collect_continue_as_new_issues(out, input, path),
            Operation::HumanTask => Self::collect_human_task_issues(out, input, path),
            Operation::WorkflowCall => Self::collect_workflow_call_issues(out, input, path),
            Operation::WaitEvent
            | Operation::End
            | Operation::Mapping
            | Operation::Delay
            | Operation::Set
            | Operation::State
            | Operation::Assert
            | Operation::Match
            | Operation::Batch
            | Operation::Patch
            | Operation::WaitCallback
            | Operation::PublishEvent
            | Operation::Stream
            | Operation::Custom(_) => {}
        }
    }

    fn collect_workflow_call_issues(
        out: &mut IssueCollector,
        input: &serde_json::Map<String, Value>,
        path: &str,
    ) {
        let input_path = format!("{path}.input");
        if input.get("detached").and_then(Value::as_bool) == Some(true)
            && input.get("async").and_then(Value::as_bool) != Some(true)
        {
            out.error(
                format!("{input_path}.detached"),
                "workflow_call_detached_requires_async",
                "WORKFLOW_CALL detached requires async: true",
            );
        }
        if input.get("version").is_some() && input.get("versionTag").is_some() {
            out.error(
                format!("{input_path}.version"),
                "invalid_workflow_call_selector",
                "WORKFLOW_CALL accepts version or versionTag, not both",
            );
        }
        let Some(weighted_pick) = input
            .get("version")
            .and_then(Value::as_object)
            .filter(|version| version.len() == 1)
            .and_then(|version| version.get("$weightedPick"))
            .and_then(Value::as_object)
        else {
            return;
        };
        let Some(choices) = weighted_pick.get("choices").and_then(Value::as_array) else {
            return;
        };
        let mut candidates = BTreeSet::new();
        for (index, choice) in choices.iter().enumerate() {
            let choice_path = format!("{input_path}.version.$weightedPick.choices[{index}][0]");
            let candidate = choice
                .as_array()
                .and_then(|pair| pair.first())
                .and_then(Value::as_str);
            let Some(candidate) = candidate.filter(|candidate| !candidate.trim().is_empty()) else {
                out.error(
                    choice_path,
                    "workflow_call_version_candidates_invalid",
                    "weighted version candidates must be non-empty string literals",
                );
                continue;
            };
            if !candidates.insert(candidate) {
                out.error(
                    choice_path,
                    "workflow_call_version_candidates_invalid",
                    "weighted version candidates must be distinct",
                );
            } else {
                out.warning(
                    choice_path,
                    "WORKFLOW_CALL_VERSION_UNKNOWN",
                    "the candidate version is checked against the workflow registry at registration",
                );
            }
        }
    }

    pub(super) fn collect_lock_issues(
        out: &mut IssueCollector,
        input: &serde_json::Map<String, Value>,
        path: &str,
    ) {
        Self::require_control_string(
            out,
            input,
            path,
            "key",
            "invalid_control_input",
            "lock.key must be a non-empty string",
        );
        let mode = input
            .get("mode")
            .and_then(Value::as_str)
            .unwrap_or("acquire");
        if !matches!(mode, "acquire" | "release") {
            out.error(
                format!("{path}.input.mode"),
                "invalid_control_input",
                "lock.mode must be acquire or release",
            );
        }
        Self::validate_positive_duration(out, input, path, "ttl");
        Self::validate_positive_duration(out, input, path, "wait");
    }

    pub(super) fn collect_signal_issues(
        out: &mut IssueCollector,
        input: &serde_json::Map<String, Value>,
        path: &str,
    ) {
        if input.get("target").and_then(Value::as_object).is_none() {
            out.error(
                format!("{path}.input.target"),
                "invalid_control_input",
                "signal.target must be an object",
            );
        }
        Self::require_control_string(
            out,
            input,
            path,
            "signal",
            "invalid_control_input",
            "signal.signal must be a non-empty string",
        );
        if input.get("payload").is_some_and(|value| !value.is_object()) {
            out.error(
                format!("{path}.input.payload"),
                "invalid_control_input",
                "signal.payload must be an object when present",
            );
        }
    }

    pub(super) fn collect_promise_issues(
        out: &mut IssueCollector,
        input: &serde_json::Map<String, Value>,
        path: &str,
    ) {
        Self::require_control_string(
            out,
            input,
            path,
            "mode",
            "invalid_control_input",
            "promise.mode must be create, await, or resolve",
        );
        let mode = input
            .get("mode")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if !matches!(mode, "create" | "await" | "resolve") {
            out.error(
                format!("{path}.input.mode"),
                "invalid_control_input",
                "promise.mode must be create, await, or resolve",
            );
        }
        if matches!(mode, "create" | "await") {
            Self::require_control_string(
                out,
                input,
                path,
                "name",
                "invalid_control_input",
                "promise.name must be a non-empty string",
            );
        }
        if let Some(combinator) = input.get("combinator") {
            if !matches!(combinator.as_str(), Some("all" | "any" | "race")) {
                out.error(
                    format!("{path}.input.combinator"),
                    "invalid_control_input",
                    "promise.combinator must be all, any, or race",
                );
            }
            Self::require_control_array(
                out,
                input,
                path,
                "of",
                "invalid_control_input",
                "promise.of must be a non-empty array when combinator is present",
            );
        }
    }

    pub(super) fn collect_for_each_issues(
        out: &mut IssueCollector,
        input: &serde_json::Map<String, Value>,
        path: &str,
    ) {
        let has_items = input.contains_key("items");
        let has_combinations = input.contains_key("combinations");
        if !has_items && !has_combinations {
            out.error(
                format!("{path}.input.items"),
                "invalid_control_input",
                "for_each.items is required",
            );
        }
        if has_items && has_combinations {
            out.error(
                format!("{path}.input.combinations"),
                "invalid_control_input",
                "for_each.items and for_each.combinations are mutually exclusive",
            );
        }
        if has_combinations {
            Self::validate_for_each_combinations(out, input, path);
        }
        if input.contains_key("as") {
            Self::require_control_string(
                out,
                input,
                path,
                "as",
                "invalid_control_input",
                "for_each.as must be a non-empty binding name",
            );
        }
        Self::require_control_array(
            out,
            input,
            path,
            "body",
            "invalid_control_input",
            "for_each.body must be a non-empty array",
        );
        let max = input
            .get("maxConcurrency")
            .map_or(DEFAULT_CONCURRENCY, |limit| limit.as_u64().unwrap_or(0));
        if !(1..=256).contains(&max) {
            out.error(
                format!("{path}.input.maxConcurrency"),
                "invalid_control_input",
                "for_each.maxConcurrency must be between 1 and 256",
            );
        }
        if let Some(on_error) = input.get("onError").and_then(Value::as_str)
            && !matches!(on_error, "fail_fast" | "collect")
        {
            out.error(
                format!("{path}.input.onError"),
                "invalid_control_input",
                "for_each.onError must be fail_fast or collect",
            );
        }
        Self::validate_for_each_aggregate(out, input, path);
        if let Some(body) = input.get("body").and_then(Value::as_array) {
            Self::validate_nested_for_each_limits(out, body, path, max.max(1));
        }
    }

    pub(super) fn collect_while_issues(
        out: &mut IssueCollector,
        input: &serde_json::Map<String, Value>,
        path: &str,
    ) {
        if input.get("condition").and_then(Value::as_object).is_none() {
            out.error(
                format!("{path}.input.condition"),
                "invalid_control_input",
                "while.condition must be an expression object",
            );
        }
        Self::require_control_array(
            out,
            input,
            path,
            "body",
            "invalid_control_input",
            "while.body must be a non-empty array",
        );
        let limit = input.get("limit").and_then(Value::as_u64).unwrap_or(0);
        if !(1..=10_000).contains(&limit) {
            out.error(
                format!("{path}.input.limit"),
                "invalid_control_input",
                "while.limit must be between 1 and 10000",
            );
        }
        if let Some(on_limit) = input.get("onLimit").and_then(Value::as_str)
            && !matches!(on_limit, "fail" | "complete" | "pause")
        {
            out.error(
                format!("{path}.input.onLimit"),
                "invalid_control_input",
                "while.onLimit must be fail, complete, or pause",
            );
        }
        if input
            .get("intervalMs")
            .is_some_and(|interval| interval.as_u64().is_none())
        {
            out.error(
                format!("{path}.input.intervalMs"),
                "invalid_control_input",
                "while.intervalMs must be a non-negative integer",
            );
        }
    }

    pub(super) fn validate_for_each_combinations(
        out: &mut IssueCollector,
        input: &serde_json::Map<String, Value>,
        path: &str,
    ) {
        let Some(combinations) = input.get("combinations").and_then(Value::as_object) else {
            out.error(
                format!("{path}.input.combinations"),
                "invalid_control_input",
                "for_each.combinations must be an object",
            );
            return;
        };
        let Some(mode) = combinations.get("mode").and_then(Value::as_str) else {
            out.error(
                format!("{path}.input.combinations.mode"),
                "invalid_control_input",
                "for_each.combinations.mode must be cartesian or list",
            );
            return;
        };
        match mode {
            "cartesian" => {
                if combinations.contains_key("input") {
                    out.error(
                        format!("{path}.input.combinations.input"),
                        "invalid_control_input",
                        "cartesian combinations cannot declare input",
                    );
                }
                let Some(dimensions) = combinations.get("dimensions").and_then(Value::as_array)
                else {
                    if Self::is_expression_value(combinations.get("dimensions")) {
                        return;
                    }
                    out.error(
                        format!("{path}.input.combinations.dimensions"),
                        "invalid_control_input",
                        "cartesian combinations require dimensions",
                    );
                    return;
                };
                if dimensions.len() < 2 {
                    out.error(
                        format!("{path}.input.combinations.dimensions"),
                        "invalid_control_input",
                        "cartesian combinations require at least two dimensions",
                    );
                }
                let mut product = 1_u64;
                for (index, dimension) in dimensions.iter().enumerate() {
                    let values = dimension.as_array().or_else(|| {
                        dimension
                            .as_object()
                            .and_then(|object| object.get("items"))
                            .and_then(Value::as_array)
                    });
                    if let Some(dimension_object) = dimension.as_object()
                        && let Some(binding) = dimension_object.get("as")
                        && binding.as_str().is_none_or(|value| value.trim().is_empty())
                    {
                        out.error(
                            format!("{path}.input.combinations.dimensions[{index}].as"),
                            "invalid_control_input",
                            "dimension as must be a non-empty string",
                        );
                    }
                    let Some(values) = values else {
                        continue;
                    };
                    product = product.saturating_mul(values.len() as u64);
                    if product > 256 {
                        out.error(
                            format!("{path}.input.combinations.dimensions[{index}]"),
                            "combination_overflow",
                            "for_each combinations must not exceed 256 branches",
                        );
                        break;
                    }
                }
            }
            "list" => {
                if combinations.contains_key("dimensions") {
                    out.error(
                        format!("{path}.input.combinations.dimensions"),
                        "invalid_control_input",
                        "list combinations cannot declare dimensions",
                    );
                }
                let Some(entries) = combinations.get("input").and_then(Value::as_array) else {
                    if Self::is_expression_value(combinations.get("input")) {
                        return;
                    }
                    out.error(
                        format!("{path}.input.combinations.input"),
                        "invalid_control_input",
                        "list combinations require input",
                    );
                    return;
                };
                if entries.len() > 256 {
                    out.error(
                        format!("{path}.input.combinations.input"),
                        "combination_overflow",
                        "for_each combinations must not exceed 256 branches",
                    );
                }
                for (index, entry) in entries.iter().enumerate() {
                    if !entry.is_array() {
                        out.error(
                            format!("{path}.input.combinations.input[{index}]"),
                            "invalid_control_input",
                            "list combination entries must be arrays",
                        );
                    }
                }
            }
            _ => out.error(
                format!("{path}.input.combinations.mode"),
                "invalid_control_input",
                "for_each.combinations.mode must be cartesian or list",
            ),
        }
    }

    pub(super) fn validate_for_each_aggregate(
        out: &mut IssueCollector,
        input: &serde_json::Map<String, Value>,
        path: &str,
    ) {
        let Some(aggregate) = input.get("aggregate") else {
            return;
        };
        let Some(aggregate) = aggregate.as_object() else {
            out.error(
                format!("{path}.input.aggregate"),
                "invalid_control_input",
                "for_each.aggregate must be an object",
            );
            return;
        };
        let mode = aggregate.get("mode").and_then(Value::as_str);
        if !matches!(mode, Some("concat" | "join" | "pick")) {
            out.error(
                format!("{path}.input.aggregate.mode"),
                "invalid_control_input",
                "for_each.aggregate.mode must be concat, join, or pick",
            );
        }
        if !matches!(
            aggregate.get("source").and_then(Value::as_str),
            Some("results" | "failed")
        ) {
            out.error(
                format!("{path}.input.aggregate.source"),
                "invalid_control_input",
                "for_each.aggregate.source must be results or failed",
            );
        }
        if let Some(index) = aggregate.get("index") {
            if index.as_u64().is_none() {
                out.error(
                    format!("{path}.input.aggregate.index"),
                    "invalid_control_input",
                    "for_each.aggregate.index must be a non-negative integer",
                );
            }
            if !matches!(mode, Some("pick")) {
                out.error(
                    format!("{path}.input.aggregate.index"),
                    "invalid_control_input",
                    "for_each.aggregate.index is only valid for pick",
                );
            }
        }
    }

    pub(super) fn is_expression_value(value: Option<&Value>) -> bool {
        match value {
            Some(Value::String(value)) => value.trim_start().starts_with('@'),
            Some(Value::Object(value)) => {
                value.keys().next().is_some_and(|key| key.starts_with('$'))
            }
            _ => false,
        }
    }

    pub(super) fn collect_try_issues(
        out: &mut IssueCollector,
        input: &serde_json::Map<String, Value>,
        path: &str,
    ) {
        Self::require_control_array(
            out,
            input,
            path,
            "body",
            "invalid_control_input",
            "try.body must be a non-empty array",
        );
        if let Some(compensate) = input.get("compensate")
            && !compensate.is_array()
        {
            out.error(
                format!("{path}.input.compensate"),
                "invalid_control_input",
                "try.compensate must be an array when present",
            );
        }
        if let Some(finally) = input.get("finally")
            && !finally.is_array()
        {
            out.error(
                format!("{path}.input.finally"),
                "invalid_control_input",
                "try.finally must be an array when present",
            );
        }
    }

    pub(super) fn collect_continue_as_new_issues(
        out: &mut IssueCollector,
        input: &serde_json::Map<String, Value>,
        path: &str,
    ) {
        if input.get("event").and_then(Value::as_object).is_none() {
            out.error(
                format!("{path}.input.event"),
                "invalid_control_input",
                "continue_as_new.event must be an object",
            );
        }
        let Some(carry_state) = input.get("carryState").and_then(Value::as_array) else {
            out.error(
                format!("{path}.input.carryState"),
                "invalid_control_input",
                "continue_as_new.carryState must be an explicit array",
            );
            return;
        };
        let mut seen = BTreeSet::new();
        for (index, key) in carry_state.iter().enumerate() {
            if key.as_str().is_none_or(|value| value.trim().is_empty())
                || !seen.insert(key.as_str().unwrap_or_default())
            {
                out.error(
                    format!("{path}.input.carryState[{index}]"),
                    "invalid_control_input",
                    "continue_as_new.carryState entries must be unique non-empty strings",
                );
            }
        }
    }

    pub(crate) fn collect_human_task_issues(
        out: &mut IssueCollector,
        input: &serde_json::Map<String, Value>,
        path: &str,
    ) {
        Self::require_control_string(
            out,
            input,
            path,
            "taskId",
            "invalid_control_input",
            "human_task.taskId must be a non-empty string",
        );
        Self::require_control_string(
            out,
            input,
            path,
            "title",
            "invalid_control_input",
            "human_task.title must be a non-empty string",
        );
        if input
            .get("taskId")
            .and_then(Value::as_str)
            .is_some_and(|task_id| task_id.trim_start().starts_with('@'))
        {
            out.error(
                format!("{path}.input.taskId"),
                "invalid_human_task_id",
                "human_task.taskId must be a literal and cannot reference the run",
            );
        }
        let mode = input.get("mode").and_then(Value::as_str).unwrap_or("pre");
        if !matches!(mode, "pre" | "post") {
            out.error(
                format!("{path}.input.mode"),
                "invalid_human_task_mode",
                "human_task.mode must be pre or post",
            );
        }
        match input.get("step") {
            None => {
                if mode == "post" {
                    out.error(
                        format!("{path}.input.step"),
                        "missing_post_gate_step",
                        "post human tasks require step.node_id",
                    );
                }
            }
            Some(Value::Object(step)) => {
                if mode == "pre" {
                    out.error(
                        format!("{path}.input.step"),
                        "invalid_post_gate_step",
                        "pre human tasks cannot declare step",
                    );
                }
                Self::require_control_string(
                    out,
                    step,
                    &format!("{path}.input"),
                    "node_id",
                    "invalid_post_gate_step",
                    "human_task.step.node_id must be a non-empty string",
                );
            }
            Some(_) => out.error(
                format!("{path}.input.step"),
                "invalid_post_gate_step",
                "human_task.step must be an object",
            ),
        }
        let on_reject = input
            .get("on_reject")
            .and_then(Value::as_str)
            .unwrap_or("compensate");
        if !matches!(on_reject, "compensate" | "skip") {
            out.error(
                format!("{path}.input.on_reject"),
                "invalid_post_gate_policy",
                "human_task.on_reject must be compensate or skip",
            );
        }
        match input.get("form") {
            None => {}
            Some(Value::Array(fields)) => {
                let mut seen = BTreeSet::new();
                for (index, field) in fields.iter().enumerate() {
                    let Some(name) = field.get("name").and_then(Value::as_str) else {
                        out.error(
                            format!("{path}.input.form[{index}].name"),
                            "invalid_human_task_form",
                            "human_task form fields require a name",
                        );
                        continue;
                    };
                    if !seen.insert(name) {
                        out.error(
                            format!("{path}.input.form[{index}].name"),
                            "invalid_human_task_form",
                            format!("human_task form declares the field {name:?} twice"),
                        );
                    }
                }
            }
            Some(_) => out.error(
                format!("{path}.input.form"),
                "invalid_human_task_form",
                "human_task.form must be an array of scalar fields",
            ),
        }
    }

    pub(super) fn require_control_string(
        out: &mut IssueCollector,
        input: &serde_json::Map<String, Value>,
        path: &str,
        key: &str,
        code: &str,
        message: &str,
    ) {
        if input
            .get(key)
            .and_then(Value::as_str)
            .is_none_or(|value| value.trim().is_empty())
        {
            out.error(format!("{path}.input.{key}"), code, message);
        }
    }

    pub(super) fn require_control_array(
        out: &mut IssueCollector,
        input: &serde_json::Map<String, Value>,
        path: &str,
        key: &str,
        code: &str,
        message: &str,
    ) {
        if input
            .get(key)
            .and_then(Value::as_array)
            .is_none_or(Vec::is_empty)
        {
            out.error(format!("{path}.input.{key}"), code, message);
        }
    }

    pub(crate) fn validate_positive_duration(
        out: &mut IssueCollector,
        input: &serde_json::Map<String, Value>,
        path: &str,
        key: &str,
    ) {
        if let Some(value) = input.get(key)
            && value.as_u64().is_none()
            && value.as_str().is_none_or(|raw| raw.trim().is_empty())
        {
            out.error(
                format!("{path}.input.{key}"),
                "invalid_control_input",
                format!("{key} must be a positive duration"),
            );
        }
    }

    pub(crate) fn validate_nested_for_each_limits(
        out: &mut IssueCollector,
        body: &[Value],
        path: &str,
        parent_limit: u64,
    ) {
        for (index, child) in body.iter().enumerate() {
            let Some(child) = child.as_object() else {
                continue;
            };
            if child.get("operation").and_then(Value::as_str) != Some("for_each") {
                continue;
            }
            let child_limit = child
                .get("input")
                .and_then(Value::as_object)
                .and_then(|input| input.get("maxConcurrency"))
                .map_or(DEFAULT_CONCURRENCY, |limit| limit.as_u64().unwrap_or(0));
            if child_limit == 0 || parent_limit.saturating_mul(child_limit) > 256 {
                out.error(
                    format!("{path}.input.body[{index}].input.maxConcurrency"),
                    "nested_for_each_limit_exceeded",
                    "the product of nested for_each concurrency limits must not exceed 256",
                );
                continue;
            }
            if let Some(nested_body) = child
                .get("input")
                .and_then(Value::as_object)
                .and_then(|input| input.get("body"))
                .and_then(Value::as_array)
            {
                Self::validate_nested_for_each_limits(
                    out,
                    nested_body,
                    &format!("{path}.input.body[{index}]"),
                    parent_limit.saturating_mul(child_limit),
                );
            }
        }
    }
}
