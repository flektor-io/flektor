//! Validation of workflow metric descriptors and their expression sources.

use std::collections::HashSet;

use serde_json::Value;

use crate::contracts::telemetry::{CustomMetric, valid_metric_name};
use crate::domain::error::IssueCollector;
use crate::domain::workflow::WorkflowDocument;
use crate::expressions::{AtReference, Expr, ReferenceKind};

pub(super) fn validate_metrics(
    out: &mut IssueCollector,
    document: &WorkflowDocument,
    names: &HashSet<&str>,
) {
    let sensitive = &document.workflow.sensitive_data;
    if let Some(policy) = &document.workflow.metrics_policy {
        for (name, metric) in &policy.metrics {
            validate_metric(
                out,
                metric,
                &format!("workflow.metricsPolicy.metrics.{name}"),
                name,
                sensitive,
                names,
            );
        }
    }
    let mut labels = HashSet::new();
    for (index, node) in document.nodes.iter().enumerate() {
        let Some(policy) = &node.metrics else {
            continue;
        };
        let path = format!("nodes[{index}].metrics");
        if let Some(label) = &policy.label {
            if !valid_metric_name(label) || label == "other" {
                out.error(
                    format!("{path}.label"),
                    "METRICS_NODE_LABEL_INVALID",
                    "Node metric alias is invalid",
                );
            }
            labels.insert(label);
        } else if !policy.metrics.is_empty() || !policy.uses.is_empty() {
            out.error(
                format!("{path}.label"),
                "METRICS_NODE_LABEL_INVALID",
                "Custom node metrics require an author-declared alias",
            );
        }
        let mut uses = HashSet::new();
        for name in &policy.uses {
            if !uses.insert(name)
                || !document
                    .workflow
                    .metrics_policy
                    .as_ref()
                    .is_some_and(|workflow| workflow.metrics.contains_key(name))
            {
                out.error(
                    format!("{path}.use"),
                    "METRICS_NAME_INVALID",
                    "Metric selection is duplicate or undeclared",
                );
            }
            if policy.metrics.contains_key(name) {
                out.error(
                    format!("{path}.use"),
                    "METRICS_DESCRIPTOR_CONFLICT",
                    "Node and workflow metrics share a name",
                );
            }
        }
        for (name, metric) in &policy.metrics {
            validate_metric(
                out,
                metric,
                &format!("{path}.metrics.{name}"),
                name,
                sensitive,
                names,
            );
        }
    }
}

fn validate_metric(
    out: &mut IssueCollector,
    metric: &CustomMetric,
    path: &str,
    name: &str,
    sensitive: &[String],
    names: &HashSet<&str>,
) {
    if !valid_metric_name(name) || !metric.valid() {
        out.error(
            path,
            "METRICS_DESCRIPTOR_INVALID",
            "Metric descriptor or dimension bounds are invalid",
        );
    }
    if let Some(value) = &metric.value {
        validate_source(out, value, &format!("{path}.value"), sensitive, names);
    }
    for (key, dimension) in &metric.dimensions {
        validate_source(
            out,
            &dimension.from,
            &format!("{path}.dimensions.{key}.from"),
            sensitive,
            names,
        );
    }
}

fn validate_source(
    out: &mut IssueCollector,
    value: &Value,
    path: &str,
    sensitive: &[String],
    names: &HashSet<&str>,
) {
    if !source_allowed(value, sensitive, names) {
        out.error(
            path,
            "METRICS_SOURCE_FORBIDDEN",
            "Metric source references unavailable or sensitive data",
        );
    } else if Expr::compile(value).is_err() {
        out.error(
            path,
            "METRICS_SOURCE_INVALID",
            "Metric source is not a valid bounded expression",
        );
    }
}

fn source_allowed(value: &Value, sensitive: &[String], names: &HashSet<&str>) -> bool {
    match value {
        Value::String(text) if text.trim().starts_with('@') => {
            let Ok(reference) = AtReference::parse(text.trim()) else {
                return false;
            };
            let allowed = match reference.kind {
                ReferenceKind::Event | ReferenceKind::Context | ReferenceKind::Item => true,
                ReferenceKind::NodeOutput => {
                    reference.node.is_some_and(|node| names.contains(node))
                }
                ReferenceKind::Execution => matches!(
                    reference
                        .json_path
                        .as_deref()
                        .and_then(|path| path.strip_prefix("$.")),
                    Some(
                        "version"
                            | "namespace"
                            | "environment"
                            | "startedAt"
                            | "started_at"
                            | "attempt"
                            | "cacheGeneration"
                            | "cache_generation"
                    )
                ),
                _ => false,
            };
            let path = text
                .trim()
                .trim_start_matches('@')
                .to_ascii_lowercase()
                .replace('[', ".")
                .replace(']', "");
            let parts = path
                .split('.')
                .filter(|part| !part.bytes().all(|byte| byte.is_ascii_digit()))
                .collect::<Vec<_>>();
            let data_start = match parts.first().copied() {
                Some("node") => 3,
                _ => 1,
            };
            let data = parts.get(data_start..).unwrap_or_default();
            allowed
                && !sensitive.iter().any(|s| {
                    let sensitive = s
                        .trim()
                        .trim_start_matches('$')
                        .trim_start_matches('.')
                        .trim_start_matches('@')
                        .to_ascii_lowercase()
                        .replace('[', ".")
                        .replace(']', "");
                    let sensitive = sensitive
                        .split('.')
                        .filter(|part| {
                            !part.is_empty() && !part.bytes().all(|byte| byte.is_ascii_digit())
                        })
                        .collect::<Vec<_>>();
                    if sensitive.is_empty() {
                        return false;
                    }
                    // A source that reads an ancestor can expose the sensitive value as well.
                    if data.is_empty() {
                        return true;
                    }
                    parts
                        .windows(sensitive.len())
                        .any(|window| window == sensitive)
                        || sensitive.windows(data.len()).any(|window| window == data)
                        || data.iter().enumerate().any(|(index, _)| {
                            let suffix = &data[index..];
                            sensitive.starts_with(suffix)
                        })
                })
        }
        Value::Array(values) => values.iter().all(|v| source_allowed(v, sensitive, names)),
        Value::Object(map) => {
            !map.contains_key("$call") && map.values().all(|v| source_allowed(v, sensitive, names))
        }
        _ => true,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use serde_json::json;

    use super::source_allowed;

    #[test]
    fn sources_exclude_secrets_identifiers_and_sensitive_ancestors() {
        let names = HashSet::from(["charge"]);
        let sensitive = vec!["event.payload.token".into()];
        for source in [
            json!("@secret.KEY"),
            json!({"$call": ["x"]}),
            json!("@event.payload"),
            json!("@event.payload.token"),
            json!("@event"),
            json!("@execution.id"),
            json!("@node.missing.output.x"),
        ] {
            assert!(!source_allowed(&source, &sensitive, &names));
        }
        assert!(source_allowed(
            &json!("@node.charge.output.status"),
            &sensitive,
            &names
        ));
        assert!(!source_allowed(
            &json!("@event.customer[0].ssn"),
            &["customer.ssn".into()],
            &names
        ));
        assert!(source_allowed(
            &json!("@event.payload.amount"),
            &sensitive,
            &names
        ));
    }
}
