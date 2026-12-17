use crate::model::{PlaygroundScenario, ScenarioResult};
use crate::scenarios::FeatureDefinition;
use serde_json::to_string_pretty;

pub fn list(scenarios: &[PlaygroundScenario]) -> String {
    scenarios
        .iter()
        .map(|scenario| {
            format!(
                "{}\t{}\t{}\tfeatures={}\ttutorial=yes",
                scenario.level,
                scenario.id,
                scenario.title,
                scenario.features.join(",")
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

pub fn features(features: &[FeatureDefinition]) -> String {
    features
        .iter()
        .map(|feature| {
            format!(
                "{}\t{}\t{}\t{}\tevidence={}",
                feature.kind, feature.id, feature.title, feature.description, feature.evidence
            )
        })
        .collect::<Vec<_>>()
        .join("\n")
}

pub fn render(result: &ScenarioResult) -> String {
    let mut output = format!(
        "{} {} — {}\n{}\nfeatures: {}\ncoverage: {} ({})\n{}\n",
        if result.passed { "PASS" } else { "FAIL" },
        result.id,
        result.title,
        result.description,
        result.features.join(", "),
        result.coverage_kind,
        result.coverage_evidence,
        result
            .cases
            .iter()
            .map(|case| {
                format!(
                    "  {}: expected={:?} actual={:?} {}",
                    case.id,
                    case.expected,
                    case.actual.status,
                    if case.passed { "ok" } else { "FAILED" }
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    );
    if !output.ends_with('\n') {
        output.push('\n');
    }
    output
}

#[expect(
    clippy::expect_used,
    reason = "The tutorial renderer receives fixed scenario results and serializable JSON fixtures."
)]
#[expect(
    clippy::unwrap_used,
    reason = "The tutorial renderer receives fixed scenario results and serializable JSON fixtures."
)]
pub fn render_tutorial(result: &ScenarioResult) -> String {
    let mut output = format!(
        "{} {} — {}\n{}\nfeatures: {}\ncoverage: {} ({})\n",
        if result.passed { "PASS" } else { "FAIL" },
        result.id,
        result.title,
        result.description,
        result.features.join(", "),
        result.coverage_kind,
        result.coverage_evidence,
    );
    for case in &result.cases {
        output.push_str(&format!("\nCASE {}\n", case.id));
        output.push_str(&format!("goal: {}\n", case.tutorial.goal));
        output.push_str("input:\n");
        output.push_str(&to_string_pretty(&case.tutorial.input).expect("serialize tutorial input"));
        output.push('\n');
        output.push_str(&format!(
            "source ({}; {}):\n```rust\n{}\n```\n",
            case.tutorial.language, case.tutorial.source_anchor, case.tutorial.source
        ));
        output.push_str("expected steps:\n");
        for step in &case.tutorial.expected_steps {
            output.push_str(&format!(
                "  {} — {}: {}\n",
                step.id, step.title, step.instruction
            ));
        }
        output.push_str("observed steps:\n");
        for step in &case.actual.steps {
            output.push_str(&format!(
                "  {} — {} [{}]\n",
                step.id, step.title, step.action
            ));
            if let Some(input) = &step.input {
                output.push_str(&format!(
                    "    input: {}\n",
                    to_string_pretty(input).unwrap()
                ));
            }
            if let Some(state_before) = &step.state_before {
                output.push_str(&format!(
                    "    stateBefore: {}\n",
                    to_string_pretty(state_before).unwrap()
                ));
            }
            if let Some(output_value) = &step.output {
                output.push_str(&format!(
                    "    output: {}\n",
                    to_string_pretty(output_value).unwrap()
                ));
            }
            if let Some(state_after) = &step.state_after {
                output.push_str(&format!(
                    "    stateAfter: {}\n",
                    to_string_pretty(state_after).unwrap()
                ));
            }
            if !step.effects.is_empty() {
                output.push_str(&format!(
                    "    effects: {}\n",
                    to_string_pretty(&step.effects).unwrap()
                ));
            }
            if !step.events.is_empty() {
                output.push_str(&format!(
                    "    events: {}\n",
                    to_string_pretty(&step.events).unwrap()
                ));
            }
            if let Some(error) = &step.error {
                output.push_str(&format!(
                    "    error: {}\n",
                    to_string_pretty(error).unwrap()
                ));
            }
        }
        output.push_str(&format!(
            "result: status={:?} passed={} error={:?}\n",
            case.actual.status, case.passed, case.actual.error_code
        ));
        if let Some(terminal) = &case.actual.terminal_result {
            output.push_str(&format!(
                "terminalResult: {}\n",
                to_string_pretty(terminal).unwrap()
            ));
        }
        if !case.actual.snapshots.is_empty() {
            output.push_str(&format!(
                "snapshots: {}\n",
                to_string_pretty(&case.actual.snapshots).unwrap()
            ));
        }
    }
    if !output.ends_with('\n') {
        output.push('\n');
    }
    output
}
