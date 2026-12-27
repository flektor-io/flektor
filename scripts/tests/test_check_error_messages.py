from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from check_error_messages import ErrorMessageLint
from error_message_scanner import RustMessageScanner


class ErrorMessageLintTests(unittest.TestCase):
    def test_internal_string_error_signatures_require_a_typed_error_or_allowlist_reason(self):
        # Arrange
        source = '''
fn parse_request() -> Result<(), String> { Ok(()) }
#[cfg(test)]
mod tests {
    fn test_helper() -> Result<(), String> { Ok(()) }
}
'''
        with tempfile.TemporaryDirectory() as directory:
            policy = Path(directory) / "error-message-allowlist.json"
            policy.write_text(
                json.dumps(
                    {
                        "schema_version": 1,
                        "max_exceptions": 0,
                        "allowed_fields": [],
                        "forbidden_fields": [],
                        "string_error_boundaries": [],
                    }
                ),
                encoding="utf-8",
            )
            lint = ErrorMessageLint(allowlist_path=policy)

        # Act
        errors = lint.string_error_signature_violations({"engine/sample.rs": source})

        # Assert
        self.assertEqual(
            errors,
            [
                "engine/sample.rs:parse_request: Result<T, String> needs a typed error or a documented boundary rationale"
            ],
        )

    def test_string_error_boundary_allowlist_requires_current_signatures_and_rationale(self):
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            policy = Path(directory) / "error-message-allowlist.json"
            policy.write_text(
                json.dumps(
                    {
                        "schema_version": 1,
                        "max_exceptions": 0,
                        "allowed_fields": [],
                        "forbidden_fields": [],
                        "string_error_boundaries": [
                            {
                                "path": "transport/service.rs",
                                "functions": ["decode"],
                                "reason": "This function translates protocol errors at the transport boundary.",
                            }
                        ],
                    }
                ),
                encoding="utf-8",
            )
            lint = ErrorMessageLint(allowlist_path=policy)

            # Act
            accepted = lint.string_error_signature_violations(
                {"transport/service.rs": "fn decode() -> Result<(), String> { Ok(()) }"}
            )
            stale = lint.string_error_signature_violations(
                {"transport/service.rs": "fn decode() -> Result<(), Error> { Ok(()) }"}
            )

        # Assert
        self.assertEqual(accepted, [])
        self.assertEqual(
            stale,
            ["transport/service.rs:decode: stale string error boundary allowlist entry"],
        )

    def test_repository_scan_skips_git_paths_removed_from_the_worktree(self):
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "current.rs").write_text("fn current() {}\n", encoding="utf-8")
            lint = ErrorMessageLint(root=root)
            output = "removed.rs\ncurrent.rs\n"

            # Act
            with patch("check_error_messages.subprocess.run") as run:
                run.return_value.stdout = output
                sources = lint._repository_sources()

        # Assert
        self.assertEqual(sources, {"current.rs": "fn current() {}\n"})

    def test_lint_classifies_allowed_forbidden_and_review_interpolations(self):
        # Arrange
        lint = ErrorMessageLint()

        # Act
        allowed = lint.classify_interpolation("execution_id")
        count = lint.classify_interpolation("required")
        numeric = lint.classify_interpolation("0", field_type="usize")
        static_label = lint.classify_interpolation("0", field_type="&'static str")
        forbidden = lint.classify_interpolation("payload")
        unclassified = lint.classify_interpolation("customer_value")

        # Assert
        self.assertEqual(allowed, "allowed")
        self.assertEqual(count, "allowed")
        self.assertEqual(numeric, "allowed")
        self.assertEqual(static_label, "allowed")
        self.assertEqual(forbidden, "forbidden")
        self.assertEqual(unclassified, "review")

    def test_new_unclassifiable_interpolation_fails_the_lint(self):
        # Arrange
        source = '''
#[derive(Debug, thiserror::Error)]
enum SampleError {
    #[error("request failed for {customer_value}")]
    Request { customer_value: String },
}
'''
        lint = ErrorMessageLint()

        # Act
        findings = lint.scan({"engine/sample.rs": source})
        errors = lint.violations(findings)

        # Assert
        self.assertEqual(len(findings), 1)
        self.assertEqual(findings[0].classification, "review")
        self.assertTrue(any("customer_value" in error for error in errors))

    def test_operator_error_codes_use_catalog_style_segments(self):
        # Arrange
        lint = ErrorMessageLint()
        sources = {
            "plugins/api/src/operator.rs": (
                'OperatorError::new("operator_backend_unavailable", "unavailable");\n'
                'OperatorError::new("OPERATOR_UNAVAILABLE", "unavailable");\n'
                'OperatorError::new("FLEKTOR.OPERATOR.REMOTE_FAILED", "failed");\n'
            ),
            "sdk/rust/src/operator/descriptor.rs": (
                'OperatorError::new("operator_backend_unavailable", "unavailable");\n'
            ),
            "connectors/http/provider/src/error.rs": (
                'OperatorError::new("http_response_invalid", "invalid");\n'
            ),
        }

        # Act
        errors = lint.operator_error_code_violations(sources)

        # Assert
        self.assertEqual(
            errors,
            [
                "plugins/api/src/operator.rs:1: operator error code must use catalog-style uppercase segments",
                "sdk/rust/src/operator/descriptor.rs:1: operator error code must use catalog-style uppercase segments",
                "connectors/http/provider/src/error.rs:1: operator error code must use catalog-style uppercase segments",
            ],
        )

    def test_operator_error_code_lint_ignores_intentionally_invalid_test_fixtures(self):
        # Arrange
        lint = ErrorMessageLint()
        source = '''
fn register() {
    OperatorError::new("OPERATOR_UNAVAILABLE", "unavailable");
}
#[cfg(test)]
mod tests {
    fn rejects_invalid_codes() {
        OperatorError::new("operator_backend_unavailable", "unavailable");
    }
}
'''

        # Act
        errors = lint.operator_error_code_violations(
            {"sdk/rust/src/operator/descriptor.rs": source}
        )

        # Assert
        self.assertEqual(errors, [])

    def test_lint_scans_error_display_and_log_messages(self):
        # Arrange
        source = '''
use std::fmt::{Display, Formatter};
struct SampleError;
impl Display for SampleError {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "failed with {payload}")
    }
}
fn report(secret: &str) {
    tracing::error!("provider failed: {secret}");
tracing::error!(r#"raw provider failure: {secret}"#);
}
fn reject(payload: &str) -> Result<(), SampleError> {
    Err(SampleError::from(format!("request failed: {payload}")))
}
fn stable_id(digest: &str) -> String {
    format!("control:sha256:{digest}")
}
struct Version { major: u64, minor: u64, patch: u64 }
impl Display for Version {
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}.{}.{}", self.major, self.minor, self.patch)
    }
}
'''

        # Act
        found = RustMessageScanner().scan("engine/sample.rs", source)

        # Assert
        self.assertEqual({item.kind for item in found}, {"display", "log", "format"})
        self.assertEqual({item.expression for item in found}, {"payload", "secret"})

    def test_error_attribute_arguments_resolve_to_their_expressions(self):
        # Arrange
        source = '''
#[derive(Debug, thiserror::Error)]
pub enum SampleError {
    #[error("required capability is missing: {}", .0.as_str())]
    CapabilityMissing(PortFamily),
    #[error("{}", failure.safe_message())]
    Rpc { failure: Box<HostRpcFailure> },
    #[error("provider failed: {}", .0)]
    Provider(String),
}
'''
        lint = ErrorMessageLint()

        # Act
        found = RustMessageScanner().scan("engine/sample.rs", source)
        classes = {item.expression: lint.classify_interpolation(item.expression) for item in found}

        # Assert
        self.assertEqual(
            classes,
            {".0.as_str()": "allowed", "failure.safe_message()": "allowed", ".0": "forbidden"},
        )

    def test_numeric_casts_and_state_accessors_are_measurements(self):
        # Arrange
        lint = ErrorMessageLint()

        # Act
        cast = lint.classify_interpolation("remaining.as_millis() as u64")
        multiline_cast = lint.classify_interpolation(
            "deadline_at\n    .saturating_duration_since(started_at)\n    .as_millis() as u64"
        )
        accessors = [
            lint.classify_interpolation(expression)
            for expression in ("selector.kind()", "state.revision()", "handle.in_flight()")
        ]
        forbidden_cast = lint.classify_interpolation("payload.len() as u64")

        # Assert
        self.assertEqual(cast, "allowed")
        self.assertEqual(multiline_cast, "allowed")
        self.assertEqual(accessors, ["allowed", "allowed", "allowed"])
        self.assertEqual(forbidden_cast, "forbidden")

    def test_scanner_checks_structured_log_fields_without_a_message_template(self):
        # Arrange
        source = '''
fn report(secret: &str, response: &str, status: u16) {
    tracing::error!(?secret);
    tracing::warn!(status = status, response = %response, "provider failed");
}
'''

        # Act
        found = RustMessageScanner().scan("engine/sample.rs", source)

        # Assert
        self.assertEqual({item.expression for item in found}, {"secret", "status", "response"})
        self.assertTrue(all(item.kind == "log-field" for item in found))

    def test_scanner_ignores_comments_strings_and_test_modules(self):
        # Arrange
        source = r'''
// #[error("comment {value}")]
const DOC: &str = "format!(\"not a macro {value}\")";
#[cfg(test)]
mod tests {
    #[derive(thiserror::Error)]
    enum TestError {
        #[error("test {payload}")]
        Payload { payload: String },
    }
}
#[derive(thiserror::Error)]
enum RealError {
    #[error("unsafe {payload}")]
    Payload { payload: String },
}
'''

        # Act
        found = RustMessageScanner().scan("engine/sample.rs", source)

        # Assert
        self.assertEqual(len(found), 1)
        self.assertEqual(found[0].expression, "payload")
        self.assertEqual(found[0].line, 14)

    def test_exception_requires_a_reason_and_respects_the_ratchet(self):
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            policy = Path(directory) / "error-message-allowlist.json"
            policy.write_text(
                json.dumps({
                    "schema_version": 1,
                    "max_exceptions": 1,
                    "allowed_fields": [],
                    "forbidden_fields": ["payload"],
                }),
                encoding="utf-8",
            )
            lint = ErrorMessageLint(allowlist_path=policy)
            source = '''
#[derive(thiserror::Error)]
enum SampleError {
    #[error("request {payload}")] // lint: allow-message-value(legacy redacted provider identifier)
    Request { payload: String },
}
'''

            # Act
            findings = lint.scan({"engine/sample.rs": source})
            errors = lint.violations(findings)

        # Assert
        self.assertEqual(findings[0].classification, "exception")
        self.assertEqual(errors, [])

    def test_exception_without_reason_and_excess_exception_fail(self):
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            policy = Path(directory) / "error-message-allowlist.json"
            policy.write_text(
                json.dumps({"schema_version": 1, "max_exceptions": 0, "allowed_fields": [], "forbidden_fields": ["payload"]}),
                encoding="utf-8",
            )
            lint = ErrorMessageLint(allowlist_path=policy)
            source = '''
#[derive(thiserror::Error)]
enum SampleError {
    #[error("request {payload}")] // lint: allow-message-value()
    Request { payload: String },
}
'''

            # Act
            findings = lint.scan({"engine/sample.rs": source})
            errors = lint.violations(findings)

        # Assert
        self.assertTrue(any("written reason" in error for error in errors))
        self.assertTrue(any("ratchet 0" in error for error in errors))

    def test_rule_is_documented_and_runs_in_script_and_ci_gates(self):
        # Arrange
        root = Path(__file__).resolve().parents[2]
        feature = (root / "docs/features/10-errors-failures-and-classification.md").read_text()
        agent_guide = (root / "AGENTS.md").read_text()
        check_script = (root / "scripts/check.sh").read_text()
        workflow = (root / ".github/workflows/rust-quality.yml").read_text()

        # Act
        documented = "error-message" in feature and "error-message" in agent_guide
        scripts_gate = "check_error_messages.py" in check_script
        ci_gate = "./scripts/check.sh" in workflow

        # Assert
        self.assertTrue(documented)
        self.assertTrue(scripts_gate)
        self.assertTrue(ci_gate)


if __name__ == "__main__":
    unittest.main()
