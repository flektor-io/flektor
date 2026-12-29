#!/usr/bin/env python3
"""Check the Graph authoring diagnostic inventory against its audit fixtures."""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Set


ROOT = Path(__file__).resolve().parents[2]
SDK_PREFLIGHTS = {"typescript"}
CODE_WORKER_CODE = "CODE_WORKER_INVALID"
AUTHORING_SEMANTIC_CODES = {
    "catalog_digest_mismatch",
    "classified_data_to_cache_key",
    "classified_data_to_failure_message",
    "classified_data_to_trace_all",
    "decision_table_without_default",
    "forbidden_reference",
    "favorable_route_on_nullable_equality",
    "favorable_route_without_failure_path",
    "favorable_unconditional_route",
    "guardrail_allow_requires_advisory",
    "guardrail_suppression_invalid",
    "match_without_default",
    "invalid_edge_outcome",
    "invalid_expression_shape",
    "node_reference_order",
    "operation_input_mismatch",
    "operation_not_enabled",
    "origin_not_allowed",
    "unknown_connection_profile",
    "unknown_binding_name",
    "unknown_messaging_resource",
    "unknown_messaging_subscription",
    "unknown_expression_operator",
    "unknown_reference_prefix",
    "unknown_secret_name",
    "unknown_guardrail_rule_set",
    "unresolved_reference",
}
AUTHORING_WARNING_CODES = {
    "classified_data_to_http_request",
    "classified_data_to_publish_event",
    "classified_data_to_workflow_output",
    "condition_only_node",
    "dynamic_destination",
    "external_call_in_loop",
    "foldable_mapping_chain",
    "foldable_mapping_node",
    "literal_credential",
    "sql_statement_from_expression",
    "uncached_subject_call",
}


class DiagnosticCodeInventory:
    def __init__(self, root: Path = ROOT):
        self.root = root

    @staticmethod
    def rust_block(source: str, opening_brace: int) -> str:
        depth = 0
        for index in range(opening_brace, len(source)):
            if source[index] == "{":
                depth += 1
            elif source[index] == "}":
                depth -= 1
                if depth == 0:
                    return source[opening_brace + 1 : index]
        return ""

    @classmethod
    def impl_body(cls, source: str, pattern: str) -> str:
        match = re.search(pattern, source)
        if not match:
            return ""
        opening_brace = source.find("{", match.start(), match.end())
        return cls.rust_block(source, opening_brace) if opening_brace >= 0 else ""

    @classmethod
    def method_body(cls, implementation: str, name: str) -> str:
        match = re.search(rf"\bfn\s+{re.escape(name)}\s*(?:<[^>]*>)?\s*\(", implementation)
        if not match:
            return ""
        opening_brace = implementation.find("{", match.end())
        return cls.rust_block(implementation, opening_brace) if opening_brace >= 0 else ""

    def delegated_event_catalog_codes(self) -> Set[str]:
        source = (self.root / "engine/host-api/src/domain/workflow/event_catalog.rs").read_text(
            encoding="utf-8"
        ).split("#[cfg(test)]", 1)[0]
        implementations = {
            name: self.impl_body(source, rf"\bimpl\s+{name}\s*\{{")
            for name in ("EventSchema", "EventDefinition", "EventCatalog", "EventCatalogError")
        }
        validation_methods = (
            ("EventSchema", "validate"),
            ("EventDefinition", "validate"),
            ("EventCatalog", "validate"),
            ("EventCatalog", "validate_binding"),
            ("EventCatalog", "validate_document_bindings"),
            ("EventCatalog", "push_binding_issue"),
        )
        variants = set()
        for implementation_name, method_name in validation_methods:
            body = self.method_body(implementations[implementation_name], method_name)
            variants.update(re.findall(r"EventCatalogError::([A-Za-z][A-Za-z0-9_]*)", body))
            variants.update(re.findall(r"Self::([A-Za-z][A-Za-z0-9_]*)", body))

        from_core = self.impl_body(
            source, r"\bimpl\s+From\s*<\s*CoreError\s*>\s+for\s+EventCatalogError\s*\{"
        )
        variants.update(re.findall(r"Self::([A-Za-z][A-Za-z0-9_]*)", from_core))
        code_mapping = self.method_body(implementations["EventCatalogError"], "code")
        codes_by_variant = dict(
            re.findall(
                r"Self::([A-Za-z][A-Za-z0-9_]*)\s*(?:\{\s*\.\.\s*\})?\s*=>\s*\"([a-z][a-z0-9_]+)\"",
                code_mapping,
            )
        )
        return {codes_by_variant[variant] for variant in variants if variant in codes_by_variant}

    def delegated_expression_codes(self) -> Set[str]:
        profile_source = (self.root / "engine/core/src/expressions/profile.rs").read_text(
            encoding="utf-8"
        ).split("#[cfg(test)]", 1)[0]
        diagnostic_source = (self.root / "engine/core/src/expressions/diagnostic.rs").read_text(
            encoding="utf-8"
        ).split("#[cfg(test)]", 1)[0]
        profile = self.impl_body(profile_source, r"\bimpl\s+ContextProfile\s*\{")
        check_reference = self.method_body(profile, "check_reference")
        variants = set(
            re.findall(r"ExpressionDiagnostic::new\(DiagnosticCode::([A-Za-z][A-Za-z0-9_]*)", check_reference)
        )
        diagnostic = self.impl_body(diagnostic_source, r"\bimpl\s+DiagnosticCode\s*\{")
        code_mapping = self.method_body(diagnostic, "as_str")
        codes_by_variant = dict(
            re.findall(
                r"Self::([A-Za-z][A-Za-z0-9_]*)\s*=>\s*\"([a-z][a-z0-9_]+)\"",
                code_mapping,
            )
        )
        return {codes_by_variant[variant] for variant in variants if variant in codes_by_variant}

    def emitted_codes(self) -> Set[str]:
        paths = [
            self.root / "engine/core/src/application/semantic/authoring.rs",
            *sorted((self.root / "engine/core/src/application/semantic/authoring").rglob("*.rs")),
            self.root / "engine/core/src/application/semantic/from_authoring.rs",
        ]
        patterns = (
            re.compile(r'AuthoringDiagnostic\s*::\s*new\(\s*"([^"]+)"', re.DOTALL),
            re.compile(r'AuthoringDiagnostic\s*\{\s*code:\s*"([^"]+)"', re.DOTALL),
            re.compile(r'\bdiagnostic\(\s*"([^"]+)"', re.DOTALL),
            re.compile(r'limit_diagnostic\(\s*"([^"]+)"', re.DOTALL),
            re.compile(r'GraphCompactionWarning\s*\{\s*code:\s*"([^"]+)"', re.DOTALL),
        )
        codes: Set[str] = set()
        for path in paths:
            source = path.read_text(encoding="utf-8").split("#[cfg(test)]", 1)[0]
            for pattern in patterns:
                codes.update(pattern.findall(source))
        for path in paths:
            source = path.read_text(encoding="utf-8").split("#[cfg(test)]", 1)[0]
            dynamic_variables = set(
                re.findall(r"AuthoringDiagnostic\s*::\s*new\(\s*([A-Za-z_][A-Za-z0-9_]*)\s*,", source)
            )
            for variable in dynamic_variables:
                assignments = re.findall(
                    rf"\blet\s+{re.escape(variable)}\s*=\s*(.*?);", source, re.DOTALL
                )
                for assignment in assignments:
                    codes.update(
                        re.findall(r'"([a-z][a-z0-9_]+_[a-z0-9_]+)"', assignment)
                    )

        validation = (self.root / "engine/core/src/application/semantic/authoring/validation.rs").read_text(
            encoding="utf-8"
        )
        if "catalog.validate()" in validation:
            codes.update(self.delegated_event_catalog_codes())
        routing_lints = (
            self.root / "engine/core/src/application/semantic/authoring/validation/routing_lints.rs"
        ).read_text(encoding="utf-8")
        if "TRIGGER.check" in routing_lints:
            codes.update(self.delegated_expression_codes())
        return codes

    def suggestions(self) -> Set[str]:
        source = (self.root / "engine/core/src/application/semantic/authoring/diagnostics.rs").read_text(
            encoding="utf-8"
        )
        codes = set(re.findall(r'"([a-z][a-z0-9_]+)"\s*=>\s*\{?\s*Some\(', source))
        compaction = (self.root / "engine/core/src/application/semantic/authoring/compaction.rs").read_text(
            encoding="utf-8"
        )
        codes.update(re.findall(r'GraphCompactionWarning\s*\{\s*code:\s*"([a-z][a-z0-9_]+)"', compaction))
        return codes

    def validate(self) -> list[str]:
        corpus = json.loads(
            (self.root / "contracts/1.0.0/fixtures/validation-diagnostics.json").read_text(
                encoding="utf-8"
            )
        )
        rules = json.loads(
            (self.root / "contracts/1.0.0/fixtures/validation-diagnostics-rules.json").read_text(
                encoding="utf-8"
            )
        )
        authoring_codes = AUTHORING_SEMANTIC_CODES | AUTHORING_WARNING_CODES
        graph_case_codes = {
            diagnostic.get("code")
            for case in corpus.get("cases", [])
            if case.get("module") in {"graph", "code"}
            for diagnostic in case.get("expected", [])
        }
        authoring_only_codes = authoring_codes - graph_case_codes
        source_codes = self.emitted_codes() - authoring_only_codes
        suggestion_codes = self.suggestions() - authoring_only_codes
        rule_codes = {rule["code"] for rule in rules.get("rules", [])}
        errors = []

        if not source_codes:
            errors.append("Graph authoring diagnostic source inventory is empty")
        if source_codes != suggestion_codes:
            errors.append(
                "Graph diagnostic suggestions differ from source codes: "
                f"missing={sorted(source_codes - suggestion_codes)}, "
                f"unknown={sorted(suggestion_codes - source_codes)}"
            )
        expected_rule_codes = (
            source_codes
            | AUTHORING_SEMANTIC_CODES
            | AUTHORING_WARNING_CODES
            | {CODE_WORKER_CODE, "bpmn"}
        )
        if expected_rule_codes != rule_codes:
            errors.append(
                "diagnostic location rules differ from the source inventory: "
                f"missing={sorted(expected_rule_codes - rule_codes)}, "
                f"unknown={sorted(rule_codes - expected_rule_codes)}"
            )

        case_codes = set()
        semantic_case_codes = set()
        for case in corpus.get("cases", []):
            module = case.get("module")
            if module == "bpmn":
                if not case.get("ignoredReason"):
                    errors.append(f"BPMN case {case.get('id')} needs an ignored reason")
                continue
            expected = case.get("expected", [])
            if not isinstance(expected, list):
                errors.append(f"diagnostic case {case.get('id')} expected must be an array")
                continue
            for diagnostic in expected:
                code = diagnostic.get("code")
                if module == "authoring_semantic":
                    semantic_case_codes.add(code)
                    if code in AUTHORING_WARNING_CODES:
                        case_codes.add(code)
                        if diagnostic.get("severity") != "warning":
                            errors.append(f"authoring warning diagnostic {code} must have warning severity")
                    elif code in AUTHORING_SEMANTIC_CODES:
                        if diagnostic.get("severity") != "error":
                            errors.append(f"authoring semantic diagnostic {code} must have error severity")
                    else:
                        errors.append(f"authoring semantic case {case.get('id')} references unknown code {code}")
                    if diagnostic.get("suggestion") is not True:
                        errors.append(f"authoring semantic diagnostic {code} must declare remediation")
                    continue
                if diagnostic.get("severity") != "error":
                    errors.append(f"diagnostic case {case.get('id')} has unsupported severity")
                case_codes.add(code)
                if code == CODE_WORKER_CODE:
                    if diagnostic.get("path") is not None or diagnostic.get("suggestion") is not False:
                        errors.append("Code registration must declare its missing path and suggestion")
                elif code not in source_codes:
                    errors.append(f"diagnostic case {case.get('id')} references unknown code {code}")
                elif diagnostic.get("suggestion") is not True:
                    errors.append(f"Graph diagnostic {code} must declare a remediation suggestion")
            if module in {"graph", "code"}:
                preflight = case.get("preflight")
                if not isinstance(preflight, dict) or set(preflight) != SDK_PREFLIGHTS:
                    errors.append(f"diagnostic case {case.get('id')} must declare all SDK preflights")
                    continue
                for language, status in preflight.items():
                    if status.get("status") not in {"matches", "not_implemented"}:
                        errors.append(f"{case.get('id')} has invalid {language} preflight status")
                    if status.get("status") == "not_implemented" and not status.get("reason"):
                        errors.append(f"{case.get('id')} has no {language} preflight gap reason")

        if not case_codes <= rule_codes:
            errors.append(f"corpus cases have no location rules: {sorted(case_codes - rule_codes)}")
        if not any(case.get("module") == "graph" for case in corpus.get("cases", [])):
            errors.append("diagnostic corpus has no Graph cases")
        if not any(case.get("module") == "code" for case in corpus.get("cases", [])):
            errors.append("diagnostic corpus has no Code case")
        if corpus.get("bpmn", {}).get("status") != "ignored":
            errors.append("diagnostic corpus must declare BPMN as ignored until PRD-50")
        missing_cases = source_codes - case_codes
        if missing_cases:
            errors.append(f"Graph diagnostic codes have no executable corpus case: {sorted(missing_cases)}")
        if CODE_WORKER_CODE not in case_codes:
            errors.append("Code diagnostic code has no executable corpus case")
        missing_semantic_cases = (AUTHORING_SEMANTIC_CODES | AUTHORING_WARNING_CODES) - semantic_case_codes
        if missing_semantic_cases:
            errors.append(
                "authoring semantic diagnostic codes have no executable corpus case: "
                f"{sorted(missing_semantic_cases)}"
            )
        return errors

    def run(self, check: bool) -> int:
        errors = self.validate()
        if errors:
            for error in errors:
                print(f"diagnostic corpus error: {error}", file=sys.stderr)
            return 1
        codes = self.emitted_codes()
        corpus = json.loads(
            (self.root / "contracts/1.0.0/fixtures/validation-diagnostics.json").read_text(
                encoding="utf-8"
            )
        )
        covered = {
            item["code"]
            for case in corpus["cases"]
            if case.get("module") in {"graph", "code"}
            for item in case.get("expected", [])
        }
        print(
            f"Validated {len(codes)} Graph diagnostic remediation and location rules; "
            f"{len(covered)} codes currently have executable corpus cases."
        )
        if not check:
            for code in sorted(codes):
                print(code)
        return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    return DiagnosticCodeInventory().run(args.check)


if __name__ == "__main__":
    raise SystemExit(main())
