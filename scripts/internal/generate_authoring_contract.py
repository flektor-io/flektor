import hashlib
import json
import re
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
SCHEMA_PATH = ROOT / "contracts/1.0.0/schemas/authoring.schema.json"
SEMANTIC_PATH = ROOT / "sdk/rust/src/authoring_semantic.rs"
MANIFEST_PATH = ROOT / "sdk/metadata/generated/generated-manifest.json"

STR_ARRAY_ITEM = re.compile(r'"((?:\\.|[^"\\])*)"')


def snake_case(value: str) -> str:
    return re.sub(r"(?<!^)([A-Z])", r"_\1", value).lower()


def format_str_array(values: list[str], indent: str = "    ") -> str:
    item_indent = indent + "    "
    items = ",\n".join(f"{item_indent}{json.dumps(value)}" for value in values)
    return f"&[\n{items},\n{indent}]"


def replace_str_array(content: str, name: str, values: list[str]) -> str:
    pattern = re.compile(rf"pub const {name}: &\[&str\] = &\[.*?\];", re.DOTALL)
    replacement = f"pub const {name}: &[&str] = {format_str_array(values)};"
    result, count = pattern.subn(replacement, content, count=1)
    if count != 1:
        raise ValueError(f"expected one {name} declaration")
    return result


def replace_diagnostic_codes(content: str) -> str:
    pattern = re.compile(
        r"pub const DIAGNOSTIC_CODES: &\[&str\] = &\[(?P<body>.*?)\];",
        re.DOTALL,
    )
    match = pattern.search(content)
    if match is None:
        raise ValueError("expected DIAGNOSTIC_CODES declaration")
    current = [
        code
        for code in STR_ARRAY_ITEM.findall(match.group("body"))
        if code != "unknown_signal_handler_node"
    ]
    codes = sorted(
        set(current)
        | {
            "duplicate_event",
            "duplicate_edge",
            "duplicate_failure_edge_default",
            "edge_leaf_invalid",
            "error_filter_on_non_failure_edge",
            "event_catalog_limit_exceeded",
            "event_name_mismatch",
            "invalid_event_catalog",
            "invalid_event_payload",
            "invalid_error_filter",
            "invalid_workflow_timeout",
            "missing_event_catalog",
            "unknown_edge_endpoint",
            "unknown_event",
            "triggers_removed",
            "unsupported_event_schema",
            "weighted_bare_leaf",
            "weighted_incomplete",
            "weighted_mixed_with_when",
            "weighted_on_non_menu",
            "weighted_sum_overflow",
            "invalid_weight",
            "invalid_let",
            "duplicate_let",
            "let_forward_reference",
            "unknown_let",
            "unknown_fragment",
            "fragment_operation_conflict",
            "fragment_input_invalid",
            "nested_fragment",
            "fragment_expansion_failed",
            "invalid_export",
            "unknown_export_node",
            "http_error_handler_matches_success",
            "terminal_overlap",
            "duplicate_message_handler",
            "invalid_message_handler",
            "invalid_signal_handler_node",
            "message_handler_limit_exceeded",
            "effect_retry_unsafe",
            "effect_redelivery_possible",
            "invalid_edge_outcome",
            "invalid_expression_shape",
            "node_reference_order",
            "unknown_binding_name",
            "unknown_connection_profile",
            "unknown_expression_operator",
            "unknown_reference_prefix",
            "unknown_messaging_resource",
            "unknown_messaging_subscription",
            "unknown_secret_name",
            "operation_not_enabled",
            "origin_not_allowed",
            "condition_only_node",
            "classified_data_to_cache_key",
            "classified_data_to_failure_message",
            "classified_data_to_http_request",
            "classified_data_to_publish_event",
            "classified_data_to_trace_all",
            "classified_data_to_workflow_output",
            "decision_table_without_default",
            "dynamic_destination",
            "external_call_in_loop",
            "foldable_mapping_chain",
            "foldable_mapping_node",
            "favorable_route_on_nullable_equality",
            "favorable_route_without_failure_path",
            "favorable_unconditional_route",
            "guardrail_allow_requires_advisory",
            "guardrail_suppression_invalid",
            "literal_credential",
            "match_without_default",
            "sql_statement_from_expression",
            "uncached_subject_call",
            "unknown_guardrail_rule_set",
        }
    )
    replacement = f"pub const DIAGNOSTIC_CODES: &[&str] = {format_str_array(codes)};"
    return content[: match.start()] + replacement + content[match.end() :]


def main() -> None:
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    schema_bytes = SCHEMA_PATH.read_bytes().replace(b"\r\n", b"\n")
    schema_digest = "sha256:" + hashlib.sha256(schema_bytes).hexdigest()
    definitions = schema["$defs"]
    document_keys = sorted(schema["properties"])
    workflow_keys = sorted(
        snake_case(name) for name in definitions["workflowMetadata"]["properties"]
    )
    node_keys = sorted(snake_case(name) for name in definitions["node"]["properties"])
    operation_kinds = definitions["node"]["properties"]["operation"][
        "x-flektor-operation-kinds"
    ]

    semantic = SEMANTIC_PATH.read_text(encoding="utf-8")
    semantic, count = re.subn(
        r'pub const AUTHORING_SCHEMA_DIGEST: &str =\s*"sha256:[0-9a-f]{64}";',
        f'pub const AUTHORING_SCHEMA_DIGEST: &str =\n        "{schema_digest}";',
        semantic,
    )
    if count != 1:
        raise ValueError("expected one AUTHORING_SCHEMA_DIGEST declaration")
    semantic = replace_str_array(semantic, "DOCUMENT_KEYS", document_keys)
    semantic = replace_str_array(semantic, "WORKFLOW_KEYS", workflow_keys)
    semantic = replace_str_array(semantic, "NODE_KEYS", node_keys)
    semantic = replace_str_array(semantic, "OPERATION_KINDS", operation_kinds)
    semantic = replace_diagnostic_codes(semantic)
    semantic, count = re.subn(
        r'include_str!\("(?:\.\./\.\./\.\./contracts/1\.0\.0/operations\.json|\.\./resources/operations\.json)"\)',
        'include_str!("../resources/operations.json")',
        semantic,
        count=1,
    )
    if count != 1:
        raise ValueError("expected one packaged operations resource include")
    SEMANTIC_PATH.write_text(semantic, encoding="utf-8", newline="\n")

    manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    manifest["authoringSchemaDigest"] = schema_digest
    manifest["contractDigests"]["authoringSchema"] = schema_digest
    manifest["contractDigests"].pop("authoringSchema1_1", None)
    manifest["artifacts"].pop("src/authoring_semantic.rs", None)
    semantic_bytes = SEMANTIC_PATH.read_bytes().replace(b"\r\n", b"\n")
    manifest["artifacts"]["sdk/rust/src/authoring_semantic.rs"] = (
        "sha256:" + hashlib.sha256(semantic_bytes).hexdigest()
    )
    MANIFEST_PATH.write_text(
        json.dumps(manifest, indent=2, ensure_ascii=False) + "\n",
        encoding="utf-8",
        newline="\n",
    )


if __name__ == "__main__":
    main()
