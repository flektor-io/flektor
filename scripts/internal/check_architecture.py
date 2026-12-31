#!/usr/bin/env python3
"""Check stable workspace dependency boundaries without adding a Rust dependency."""

from __future__ import annotations

import json
import re
import subprocess
import sys
from functools import cache
from pathlib import Path

from check_layers import RustSource


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
VENDORED_THIRD_PARTY_SOURCE_PREFIXES = (
    "connectors/dataframe/provider/vendor/",
    "connectors/messaging/provider/vendor/",
)
UNSAFE_TOKEN = re.compile(r"\bunsafe\b")
UNSAFE_LINT_EXCEPTION = re.compile(r"\b(?:allow|expect)\s*\([^)]*\bunsafe_code\b")
UNSAFE_OWNER_ALLOW_DECLARATIONS = {
    "apps/loopback/src/lib.rs": (
        re.compile(r"#\[\s*allow\(\s*unsafe_code\s*\)\s*\]\s*mod\s+ffi\s*;"),
    ),
    "apps/process-launcher/src/main.rs": (
        re.compile(r"#\[\s*allow\(\s*unsafe_code\s*\)\s*\]\s*mod\s+loader\s*;"),
    ),
    "apps/benchmarks/benches/decision_workflow_benchmark.rs": (
        re.compile(
            r'#\[\s*cfg\(\s*any\(\s*feature\s*=\s*"alloc-count"\s*,\s*'
            r'all\(\s*feature\s*=\s*"jemalloc-stats"\s*,\s*'
            r'target_os\s*=\s*"linux"\s*\)\s*\)\s*\)\s*\]\s*'
            r"#\[\s*allow\(\s*unsafe_code\s*\)\s*\]\s*"
            r"mod\s+allocation_count\s*;"
        ),
    ),
}
UNSAFE_OWNER_ALLOW_DECLARATIONS["apps/benchmarks/benches/kernel_allocation_benchmark.rs"] = (
    re.compile(r"#\[\s*allow\(\s*unsafe_code\s*\)\s*\]\s*mod\s+allocation_count\s*;"),
)
UNSAFE_OWNER_SOURCE_PREFIXES = (
    "plugins/api/src/sandbox_linux.rs",
)
UNSAFE_OWNER_SOURCE_FILES = frozenset(
    {
        "apps/loopback/src/ffi.rs",
        # The private launcher loads only its canonical sibling bridge library. FFI calls and
        # allocator ownership are documented at each call site in loader.rs.
        "apps/process-launcher/src/loader.rs",
        # Benchmark-only counting allocator behind the off-by-default `alloc-count` feature; it
        # forwards to the system allocator and is never part of a published binary.
        "apps/benchmarks/benches/allocation_count.rs",
    }
)
UNSAFE_TEST_SOURCE_ALLOWLIST = {
    "plugins/host/tests/wasm-guest-fixture/src/lib.rs": (
        "The standalone Wasm guest owns its bounded allocator implementation."
    ),
    "plugins/api/src/sandbox_linux_tests.rs": (
        "Linux sandbox tests exercise raw file-descriptor and process-enforcement paths owned by sandbox_linux.rs."
    ),
}

CORE_MODULE_ROOTS = (
    REPOSITORY_ROOT / "engine" / "host-api" / "src",
    REPOSITORY_ROOT / "engine" / "core" / "src",
    REPOSITORY_ROOT / "engine" / "runtime" / "src",
)

TEST_SUPPORT_MODULES = {
    "engine/runtime/src/adapters/conformance.rs": (
        "engine/runtime/src/adapters/mod.rs",
        "conformance",
    ),
    "engine/runtime/src/local/fault_injection.rs": (
        "engine/runtime/src/local/mod.rs",
        "fault_injection",
    ),
    "engine/core/src/application/plan/fixtures.rs": (
        "engine/core/src/application/plan/mod.rs",
        "fixtures",
    ),
}
VOLATILE_MODULE_PATH = "engine/runtime/src/local/volatile/mod.rs"
TEST_TARGET_ALLOW_FILES = {"sdk/rust/src/host/connector_profile/tests.rs"}
TEST_SUPPORT_ALLOW = re.compile(
    r"#!\s*\[\s*allow\s*\(\s*clippy::unwrap_used\s*,\s*clippy::expect_used\s*\)\s*\]"
)
TEST_TARGET_ALLOW = re.compile(
    r"#!\s*\[\s*cfg_attr\s*\(\s*test\s*,\s*allow\s*\(\s*"
    r"clippy::unwrap_used\s*,\s*clippy::expect_used\s*\)\s*\)\s*\]"
)
TEST_TARGET_ALLOW_ATTRIBUTE = re.compile(
    r"#\s*!\s*\[\s*cfg_attr\s*\((?=[^\]]*\btest\b)"
    r"(?=[^\]]*clippy::(?:unwrap_used|expect_used))[^\]]*\]"
)
EXPECT_USAGE_INVENTORY_PATH = REPOSITORY_ROOT / "scripts/internal/expect-usage-inventory.json"
FREE_FUNCTION_INVENTORY_PATH = REPOSITORY_ROOT / "scripts/internal/free-function-inventory.json"
SLEEP_ALLOWLIST_PATH = REPOSITORY_ROOT / "scripts/config/sleep-allowlist.json"
EXPECT_CALL = re.compile(r"\.(expect(?:_err)?|unwrap(?:_err)?)\s*\(")
EXPECT_ATTRIBUTE = re.compile(
    r"#\[\s*expect\s*\(\s*clippy::(expect_used|unwrap_used)\b.*?\)\]",
    re.DOTALL,
)
RUST_FUNCTION = re.compile(
    r"(?m)^\s*(?:(?:pub(?:\([^)]*\))?)\s+)?"
    r"(?:(?:async|unsafe|const|extern(?:\s+\"[^\"]*\")?)\s+)*"
    r"fn\s+([A-Za-z_][A-Za-z0-9_]*)\b"
)
FREE_FUNCTION = re.compile(
    r"(?m)^\s*(?:(?:pub(?:\([^)]*\))?)\s+)?"
    r"(?:(?:async|unsafe|const|extern(?:\s+\"[^\"]*\")?)\s+)*"
    r"fn\s+([A-Za-z_][A-Za-z0-9_]*)\b"
)
ITEM_SCOPE_HEADER = re.compile(
    r"^\s*(?:(?:pub(?:\([^)]*\))?)\s+)?(?:unsafe\s+)?"
    r"(?P<kind>impl|trait|mod)\b(?:\s+(?P<name>[A-Za-z_][A-Za-z0-9_]*))?"
)
CFG_TEST_ATTRIBUTE = re.compile(r"#\s*\[\s*cfg\s*\([^\]]*\btest\b[^\]]*\)\s*\]", re.DOTALL)
SERDE_ATTRIBUTE_START = re.compile(r"#\s*\[\s*serde\s*\(")
SERDE_CALLBACK = re.compile(
    r"\b(?P<kind>default|with|serialize_with|deserialize_with)\s*=\s*\"(?P<path>[^\"]+)\""
)
CFG_TEST_MODULE_FILE = re.compile(
    r"#\s*\[\s*cfg\s*\([^\]]*\btest\b[^\]]*\)\s*\]\s*"
    r"(?:(?:pub(?:\([^)]*\))?)\s+)?mod\s+(?P<name>[A-Za-z_][A-Za-z0-9_]*)\s*;"
)
CONST_CONTEXT_ITEM = re.compile(
    r"\b(?:const|static)\s+(?:mut\s+)?[A-Za-z_][A-Za-z0-9_]*\s*:\s*[^;=]*="
    r"(?P<expression>[^;]+);",
    re.DOTALL,
)
CALL_NAME = re.compile(r"(?:\b[A-Za-z_][A-Za-z0-9_]*::)*\b([A-Za-z_][A-Za-z0-9_]*)\s*\(")
FREE_FUNCTION_ALLOWLIST_KEY = re.compile(r".+:\d+::[A-Za-z_][A-Za-z0-9_]*\Z")
MASK_RAW_STRING_START = re.compile(r'(?:br|cr|r)(#*)"')
CODE_RAW_STRING_START = re.compile(r'(?:b)?r(#+)?"')
CHARACTER_LITERAL = re.compile(r"'(?:\\.|[^\\'])'")

CORE_FORBIDDEN_MODULE_IMPORT = re.compile(
    r"\bcrate::(?:http|sql|python|dataframe|cache|data_validation|decision_table|"
    r"plugin_host|plugin_runtime|plugin_manager|protocol_impl|host_support)\b"
)

CORE_FORBIDDEN_EXTERNAL_IMPORT = re.compile(
    r"\b(?P<crate>axum|polars|reqwest|sqlx|tonic|tonic_prost|tonic_prost_build|wasmtime)::"
)
CORE_EXTERNAL_IMPORT_ALLOWLIST = {
    "engine/host-api/src/egress.rs": {
        "reqwest": "Optional DNS-pinned HTTP transport shared by Host and first-party providers.",
    },
}

PLUGIN_API_FORBIDDEN_IMPORT = re.compile(
    r"\b(?:flektor_sdk(?!::plugins::api\b)|crate::(?:domain|engine_core|core_runtime|adapters|application)|flektor_provider_http|flektor_provider_aws_s3)\b"
)
PROVIDER_IMPORT = re.compile(r"\bflektor_provider_[A-Za-z0-9_]+\b")

CONNECTOR_ALLOWED_WORKSPACE = {"flektor-plugin-sdk", "flektor-contracts"}
CONNECTOR_SDK_NEUTRAL_IMPORT = re.compile(r"\bflektor_sdk::(?!plugins::api\b)")
DATA_VALIDATION_SDK_NEUTRAL_IMPORT = re.compile(
    r"\bflektor_sdk::(?!plugins::api\b|json_schema\b)"
)
JSON_SCHEMA_IMPORT = re.compile(r"^\s*(?:pub\s+)?use\s+([A-Za-z_]\w*)(?:::|;)", re.MULTILINE)
JSON_SCHEMA_FORBIDDEN_PATH = re.compile(r"\b(?:flektor_sdk|domain|contracts|plugins)::")
JSON_SCHEMA_ALLOWED_IMPORT_ROOTS = {
    "crate",
    "issue",
    "model",
    "regex_lite",
    "serde_json",
    "shape",
    "std",
    "super",
    "validator",
}
PUBLIC_USE_STATEMENT = re.compile(r"\bpub(?:\s*\([^)]*\))?\s+use\b[^;]*;", re.DOTALL)
PUBLIC_REEXPORT_ROOT = re.compile(
    r"^\s*pub(?:\s*\([^)]*\))?\s+use\s+([A-Za-z_]\w*)\s*::"
)
# Provider package crates intentionally expose their package constructor to their sidecar binary.
CROSS_CRATE_REEXPORT_FACADE_ALLOWLIST = {
    "connectors/data-validation/provider/src/lib.rs": "provider package entrypoint for its sidecar",
    "connectors/decision-table/provider/src/lib.rs": "provider package entrypoint for its sidecar",
    "connectors/reconcile/provider/src/lib.rs": "provider package entrypoint for its sidecar",
}
RUST_DOC_COMMENT_LINE = re.compile(r"(?m)^\s*(?:///|//!).*$")
CONNECTOR_PROVIDER_IDS = {
    "cache": "cache",
    "data-validation": "data-validation",
    "dataframe": "dataframe",
    "decision-table": "decision-table",
    "http": "http",
    "sql": "sql",
    "python": "python",
    "data-plane": "data-plane",
    "shell": "shell",
    "docker": "docker",
    "kubernetes": "kubernetes",
    "ssh": "ssh",
    "s3": "aws-s3",
    "reconcile": "reconcile",
    "messaging": "messaging",
}
CONNECTOR_PACKAGES = {
    f"flektor-connector-{connector}" for connector in CONNECTOR_PROVIDER_IDS
}
COLOCATED_PROVIDER_CONNECTORS = frozenset(
    {
        "cache",
        "data-plane",
        "dataframe",
        "docker",
        "http",
        "kubernetes",
        "messaging",
        "python",
        "s3",
        "shell",
        "sql",
        "ssh",
    }
)
INLINE_PROVIDER_CONNECTORS = frozenset(
    {"data-validation", "decision-table", "reconcile"}
)
SIDECAR_WRAPPER_CONNECTORS = frozenset(
    {"data-validation", "decision-table", "reconcile"}
)
SIDECAR_WRAPPER_PACKAGES = frozenset(
    f"flektor-connector-{connector}-provider"
    for connector in SIDECAR_WRAPPER_CONNECTORS
)
PROVIDER_PACKAGES = {
    f"flektor-connector-{connector}-provider"
    for connector, provider in CONNECTOR_PROVIDER_IDS.items()
    if connector in COLOCATED_PROVIDER_CONNECTORS
    or connector not in INLINE_PROVIDER_CONNECTORS
    or connector in SIDECAR_WRAPPER_CONNECTORS
} | SIDECAR_WRAPPER_PACKAGES
PROVIDER_ALLOWED_WORKSPACE = {
    *CONNECTOR_PACKAGES,
    "flektor-contracts",
    "flektor-host",
    "flektor-hosting-testkit",
    "flektor-plugin-sdk",
}
PROVIDER_ARCHITECTURAL_DEPENDENCY_EXCEPTIONS = {
    # Kafka needs the locally patched Rust wrapper to pin DNS-authorized broker addresses.
    "flektor-connector-messaging-provider": {"rdkafka"},
}
PROVIDER_FORBIDDEN_DEPENDENTS: set[str] = set()

CONNECTOR_INFRASTRUCTURE_IMPORT = re.compile(
    r"\b(?:reqwest|sqlx|polars|wasmtime|redis|rdkafka|git2|ssh2|kube|aws_sdk|"
    r"std::process|tokio::process|flektor_sdk::plugin_host|SidecarLauncher)\b"
)
CONNECTOR_HANDLER_IMPL = re.compile(r"\bimpl\s+OperatorHandler\b")

RUST_PRODUCTS = {
    "flektor-contracts",
    "flektor-core",
    "flektor-host",
    "flektor-plugin-sdk",
    "flektor-runtime",
    "flektor-sdk",
}
# RFC 0011 publishes the CLI and the support crates that it needs.
PUBLISHED_PROVIDERS = {
    "flektor-connector-http-provider",
    "flektor-connector-s3-provider",
}
CLI_PACKAGES = {
    "flektor-cli",
    "flektor-connector-decision-table",
    "flektor-connector-http",
    "flektor-connector-s3",
    "flektor-infrastructure-identity-oidc",
    *PUBLISHED_PROVIDERS,
}
PUBLISHED_PACKAGES = RUST_PRODUCTS
PUBLISHED_WORKSPACE_PACKAGES = RUST_PRODUCTS | CLI_PACKAGES
SDK_SUPPORT_DEPENDENCIES = {
    "flektor-contracts",
    "flektor-core",
    "flektor-host",
    "flektor-plugin-sdk",
    "flektor-runtime",
}
SENSITIVE_TRACE_FIELDS = re.compile(
    r"\b(?:payload|input|output|body|secret|token)\b"
)
DEBUG_OUTPUT_MACROS = re.compile(r"\b(?:eprintln|println|dbg)\s*!")
TRACING_MACRO = re.compile(r"\btracing\s*::\s*[A-Za-z_][A-Za-z0-9_]*\s*!\s*\(")
CREDENTIAL_COMPARISON = re.compile(
    r"\b(?:authorization|auth_token|bearer_token|launch_token|invocation_token)\b"
    r"[\s\S]{0,24}?(?:==|!=)|(?:==|!=)[\s\S]{0,24}?"
    r"\b(?:authorization|auth_token|bearer_token|launch_token|invocation_token)\b"
    r"|\bidentity\.token\b[\s\S]{0,24}?(?:==|!=)|(?:==|!=)[\s\S]{0,24}?"
    r"\bidentity\.token\b"
)
UTC_NOW_CALL = re.compile(
    r"\b(?:[A-Za-z_][A-Za-z0-9_]*\s*::\s*)*Utc\s*::\s*now\s*\("
)
CFG_TEST_MODULE = re.compile(
    r"#\s*\[\s*cfg\s*\(\s*test\s*\)\s*\]\s*mod\s+[A-Za-z_][A-Za-z0-9_]*\s*\{"
)
UTC_NOW_EXCEPTIONS = {
    "engine/host-api/src/domain/context/node.rs": (
        1,
        "the domain SystemClock implementation",
    ),
    "engine/host-api/src/domain/runtime/protocol.rs": (
        1,
        "ephemeral protocol negotiation metadata that is not persisted or replayed",
    ),
    "engine/host-api/src/entity/command.rs": (
        1,
        "the convenience constructor paired with new_at",
    ),
    "engine/host-api/src/ports/identity/model.rs": (
        1,
        "the convenience constructor paired with at",
    ),
    "engine/host-api/src/ports/placement.rs": (
        2,
        "convenience placement registration timestamps, outside workflow replay",
    ),
    "engine/host-api/src/queue/item.rs": (
        2,
        "convenience queue constructors paired with explicit-time variants",
    ),
    "apps/benchmarks/benches/telemetry_span_benchmark.rs": (
        1,
        "wall-clock measurement in the telemetry benchmark",
    ),
    "engine/runtime/src/clock.rs": (
        2,
        "SystemClock and the time-derived test id seed",
    ),
    "engine/runtime/src/adapters/audit.rs": (
        1,
        "in-memory audit fixture timestamps outside workflow replay",
    ),
    "engine/runtime/src/adapters/conformance.rs": (
        5,
        "shared adapter conformance fixtures use backend-independent wall-clock inputs",
    ),
    "engine/runtime/src/adapters/plugin/connector.rs": (
        1,
        "plugin invocation compatibility timestamp outside durable replay",
    ),
    "engine/runtime/src/adapters/remote/clock.rs": (
        2,
        "remote clock adapter captures explicit wall-clock readings",
    ),
    "engine/runtime/src/adapters/remote/services.rs": (
        1,
        "remote service fixture timestamp outside durable replay",
    ),
    "engine/runtime/src/adapters/test_support.rs": (
        1,
        "test support creates a wall-clock-scoped audit entry",
    ),
    "engine/runtime/src/workflow_registry.rs": (
        2,
        "wall-clock timestamps for process-local registry cache observation metadata, not persisted or replayed",
    ),
    "engine/runtime/src/local/volatile/event_bus.rs": (
        1,
        "timestamping process-local volatile event delivery",
    ),
    "engine/runtime/src/local/volatile/execution/control_receipts.rs": (
        3,
        "time-based control-receipt leases in the non-durable volatile execution store",
    ),
    "engine/runtime/src/local/volatile/execution/journal.rs": (
        2,
        "time-based leases and expiry in the non-durable volatile execution store",
    ),
    "engine/runtime/src/local/volatile/locks.rs": (
        1,
        "expiring process-local volatile locks",
    ),
    "engine/runtime/src/local/volatile/state.rs": (
        1,
        "timestamping process-local volatile state mutations",
    ),
    "engine/runtime/src/local/volatile/tests.rs": (
        16,
        "wall-clock values in tests of volatile expiry and event behavior",
    ),
    "engine/runtime/src/restart/test_support.rs": (
        2,
        "test-only restart fixtures backed by volatile stores",
    ),
}

SECURITY_SOURCE_ROOTS = (
    REPOSITORY_ROOT / "connectors",
    REPOSITORY_ROOT / "infrastructure",
    REPOSITORY_ROOT / "plugins",
    REPOSITORY_ROOT / "hosting" / "src",
    REPOSITORY_ROOT / "apps" / "loopback" / "src" / "bin",
    REPOSITORY_ROOT / "engine",
)
CONSTANT_TIME_TOKEN_SOURCES = {
    "hosting/src/transport_impl/connect_json.rs": "matches_bearer",
    "hosting/src/transport_impl/capability_service.rs": "matches_bearer",
    "hosting/src/embedded_host.rs": "matches_bearer",
    "hosting/src/plugin_host/server.rs": ".matches(",
    "hosting/src/plugin_host/supervisor.rs": ".matches(",
    "hosting/src/plugin_host/supervisor/authorization.rs": ".matches(",
}
ACCEPTED_TOKEN_WINDOW_SOURCES = {
    "apps/loopback/src/bin/flektor-engine-host.rs": "accepted_tokens.accepts(",
    "sdk/rust/src/host/internal.rs": "self.accepted_tokens.accepts(",
}
ACCEPTED_TOKEN_WINDOW_IMPLEMENTATION = "engine/host-api/src/ports/identity/accepted_tokens.rs"
NATIVE_CONSTANT_TIME_SOURCES = {
}


def is_vendored_third_party_source(relative_path: str) -> bool:
    """Return whether a Rust source path is an explicitly vendored upstream crate."""
    return any(relative_path.startswith(prefix) for prefix in VENDORED_THIRD_PARTY_SOURCE_PREFIXES)


@cache
def mask_rust_non_code(source: str) -> str:
    masked = list(source)
    index = 0
    length = len(source)

    def blank(start: int, end: int) -> None:
        for position in range(start, end):
            if masked[position] != "\n":
                masked[position] = " "

    while index < length:
        raw_start = MASK_RAW_STRING_START.match(source, index)
        if raw_start:
            hashes = raw_start.group(1)
            content_start = raw_start.end()
            terminator = '"' + hashes
            content_end = source.find(terminator, content_start)
            end = length if content_end < 0 else content_end + len(terminator)
            blank(index, end)
            index = end
            continue
        if source.startswith(("b\"", "c\""), index):
            quote = index + 1
        elif source[index] == '"':
            quote = index
        else:
            quote = -1
        if quote >= 0:
            cursor = quote + 1
            while cursor < length:
                if source[cursor] == "\\":
                    cursor += 2
                elif source[cursor] == '"':
                    cursor += 1
                    break
                else:
                    cursor += 1
            blank(index, cursor)
            index = cursor
            continue
        if source.startswith("//", index):
            end = source.find("\n", index)
            end = length if end < 0 else end
            blank(index, end)
            index = end
            continue
        if source.startswith("/*", index):
            cursor = index + 2
            depth = 1
            while cursor < length and depth:
                if source.startswith("/*", cursor):
                    depth += 1
                    cursor += 2
                elif source.startswith("*/", cursor):
                    depth -= 1
                    cursor += 2
                else:
                    cursor += 1
            blank(index, cursor)
            index = cursor
            continue
        if source[index] == "'":
            cursor = index + 1
            if cursor < length and source[cursor] == "\\":
                cursor += 1
                if cursor < length and source[cursor] == "u" and cursor + 1 < length and source[cursor + 1] == "{":
                    close_brace = source.find("}", cursor + 2)
                    cursor = close_brace + 1 if close_brace >= 0 else cursor + 1
                else:
                    cursor += 1
            elif cursor < length and source[cursor] not in "\n'":
                cursor += 1
            if cursor < length and source[cursor] == "'":
                blank(index, cursor + 1)
                index = cursor + 1
                continue
        index += 1
    return "".join(masked)


@cache
def rust_production_code(source: str) -> str:
    code = mask_rust_non_code(source)
    matches = list(CFG_TEST_MODULE.finditer(code))
    if not matches:
        return code
    masked = list(code)
    for match in matches:
        depth = 1
        cursor = match.end()
        while cursor < len(code) and depth:
            if code[cursor] == "{":
                depth += 1
            elif code[cursor] == "}":
                depth -= 1
            cursor += 1
        for position in range(match.start(), cursor):
            if masked[position] != "\n":
                masked[position] = " "
    return "".join(masked)


def utc_now_violations(
    relative_path: str,
    source: str,
    exceptions: dict[str, tuple[int, str]] | None = None,
) -> list[str]:
    allowed = UTC_NOW_EXCEPTIONS if exceptions is None else exceptions
    code = rust_production_code(source)
    matches = list(UTC_NOW_CALL.finditer(code))
    expected_count, reason = allowed.get(relative_path, (0, ""))
    violations: list[str] = []
    if len(matches) != expected_count:
        lines = [code.count("\n", 0, match.start()) + 1 for match in matches]
        if matches:
            locations = ", ".join(str(line) for line in lines)
            violations.append(
                f"{relative_path} has {len(matches)} production Utc::now() call(s) "
                f"at line(s) {locations}; expected {expected_count} classified exception(s)"
            )
        elif expected_count:
            violations.append(
                f"{relative_path} is missing {expected_count} classified Utc::now() "
                "exception(s); review the exception inventory"
            )
    if matches and expected_count and not reason:
        violations.append(f"{relative_path} has a Utc::now() exception without a reason")
    return violations


def check_utc_now_usage(errors: list[str]) -> None:
    roots = CORE_MODULE_ROOTS[:4]
    discovered: set[str] = set()
    for root in roots:
        if not root.is_dir():
            errors.append(f"expected clock-audit source root is missing: {root}")
            continue
        for path in sorted(root.rglob("*.rs")):
            relative = path.relative_to(REPOSITORY_ROOT).as_posix()
            if (
                path.name in {"test.rs", "tests.rs"}
                or path.name.endswith("_tests.rs")
                or {"tests", "benches"}.intersection(path.relative_to(root).parts)
            ):
                continue
            discovered.add(relative)
            errors.extend(utc_now_violations(relative, path.read_text(encoding="utf-8")))

    for relative, (expected_count, reason) in UTC_NOW_EXCEPTIONS.items():
        if not reason:
            errors.append(f"{relative} has a Utc::now() exception without a classification")
        if relative not in discovered:
            path = REPOSITORY_ROOT / relative
            if not path.is_file():
                errors.append(f"classified Utc::now() source is missing from the repository: {relative}")
                continue
            discovered.add(relative)
            errors.extend(utc_now_violations(relative, path.read_text(encoding="utf-8")))


class SleepGuard:
    """Reject real sleeps in test code unless an allowlist entry justifies each one.

    Test code is any file under a `tests/` directory, a `test.rs`, `tests.rs`, `*_tests.rs`, or
    `test_support.rs` file, and every `#[cfg(test)]` module of another file. An entry in
    `scripts/config/sleep-allowlist.json` names a path, the exact number of sleeps it may contain, and
    the reason a simulated clock or explicit synchronization cannot replace them.
    """

    SLEEP_CALL = re.compile(
        r"(?<![.\w])(?<!fn )(?:(?:tokio\s*::\s*time|std\s*::\s*thread|thread|time)\s*::\s*)?sleep\s*\("
    )
    SLEEP_ALIAS = re.compile(r"\bsleep\s+as\s+([A-Za-z_][A-Za-z0-9_]*)")
    TEST_MODULE = re.compile(
        r"#\s*\[\s*cfg\s*\(\s*(?:test\b|(?:all|any)\s*\([^]]*\btest\b[^]]*\)|"
        r"feature\s*=\s*['\"]testing['\"])[^\]]*\]\s*"
        r"(?:#\s*\[[^\]]*\]\s*)*"
        r"(?:pub(?:\([^)]*\))?\s+)?mod\s+[A-Za-z_][A-Za-z0-9_]*\s*\{"
    )
    TEST_FILE_NAMES = {
        "test.rs",
        "tests.rs",
        "test_support.rs",
        "conformance.rs",
        "fault_injection.rs",
        "fixtures.rs",
    }
    SOURCE_ROOTS = (
        "apps",
        "connectors",
        "crates",
        "engine",
        "hosting",
        "infrastructure",
        "plugins",
        "sdk",
        "tests",
        "transport",
    )

    def __init__(self, allowlist: dict[str, tuple[int, str]]) -> None:
        self.allowlist = allowlist

    @classmethod
    def from_file(cls, path: Path) -> "SleepGuard":
        data = json.loads(path.read_text(encoding="utf-8"))
        if data.get("schemaVersion") != 1 or not isinstance(data.get("entries"), list):
            raise ValueError("sleep allowlist has an unsupported or malformed schema")
        return cls(
            {
                entry["path"]: (int(entry["count"]), str(entry.get("reason", "")))
                for entry in data["entries"]
            }
        )

    @classmethod
    def sleep_calls(cls, code: str) -> re.Pattern[str]:
        """Return the sleep call pattern, extended with every `sleep as Alias` import in the file.

        The import rule requires short names, so a file can call `tokio::time::sleep` as
        `TimeSleep(...)`; an alias must not hide the call from this guard.
        """
        aliases = sorted({match.group(1) for match in cls.SLEEP_ALIAS.finditer(code)})
        if not aliases:
            return cls.SLEEP_CALL
        alias_calls = "|".join(re.escape(alias) for alias in aliases)
        return re.compile(rf"{cls.SLEEP_CALL.pattern}|(?<![.\w])(?:{alias_calls})\s*\(")

    @classmethod
    def is_test_file(cls, relative_path: str) -> bool:
        path = Path(relative_path)
        return (
            path.name in cls.TEST_FILE_NAMES
            or path.name.endswith("_tests.rs")
            or "tests" in path.parts[:-1]
        )

    @classmethod
    def test_code(cls, relative_path: str, source: str) -> str:
        code = mask_rust_non_code(source)
        if cls.is_test_file(relative_path):
            return code
        masked = [" " if char != "\n" else char for char in code]
        for match in cls.TEST_MODULE.finditer(code):
            depth = 1
            cursor = match.end()
            while cursor < len(code) and depth:
                if code[cursor] == "{":
                    depth += 1
                elif code[cursor] == "}":
                    depth -= 1
                cursor += 1
            masked[match.start() : cursor] = code[match.start() : cursor]
        return "".join(masked)

    def violations(self, sources: dict[str, str]) -> list[str]:
        found: dict[str, list[int]] = {}
        for relative, source in sources.items():
            if is_vendored_third_party_source(relative):
                continue
            code = self.test_code(relative, source)
            lines = [
                code.count("\n", 0, match.start()) + 1
                for match in self.sleep_calls(mask_rust_non_code(source)).finditer(code)
            ]
            if lines:
                found[relative] = lines
        violations: list[str] = []
        for relative, lines in sorted(found.items()):
            expected, reason = self.allowlist.get(relative, (0, ""))
            if len(lines) != expected:
                locations = ", ".join(str(line) for line in lines)
                violations.append(
                    f"{relative} has {len(lines)} real sleep(s) in test code at line(s) {locations}; "
                    f"expected {expected} allowlisted in scripts/config/sleep-allowlist.json"
                )
            elif not reason.strip():
                violations.append(f"{relative} has an allowlisted sleep without a reason")
        for relative, (expected, reason) in sorted(self.allowlist.items()):
            if relative not in found and relative in sources:
                violations.append(
                    f"{relative} no longer sleeps in test code; remove its sleep allowlist entry"
                )
            elif relative not in sources:
                violations.append(f"allowlisted sleep source is missing: {relative}")
            if expected < 1 or not reason.strip():
                violations.append(f"{relative} has a malformed sleep allowlist entry")
        return violations

    @classmethod
    def read_sources(cls) -> dict[str, str]:
        sources: dict[str, str] = {}
        for root_name in cls.SOURCE_ROOTS:
            root = REPOSITORY_ROOT / root_name
            if not root.is_dir():
                continue
            for path in root.rglob("*.rs"):
                if {"target", ".git", "node_modules"}.intersection(path.parts):
                    continue
                sources[path.relative_to(REPOSITORY_ROOT).as_posix()] = path.read_text(encoding="utf-8")
        return sources


def check_test_sleeps(errors: list[str]) -> None:
    try:
        guard = SleepGuard.from_file(SLEEP_ALLOWLIST_PATH)
    except (OSError, ValueError, KeyError, json.JSONDecodeError) as error:
        errors.append(f"could not read the sleep allowlist: {error}")
        return
    errors.extend(guard.violations(SleepGuard.read_sources()))


def rust_debug_output_violations(source: str) -> list[str]:
    code = rust_production_code(source)
    violations = ["stdout/debug macro"] if DEBUG_OUTPUT_MACROS.search(code) else []
    if CREDENTIAL_COMPARISON.search(code):
        violations.append("credential equality comparison")
    for match in TRACING_MACRO.finditer(code):
        opening = code.find("(", match.start(), match.end())
        depth = 1
        cursor = opening + 1
        while cursor < len(code) and depth:
            if code[cursor] == "(":
                depth += 1
            elif code[cursor] == ")":
                depth -= 1
            cursor += 1
        if SENSITIVE_TRACE_FIELDS.search(code[opening + 1 : cursor - 1]):
            violations.append("sensitive tracing field")
    return violations


def is_security_production_source(path: Path) -> bool:
    relative = path.relative_to(REPOSITORY_ROOT)
    return (
        path.suffix == ".rs"
        and not is_vendored_third_party_source(relative.as_posix())
        and path.name != "build.rs"
        and not path.name.endswith("_tests.rs")
        and not {"tests", "docs"}.intersection(relative.parts)
        and (
            "bin" not in relative.parts
            or relative.as_posix() == "apps/loopback/src/bin/flektor-engine-host.rs"
        )
    )


def check_security_logging(errors: list[str]) -> None:
    for root in SECURITY_SOURCE_ROOTS:
        if not root.is_dir():
            errors.append(f"expected security source root is missing: {root}")
            continue
        for path in sorted(root.rglob("*.rs")):
            if not is_security_production_source(path):
                continue
            violations = rust_debug_output_violations(path.read_text(encoding="utf-8"))
            if path.relative_to(REPOSITORY_ROOT).as_posix() == "apps/loopback/src/bin/flektor-engine-host.rs":
                # The CLI boundary reports its sanitized top-level error to stderr.
                violations = [violation for violation in violations if violation != "stdout/debug macro"]
            if violations:
                relative = path.relative_to(REPOSITORY_ROOT).as_posix()
                errors.append(f"{relative} contains forbidden production logging: {', '.join(violations)}")


def test_support_guard_violations(sources: dict[str, str]) -> list[str]:
    violations: list[str] = []
    accepted_allow_paths = set(TEST_SUPPORT_MODULES) | {VOLATILE_MODULE_PATH}
    allow_attribute = re.compile(
        r"#\s*!?\s*\[\s*allow\s*\((?=[^)]*clippy::(?:unwrap_used|expect_used))[^)]*\)\s*\]"
    )
    for relative, source in sources.items():
        if is_vendored_third_party_source(relative):
            continue
        for match in allow_attribute.finditer(source):
            if (
                relative not in accepted_allow_paths or not match.group(0).startswith("#!")
            ):
                violations.append(f"{relative} has an unwrap/expect allow outside test-support modules")
            elif len(allow_attribute.findall(source)) != 1 or not TEST_SUPPORT_ALLOW.search(source):
                violations.append(f"{relative} must use one module-level unwrap/expect allow")
        scoped_test_allows = list(TEST_TARGET_ALLOW_ATTRIBUTE.finditer(source))
        if scoped_test_allows:
            is_test_target = "tests" in Path(relative).parts or relative in TEST_TARGET_ALLOW_FILES
            exact_allows = [
                match
                for match in scoped_test_allows
                if TEST_TARGET_ALLOW.fullmatch(match.group(0))
            ]
            if not is_test_target or len(exact_allows) != 1 or len(scoped_test_allows) != 1:
                violations.append(f"{relative} has a test-only unwrap/expect allow outside a test target")

    test_support_fixture = "sdk/rust/src/host/connector_profile/tests.rs"
    parent = sources.get("sdk/rust/src/host/connector_profile.rs", "")
    if test_support_fixture in sources and not re.search(
        r'#\[cfg\(all\(test,\s*feature\s*=\s*"http"\)\)\]\s*mod tests\s*;',
        parent,
    ):
        violations.append(
            f"{test_support_fixture} must remain behind the HTTP test gate in sdk/rust/src/host/connector_profile.rs"
        )

    for relative, (parent_path, module_name) in TEST_SUPPORT_MODULES.items():
        source = sources.get(relative)
        parent = sources.get(parent_path)
        if source is None:
            violations.append(f"test-support module is missing: {relative}")
            continue
        if parent is None:
            violations.append(f"test-support parent module is missing: {parent_path}")
            continue
        if not TEST_SUPPORT_ALLOW.search(source):
            violations.append(f"{relative} must declare its module-level unwrap/expect allow")
        if not re.search(r"(?m)^\s*//!.*(?:test|testing|fixture|conformance)", source, re.IGNORECASE):
            violations.append(f"{relative} must document its test-support purpose")
        declaration = re.compile(
            rf'#\[\s*cfg\((?=[^\]]*(?:\btest\b|feature\s*=\s*"testing"))[^\]]*\)\s*\]\s*(?:#\[\s*path\s*=\s*"[^"]+"\s*\]\s*)?(?:pub(?:\([^)]*\))?\s+)?mod\s+{re.escape(module_name)}\b'
        )
        if not declaration.search(parent):
            violations.append(
                f"{relative} must remain behind cfg(test) or cfg(feature = \"testing\") in {parent_path}"
            )
    volatile_source = sources.get(VOLATILE_MODULE_PATH)
    volatile_parent = sources.get("engine/runtime/src/local/mod.rs")
    if volatile_source is None:
        violations.append(f"volatile module is missing: {VOLATILE_MODULE_PATH}")
    elif not re.search(r"(?m)^\s*//!.*volatile", volatile_source, re.IGNORECASE):
        violations.append(f"{VOLATILE_MODULE_PATH} must document its volatile port purpose")
    if volatile_parent is None or not re.search(
        r'#\[\s*cfg\((?=[^\]]*feature\s*=\s*"protocol")[^\]]*\)\]\s*pub\s+mod\s+volatile\b',
        volatile_parent,
    ):
        violations.append(
            f"{VOLATILE_MODULE_PATH} must be gated to tests, testing, or protocol Host builds"
        )
    return violations


@cache
def rust_code_mask(source: str) -> str:
    masked = list(source)
    index = 0
    state = "code"
    block_depth = 0
    raw_end = ""
    while index < len(source):
        if state == "line_comment":
            if source[index] == "\n":
                state = "code"
            else:
                masked[index] = " "
            index += 1
            continue
        if state == "block_comment":
            if source.startswith("/*", index):
                block_depth += 1
                masked[index : index + 2] = "  "
                index += 2
            elif source.startswith("*/", index):
                block_depth -= 1
                masked[index : index + 2] = "  "
                index += 2
                if block_depth == 0:
                    state = "code"
            else:
                if source[index] != "\n":
                    masked[index] = " "
                index += 1
            continue
        if state == "string":
            char = source[index]
            if char == "\\":
                masked[index] = " "
                if index + 1 < len(source):
                    if source[index + 1] != "\n":
                        masked[index + 1] = " "
                    index += 2
                else:
                    index += 1
            elif char == '"':
                masked[index] = " "
                state = "code"
                index += 1
            else:
                if char != "\n":
                    masked[index] = " "
                index += 1
            continue
        if state == "raw_string":
            if source.startswith(raw_end, index):
                masked[index : index + len(raw_end)] = " " * len(raw_end)
                index += len(raw_end)
                state = "code"
            else:
                if source[index] != "\n":
                    masked[index] = " "
                index += 1
            continue

        if source.startswith("//", index):
            masked[index : index + 2] = "  "
            index += 2
            state = "line_comment"
        elif source.startswith("/*", index):
            masked[index : index + 2] = "  "
            index += 2
            state = "block_comment"
            block_depth = 1
        else:
            raw_start = CODE_RAW_STRING_START.match(source, index)
            if raw_start:
                raw_end = '"' + (raw_start.group(1) or "")
                end = raw_start.end()
                masked[index:end] = " " * (end - index)
                index = end
                state = "raw_string"
            elif source[index] == '"':
                masked[index] = " "
                state = "string"
                index += 1
            elif source[index] == "'" and (character := CHARACTER_LITERAL.match(source, index)):
                masked[index : character.end()] = " " * (character.end() - index)
                index = character.end()
            else:
                index += 1
    return "".join(masked)


def unsafe_owner_guard_violations(sources: dict[str, str]) -> list[str]:
    violations: list[str] = []
    scanned_sources = {
        relative: rust_code_mask(source)
        for relative, source in sources.items()
        if relative not in UNSAFE_TEST_SOURCE_ALLOWLIST
        and not is_vendored_third_party_source(relative)
    }

    for relative, declarations in UNSAFE_OWNER_ALLOW_DECLARATIONS.items():
        code = scanned_sources.get(relative)
        source = sources.get(relative)
        if code is None or source is None:
            violations.append(f"unsafe owner declaration source is missing: {relative}")
            continue
        for declaration in declarations:
            matches = list(declaration.finditer(source))
            if len(matches) != 1:
                violations.append(
                    f"{relative} must contain exactly one documented unsafe owner module declaration"
                )
            for match in reversed(matches):
                code = code[: match.start()] + " " * (match.end() - match.start()) + code[match.end() :]
        scanned_sources[relative] = code

    for relative, code in scanned_sources.items():
        has_lint_exception = UNSAFE_LINT_EXCEPTION.search(code)
        if has_lint_exception:
            violations.append(
                f"{relative} has an unsafe_code allow/expect outside an owner module declaration"
            )
        if not UNSAFE_TOKEN.search(code):
            continue
        is_owner = relative in UNSAFE_OWNER_SOURCE_FILES or any(
            relative.startswith(prefix) for prefix in UNSAFE_OWNER_SOURCE_PREFIXES
        )
        if not is_owner:
            violations.append(f"{relative} contains unsafe code outside a declared owner")
    return violations


def free_function_definitions(
    source: str, relative_path: str = ""
) -> list[tuple[str, bool, str, str, int, tuple[str, ...]]]:
    """Return module-level Rust function definitions, their constness, attributes, and signature."""
    code = rust_production_code(source)
    definitions: list[tuple[str, bool, str, str, int, tuple[str, ...]]] = []
    scopes: list[tuple[str, str | None]] = []
    pending_scope: tuple[str, str | None] | None = None
    source_module = source_module_path(relative_path)
    offset = 0

    for line in code.splitlines(keepends=True):
        function = FREE_FUNCTION.match(line)
        current_scope = scopes[-1][0] if scopes else "module"
        body = False
        if function is not None:
            tail = code[offset + function.end() :]
            boundary = re.search(r"[;{]", tail)
            body = boundary is not None and tail[boundary.start()] == "{"
            if body and current_scope in {"module", "mod"}:
                name = function.group(1)
                line_start = offset + function.start()
                prefix_start = max(
                    code.rfind("}", 0, line_start),
                    code.rfind(";", 0, line_start),
                    code.rfind("{", 0, line_start),
                ) + 1
                attributes = source[prefix_start:line_start]
                signature_end = offset + function.end()
                signature = source[line_start:signature_end]
                if name != "main" and not CFG_TEST_ATTRIBUTE.search(attributes):
                    c_export = re.search(r'\bextern\s+"C"', signature) and re.search(
                        r"\b(?:no_mangle|export_name)\b", attributes
                    )
                    if not c_export:
                        line_number = code.count("\n", 0, line_start) + 1
                        module_path = source_module + tuple(
                            module_name
                            for scope, module_name in scopes
                            if scope == "mod" and module_name is not None
                        )
                        definitions.append(
                            (
                                name,
                                bool(re.search(r"\bconst\s+", function.group(0))),
                                attributes,
                                signature,
                                line_number,
                                module_path,
                            )
                        )
            if body:
                pending_scope = ("function", None)
        else:
            header = ITEM_SCOPE_HEADER.match(line)
            if header is not None:
                pending_scope = (header.group("kind"), header.group("name"))

        for character in line:
            if character == "{":
                scopes.append(pending_scope or ("block", None))
                pending_scope = None
            elif character == "}":
                if scopes:
                    scopes.pop()
                pending_scope = None
            elif character == ";":
                pending_scope = None
        offset += len(line)

    return definitions


def serde_callback_references(source: str) -> set[str]:
    """Find callback paths referenced by local serde attributes."""
    code = mask_rust_non_code(source)
    callbacks: set[str] = set()
    for start in SERDE_ATTRIBUTE_START.finditer(code):
        opening = code.find("[", start.start(), start.end())
        depth = 0
        closing = -1
        for index in range(opening, len(code)):
            if code[index] == "[":
                depth += 1
            elif code[index] == "]":
                depth -= 1
                if depth == 0:
                    closing = index
                    break
        if closing < 0:
            continue
        attribute = source[start.start() : closing + 1]
        for reference in SERDE_CALLBACK.finditer(attribute):
            path = reference.group("path")
            if reference.group("kind") == "with":
                callbacks.update({f"{path}::serialize", f"{path}::deserialize"})
            else:
                callbacks.add(path)
    return callbacks


def serde_callback_names(source: str) -> set[str]:
    """Return final callback path components for same-module checks and focused tests."""
    return {
        reference.rsplit("::", maxsplit=1)[-1]
        for reference in serde_callback_references(source)
    }


def source_module_path(relative_path: str) -> tuple[str, ...]:
    """Derive the Rust module path contributed by a source file's position under `src`."""
    if not relative_path:
        return ()
    parts = Path(relative_path).with_suffix("").parts
    source_index = max((index for index, part in enumerate(parts) if part == "src"), default=-1)
    module_parts = parts[source_index + 1 :] if source_index >= 0 else parts
    if module_parts and module_parts[-1] in {"lib", "main", "mod"}:
        module_parts = module_parts[:-1]
    return tuple(module_parts)


def is_free_function_test_source(relative_path: str) -> bool:
    path = Path(relative_path)
    parts = {part.lower() for part in path.parts}
    name = path.name.lower()
    return (
        bool(parts & {"tests", "benches", "testkit", "fixtures"})
        or name.endswith(("test.rs", "tests.rs"))
        or "test_support" in name
        or "testkit" in name
        or "fixture" in name
        or name == "reference.rs"
    )


def cfg_test_module_sources(sources: dict[str, str]) -> set[str]:
    """Resolve external modules included only through `#[cfg(test)]` declarations."""
    paths = set(sources)
    test_sources: set[str] = set()
    for relative, source in sources.items():
        code = mask_rust_non_code(source)
        parent = Path(relative).parent
        for match in CFG_TEST_MODULE_FILE.finditer(code):
            name = match.group("name")
            for candidate in (parent / f"{name}.rs", parent / name / "mod.rs"):
                normalized = candidate.as_posix()
                if normalized in paths:
                    test_sources.add(normalized)
    return test_sources


def const_context_function_names(source: str) -> set[str]:
    """Find calls in const and static item initializers so those const fns are not counted."""
    code = rust_production_code(source)
    names: set[str] = set()
    for item in CONST_CONTEXT_ITEM.finditer(code):
        names.update(match.group(1) for match in CALL_NAME.finditer(item.group("expression")))
    return names


def free_function_inventory_violations(
    sources: dict[str, str], source_owners: dict[str, str], inventory: object
) -> list[str]:
    """Enforce a per-crate free-function count and validate its reviewed exceptions."""
    if not isinstance(inventory, dict) or set(inventory) != {"schemaVersion", "crates", "allowlist"}:
        return ["free-function inventory fields differ from the expected schema"]
    if (
        not isinstance(inventory["schemaVersion"], int)
        or isinstance(inventory["schemaVersion"], bool)
        or inventory["schemaVersion"] != 1
    ):
        return ["unsupported free-function inventory schema version"]
    recorded = inventory["crates"]
    allowlist = inventory["allowlist"]
    if not isinstance(recorded, dict) or not isinstance(allowlist, dict):
        return ["free-function inventory crates and allowlist must be objects"]
    for owner, count in recorded.items():
        if not isinstance(owner, str) or not owner or not isinstance(count, int) or isinstance(count, bool) or count < 0:
            return [f"invalid free-function baseline for crate {owner!r}"]
    for function, reason in allowlist.items():
        if (
            not isinstance(function, str)
            or not FREE_FUNCTION_ALLOWLIST_KEY.fullmatch(function)
            or not isinstance(reason, str)
            or not reason.strip()
        ):
            return [f"invalid free-function allowlist entry: {function!r}"]

    owners = set(source_owners.values())
    counts = {owner: 0 for owner in owners}
    const_names: dict[str, set[str]] = {owner: set() for owner in owners}
    test_sources = cfg_test_module_sources(sources)
    test_sources.update(path for path in sources if is_free_function_test_source(path))
    callbacks_by_source = {
        path: {
            reference
            for reference in serde_callback_references(source)
            if "::" not in reference
        }
        for path, source in sources.items()
    }
    callback_references_by_owner: dict[str, set[str]] = {owner: set() for owner in owners}
    for path, source in sources.items():
        owner = source_owners.get(path)
        if owner is not None and path not in test_sources:
            for reference in serde_callback_references(source):
                normalized = reference.removeprefix("::")
                while normalized.startswith(("crate::", "self::", "super::")):
                    normalized = normalized.split("::", maxsplit=1)[1]
                callback_references_by_owner[owner].add(normalized)
    for path, source in sources.items():
        owner = source_owners.get(path)
        if owner is not None and path not in test_sources:
            const_names.setdefault(owner, set()).update(const_context_function_names(source))

    used_allowlist: set[str] = set()
    for path, source in sources.items():
        owner = source_owners.get(path)
        if owner is None or path in test_sources:
            continue
        callback_names = callbacks_by_source[path]
        for name, is_const, _attributes, _signature, line_number, module_path in free_function_definitions(
            source, path
        ):
            qualified_name = "::".join((*module_path, name))
            cross_source_callback = any(
                "::" in reference and qualified_name.endswith(reference)
                for reference in callback_references_by_owner.get(owner, set())
            )
            if (
                name in callback_names
                or cross_source_callback
                or (is_const and name in const_names.get(owner, set()))
            ):
                continue
            key = f"{path}:{line_number}::{name}"
            if key in allowlist:
                used_allowlist.add(key)
                continue
            counts[owner] += 1

    errors: list[str] = []
    for function in sorted(set(allowlist) - used_allowlist):
        errors.append(f"stale free-function allowance at {function}")
    for owner in sorted(owners - set(recorded)):
        errors.append(f"{owner} has no free-function baseline")
    for owner in sorted(set(recorded) - owners):
        errors.append(f"free-function baseline refers to missing crate {owner}")
    for owner in sorted(owners & set(recorded)):
        if counts[owner] > recorded[owner]:
            errors.append(
                f"{owner} has {counts[owner]} production free functions; baseline is {recorded[owner]}"
            )
    return errors


def expect_usage_inventory(sources: dict[str, str]) -> dict[str, dict[str, int]]:
    inventory: dict[str, dict[str, int]] = {}
    for relative, source in sources.items():
        if is_vendored_third_party_source(relative):
            continue
        code = rust_code_mask(source)
        for function in RUST_FUNCTION.finditer(code):
            previous_close = max(code.rfind("}", 0, function.start()), code.rfind(";", 0, function.start()))
            attributes = source[previous_close + 1 : function.start()]
            expected_lints = {
                "expect" if match.group(1) == "expect_used" else "unwrap"
                for match in EXPECT_ATTRIBUTE.finditer(attributes)
            }
            if not expected_lints:
                continue
            opening = code.find("{", function.end())
            if opening < 0:
                continue
            depth = 0
            closing = opening
            while closing < len(code):
                if code[closing] == "{":
                    depth += 1
                elif code[closing] == "}":
                    depth -= 1
                    if depth == 0:
                        break
                closing += 1
            if depth != 0:
                continue
            body = code[opening + 1 : closing]
            counts = {
                "expect": sum(1 for match in EXPECT_CALL.finditer(body) if match.group(1).startswith("expect")),
                "unwrap": sum(1 for match in EXPECT_CALL.finditer(body) if match.group(1).startswith("unwrap")),
            }
            key = f"{relative}::{function.group(1)}"
            current = inventory.setdefault(key, {"expect": 0, "unwrap": 0})
            for lint in expected_lints:
                current[lint] += counts[lint]
    return inventory


def expect_inventory_guard_violations(
    sources: dict[str, str], inventory: dict[str, dict[str, int]]
) -> list[str]:
    current = expect_usage_inventory(sources)
    violations: list[str] = []
    for key in sorted(set(current) | set(inventory)):
        expected = inventory.get(key, {"expect": 0, "unwrap": 0})
        actual = current.get(key, {"expect": 0, "unwrap": 0})
        if expected != actual:
            violations.append(f"{key} changed triaged unwrap/expect usage: expected {expected}, found {actual}")
    return violations


def check_test_support_modules(errors: list[str]) -> None:
    sources: dict[str, str] = {}
    for root_name in (
        "apps",
        "connectors",
        "crates",
        "engine",
        "extensions",
        "hosting",
        "infrastructure",
        "plugins",
        "sdk",
        "tests",
        "transport",
    ):
        root = REPOSITORY_ROOT / root_name
        if not root.is_dir():
            continue
        for path in root.rglob("*.rs"):
            if {"target", ".git"}.intersection(path.parts):
                continue
            relative = path.relative_to(REPOSITORY_ROOT).as_posix()
            sources[relative] = path.read_text(encoding="utf-8")
    errors.extend(test_support_guard_violations(sources))
    try:
        inventory_data = json.loads(EXPECT_USAGE_INVENTORY_PATH.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        errors.append(f"could not read unwrap/expect inventory: {error}")
        return
    if inventory_data.get("schemaVersion") != 1 or not isinstance(
        inventory_data.get("functions"), dict
    ):
        errors.append("unwrap/expect inventory has an unsupported or malformed schema")
        return
    errors.extend(expect_inventory_guard_violations(sources, inventory_data["functions"]))


FIRST_PARTY_RUST_SOURCE_ROOTS = (
    "apps",
    "connectors",
    "crates",
    "engine",
    "extensions",
    "hosting",
    "infrastructure",
    "plugins",
    "src",
    "tests",
    "transport",
    "sdk",
)


def first_party_rust_sources() -> dict[str, str]:
    sources: dict[str, str] = {}
    for root_name in FIRST_PARTY_RUST_SOURCE_ROOTS:
        root = REPOSITORY_ROOT / root_name
        if not root.is_dir():
            continue
        for path in root.rglob("*.rs"):
            if {"target", ".git"}.intersection(path.parts):
                continue
            relative = path.relative_to(REPOSITORY_ROOT).as_posix()
            sources[relative] = path.read_text(encoding="utf-8")
    return sources


def check_unsafe_owners(errors: list[str]) -> None:
    errors.extend(unsafe_owner_guard_violations(first_party_rust_sources()))


INLINE_MODULE_PATH_USE = re.compile(r"(?<![\w$])(?:pub(?:\s*\([^()]*\))?\s+)?use\s[^;]*;")
INLINE_MODULE_PATH_MACRO_RULES = re.compile(r"\bmacro_rules!\s*\w+\s*([{(\[])")
INLINE_MODULE_PATH_VISIBILITY = re.compile(r"\(\s*in\s*$")
INLINE_MODULE_PATH_RELATIVE = re.compile(r"(?<![\w$:.])(?:crate|super|self)(?:::\w+)+")
INLINE_MODULE_PATH_CRATE = re.compile(r"(?<![\w$:.])(flektor_\w+)(?:::\w+)+")


def blank_preserving_newlines(source: str, start: int, end: int) -> str:
    return source[:start] + re.sub(r"[^\n]", " ", source[start:end]) + source[end:]


def inline_module_path_code(source: str) -> str:
    code = rust_code_mask(source)
    for match in INLINE_MODULE_PATH_MACRO_RULES.finditer(code):
        opener = match.end() - 1
        closer = {"{": "}", "(": ")", "[": "]"}[code[opener]]
        depth = 0
        for index in range(opener, len(code)):
            if code[index] == code[opener]:
                depth += 1
            elif code[index] == closer:
                depth -= 1
                if depth == 0:
                    code = blank_preserving_newlines(code, opener, index + 1)
                    break
    for match in list(INLINE_MODULE_PATH_USE.finditer(code)):
        code = blank_preserving_newlines(code, match.start(), match.end())
    return code


def inline_module_path_violations(
    sources: dict[str, str], workspace_crates: set[str]
) -> list[str]:
    violations = []
    for path, source in sorted(sources.items()):
        code = inline_module_path_code(source)
        matches = list(INLINE_MODULE_PATH_RELATIVE.finditer(code))
        for match in INLINE_MODULE_PATH_CRATE.finditer(code):
            if match.group(1) in workspace_crates:
                matches.append(match)
        for match in sorted(matches, key=lambda item: item.start()):
            if INLINE_MODULE_PATH_VISIBILITY.search(code[max(0, match.start() - 24) : match.start()]):
                continue
            line = source.count("\n", 0, match.start()) + 1
            violations.append(
                f"{path}:{line}: inline path `{match.group(0)}` must be imported with `use` "
                "at the top of its module"
            )
    return violations


def check_inline_module_paths(errors: list[str], workspace_crates: set[str]) -> None:
    errors.extend(inline_module_path_violations(first_party_rust_sources(), workspace_crates))


def check_constant_time_token_sources(errors: list[str]) -> None:
    for relative, required in CONSTANT_TIME_TOKEN_SOURCES.items():
        path = REPOSITORY_ROOT / relative
        if not path.is_file():
            errors.append(f"constant-time token source is missing: {relative}")
            continue
        source = path.read_text(encoding="utf-8")
        if "ConstantTimeToken" not in source or required not in source:
            errors.append(f"{relative} must authenticate through ConstantTimeToken")
    for relative, required in ACCEPTED_TOKEN_WINDOW_SOURCES.items():
        path = REPOSITORY_ROOT / relative
        if not path.is_file():
            errors.append(f"accepted-token window source is missing: {relative}")
            continue
        if required not in path.read_text(encoding="utf-8"):
            errors.append(f"{relative} must authenticate through AcceptedTokens")
    accepted_tokens_path = REPOSITORY_ROOT / ACCEPTED_TOKEN_WINDOW_IMPLEMENTATION
    if not accepted_tokens_path.is_file():
        errors.append(f"accepted-token window implementation is missing: {ACCEPTED_TOKEN_WINDOW_IMPLEMENTATION}")
    else:
        accepted_tokens_source = accepted_tokens_path.read_text(encoding="utf-8")
        if "ConstantTimeEq" not in accepted_tokens_source or ".ct_eq(" not in accepted_tokens_source:
            errors.append(
                f"{ACCEPTED_TOKEN_WINDOW_IMPLEMENTATION} must compare token values in constant time"
            )
    for relative, required in NATIVE_CONSTANT_TIME_SOURCES.items():
        path = REPOSITORY_ROOT / relative
        if not path.is_file():
            errors.append(f"native constant-time token source is missing: {relative}")
            continue
        if required not in path.read_text(encoding="utf-8"):
            errors.append(f"{relative} must use {required}")
    debug_switch_sources = (
        REPOSITORY_ROOT / "hosting" / "src" / "transport_impl" / "engine_service.rs",
        REPOSITORY_ROOT / "sdk" / "typescript" / "packages" / "client" / "src" / "protocol-worker-session.ts",
    )
    for path in debug_switch_sources:
        if "FLEKTOR_GRAPH_NODE_DEBUG" in path.read_text(encoding="utf-8"):
            relative = path.relative_to(REPOSITORY_ROOT).as_posix()
            errors.append(f"{relative} must not emit worker diagnostics behind FLEKTOR_GRAPH_NODE_DEBUG")


def cargo_metadata() -> dict[str, object]:
    result = subprocess.run(
        ["cargo", "metadata", "--format-version", "1", "--no-deps", "--locked"],
        cwd=REPOSITORY_ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    return json.loads(result.stdout)


SDK_HIDDEN_PUBLIC_ITEM = re.compile(
    r"#\[\s*doc\s*\(\s*hidden\s*\)\s*\]"
    r"(?:\s*#\[[^\]]*\])*\s*pub\s+"
    r"(?!\s*(?:\(|in\b))"
)

# These declarations intentionally publish stable SDK facade names for types that remain
# implemented in private source modules. Keep this list exact: a new private-path export needs
# an explicit API review instead of silently entering the published surface.
SDK_PRIVATE_PATH_REEXPORT_ALLOWLIST = {
    "sdk/rust/src/host.rs": {
        "pub use crate::host::internal::HostServerOptions as ListenerOptions;",
        "pub use crate::host::internal::{ HostAdminServerOptions, HostServer, HostServerError, HostServerOptions, StartedHostServer, configured_durability_adapters, };",
    },
}
SDK_PRIVATE_PATH_SEGMENT = re.compile(r"(?:^|::)internal(?:\s*::|$)")
SDK_PUBLIC_USE = re.compile(r"^\s*pub\s+use\s+(.+?);", re.DOTALL | re.MULTILINE)


def sdk_hidden_public_violations(sources: dict[str, str]) -> list[str]:
    violations: list[str] = []
    for relative, source in sorted(sources.items()):
        code = RustSource.mask_non_code(source)
        for match in SDK_HIDDEN_PUBLIC_ITEM.finditer(code):
            line = code.count("\n", 0, match.start()) + 1
            violations.append(
                f"{relative}:{line} exposes a reachable #[doc(hidden)] public item"
            )
    return violations


def sdk_private_path_reexport_violations(sources: dict[str, str]) -> list[str]:
    violations: list[str] = []
    for relative, source in sorted(sources.items()):
        code = RustSource.mask_non_code(source)
        allowed = SDK_PRIVATE_PATH_REEXPORT_ALLOWLIST.get(relative, set())
        for match in SDK_PUBLIC_USE.finditer(code):
            declaration = " ".join(f"pub use {match.group(1)};".split())
            if not SDK_PRIVATE_PATH_SEGMENT.search(match.group(1)) or declaration in allowed:
                continue
            line = code.count("\n", 0, match.start()) + 1
            violations.append(
                f"{relative}:{line} reexports through a private `internal` path; "
                "publish an owning facade route or review an exact allowlist entry"
            )
    return violations


def check_sdk_hidden_public_surface(errors: list[str]) -> None:
    sdk_root = REPOSITORY_ROOT / "sdk/rust/src"
    if not sdk_root.is_dir():
        errors.append("expected flektor-sdk sources are missing: sdk/rust/src")
        return
    sources = {
        path.relative_to(REPOSITORY_ROOT).as_posix(): path.read_text(encoding="utf-8")
        for path in sdk_source_files(sdk_root)
    }
    errors.extend(sdk_hidden_public_violations(sources))
    errors.extend(sdk_private_path_reexport_violations(sources))


def sdk_source_files(sdk_root: Path) -> list[Path]:
    return sorted(sdk_root.rglob("*.rs"))


def forbidden_core_external_imports(relative: str, source: str) -> set[str]:
    allowed = CORE_EXTERNAL_IMPORT_ALLOWLIST.get(relative, {})
    return {
        match.group("crate")
        for match in CORE_FORBIDDEN_EXTERNAL_IMPORT.finditer(source)
        if match.group("crate") not in allowed
    }


def check_core_module_boundaries(errors: list[str]) -> None:
    for root in CORE_MODULE_ROOTS:
        if not root.is_dir():
            errors.append(f"expected core module sources are missing: {root}")
            continue
        for path in sorted(root.rglob("*.rs")):
            if "bin" in path.parts:
                continue
            source = path.read_text(encoding="utf-8")
            relative = path.relative_to(REPOSITORY_ROOT).as_posix()
            if CORE_FORBIDDEN_MODULE_IMPORT.search(source):
                errors.append(
                    f"{relative} imports a connector, plugin-host, protocol, or removed storage module"
                )
            if forbidden_core_external_imports(relative, source):
                errors.append(
                    f"{relative} imports forbidden infrastructure crates"
                )


def check_plugin_api_neutrality(errors: list[str]) -> None:
    plugin_api_src = REPOSITORY_ROOT / "plugins" / "api" / "src"
    if not plugin_api_src.is_dir():
        errors.append("expected plugin API sources are missing")
        return
    for path in sorted(plugin_api_src.rglob("*.rs")):
        source = path.read_text(encoding="utf-8")
        relative = path.relative_to(REPOSITORY_ROOT).as_posix()
        if PLUGIN_API_FORBIDDEN_IMPORT.search(source):
            errors.append(f"{relative} must not depend on SDK or engine modules")


def check_provider_layout(errors: list[str]) -> None:
    for connector, provider in sorted(CONNECTOR_PROVIDER_IDS.items()):
        if connector in INLINE_PROVIDER_CONNECTORS:
            root = REPOSITORY_ROOT / "connectors" / connector
            source = root / "src"
            entry_point = source / "provider.rs"
        else:
            root = REPOSITORY_ROOT / "connectors" / connector / "provider"
            source = root / "src"
            entry_point = source / "lib.rs"
        if not source.is_dir():
            errors.append(
                f"expected provider source is missing for {connector}: "
                f"{root.relative_to(REPOSITORY_ROOT).as_posix()}"
            )
        if not entry_point.is_file():
            errors.append(
                f"expected provider entry point is missing for {connector}: "
                f"{entry_point.relative_to(REPOSITORY_ROOT).as_posix()}"
            )
    for connector in sorted(SIDECAR_WRAPPER_CONNECTORS):
        root = REPOSITORY_ROOT / "connectors" / connector / "provider" / "src"
        for relative in (root / "lib.rs", root / "bin" / "sidecar.rs"):
            if not relative.is_file():
                errors.append(
                    f"expected sidecar wrapper source is missing for {connector}: "
                    f"{relative.relative_to(REPOSITORY_ROOT).as_posix()}"
                )


def check_connector_neutrality(errors: list[str]) -> None:
    for connector, provider in sorted(CONNECTOR_PROVIDER_IDS.items()):
        source_roots = (
            REPOSITORY_ROOT / "connectors" / connector / "src",
        )
        root = next((candidate for candidate in source_roots if candidate.is_dir()), None)
        if root is None:
            errors.append(
                "expected connector source is missing: "
                + ", ".join(path.relative_to(REPOSITORY_ROOT).as_posix() for path in source_roots)
            )
            continue
        for path in sorted(root.rglob("*.rs")):
            if "provider" in path.parts:
                continue
            source = path.read_text(encoding="utf-8")
            relative = path.relative_to(REPOSITORY_ROOT).as_posix()
            executable_source = RUST_DOC_COMMENT_LINE.sub("", source)
            neutral_import = (
                DATA_VALIDATION_SDK_NEUTRAL_IMPORT
                if connector == "data-validation"
                else CONNECTOR_SDK_NEUTRAL_IMPORT
            )
            if neutral_import.search(executable_source):
                errors.append(
                    f"{relative} imports an SDK module outside its connector-neutral allowlist"
                )
            if CONNECTOR_INFRASTRUCTURE_IMPORT.search(source):
                provider_path = next(
                    (
                        path.relative_to(REPOSITORY_ROOT).as_posix()
                        for path in (
                            REPOSITORY_ROOT / "connectors" / connector / "provider",
                            REPOSITORY_ROOT / "connectors" / connector / "provider",
                        )
                        if path.is_dir()
                    ),
                    f"connectors/{connector}/provider",
                )
                errors.append(
                    f"{relative} contains host/provider infrastructure; move it to "
                    f"{provider_path}"
                )
            if CONNECTOR_HANDLER_IMPL.search(source) and connector not in INLINE_PROVIDER_CONNECTORS:
                provider_path = next(
                    (
                        path.relative_to(REPOSITORY_ROOT).as_posix()
                        for path in (
                            REPOSITORY_ROOT / "connectors" / connector / "provider",
                            REPOSITORY_ROOT / "connectors" / connector / "provider",
                        )
                        if path.is_dir()
                    ),
                    f"connectors/{connector}/provider",
                )
                errors.append(
                    f"{relative} owns OperatorHandler; move the provider adapter to "
                    f"{provider_path}"
                )


def json_schema_import_roots(source: str) -> set[str]:
    return {match.group(1) for match in JSON_SCHEMA_IMPORT.finditer(source)}


def json_schema_shim_violations(workspace_names: set[str]) -> list[str]:
    if "flektor-json-schema" in workspace_names:
        return [
            "flektor-json-schema must not wrap the Plugin SDK JSON Schema owner; "
            "consumers must depend on flektor-plugin-sdk directly"
        ]
    return []


def sole_public_reexport(source: str) -> str | None:
    source = re.sub(r"/\*[\s\S]*?\*/", "", source)
    source = re.sub(r"(?m)//[^\n]*", "", source)
    source = re.sub(r"(?m)^\s*#\s*!?\s*\[[^\n]*\]\s*", "", source)
    statements = list(PUBLIC_USE_STATEMENT.finditer(source))
    if len(statements) != 1:
        return None

    statement = statements[0].group(0)
    remainder = source[: statements[0].start()] + source[statements[0].end() :]
    if remainder.strip():
        return None

    match = PUBLIC_REEXPORT_ROOT.match(statement)
    return match.group(1) if match else None


def redundant_reexport_violations(
    sources: dict[str, str],
    source_owners: dict[str, str],
    workspace_crate_owners: dict[str, str],
    facade_allowlist: dict[str, str] | None = None,
) -> list[str]:
    if facade_allowlist is None:
        facade_allowlist = CROSS_CRATE_REEXPORT_FACADE_ALLOWLIST
    errors = []
    matched_facades = set()
    for path, source in sorted(sources.items()):
        imported_crate = sole_public_reexport(source)
        owner = source_owners.get(path)
        target = workspace_crate_owners.get(imported_crate or "")
        if imported_crate is None or owner is None or target is None or owner == target:
            continue
        if path in facade_allowlist:
            matched_facades.add(path)
            continue
        errors.append(
            f"{path} is a redundant re-export bridge from {target}; depend on its canonical owner "
            "or expose the API through its owning facade"
        )
    for path, reason in sorted(facade_allowlist.items()):
        if path not in matched_facades:
            errors.append(f"stale cross-crate re-export facade allowance at {path}: {reason}")
    return errors


def workspace_production_sources(
    packages: list[dict], workspace_members: set[str]
) -> tuple[dict[str, str], dict[str, str], dict[str, str]]:
    workspace_packages = [package for package in packages if package["id"] in workspace_members]
    package_roots = {
        package["name"]: Path(package["manifest_path"]).resolve().parent
        for package in workspace_packages
    }
    crate_owners = {}
    for package in workspace_packages:
        for target in package["targets"]:
            if "lib" in target["kind"] or "proc-macro" in target["kind"]:
                crate_owners[target["name"]] = package["name"]
        crate_owners.setdefault(package["name"].replace("-", "_"), package["name"])
    workspace_names = {package["name"] for package in workspace_packages}
    for package in workspace_packages:
        for dependency in package["dependencies"]:
            if dependency["name"] not in workspace_names:
                continue
            alias = dependency.get("rename") or dependency["name"]
            crate_owners[alias.replace("-", "_")] = dependency["name"]

    sources: dict[str, str] = {}
    source_owners: dict[str, str] = {}
    for package in workspace_packages:
        for target in package["targets"]:
            if not ({"lib", "bin", "cdylib", "staticlib", "proc-macro"} & set(target["kind"])):
                continue
            target_source = Path(target["src_path"]).resolve()
            if not target_source.is_file():
                continue
            for path in target_source.parent.rglob("*.rs"):
                if any(part in {".git", "target", "vendor"} for part in path.parts):
                    continue
                relative = path.relative_to(REPOSITORY_ROOT).as_posix()
                owner = max(
                    (
                        (len(root.parts), name)
                        for name, root in package_roots.items()
                        if path.is_relative_to(root)
                    ),
                    default=(0, package["name"]),
                )[1]
                sources[relative] = path.read_text(encoding="utf-8")
                source_owners[relative] = owner
    return sources, source_owners, crate_owners


def json_schema_neutrality_violations(sources: dict[str, str]) -> list[str]:
    errors = []
    for path, source in sorted(sources.items()):
        if JSON_SCHEMA_FORBIDDEN_PATH.search(source):
            errors.append(f"{path} depends on a domain, contracts, plugins, or SDK module")
        for root in json_schema_import_roots(source):
            if root not in JSON_SCHEMA_ALLOWED_IMPORT_ROOTS:
                errors.append(f"{path} imports disallowed dependency {root}")
    return errors


def check_json_schema_neutrality(errors: list[str]) -> None:
    root = REPOSITORY_ROOT / "plugins" / "api" / "src" / "api" / "json_schema"
    sources = {
        path.relative_to(REPOSITORY_ROOT).as_posix(): path.read_text(encoding="utf-8")
        for path in sorted(root.rglob("*.rs"))
    }
    errors.extend(json_schema_neutrality_violations(sources))


def check_core_and_connectors_avoid_providers(errors: list[str]) -> None:
    roots = (
        *CORE_MODULE_ROOTS,
        REPOSITORY_ROOT / "crates" / "connectors",
        REPOSITORY_ROOT / "connectors",
        REPOSITORY_ROOT / "plugins" / "api" / "src",
    )
    for root in roots:
        if not root.is_dir():
            continue
        for path in sorted(root.rglob("*.rs")):
            if "provider" in path.parts:
                continue
            source = path.read_text(encoding="utf-8")
            if PROVIDER_IMPORT.search(source):
                relative = path.relative_to(REPOSITORY_ROOT).as_posix()
                errors.append(f"{relative} must not import first-party provider crates")


def main() -> int:
    metadata = cargo_metadata()
    packages = metadata["packages"]
    by_name = {package["name"]: package for package in packages}
    workspace_names = set(by_name)
    errors: list[str] = []
    errors.extend(json_schema_shim_violations(workspace_names))
    production_sources, source_owners, crate_owners = workspace_production_sources(
        packages, set(metadata["workspace_members"])
    )
    try:
        free_function_inventory = json.loads(
            FREE_FUNCTION_INVENTORY_PATH.read_text(encoding="utf-8")
        )
    except (OSError, json.JSONDecodeError) as error:
        errors.append(f"could not load free-function inventory: {error}")
    else:
        errors.extend(
            free_function_inventory_violations(
                production_sources, source_owners, free_function_inventory
            )
        )
    errors.extend(
        redundant_reexport_violations(
            production_sources,
            source_owners,
            crate_owners,
            CROSS_CRATE_REEXPORT_FACADE_ALLOWLIST,
        )
    )
    check_sdk_hidden_public_surface(errors)
    check_security_logging(errors)
    check_test_support_modules(errors)
    check_unsafe_owners(errors)
    check_inline_module_paths(errors, set(crate_owners))
    check_utc_now_usage(errors)
    check_test_sleeps(errors)
    check_constant_time_token_sources(errors)
    check_core_module_boundaries(errors)
    check_plugin_api_neutrality(errors)
    check_core_and_connectors_avoid_providers(errors)
    check_provider_layout(errors)
    check_connector_neutrality(errors)
    check_json_schema_neutrality(errors)

    sdk_package = by_name.get("flektor-sdk")
    if sdk_package is None:
        errors.append("expected workspace package is missing: flektor-sdk")
    else:
        actual = {
            dependency["name"]
            for dependency in sdk_package["dependencies"]
            if dependency["name"] in workspace_names
        }
        missing = SDK_SUPPORT_DEPENDENCIES - actual
        if missing:
            errors.append(
                "flektor-sdk must retain its support dependencies: "
                + ", ".join(sorted(missing))
            )
        unexpected = actual - SDK_SUPPORT_DEPENDENCIES
        if unexpected:
            errors.append(
                "flektor-sdk has forbidden workspace dependencies: "
                + ", ".join(sorted(unexpected))
            )

    for package in packages:
        manifest = Path(package["manifest_path"])
        try:
            relative_manifest = manifest.relative_to(REPOSITORY_ROOT)
        except ValueError:
            continue
        if relative_manifest.parts[:1] != ("connectors",) and relative_manifest.parts[:2] != (
            "crates",
            "connectors",
        ):
            continue
        if "provider" in relative_manifest.parts:
            continue
        actual = {
            dependency["name"]
            for dependency in package["dependencies"]
            if dependency["name"] in workspace_names
        }
        unexpected = actual - CONNECTOR_ALLOWED_WORKSPACE
        if unexpected:
            errors.append(
                f"{package['name']} has forbidden connector dependencies: "
                f"{', '.join(sorted(unexpected))}"
            )
        forbidden_providers = actual & PROVIDER_PACKAGES
        if forbidden_providers:
            errors.append(
                f"{package['name']} must not depend on provider packages: "
                f"{', '.join(sorted(forbidden_providers))}"
            )

    for name in PROVIDER_PACKAGES:
        package = by_name.get(name)
        if package is None:
            errors.append(f"expected workspace package is missing: {name}")
            continue
        if package.get("publish") != [] and name not in PUBLISHED_PROVIDERS:
            errors.append(f"{name} must remain publish = false")
        actual = {
            dependency["name"]
            for dependency in package["dependencies"]
            if dependency["name"] in workspace_names
        }
        unexpected = actual - PROVIDER_ALLOWED_WORKSPACE - (
            PROVIDER_ARCHITECTURAL_DEPENDENCY_EXCEPTIONS.get(name, set())
        )
        if unexpected:
            errors.append(
                f"{name} has forbidden provider dependencies: "
                f"{', '.join(sorted(unexpected))}"
            )

    for package in packages:
        actual = {
            dependency["name"]
            for dependency in package["dependencies"]
            if dependency["name"] in PROVIDER_PACKAGES
        }
        if not actual:
            continue
        if package["name"] in PROVIDER_FORBIDDEN_DEPENDENTS:
            errors.append(
                f"{package['name']} must not depend on provider packages: "
                f"{', '.join(sorted(actual))}"
            )

    workspace_members = set(metadata["workspace_members"])
    published = {
        package["name"]
        for package in packages
        if package["id"] in workspace_members and package.get("publish") != []
    }
    if published != PUBLISHED_WORKSPACE_PACKAGES:
        missing = PUBLISHED_WORKSPACE_PACKAGES - published
        added = published - PUBLISHED_WORKSPACE_PACKAGES
        if missing:
            errors.append(
                "expected published packages are no longer published: "
                + ", ".join(sorted(missing))
            )
        if added:
            errors.append(
                "new published packages require an architecture decision: "
                + ", ".join(sorted(added))
            )

    if errors:
        for error in errors:
            print(f"architecture error: {error}", file=sys.stderr)
        return 1

    print(f"Architecture checks passed for {len(packages)} workspace packages.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
