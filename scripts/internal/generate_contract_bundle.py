#!/usr/bin/env python3

from __future__ import annotations

import argparse
import copy
import hashlib
import json
import os
import re
import sys
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[2]
BUNDLE_PATH = ROOT / "contracts/1.0.0/contract.json"
BUNDLE_BASELINE_PATH = ROOT / "contracts/1.0.0/contract-baseline.json"
BUNDLE_FIXTURE_PATH = ROOT / "contracts/1.0.0/fixtures/contract-bundle-neutral.json"
COMPONENT_PATHS = {
    "abi": ROOT / "contracts/1.0.0/sdk-abi.json",
    "nativeBridgeAbi": ROOT / "contracts/1.0.0/native-bridge-abi.json",
    "operations": ROOT / "contracts/1.0.0/operations.json",
    "errors": ROOT / "contracts/1.0.0/errors.json",
    "retryCatalog": ROOT / "contracts/1.0.0/retry-catalog.json",
    "featureDecisions": ROOT / "contracts/1.0.0/feature-decisions.json",
    "capabilityDescriptors": ROOT / "contracts/1.0.0/capability-descriptors.json",
    "connectorStatus": ROOT / "contracts/1.0.0/connector-status.json",
    "supportRings": ROOT / "contracts/1.0.0/sdk-capability-matrix.json",
    "limits": ROOT / "contracts/1.0.0/limits.json",
}
LIMITS_TYPESCRIPT_PATH = ROOT / "sdk/typescript/packages/contracts/src/limits.ts"
OBSOLETE_LIMITS_TYPESCRIPT_PATHS = (
    ROOT / "sdk/typescript/packages/sdk/src/limits.ts",
    ROOT / "sdk/typescript/packages/plugin-host/src/limits.ts",
)
LIMIT_ID_PATTERN = re.compile(r"^[a-z][A-Za-z0-9]*(?:\.[a-z][A-Za-z0-9]*)+$")
LIMIT_UNITS = {"bytes", "ms", "count"}
LIMIT_CLASSES = {"contract", "safety-ceiling"}
CONTRACT_LAYERS = {
    "authoring": [
        "contracts/1.0.0/schemas/authoring.schema.json",
        "contracts/1.0.0/schemas/authoring-profile.schema.json",
        "contracts/1.0.0/schemas/authoring-operations.schema.json",
        "contracts/1.0.0/schemas/kernel-profile.schema.json",
        "contracts/1.0.0/profiles/kernel.v1.json",
        "contracts/1.0.0/schemas/definition-diff.schema.json",
        "contracts/1.0.0/fixtures/authoring-parity.json",
        "contracts/1.0.0/fixtures/authoring-parity.yaml",
        "contracts/1.0.0/fixtures/authoring-definition-diff.json",
        "contracts/1.0.0/fixtures/kernel/kernel-v1.json",
        "contracts/1.0.0/fixtures/validation-diagnostics.json",
        "contracts/1.0.0/fixtures/validation-diagnostics-rules.json",
        "contracts/1.0.0/fixtures/decision-table-coverage.json",
        "contracts/1.0.0/fixtures/unknown-field.json",
    ],
    "descriptor": [
        "contracts/1.0.0/operations.json",
        "contracts/1.0.0/operation-catalog.json",
        "contracts/1.0.0/schemas/operation-catalog.schema.json",
        "contracts/1.0.0/capability-descriptors.json",
    ],
    "execution": [
        "contracts/1.0.0/errors.json",
        "contracts/1.0.0/retry-catalog.json",
        "contracts/1.0.0/schemas/execution-status.schema.json",
        "contracts/1.0.0/schemas/error-envelopes.schema.json",
        "contracts/1.0.0/fixtures/error-envelopes.json",
        "contracts/1.0.0/fixtures/missing-diagnostics.json",
        "contracts/1.0.0/fixtures/plugin-protocol.json",
    ],
    "infrastructure": [
        "contracts/1.0.0/schemas/component-project.schema.json",
        "contracts/1.0.0/schemas/component-lock.schema.json",
        "contracts/1.0.0/schemas/component-bootstrap-options.schema.json",
        "contracts/1.0.0/fixtures/component-project-valid.json",
        "contracts/1.0.0/fixtures/component-project-unknown-field.json",
        "contracts/1.0.0/fixtures/component-project-stale.json",
        "contracts/1.0.0/fixtures/component-project-secret-config.json",
        "contracts/1.0.0/fixtures/component-lock-multitarget.json",
        "contracts/1.0.0/fixtures/component-lock-cycle.json",
        "contracts/1.0.0/fixtures/component-lock-tampered-grants.json",
        "contracts/1.0.0/fixtures/component-bootstrap-options.json",
        "contracts/1.0.0/schemas/host-options.schema.json",
        "contracts/1.0.0/fixtures/host-options-corpus.json",
        "contracts/1.0.0/fixtures/host-options-result-reservation.json",
        "contracts/1.0.0/fixtures/host-options-close-timeout.json",
        "contracts/1.0.0/fixtures/host-options-response-limits.json",
        "contracts/1.0.0/fixtures/host-admin-conformance.json",
        "contracts/1.0.0/fixtures/tenant-admin-role-conformance.json",
        "contracts/1.0.0/fixtures/workflow-registry-admin-conformance.json",
        "contracts/1.0.0/fixtures/worker-list-admin-conformance.json",
        "contracts/1.0.0/schemas/connector-profile.schema.json",
        "contracts/1.0.0/schemas/connector-status.schema.json",
        "contracts/1.0.0/connector-status.json",
        "contracts/1.0.0/schemas/port-bridge.schema.json",
        "contracts/1.0.0/schemas/capability-request.schema.json",
        "contracts/1.0.0/schemas/capability-response.schema.json",
        "contracts/1.0.0/schemas/flektor.http.request.v1-request.schema.json",
        "contracts/1.0.0/schemas/flektor.http.request.v1-response.schema.json",
        "contracts/1.0.0/schemas/flektor.http.graphql.v1-request.schema.json",
        "contracts/1.0.0/schemas/flektor.http.graphql.v1-response.schema.json",
        "contracts/1.0.0/schemas/flektor.s3.transfer.v1-request.schema.json",
        "contracts/1.0.0/schemas/flektor.s3.transfer.v1-response.schema.json",
        "contracts/1.0.0/schemas/flektor.messaging.publish.v1-request.schema.json",
        "contracts/1.0.0/schemas/flektor.messaging.publish.v1-response.schema.json",
        "contracts/1.0.0/schemas/flektor.messaging.publish-batch.v1-request.schema.json",
        "contracts/1.0.0/schemas/flektor.messaging.publish-batch.v1-response.schema.json",
        "contracts/1.0.0/schemas/flektor.messaging.consume.v1-request.schema.json",
        "contracts/1.0.0/schemas/flektor.messaging.consume.v1-response.schema.json",
        "contracts/1.0.0/schemas/flektor.messaging.ack.v1-request.schema.json",
        "contracts/1.0.0/schemas/flektor.messaging.ack.v1-response.schema.json",
        "contracts/1.0.0/schemas/flektor.messaging.claim-check.v1.schema.json",
        "contracts/1.0.0/fixtures/messaging-claim-check-envelope.json",
    ],
    "compatibility": [
        "contracts/1.0.0/sdk-abi.json",
        "contracts/1.0.0/native-bridge-abi.json",
        "plugins/host/wit/node.wit",
        "contracts/1.0.0/feature-decisions.json",
        "contracts/1.0.0/fixtures/feature-decision-snapshot.json",
        "contracts/1.0.0/fixtures/canonical-json-number-profile.json",
        "contracts/1.0.0/fixtures/decimal-output-profile.json",
        "contracts/1.0.0/sdk-capability-matrix.json",
        "contracts/1.0.0/schemas/sdk-capability-matrix.schema.json",
        "contracts/1.0.0/limits.json",
        "contracts/1.0.0/schemas/limits.schema.json",
    ],
}
OPERATION_DESCRIPTOR_KEYS = (
    "name",
    "label",
    "description",
    "descriptorVersion",
    "executionModes",
    "packageId",
    "owner",
    "capabilities",
    "inputSchema",
    "outputSchema",
    "limits",
)
CAPABILITY_DESCRIPTOR_KEYS = (
    "name",
    "operation",
    "descriptorVersion",
    "label",
    "description",
    "owner",
    "packageId",
    "requestSchema",
    "responseSchema",
    "requestSchemaDigest",
    "responseSchemaDigest",
    "secrets",
    "egress",
    "retryable",
    "cancellable",
    "maxPayloadBytes",
    "persistence",
    "permissions",
    "idempotency",
    "redaction",
)
SCHEMA_BASELINE_ROOT = ROOT / "contracts/1.0.0/schemas"
SCHEMA_ANNOTATION_KEYS = {
    "$comment",
    "$schema",
    "default",
    "deprecated",
    "description",
    "examples",
    "readOnly",
    "title",
    "writeOnly",
    "x-flektor-catalog-digest",
}
SCHEMA_LOOSENING_UPPER_BOUNDS = {
    "exclusiveMaximum",
    "maxContains",
    "maxItems",
    "maxLength",
    "maxProperties",
    "maximum",
}
SCHEMA_LOOSENING_LOWER_BOUNDS = {
    "exclusiveMinimum",
    "minContains",
    "minItems",
    "minLength",
    "minProperties",
    "minimum",
}
BUNDLE_SCHEMA_PATH = ROOT / "contracts/1.0.0/schemas/contract.schema.json"
FEATURE_DECISION_SCHEMA_PATH = ROOT / "contracts/1.0.0/schemas/feature-decision-snapshot.schema.json"
PROTO_PATHS = [
    *sorted((ROOT / "contracts/1.0.0/proto").glob("*.proto")),
    *sorted((ROOT / "hosting/proto/transport/proto").glob("*.proto")),
    *sorted((ROOT / "hosting/proto/plugin").glob("*.proto")),
]
# Stable source labels keep the released contract bundle and digest unchanged across this move.
PROTO_SOURCE_IDENTITIES = {
    path: path.relative_to(ROOT).as_posix().replace("hosting/proto/transport/proto/", "crates/hosts/protocol/proto/")
    for path in PROTO_PATHS
    if path.is_relative_to(ROOT / "hosting/proto/transport/proto")
}
PROTO_SOURCE_IDENTITIES.update(
    {
        path: path.relative_to(ROOT)
        .as_posix()
        .replace("hosting/proto/plugin/", "crates/plugins/host/proto/")
        for path in PROTO_PATHS
        if path.is_relative_to(ROOT / "hosting/proto/plugin")
    }
)
PUBLIC_SURFACE_PATHS = [
    ROOT / path
    for path in (
        "sdk/typescript/packages/sdk/src/index.ts",
        "sdk/typescript/packages/sdk/src/code.ts",
        "sdk/typescript/packages/sdk/src/runtime.ts",
        "sdk/typescript/packages/sdk/src/authoring.ts",
        "sdk/typescript/packages/sdk/src/runtime-api.ts",
        "sdk/typescript/packages/sdk/src/connect.ts",
        "sdk/typescript/packages/sdk/src/plugins.ts",
        "sdk/typescript/packages/sdk/src/testing.ts",
        "sdk/typescript/packages/sdk/src/nestjs.ts",
    )
]
CAPABILITIES = [
    "batch-invoke",
    "streaming",
    "structured-errors",
    "state-partial-hydration",
    "signed-identity",
    "durable-random-seed",
    "stream-activation-v1",
    "durable-stream-v1",
    "duplex-stream-v1",
    "stream-ack-v1",
    "embedded-c-abi-v1",
    "deterministic-feature-decisions-v1",
]


class BundleError(ValueError):
    pass


class LimitsRenderer:
    """Renders one shared limits component as typed constants for each SDK."""

    @staticmethod
    def constant_name(limit_id: str, style: str) -> str:
        words = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", limit_id.replace(".", "_")).split("_")
        if style == "screaming_snake":
            return "_".join(word.upper() for word in words)
        if style == "pascal":
            return "".join(word[:1].upper() + word[1:] for word in words)
        raise BundleError(f"unknown limits constant style: {style}")

    def typescript(self, component: dict[str, Any]) -> str:
        lines = [
            "/** Generated by scripts/internal/generate_contract_bundle.py from contracts/1.0.0/limits.json. */",
            "",
        ]
        for entry in component["limits"]:
            name = self.constant_name(entry["id"], "screaming_snake")
            lines.append(f"/** {entry['description']} */")
            lines.append(f"export const {name} = {entry['value']};")
            lines.append("")
        return "\n".join(lines)

def read_json(path: Path) -> Any:
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise BundleError(f"cannot read JSON source {path.relative_to(ROOT)}: {error}") from error


def canonical_bytes(value: Any) -> bytes:
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode(
        "utf-8"
    )


def digest(value: Any) -> str:
    return "sha256:" + hashlib.sha256(canonical_bytes(value)).hexdigest()


def normalized_text_bytes(path: Path) -> bytes:
    return path.read_bytes().replace(b"\r\n", b"\n")


def contract_bundle_digest(bundle: dict[str, Any]) -> str:
    """Keep the released contract digest stable when connector evidence paths move."""
    components = bundle.get("components", {})
    connector_status = components.get("connectorStatus")
    if not isinstance(connector_status, dict):
        return digest(bundle)

    connectors = []
    for entry in connector_status.get("connectors", []):
        normalized = dict(entry)
        for field in ("evidence", "serviceTests"):
            paths = entry.get(field)
            if isinstance(paths, list):
                normalized[field] = [
                    f"crates/{path}" if path.startswith("connectors/") else path
                    for path in paths
                ]
        connectors.append(normalized)

    normalized_status = {**connector_status, "connectors": connectors}
    normalized_components = {**components, "connectorStatus": normalized_status}
    return digest({**bundle, "components": normalized_components})


def bundle_file_digest(paths: list[Path]) -> str:
    hasher = hashlib.sha256()
    for path in sorted(paths):
        data = normalized_text_bytes(path)
        hasher.update(path.relative_to(ROOT).as_posix().encode("utf-8"))
        hasher.update(b"\0")
        hasher.update(len(data).to_bytes(8, "big"))
        hasher.update(data)
    return "sha256:" + hasher.hexdigest()


def proto_source_identity(path: Path) -> str:
    return PROTO_SOURCE_IDENTITIES.get(path, path.relative_to(ROOT).as_posix())


def resolve_proto_source(source: str) -> Path:
    path = ROOT / source
    if not path.is_file() and source.startswith("crates/hosts/protocol/proto/"):
        path = ROOT / source.replace("crates/hosts/protocol/proto/", "hosting/proto/transport/proto/", 1)
    if not path.is_file() and source.startswith("crates/plugins/host/proto/"):
        path = ROOT / source.replace("crates/plugins/host/proto/", "hosting/proto/plugin/", 1)
    return path


def proto_bundle_digest(paths: list[Path]) -> str:
    hasher = hashlib.sha256()
    for path in sorted(paths, key=proto_source_identity):
        data = normalized_text_bytes(path)
        hasher.update(proto_source_identity(path).encode("utf-8"))
        hasher.update(b"\0")
        hasher.update(len(data).to_bytes(8, "big"))
        hasher.update(data)
    return "sha256:" + hasher.hexdigest()


def bundle_from_legacy_sources() -> dict[str, Any]:
    components = {name: read_json(path) for name, path in COMPONENT_PATHS.items()}
    baseline = read_json(BUNDLE_BASELINE_PATH)
    return {
        "$schema": "./schemas/contract.schema.json",
        "schemaVersion": 1,
        "contractVersion": "1.0.0",
        "compatibleWith": baseline.get("compatibleWith", []),
        "components": components,
        "layers": {name: list(paths) for name, paths in CONTRACT_LAYERS.items()},
        "capabilities": {"client": CAPABILITIES},
        "nativeSources": {
            "authoringSchema": "contracts/1.0.0/schemas/authoring.schema.json",
            "authoringProfileSchema": "contracts/1.0.0/schemas/authoring-profile.schema.json",
            "authoringOperationsSchema": "contracts/1.0.0/schemas/authoring-operations.schema.json",
            "kernelProfile": "contracts/1.0.0/profiles/kernel.v1.json",
            "kernelProfileSchema": "contracts/1.0.0/schemas/kernel-profile.schema.json",
            "operationCatalog": "contracts/1.0.0/operation-catalog.json",
            "operationCatalogSchema": "contracts/1.0.0/schemas/operation-catalog.schema.json",
            "supportRings": "contracts/1.0.0/sdk-capability-matrix.json",
            "supportRingsSchema": "contracts/1.0.0/schemas/sdk-capability-matrix.schema.json",
            "featureDecisionSnapshotSchema": FEATURE_DECISION_SCHEMA_PATH.relative_to(ROOT).as_posix(),
            "capabilitySchemas": [
                "contracts/1.0.0/schemas/capability-request.schema.json",
                "contracts/1.0.0/schemas/capability-response.schema.json",
                "contracts/1.0.0/schemas/flektor.http.request.v1-request.schema.json",
                "contracts/1.0.0/schemas/flektor.http.request.v1-response.schema.json",
                "contracts/1.0.0/schemas/flektor.http.graphql.v1-request.schema.json",
                "contracts/1.0.0/schemas/flektor.http.graphql.v1-response.schema.json",
                "contracts/1.0.0/schemas/flektor.s3.transfer.v1-request.schema.json",
                "contracts/1.0.0/schemas/flektor.s3.transfer.v1-response.schema.json",
                "contracts/1.0.0/schemas/flektor.messaging.publish.v1-request.schema.json",
                "contracts/1.0.0/schemas/flektor.messaging.publish.v1-response.schema.json",
                "contracts/1.0.0/schemas/flektor.messaging.publish-batch.v1-request.schema.json",
                "contracts/1.0.0/schemas/flektor.messaging.publish-batch.v1-response.schema.json",
                "contracts/1.0.0/schemas/flektor.messaging.consume.v1-request.schema.json",
                "contracts/1.0.0/schemas/flektor.messaging.consume.v1-response.schema.json",
                "contracts/1.0.0/schemas/flektor.messaging.ack.v1-request.schema.json",
                "contracts/1.0.0/schemas/flektor.messaging.ack.v1-response.schema.json",
                "contracts/1.0.0/schemas/flektor.messaging.claim-check.v1.schema.json",
                "contracts/1.0.0/schemas/flektor.audit.append.v1-request.schema.json",
                "contracts/1.0.0/schemas/flektor.audit.append.v1-response.schema.json",
                "contracts/1.0.0/schemas/flektor.audit.query.v1-request.schema.json",
                "contracts/1.0.0/schemas/flektor.audit.query.v1-response.schema.json",
                "contracts/1.0.0/schemas/flektor.audit.event.v1.schema.json",
            ],
            "protobuf": [proto_source_identity(path) for path in PROTO_PATHS],
            "wasmWit": {
                "status": "unsupported",
                "source": "plugins/host/wit/node.wit",
                "sourceDigest": digest_text(
                    (ROOT / "plugins/host/wit/node.wit").read_text(encoding="utf-8")
                ),
            },
        },
        "release": {
            "generator": "flektor-contract-bundle/1",
            "sdkArtifact": "published-sdk",
            "source": "contracts/1.0.0/contract.json",
        },
    }


def validate_shared_limits(component: Any) -> None:
    if not isinstance(component, dict) or component.get("schemaVersion") != 1:
        raise BundleError("limits schemaVersion must be 1")
    entries = component.get("limits")
    if not isinstance(entries, list) or not entries:
        raise BundleError("limits component must contain limits")
    validate_unique([entry.get("id") if isinstance(entry, dict) else None for entry in entries], "limit id")
    for entry in entries:
        if not isinstance(entry, dict):
            raise BundleError("limit entry must be an object")
        limit_id = entry.get("id")
        if not isinstance(limit_id, str) or LIMIT_ID_PATTERN.fullmatch(limit_id) is None:
            raise BundleError(f"limit id is invalid: {limit_id}")
        value = entry.get("value")
        if isinstance(value, bool) or not isinstance(value, int) or value < 0:
            raise BundleError(f"limit value is invalid: {limit_id}")
        if entry.get("unit") not in LIMIT_UNITS:
            raise BundleError(f"limit unit is invalid: {limit_id}")
        if entry.get("class") not in LIMIT_CLASSES:
            raise BundleError(f"limit class is invalid: {limit_id}")
        description = entry.get("description")
        if not isinstance(description, str) or not description.strip():
            raise BundleError(f"limit description is invalid: {limit_id}")


def validate_unique(values: list[Any], label: str) -> None:
    if len(values) != len(set(values)):
        raise BundleError(f"duplicate {label}")


def protobuf_field_numbers() -> dict[str, dict[str, dict[str, int]]]:
    message_pattern = re.compile(r"^\s*message\s+([A-Za-z_][A-Za-z0-9_]*)\s*\{")
    field_pattern = re.compile(
        r"^\s*(?:(?:optional|required|repeated)\s+)?"
        r"(?:map<[^>]+>|[A-Za-z_][A-Za-z0-9_.]*)\s+"
        r"([A-Za-z_][A-Za-z0-9_]*)\s*=\s*(\d+)\s*(?:\[[^]]*\])?;\s*$"
    )
    package_pattern = re.compile(r"^\s*package\s+([^;]+);\s*$")
    result: dict[str, dict[str, dict[str, int]]] = {}
    for path in PROTO_PATHS:
        package: str | None = None
        depth = 0
        message_stack: list[tuple[str, int]] = []
        messages: dict[str, dict[str, int]] = {}
        for raw_line in path.read_text(encoding="utf-8").splitlines():
            line = raw_line.split("//", 1)[0].strip()
            package_match = package_pattern.match(line)
            if package_match:
                package = package_match.group(1)
            message_match = message_pattern.match(line)
            if message_match:
                message_stack.append((message_match.group(1), depth + 1))
            field_match = field_pattern.match(line)
            if field_match and message_stack:
                message_name = ".".join(item[0] for item in message_stack)
                fields = messages.setdefault(message_name, {})
                field_name = field_match.group(1)
                field_number = int(field_match.group(2))
                if field_number <= 0 or field_number >= 536870912:
                    raise BundleError(f"protobuf field number is out of bounds: {field_name}")
                if 19000 <= field_number <= 19999:
                    raise BundleError(f"protobuf field number is reserved: {field_name}")
                if field_name in fields or field_number in fields.values():
                    raise BundleError(f"duplicate protobuf field in {message_name}: {field_name}")
                fields[field_name] = field_number
            depth += line.count("{") - line.count("}")
            while message_stack and depth < message_stack[-1][1]:
                message_stack.pop()
        if package is None:
            raise BundleError(f"protobuf package is missing: {proto_source_identity(path)}")
        result[proto_source_identity(path)] = {
            f"{package}.{name}": fields for name, fields in messages.items()
        }
    return result


def validate_bundle(bundle: Any) -> dict[str, Any]:
    if not isinstance(bundle, dict):
        raise BundleError("contract bundle must be an object")
    if bundle.get("$schema") != "./schemas/contract.schema.json":
        raise BundleError("contract bundle schema reference is invalid")
    if bundle.get("schemaVersion") != 1:
        raise BundleError("contract bundle schemaVersion must be 1")
    if bundle.get("contractVersion") != "1.0.0":
        raise BundleError("contract bundle contractVersion must be 1.0.0")
    compatible_with = bundle.get("compatibleWith")
    if not isinstance(compatible_with, list) or any(
        not isinstance(value, str)
        or re.fullmatch(r"sha256:[0-9a-f]{64}", value) is None
        for value in compatible_with
    ):
        raise BundleError("compatibleWith must contain SHA-256 contract digests")
    validate_unique(compatible_with, "compatible contract digest")
    components = bundle.get("components")
    if not isinstance(components, dict):
        raise BundleError("contract bundle components are required")
    if set(components) != set(COMPONENT_PATHS):
        raise BundleError("contract bundle components are incomplete or unknown")
    for name, component in components.items():
        if not isinstance(component, dict) or component.get("version") != "1.0.0":
            raise BundleError(f"component {name} must carry version 1.0.0")

    abi = components["abi"]
    native_bridge_abi = components["nativeBridgeAbi"]
    validate_native_bridge_abi(native_bridge_abi)
    primitives = abi.get("primitives")
    notify_fields = abi.get("notifyFields")
    if not isinstance(primitives, list) or not isinstance(notify_fields, list):
        raise BundleError("ABI primitives and notifyFields are required")
    validate_unique([item.get("id") for item in primitives], "ABI primitive id")
    validate_unique([item.get("name") for item in primitives], "ABI primitive name")
    validate_unique([item.get("tag") for item in notify_fields], "notify field tag")
    validate_unique([item.get("name") for item in notify_fields], "notify field name")
    for primitive in primitives:
        if not isinstance(primitive.get("id"), int) or not 1 <= primitive["id"] <= 65535:
            raise BundleError(f"ABI primitive id is out of bounds: {primitive.get('id')}")
        fields = primitive.get("fields")
        if not isinstance(fields, list):
            raise BundleError("every ABI primitive must have fields")
        if len(fields) > abi["envelope"]["maxFields"]:
            raise BundleError(f"ABI primitive has too many fields: {primitive.get('name')}")
        validate_unique([field.get("tag") for field in fields], "ABI field tag")
        validate_unique([field.get("name") for field in fields], "ABI field name")
        for field in fields:
            if not isinstance(field.get("tag"), int) or not 1 <= field["tag"] <= 65535:
                raise BundleError(f"ABI field tag is out of bounds: {primitive.get('name')}")
            if field.get("kind") not in {"unit", "bool", "i64", "f64", "utf8", "bytes", "json"}:
                raise BundleError(f"unknown ABI field kind: {field.get('kind')}")

    for field in notify_fields:
        if not isinstance(field.get("tag"), int) or not 1 <= field["tag"] <= 65535:
            raise BundleError("notify field tag is out of bounds")
        if field.get("kind") not in {"unit", "bool", "i64", "f64", "utf8", "bytes", "json"}:
            raise BundleError(f"unknown notify field kind: {field.get('kind')}")

    operations = components["operations"].get("operations")
    if not isinstance(operations, list):
        raise BundleError("operations component must contain operations")
    admin_permissions = components["operations"].get("adminPermissions")
    admin_operations = components["operations"].get("hostAdminOperations")
    control_read_operations = components["operations"].get("controlReadOperations")
    control_operations = components["operations"].get("controlOperations")
    if not isinstance(admin_permissions, list) or not isinstance(admin_operations, list):
        raise BundleError("operations component must contain the host admin catalog")
    if not isinstance(control_read_operations, list):
        raise BundleError("operations component must contain the control read catalog")
    if not isinstance(control_operations, list):
        raise BundleError("operations component must contain the control operation catalog")
    workflow_permissions = components["operations"].get("workflowPermissions")
    admin_roles = components["operations"].get("adminRoles")
    if not isinstance(workflow_permissions, list) or not isinstance(admin_roles, list):
        raise BundleError("operations component must contain the fixed admin roles")
    validate_unique([item.get("name") for item in admin_permissions], "admin permission")
    validate_unique([item.get("name") for item in admin_operations], "host admin operation")
    validate_unique([item.get("name") for item in control_read_operations], "control read operation")
    validate_unique([item.get("name") for item in control_operations], "control operation")
    validate_unique([item.get("name") for item in admin_roles], "admin role")
    admin_permission_names = {item.get("name") for item in admin_permissions}
    known_role_permissions = admin_permission_names | set(workflow_permissions)
    expected_role_names = {
        "workflow_user",
        "tenant_operator",
        "migration_operator",
        "host_administrator",
    }
    expected_role_permissions = {
        "workflow_user": set(workflow_permissions),
        "tenant_operator": {
            "host.status.read",
            "host.admission.control",
            "registry.tag.move",
            "registry.version.disable",
            "ingress.reprocess",
            "deployment.read",
            "deployment.rollout",
        },
        "migration_operator": {
            "execution.migrate.plan",
            "execution.migrate.apply",
            "execution.migrate.read",
            "execution.repin",
        },
        "host_administrator": admin_permission_names - {"execution.migrate.plan"},
    }
    if set(workflow_permissions) != {
        "workflow.start",
        "workflow.read",
        "workflow.control",
    } or {item.get("name") for item in admin_roles} != expected_role_names:
        raise BundleError("operations component must preserve the fixed admin roles")
    for role in admin_roles:
        permissions = role.get("permissions")
        if (
            not isinstance(permissions, list)
            or not set(permissions) <= known_role_permissions
            or set(permissions) != expected_role_permissions[role["name"]]
        ):
            raise BundleError(f"admin role permissions are invalid: {role.get('name')}")
    for permission in admin_permissions:
        if permission.get("stability") not in {"stable", "experimental"}:
            raise BundleError(f"admin permission stability is invalid: {permission.get('name')}")
    for operation in admin_operations:
        if operation.get("permission") not in admin_permission_names:
            raise BundleError(f"host admin operation has an unknown permission: {operation.get('name')}")
        if operation.get("stability") not in {"stable", "experimental"}:
            raise BundleError(f"host admin operation stability is invalid: {operation.get('name')}")
        if operation.get("auditPolicy") not in {"required", "best_effort"}:
            raise BundleError(f"host admin audit policy is invalid: {operation.get('name')}")
        nature = operation.get("nature")
        if (
            not isinstance(nature, list)
            or not nature
            or len(nature) != len(set(nature))
            or not set(nature) <= {"local", "remote", "external"}
        ):
            raise BundleError(f"host admin operation nature is invalid: {operation.get('name')}")
    for operation in control_read_operations:
        if operation.get("stability") not in {"stable", "experimental"}:
            raise BundleError(f"control read operation stability is invalid: {operation.get('name')}")
        if not isinstance(operation.get("idempotent"), bool):
            raise BundleError(f"control read operation idempotency is invalid: {operation.get('name')}")
        if operation.get("dataSource") not in {
            "indexed_visibility_projection",
            "durable_schedule_store",
            "durable_execution_store",
            "archive_store",
        }:
            raise BundleError(f"control read operation data source is invalid: {operation.get('name')}")
    for operation in control_operations:
        if operation.get("stability") not in {"stable", "experimental"}:
            raise BundleError(f"control operation stability is invalid: {operation.get('name')}")
        if not all(isinstance(operation.get(key), bool) for key in ("idempotent", "receipt")):
            raise BundleError(f"control operation retry metadata is invalid: {operation.get('name')}")
        key_fields = operation.get("keyFields")
        if (
            not isinstance(key_fields, list)
            or any(not isinstance(field, str) or not field for field in key_fields)
            or len(key_fields) != len(set(key_fields))
            or (operation.get("receipt") and not key_fields)
        ):
            raise BundleError(f"control operation key fields are invalid: {operation.get('name')}")
    validate_unique([operation.get("name") for operation in operations], "operation name")
    for operation in operations:
        if not isinstance(operation, dict):
            raise BundleError("operation descriptor must be an object")
        for key in OPERATION_DESCRIPTOR_KEYS:
            if key not in operation:
                raise BundleError(f"operation {operation.get('name')} is missing {key}")
        expected = digest({key: operation[key] for key in OPERATION_DESCRIPTOR_KEYS})
        if operation.get("digest") != expected:
            raise BundleError(f"operation digest is invalid: {operation.get('name')}")

    capability_descriptors = components["capabilityDescriptors"].get("capabilities")
    if not isinstance(capability_descriptors, list):
        raise BundleError("capabilityDescriptors component must contain capabilities")
    validate_unique(
        [item.get("name") for item in capability_descriptors], "capability descriptor name"
    )
    for item in capability_descriptors:
        if not isinstance(item, dict):
            raise BundleError("capability descriptor must be an object")
        for key in CAPABILITY_DESCRIPTOR_KEYS:
            if key not in item:
                raise BundleError(f"capability {item.get('name')} is missing {key}")
        for schema_field, digest_field in (
            ("requestSchema", "requestSchemaDigest"),
            ("responseSchema", "responseSchemaDigest"),
        ):
            schema_path = ROOT / item[schema_field]
            if not schema_path.is_file():
                raise BundleError(f"capability schema is missing: {item[schema_field]}")
            expected_schema = digest_text(schema_path.read_text(encoding="utf-8"))
            if item.get(digest_field) != expected_schema:
                raise BundleError(f"capability schema digest is invalid: {item.get('name')}")
        expected = digest({key: item[key] for key in CAPABILITY_DESCRIPTOR_KEYS})
        if item.get("digest") != expected:
            raise BundleError(f"capability digest is invalid: {item.get('name')}")

    layers = bundle.get("layers")
    if layers != CONTRACT_LAYERS:
        raise BundleError("contract bundle layers are invalid")

    errors = components["errors"].get("errors")
    if not isinstance(errors, list):
        raise BundleError("errors component must contain errors")
    validate_unique(
        [f"{error.get('scope')}/{error.get('code')}" for error in errors],
        "(scope, code) error identity",
    )
    allowed_categories = {
        "validation",
        "unavailable",
        "conflict",
        "timeout",
        "retry",
        "cancelled",
        "rejected",
        "internal",
    }
    for error in errors:
        if error.get("scope") not in {"engine", "sdk"}:
            raise BundleError(f"unknown error scope: {error.get('scope')}")
        if error.get("category") not in allowed_categories:
            raise BundleError(f"unknown error category: {error.get('category')}")
        if not all(isinstance(error.get(key), bool) for key in ("retryable", "terminal", "pausable")):
            raise BundleError(f"error flags are invalid: {error.get('code')}")
        if not all(isinstance(error.get(key), str) and error[key].strip() for key in ("description", "recommendedAction")):
            raise BundleError(f"error description or recommended action is missing: {error.get('scope')}/{error.get('code')}")

    methods = components["retryCatalog"].get("methods")
    if not isinstance(methods, dict):
        raise BundleError("retryCatalog component must contain methods")
    for method, entry in methods.items():
        if not isinstance(entry, dict) or not isinstance(entry.get("idempotent"), bool) or not isinstance(entry.get("receipt"), bool):
            raise BundleError(f"retry metadata is invalid: {method}")
        if "keyFields" in entry and not isinstance(entry["keyFields"], list):
            raise BundleError(f"retry keyFields are invalid: {method}")

    feature_decisions = components["featureDecisions"]
    if feature_decisions.get("capability") != "deterministic-feature-decisions-v1":
        raise BundleError("feature decision capability is invalid")
    if feature_decisions.get("snapshotSchemaVersion") != 1:
        raise BundleError("feature decision snapshot schema version is invalid")
    if feature_decisions.get("catalogSchemaVersion") != 1:
        raise BundleError("feature decision catalog schema version is invalid")
    limits = feature_decisions.get("limits")
    expected_limits = {
        "maxDecisions": 64,
        "maxKeyBytes": 128,
        "maxVariantBytes": 128,
        "maxReasonBytes": 256,
        "maxProviderBytes": 64,
        "maxSourceRevisionBytes": 128,
        "maxObjectBytes": 16384,
        "maxDepth": 8,
        "maxItems": 256,
        "maxSnapshotBytes": 65536,
        "maxSafeInteger": 9007199254740991,
    }
    if limits != expected_limits:
        raise BundleError("feature decision limits differ from the 1.0 contract")
    catalog = feature_decisions.get("catalog")
    if not isinstance(catalog, list) or len(catalog) > expected_limits["maxDecisions"]:
        raise BundleError("feature decision catalog is invalid")
    if not all(isinstance(entry, dict) and isinstance(entry.get("key"), str) for entry in catalog):
        raise BundleError("feature decision catalog entries require string keys")
    validate_unique([entry["key"] for entry in catalog], "feature decision catalog key")
    if catalog != sorted(catalog, key=lambda entry: entry["key"].encode("utf-8")):
        raise BundleError("feature decision catalog must be sorted by UTF-8 key")
    for entry in catalog:
        if not isinstance(entry.get("key"), str) or not re.fullmatch(
            r"[a-z][a-z0-9]*(?:[._-][a-z0-9]+)*", entry["key"]
        ):
            raise BundleError("feature decision catalog key is invalid")
        if entry.get("type") not in {"boolean", "string", "integer", "number", "object"}:
            raise BundleError(f"feature decision catalog type is invalid: {entry.get('key')}")
        if not isinstance(entry.get("owner"), str) or not entry["owner"]:
            raise BundleError(f"feature decision catalog owner is invalid: {entry.get('key')}")
        if not isinstance(entry.get("required"), bool):
            raise BundleError(f"feature decision catalog required flag is invalid: {entry.get('key')}")
        if not isinstance(entry.get("description"), str) or not entry["description"]:
            raise BundleError(f"feature decision catalog description is invalid: {entry.get('key')}")
        if entry.get("capability") != feature_decisions["capability"]:
            raise BundleError(f"feature decision catalog capability is invalid: {entry.get('key')}")

    validate_shared_limits(components["limits"])

    capabilities = bundle.get("capabilities", {}).get("client")
    if not isinstance(capabilities, list) or not all(isinstance(item, str) and item for item in capabilities):
        raise BundleError("client capabilities must be non-empty strings")
    validate_unique(capabilities, "client capability")
    if feature_decisions["capability"] not in capabilities:
        raise BundleError("feature decision capability must be offered by the client")

    native_sources = bundle.get("nativeSources")
    if not isinstance(native_sources, dict):
        raise BundleError("nativeSources are required")
    authoring = native_sources.get("authoringSchema")
    authoring_profile = native_sources.get("authoringProfileSchema")
    authoring_operations = native_sources.get("authoringOperationsSchema")
    kernel_profile = native_sources.get("kernelProfile")
    kernel_profile_schema = native_sources.get("kernelProfileSchema")
    feature_decision_schema = native_sources.get("featureDecisionSnapshotSchema")
    capability_schemas = native_sources.get("capabilitySchemas")
    wasm_wit = native_sources.get("wasmWit")
    protobuf = native_sources.get("protobuf")
    if not isinstance(authoring, str) or not (ROOT / authoring).is_file():
        raise BundleError("native authoring schema source is missing")
    if (
        not isinstance(authoring_profile, str)
        or authoring_profile
        != "contracts/1.0.0/schemas/authoring-profile.schema.json"
        or not (ROOT / authoring_profile).is_file()
    ):
        raise BundleError("native authoring profile schema source is missing")
    if (
        not isinstance(authoring_operations, str)
        or authoring_operations
        != "contracts/1.0.0/schemas/authoring-operations.schema.json"
        or not (ROOT / authoring_operations).is_file()
    ):
        raise BundleError("native operation-specific authoring schema source is missing")
    if (
        kernel_profile != "contracts/1.0.0/profiles/kernel.v1.json"
        or not (ROOT / kernel_profile).is_file()
        or kernel_profile_schema != "contracts/1.0.0/schemas/kernel-profile.schema.json"
        or not (ROOT / kernel_profile_schema).is_file()
    ):
        raise BundleError("native kernel profile source is missing")
    if not isinstance(protobuf, list) or not protobuf or not all(
        isinstance(path, str) and resolve_proto_source(path).is_file() for path in protobuf
    ):
        raise BundleError("native protobuf sources are missing")
    if (
        not isinstance(feature_decision_schema, str)
        or not (ROOT / feature_decision_schema).is_file()
        or ROOT / feature_decision_schema != FEATURE_DECISION_SCHEMA_PATH
    ):
        raise BundleError("native feature decision schema source is missing")
    if not isinstance(capability_schemas, list) or len(capability_schemas) < 2 or not all(
        isinstance(path, str) and (ROOT / path).is_file() for path in capability_schemas
    ):
        raise BundleError("native capability schema sources are missing")
    if (
        not isinstance(wasm_wit, dict)
        or wasm_wit.get("status") != "unsupported"
        or wasm_wit.get("source") != "plugins/host/wit/node.wit"
        or not (ROOT / "plugins/host/wit/node.wit").is_file()
        or wasm_wit.get("sourceDigest")
        != digest_text((ROOT / "plugins/host/wit/node.wit").read_text(encoding="utf-8"))
    ):
        raise BundleError("Wasm WIT status must explicitly remain unsupported for 1.0")
    protobuf_field_numbers()

    release = bundle.get("release")
    if not isinstance(release, dict) or not all(isinstance(release.get(key), str) and release[key] for key in ("generator", "sdkArtifact", "source")):
        raise BundleError("release metadata is incomplete")
    return bundle


def compatibility_baseline(bundle: dict[str, Any]) -> dict[str, Any]:
    components = bundle["components"]
    abi = components["abi"]
    return {
        "schemaVersion": 1,
        "contractVersion": bundle["contractVersion"],
        "compatibleWith": bundle["compatibleWith"],
        "abi": {
            "primitives": [
                {
                    "id": primitive["id"],
                    "name": primitive["name"],
                    "fields": [
                        {
                            "tag": field["tag"],
                            "kind": field["kind"],
                            "required": field["required"],
                            "name": field["name"],
                        }
                        for field in primitive["fields"]
                    ],
                }
                for primitive in abi["primitives"]
            ],
            "notifyFields": [
                {
                    "tag": field["tag"],
                    "kind": field["kind"],
                    "required": field["required"],
                    "name": field["name"],
                }
                for field in abi["notifyFields"]
            ],
        },
        "nativeBridgeAbi": {
            "abiMajor": components["nativeBridgeAbi"]["abiMajor"],
            "abiMinor": components["nativeBridgeAbi"]["abiMinor"],
            "symbols": components["nativeBridgeAbi"]["symbols"],
            "types": components["nativeBridgeAbi"]["types"],
        },
        "wasmWit": bundle["nativeSources"]["wasmWit"],
        "operations": components["operations"]["operations"],
        "workflowPermissions": components["operations"]["workflowPermissions"],
        "adminRoles": components["operations"]["adminRoles"],
        "adminPermissions": components["operations"]["adminPermissions"],
        "hostAdminOperations": components["operations"]["hostAdminOperations"],
        "controlReadOperations": components["operations"]["controlReadOperations"],
        "controlOperations": components["operations"]["controlOperations"],
        "errors": components["errors"]["errors"],
        "retryCatalog": components["retryCatalog"]["methods"],
        "featureDecisions": {
            "capability": components["featureDecisions"]["capability"],
            "snapshotSchemaVersion": components["featureDecisions"]["snapshotSchemaVersion"],
            "catalogSchemaVersion": components["featureDecisions"]["catalogSchemaVersion"],
            "limits": components["featureDecisions"]["limits"],
            "catalog": components["featureDecisions"]["catalog"],
        },
        "limits": [
            {"id": item["id"], "value": item["value"], "class": item["class"]}
            for item in components["limits"]["limits"]
        ],
        "schemas": schema_compatibility_baseline(),
        "protobuf": protobuf_field_numbers(),
    }


def schema_compatibility_baseline() -> dict[str, Any]:
    """Snapshot every versioned 1.0 schema for semantic compatibility checks."""
    return {
        path.relative_to(ROOT).as_posix(): read_json(path)
        for path in sorted(SCHEMA_BASELINE_ROOT.glob("*.schema.json"))
    }


def validate_native_bridge_abi(component: Any) -> None:
    if not isinstance(component, dict):
        raise BundleError("native bridge ABI component is required")
    for field in ("abiMajor", "abiMinor"):
        value = component.get(field)
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise BundleError(f"native bridge ABI {field} must be a non-negative integer")
    symbols = component.get("symbols")
    if not isinstance(symbols, list) or not symbols:
        raise BundleError("native bridge ABI symbols are required")
    names = []
    for symbol in symbols:
        if (
            not isinstance(symbol, dict)
            or not isinstance(symbol.get("name"), str)
            or not re.fullmatch(
                r"flektor_loopback_(?:host|process_host|test_session)_[a-z0-9_]+", symbol["name"]
            )
            or not isinstance(symbol.get("signature"), str)
            or not symbol["signature"].strip()
        ):
            raise BundleError("native bridge ABI symbol declarations are invalid")
        names.append(symbol["name"])
    validate_unique(names, "native bridge ABI symbol")
    if names != sorted(names):
        raise BundleError("native bridge ABI symbols must be sorted by name")
    types = component.get("types")
    if not isinstance(types, list) or not types:
        raise BundleError("native bridge ABI types are required")
    type_names = []
    for type_entry in types:
        if (
            not isinstance(type_entry, dict)
            or not isinstance(type_entry.get("name"), str)
            or not type_entry["name"].strip()
            or not isinstance(type_entry.get("fields"), list)
            or not type_entry["fields"]
        ):
            raise BundleError("native bridge ABI type declarations are invalid")
        type_names.append(type_entry["name"])
        field_names = []
        for field in type_entry["fields"]:
            if (
                not isinstance(field, dict)
                or not isinstance(field.get("name"), str)
                or not field["name"].strip()
                or not isinstance(field.get("type"), str)
                or not field["type"].strip()
            ):
                raise BundleError(f"native bridge ABI fields are invalid: {type_entry['name']}")
            field_names.append(field["name"])
        validate_unique(field_names, f"native bridge ABI field for {type_entry['name']}")
    validate_unique(type_names, "native bridge ABI type")


def schema_path_label(identity: str, path: str) -> str:
    return f"{identity}#{path}"


def _schema_values(value: Any) -> set[bytes]:
    return {
        json.dumps(item, ensure_ascii=False, sort_keys=True, separators=(",", ":")).encode("utf-8")
        for item in value
    }


def _schema_type_names(value: Any) -> set[str] | None:
    if isinstance(value, str):
        return {value}
    if isinstance(value, list) and all(isinstance(item, str) for item in value):
        return set(value)
    return None


def _discriminated_operation_branches(value: Any) -> dict[str, dict[str, Any]] | None:
    if not isinstance(value, list):
        return None
    branches: dict[str, dict[str, Any]] = {}
    for branch in value:
        name = (
            branch.get("properties", {})
            .get("operation", {})
            .get("const")
            if isinstance(branch, dict)
            else None
        )
        if not isinstance(name, str) or name in branches:
            return None
        branches[name] = branch
    return branches


def _disjoint_type_branches(value: Any) -> dict[str, dict[str, Any]] | None:
    """Identify oneOf branches whose JSON types cannot overlap."""
    if not isinstance(value, list):
        return None
    branches: dict[str, dict[str, Any]] = {}
    for branch in value:
        kind = branch.get("type") if isinstance(branch, dict) else None
        if not isinstance(kind, str) or kind not in {
            "object", "array", "string", "number", "integer", "boolean", "null"
        }:
            return None
        if kind in branches:
            return None
        branches[kind] = branch
    if "number" in branches and "integer" in branches:
        return None
    return branches


def _normalize_authoring_operation_schema(value: Any) -> Any:
    """Normalize generated numeric schema references to stable operation names."""
    if not isinstance(value, dict):
        return value
    normalized = json.loads(json.dumps(value))
    definitions = normalized.get("$defs")
    if not isinstance(definitions, dict):
        raise BundleError("authoring operation schema has no definitions")
    node = definitions.get("node")
    input_definitions = definitions.get("authoringOperationInputs")
    branches = node.get("oneOf") if isinstance(node, dict) else None
    if not isinstance(branches, list) or not isinstance(input_definitions, dict):
        raise BundleError("authoring operation schema has invalid generated definitions")

    namespace_names: dict[str, str] = {}
    for branch in branches:
        if not isinstance(branch, dict):
            raise BundleError("authoring operation schema contains an invalid branch")
        name = branch.get("properties", {}).get("operation", {}).get("const")
        input_schema = branch.get("properties", {}).get("input", {})
        reference = input_schema.get("$ref") if isinstance(input_schema, dict) else None
        match = (
            re.fullmatch(
                r"#/\$defs/authoringOperationInputs/([^/]+)/schema", reference
            )
            if isinstance(reference, str)
            else None
        )
        if match:
            if not isinstance(name, str):
                raise BundleError("authoring operation schema branch has no operation name")
            namespace_names[match.group(1)] = name

    if set(namespace_names) != set(input_definitions):
        raise BundleError("authoring operation schema namespace map does not match its definitions")

    def rewrite_references(item: Any) -> None:
        if isinstance(item, dict):
            reference = item.get("$ref")
            if isinstance(reference, str):
                for namespace, name in namespace_names.items():
                    reference = reference.replace(
                        f"/authoringOperationInputs/{namespace}/",
                        f"/authoringOperationInputs/{name}/",
                    )
                item["$ref"] = reference
            for child in item.values():
                rewrite_references(child)
        elif isinstance(item, list):
            for child in item:
                rewrite_references(child)

    rewrite_references(normalized)
    definitions["authoringOperationInputs"] = {
        namespace_names[namespace]: definition
        for namespace, definition in sorted(input_definitions.items())
    }
    branches.sort(
        key=lambda branch: branch["properties"]["operation"]["const"]
    )
    return normalized


def _schema_keyword_compatible(
    previous: Any, current: Any, keyword: str, identity: str, path: str
) -> None:
    label = schema_path_label(identity, path)
    if keyword in SCHEMA_LOOSENING_UPPER_BOUNDS:
        if current is None:
            return
        if not isinstance(previous, (int, float)) or not isinstance(current, (int, float)):
            raise BundleError(f"JSON schema bound changed incompatibly: {label}/{keyword}")
        if current < previous:
            raise BundleError(f"JSON schema bound narrowed: {label}/{keyword}")
        return
    if keyword in SCHEMA_LOOSENING_LOWER_BOUNDS:
        if current is None:
            return
        if not isinstance(previous, (int, float)) or not isinstance(current, (int, float)):
            raise BundleError(f"JSON schema bound changed incompatibly: {label}/{keyword}")
        if current > previous:
            raise BundleError(f"JSON schema bound narrowed: {label}/{keyword}")
        return
    if keyword in {"additionalProperties", "items", "unevaluatedItems", "unevaluatedProperties"}:
        if previous is True or previous is None:
            if current is True or current is None:
                return
            raise BundleError(f"JSON schema constraint narrowed: {label}/{keyword}")
        if current is True or current is None:
            return
        if previous is False:
            return
        if current is False:
            raise BundleError(f"JSON schema constraint narrowed: {label}/{keyword}")
        validate_schema_compatibility(previous, current, identity, f"{path}/{keyword}")
        return
    if keyword == "oneOf":
        if previous == current:
            return
        previous_branches = _discriminated_operation_branches(previous)
        current_branches = _discriminated_operation_branches(current)
        if previous_branches is None or current_branches is None:
            previous_branches = _disjoint_type_branches(previous)
            current_branches = _disjoint_type_branches(current)
            if previous_branches is not None and current_branches is not None:
                if previous_branches.keys() != current_branches.keys():
                    raise BundleError(f"JSON schema oneOf types changed: {label}/{keyword}")
                for name, previous_branch in previous_branches.items():
                    validate_schema_compatibility(
                        previous_branch, current_branches[name], identity, f"{path}/{keyword}/{name}"
                    )
                return
        if previous_branches is None or current_branches is None:
            raise BundleError(f"JSON schema oneOf changed incompatibly: {label}/{keyword}")
        if not previous_branches.keys() <= current_branches.keys():
            raise BundleError(f"JSON schema oneOf branch removed: {label}/{keyword}")
        for name, previous_branch in previous_branches.items():
            validate_schema_compatibility(
                previous_branch,
                current_branches[name],
                identity,
                f"{path}/{keyword}/{name}",
            )
        return
    if keyword == "schema" or re.fullmatch(r"operation\d{3}", keyword):
        validate_schema_compatibility(previous, current, identity, f"{path}/{keyword}")
        return
    if keyword == "$defs":
        if not isinstance(previous, dict) or not isinstance(current, dict):
            raise BundleError(f"JSON schema object changed incompatibly: {label}/{keyword}")
        for name, old_schema in previous.items():
            if name not in current:
                raise BundleError(f"JSON schema property or definition removed: {label}/{keyword}/{name}")
            validate_schema_compatibility(
                old_schema, current[name], identity, f"{path}/{keyword}/{name}"
            )
        return
    if keyword == "uniqueItems":
        if current is None:
            return
        if previous is True and current is False:
            return
        if previous is False and current is True:
            raise BundleError(f"JSON schema constraint narrowed: {label}/{keyword}")
        if previous == current:
            return
    if keyword == "type":
        previous_types = _schema_type_names(previous)
        current_types = _schema_type_names(current)
        if current is None:
            return
        if previous_types is None or current_types is None or not previous_types.issubset(current_types):
            raise BundleError(f"JSON schema type narrowed or changed: {label}/{keyword}")
        return
    if keyword in {"enum", "x-flektor-operation-kinds"}:
        if current is None:
            return
        if not isinstance(previous, list) or not isinstance(current, list):
            raise BundleError(f"JSON schema enum changed incompatibly: {label}/{keyword}")
        if not _schema_values(previous).issubset(_schema_values(current)):
            raise BundleError(f"JSON schema enum narrowed: {label}/{keyword}")
        return
    if keyword == "const":
        if current is None:
            return
        if previous != current or type(previous) is not type(current):
            raise BundleError(f"JSON schema const changed incompatibly: {label}/{keyword}")
        return
    if keyword == "required":
        old_required = set(previous) if isinstance(previous, list) else set()
        new_required = set(current) if isinstance(current, list) else set()
        added = sorted(new_required - old_required)
        if added:
            raise BundleError(
                f"JSON schema adds required property: {label}/{keyword}/{added[0]}"
            )
        return
    if keyword in {"properties", "$defs", "definitions"}:
        if previous is None:
            previous = {}
        if current is None:
            current = {}
        if not isinstance(previous, dict) or not isinstance(current, dict):
            raise BundleError(f"JSON schema object changed incompatibly: {label}/{keyword}")
        for name, old_schema in previous.items():
            if name not in current:
                raise BundleError(f"JSON schema property or definition removed: {label}/{keyword}/{name}")
            validate_schema_compatibility(
                old_schema, current[name], identity, f"{path}/{keyword}/{name}"
            )
        return
    if keyword == "pattern" or keyword == "format" or keyword == "multipleOf":
        if current is None:
            return
        if previous != current:
            raise BundleError(f"JSON schema constraint changed incompatibly: {label}/{keyword}")
        return
    if previous == current:
        return
    raise BundleError(f"JSON schema keyword changed; compatibility is unproven: {label}/{keyword}")


def validate_schema_compatibility(
    previous: Any, current: Any, identity: str, path: str = "$"
) -> None:
    """Reject schema changes that can invalidate documents accepted by the baseline."""
    label = schema_path_label(identity, path)
    if _is_compatible_dataframe_decimal_schema_addition(previous, current, identity, path):
        # The previous closed schema admitted only the five existing data types and did not
        # admit precision/scale properties. The added conditions therefore apply only to the
        # new decimal type and cannot reject a document accepted by the previous schema.
        return
    if _is_compatible_dataframe_asset_source_addition(previous, current, identity, path):
        # Existing inline and artifact inputs retain their former requirements and
        # discriminators. The new asset branch only widens the accepted source shapes.
        return
    publish_input_path = (
        "contracts/1.0.0/schemas/authoring-operations.schema.json"
        "#$/$defs/authoringOperationInputs/FLEKTOR.MESSAGING:PUBLISH/schema"
    )
    if (
        label == publish_input_path
        and previous
        == {
            "required": ["resource", "destination", "payload"],
            "type": "object",
        }
        and isinstance(current, dict)
        and current.get("type") == "object"
        and current.get("required") == ["resource", "destination", "payload"]
        and current.get("additionalProperties") is False
    ):
        # PublishConfig has always used deny_unknown_fields; this schema only moves that
        # existing rejection from provider invocation to authoring validation.
        previous = {**previous, "additionalProperties": False}
    if _terminal_output_condition_is_proven(previous, current, label):
        # The condition repeats the HTTP limits of the previous schema, so it cannot reject an
        # input that the previous schema accepted. The other keywords are compared as usual.
        current = {key: value for key, value in current.items() if key not in {"if", "then"}}
    if previous is False:
        return
    if current is True:
        return
    if previous is True or current is False:
        raise BundleError(f"JSON schema constraint narrowed: {label}")
    if not isinstance(previous, dict) or not isinstance(current, dict):
        if previous != current or type(previous) is not type(current):
            raise BundleError(f"JSON schema changed incompatibly: {label}")
        return

    if (
        identity == "contracts/1.0.0/schemas/authoring-operations.schema.json"
        and path.endswith("/$defs/authoringOperationInputs")
    ):
        for name, old_schema in previous.items():
            if name not in current:
                raise BundleError(f"JSON schema operation definition removed: {name}")
            validate_schema_compatibility(
                old_schema, current[name], identity, f"{path}/{name}"
            )
        return

    keys = set(previous) | set(current)
    for keyword in sorted(keys):
        if keyword in SCHEMA_ANNOTATION_KEYS:
            continue
        old_value = previous.get(keyword)
        new_value = current.get(keyword)
        if keyword not in previous:
            if keyword in current:
                _schema_keyword_compatible(None, new_value, keyword, identity, path)
            continue
        if keyword not in current:
            _schema_keyword_compatible(old_value, None, keyword, identity, path)
            continue
        _schema_keyword_compatible(old_value, new_value, keyword, identity, path)


def _terminal_output_condition_is_proven(previous: Any, current: Any, label: str) -> bool:
    if (
        label
        != "contracts/1.0.0/schemas/authoring-operations.schema.json"
        "#$/$defs/authoringOperationInputs/core.end/schema"
        or not isinstance(previous, dict)
        or not isinstance(current, dict)
    ):
        return False
    previous_properties = previous.get("properties", {})
    return current.get("if") == {
        "properties": {"kind": {"const": "http"}},
        "required": ["kind"],
    } and current.get("then") == {
        "properties": {name: previous_properties.get(name) for name in ("statusCode", "headers")}
    }


def _is_compatible_dataframe_decimal_schema_addition(
    previous: Any, current: Any, identity: str, path: str
) -> bool:
    if (
        identity != "contracts/1.0.0/schemas/authoring-operations.schema.json"
        or not path.endswith("/$defs/csvOptions/properties/schema/items")
        or not isinstance(previous, dict)
        or not isinstance(current, dict)
    ):
        return False
    previous_properties = previous.get("properties")
    current_properties = current.get("properties")
    if not isinstance(previous_properties, dict) or not isinstance(current_properties, dict):
        return False
    previous_types = previous_properties.get("dataType", {}).get("enum")
    current_types = current_properties.get("dataType", {}).get("enum")
    if not isinstance(previous_types, list) or not isinstance(current_types, list):
        return False
    if current_types != [*previous_types, "decimal"]:
        return False
    expected_conditions = [
        {
            "if": {"properties": {"dataType": {"const": "decimal"}}, "required": ["dataType"]},
            "then": {"required": ["precision", "scale"]},
        },
        {
            "if": {
                "properties": {"dataType": {"enum": previous_types}},
                "required": ["dataType"],
            },
            "then": {
                "not": {
                    "anyOf": [
                        {"required": ["precision"]},
                        {"required": ["scale"]},
                    ]
                }
            },
        },
    ]
    if current.get("allOf") != expected_conditions:
        return False
    precision = current_properties.get("precision")
    scale = current_properties.get("scale")
    if precision != {"type": "integer", "minimum": 1, "maximum": 38}:
        return False
    if scale != {"type": "integer", "minimum": 0, "maximum": 38}:
        return False
    normalized = copy.deepcopy(current)
    normalized.pop("allOf")
    normalized_properties = normalized["properties"]
    normalized_properties.pop("precision")
    normalized_properties.pop("scale")
    normalized_properties["dataType"]["enum"] = previous_types
    return normalized == previous


def _is_compatible_dataframe_asset_source_addition(
    previous: Any, current: Any, identity: str, path: str
) -> bool:
    expected_label = (
        "contracts/1.0.0/schemas/authoring-operations.schema.json"
        "#$/$defs/authoringOperationInputs/FLEKTOR.DATA:FRAME/schema/properties/source"
    )
    if (
        schema_path_label(identity, path) != expected_label
        or not isinstance(previous, dict)
        or not isinstance(current, dict)
    ):
        return False
    previous_types = previous.get("properties", {}).get("type", {}).get("enum")
    current_types = current.get("properties", {}).get("type", {}).get("enum")
    previous_branches = previous.get("allOf", [])
    current_branches = current.get("allOf", [])
    if (
        previous_types != ["artifact", "inline"]
        or current_types != ["artifact", "asset", "inline"]
        or previous.get("required") != ["type", "format", "payload"]
        or current.get("required") != ["type"]
        or not isinstance(previous_branches, list)
        or len(previous_branches) != 3
        or not isinstance(current_branches, list)
        or len(current_branches) != 3
        or previous_branches[:2] != current_branches[:2]
    ):
        return False
    previous_discriminators = _discriminated_source_branches(previous_branches[2])
    current_discriminators = _discriminated_source_branches(current_branches[2])
    if (
        previous_discriminators is None
        or current_discriminators is None
        or set(previous_discriminators) != {"artifact", "inline"}
        or set(current_discriminators) != {"artifact", "asset", "inline"}
    ):
        return False
    expected_asset = {
        "not": {
            "anyOf": [
                {"required": ["format"]},
                {"required": ["payload"]},
                {"required": ["csvOptions"]},
            ]
        },
        "properties": {"type": {"const": "asset"}},
        "required": ["type", "asset"],
    }
    if current_discriminators["asset"] != expected_asset:
        return False

    normalized = copy.deepcopy(current)
    normalized["required"] = previous["required"]
    normalized["properties"].pop("asset", None)
    normalized["properties"]["type"]["enum"] = previous_types
    normalized_discriminators = _discriminated_source_branches(normalized["allOf"][2])
    if normalized_discriminators is None:
        return False
    for name in ("artifact", "inline"):
        branch = normalized_discriminators[name]
        branch.pop("not", None)
        branch.pop("required", None)
        if branch != previous_discriminators[name]:
            return False
    normalized["allOf"][2] = previous_branches[2]
    return normalized == previous


def _discriminated_source_branches(value: Any) -> dict[str, dict[str, Any]] | None:
    if not isinstance(value, dict) or not isinstance(value.get("oneOf"), list):
        return None
    branches: dict[str, dict[str, Any]] = {}
    for branch in value["oneOf"]:
        name = (
            branch.get("properties", {}).get("type", {}).get("const")
            if isinstance(branch, dict)
            else None
        )
        if not isinstance(name, str) or name in branches:
            return None
        branches[name] = branch
    return branches


def validate_compatibility(bundle: dict[str, Any], baseline: dict[str, Any]) -> None:
    if baseline.get("schemaVersion") != 1 or not isinstance(baseline.get("abi"), dict):
        raise BundleError("contract compatibility baseline is invalid")
    if baseline.get("contractVersion") != bundle["contractVersion"]:
        raise BundleError("contract version changed from the released baseline")
    if baseline.get("compatibleWith", []) != bundle["compatibleWith"]:
        raise BundleError("compatible contract digests changed from the reviewed baseline")
    previous_native_abi = baseline.get("nativeBridgeAbi")
    current_native_abi = bundle["components"]["nativeBridgeAbi"]
    if not isinstance(previous_native_abi, dict):
        raise BundleError("contract compatibility baseline is missing the native bridge ABI")
    if baseline.get("wasmWit") != bundle["nativeSources"].get("wasmWit"):
        raise BundleError("Wasm WIT compatibility status changed")
    if current_native_abi["abiMajor"] != previous_native_abi.get("abiMajor"):
        raise BundleError("native bridge ABI major changed")
    if current_native_abi["abiMinor"] < previous_native_abi.get("abiMinor", 0):
        raise BundleError("native bridge ABI minor decreased")
    current_symbols = {symbol["name"]: symbol["signature"] for symbol in current_native_abi["symbols"]}
    previous_symbols = previous_native_abi.get("symbols")
    if not isinstance(previous_symbols, list):
        raise BundleError("contract compatibility baseline native bridge symbols are invalid")
    for previous in previous_symbols:
        name = previous.get("name")
        if name not in current_symbols:
            raise BundleError(f"native bridge ABI symbol removed: {name}")
        if current_symbols[name] != previous.get("signature"):
            raise BundleError(f"native bridge ABI symbol signature changed: {name}")
    previous_names = {symbol.get("name") for symbol in previous_symbols}
    if any(name not in previous_names for name in current_symbols) and (
        current_native_abi["abiMinor"] <= previous_native_abi.get("abiMinor", 0)
    ):
        raise BundleError("native bridge ABI symbol addition requires a minor version increase")
    current_types = {entry["name"]: entry["fields"] for entry in current_native_abi["types"]}
    previous_types = previous_native_abi.get("types")
    if not isinstance(previous_types, list):
        raise BundleError("contract compatibility baseline native bridge types are invalid")
    for previous in previous_types:
        name = previous.get("name")
        if name not in current_types:
            raise BundleError(f"native bridge ABI type removed: {name}")
        if current_types[name] != previous.get("fields"):
            raise BundleError(f"native bridge ABI type layout changed: {name}")
    previous_type_names = {entry.get("name") for entry in previous_types}
    if any(name not in previous_type_names for name in current_types) and (
        current_native_abi["abiMinor"] <= previous_native_abi.get("abiMinor", 0)
    ):
        raise BundleError("native bridge ABI type addition requires a minor version increase")
    current_abi = bundle["components"]["abi"]
    current_primitives = {item["id"]: item for item in current_abi["primitives"]}
    for previous in baseline["abi"]["primitives"]:
        current = current_primitives.get(previous["id"])
        if current is None or current["name"] != previous["name"]:
            raise BundleError(f"ABI primitive removed or renamed: {previous['name']}")
        current_fields = {field["name"]: field for field in current["fields"]}
        for previous_field in previous["fields"]:
            current_field = current_fields.get(previous_field["name"])
            if current_field != previous_field:
                raise BundleError(
                    f"ABI field removed, retagged, narrowed, or retyped: {previous['name']}.{previous_field['name']}"
                )
        previous_names = {field["name"] for field in previous["fields"]}
        if any(
            field.get("required")
            for field in current["fields"]
            if field["name"] not in previous_names
        ):
            raise BundleError(f"ABI primitive adds a required field: {previous['name']}")
    current_notify = {field["name"]: field for field in current_abi["notifyFields"]}
    for previous in baseline["abi"]["notifyFields"]:
        if current_notify.get(previous["name"]) != previous:
            raise BundleError(f"notify field removed, retagged, or retyped: {previous['name']}")

    current_operations = {item["name"]: item for item in bundle["components"]["operations"]["operations"]}
    for previous in baseline["operations"]:
        if current_operations.get(previous["name"]) != previous:
            raise BundleError(f"operation removed or narrowed: {previous['name']}")

    for field, label in (
        ("adminRoles", "admin role"),
        ("adminPermissions", "admin permission"),
        ("hostAdminOperations", "host admin operation"),
        ("controlReadOperations", "control read operation"),
        ("controlOperations", "control operation"),
    ):
        previous_entries = baseline.get(field, [])
        current_entries = bundle["components"]["operations"][field]
        current_by_name = {item["name"]: item for item in current_entries}
        for previous in previous_entries:
            current = current_by_name.get(previous["name"])
            if current is None or any(current.get(key) != value for key, value in previous.items()):
                raise BundleError(f"{label} removed or changed: {previous['name']}")

    current_errors = {
        (item["scope"], item["code"]): item
        for item in bundle["components"]["errors"]["errors"]
    }
    for previous in baseline["errors"]:
        identity = (previous.get("scope", "sdk"), previous["code"])
        current = current_errors.get(identity)
        stable_keys = ("category", "retryable", "terminal", "pausable", "since")
        if current is None or any(current.get(key) != previous.get(key) for key in stable_keys):
            raise BundleError(f"error removed or reclassified: {identity[0]}/{identity[1]}")

    current_retry = bundle["components"]["retryCatalog"]["methods"]
    for name, previous in baseline["retryCatalog"].items():
        if current_retry.get(name) != previous:
            raise BundleError(f"retry semantics changed: {name}")

    previous_feature_decisions = baseline.get("featureDecisions")
    if previous_feature_decisions is not None:
        current_feature_decisions = compatibility_baseline(bundle)["featureDecisions"]
        for field in ("capability", "snapshotSchemaVersion", "catalogSchemaVersion", "limits"):
            if current_feature_decisions[field] != previous_feature_decisions.get(field):
                raise BundleError(f"feature decision contract changed: {field}")
        current_catalog = {
            entry["key"]: entry for entry in current_feature_decisions["catalog"]
        }
        for previous in previous_feature_decisions.get("catalog", []):
            if current_catalog.get(previous["key"]) != previous:
                raise BundleError(f"feature decision catalog entry changed: {previous['key']}")

    previous_limits = baseline.get("limits")
    if isinstance(previous_limits, list):
        current_limits = {item["id"]: item for item in bundle["components"]["limits"]["limits"]}
        for previous in previous_limits:
            current = current_limits.get(previous["id"])
            if (
                current is None
                or current["value"] != previous["value"]
                or current["class"] != previous["class"]
            ):
                raise BundleError(f"limit removed or changed: {previous['id']}")

    previous_schemas = baseline.get("schemas")
    if not isinstance(previous_schemas, dict) or not previous_schemas:
        raise BundleError("contract compatibility baseline is missing JSON schema snapshots")
    current_schemas = schema_compatibility_baseline()
    for identity, previous_schema in previous_schemas.items():
        current_schema = current_schemas.get(identity)
        if current_schema is None:
            raise BundleError(f"JSON schema removed: {identity}")
        if identity == "contracts/1.0.0/schemas/authoring-operations.schema.json":
            previous_schema = _normalize_authoring_operation_schema(previous_schema)
            current_schema = _normalize_authoring_operation_schema(current_schema)
        validate_schema_compatibility(previous_schema, current_schema, identity)

    current_protobuf = protobuf_field_numbers()
    for path, messages in baseline.get("protobuf", {}).items():
        current_messages = current_protobuf.get(path)
        if current_messages is None:
            raise BundleError(f"protobuf source removed: {path}")
        for message, fields in messages.items():
            current_fields = current_messages.get(message)
            if current_fields is None:
                raise BundleError(f"protobuf message removed: {message}")
            for name, number in fields.items():
                if current_fields.get(name) != number:
                    raise BundleError(f"protobuf field removed or retagged: {message}.{name}")


def rendered_rust(bundle: dict[str, Any]) -> str:
    compatible_digests = ", ".join(json.dumps(value) for value in bundle["compatibleWith"])
    capabilities = "".join(
        f"    {json.dumps(value)},\n" for value in bundle["capabilities"]["client"]
    )
    feature_decisions = bundle["components"]["featureDecisions"]
    catalog_digest = feature_decision_catalog_digest(feature_decisions)
    catalog = "".join(
        f"    ({json.dumps(entry['key'])}, {json.dumps(entry['type'])}),\n"
        for entry in feature_decisions["catalog"]
    )
    rendered_catalog = (
        "pub const FEATURE_DECISION_CATALOG: &[(&str, &str)] = &[];\n"
        if not catalog
        else "pub const FEATURE_DECISION_CATALOG: &[(&str, &str)] = &[\n" + catalog + "];\n"
    )
    # Keep the layout that rustfmt produces for each list length.
    declaration = "pub const COMPATIBLE_CONTRACT_DIGESTS: &[&str] ="
    if not bundle["compatibleWith"]:
        rendered_compatible_digests = f"{declaration} &[];\n"
    elif len(bundle["compatibleWith"]) == 1:
        rendered_compatible_digests = f"{declaration}\n    &[{compatible_digests}];\n"
    else:
        lines = "".join(f"    {json.dumps(value)},\n" for value in bundle["compatibleWith"])
        rendered_compatible_digests = f"{declaration} &[\n{lines}];\n"
    return (
        "#[doc(hidden)]\n"
        f"pub const CONTRACT_VERSION: &str = {json.dumps(bundle['contractVersion'])};\n"
        "/// SHA-256 digest of the versioned protocol contract bundle.\n"
        "pub const CONTRACT_DIGEST: &str =\n"
        f"    {json.dumps(contract_bundle_digest(bundle))};\n"
        + rendered_compatible_digests
        + "pub const CLIENT_CAPABILITIES: &[&str] = &[\n"
        + f"{capabilities}"
        + "];\n"
        + "pub const FEATURE_DECISION_CAPABILITY: &str = "
        + f"{json.dumps(feature_decisions['capability'])};\n"
        + "pub const FEATURE_DECISION_CATALOG_DIGEST: &str =\n"
        + f"    {json.dumps(catalog_digest)};\n"
        + rendered_catalog
    )


def rendered_typescript(bundle: dict[str, Any]) -> str:
    capabilities = json.dumps(bundle["capabilities"]["client"], ensure_ascii=False)
    feature_decisions = bundle["components"]["featureDecisions"]
    catalog_digest = feature_decision_catalog_digest(feature_decisions)
    catalog = [
        {"key": entry["key"], "valueType": entry["type"]}
        for entry in feature_decisions["catalog"]
    ]
    return (
        "export const CONTRACT_VERSION = "
        + json.dumps(bundle["contractVersion"])
        + " as const;\n"
        + "export const CONTRACT_DIGEST = "
        + json.dumps(contract_bundle_digest(bundle))
        + " as const;\n"
        + "export const COMPATIBLE_CONTRACT_DIGESTS = Object.freeze("
        + json.dumps(bundle["compatibleWith"], ensure_ascii=False)
        + ") as readonly string[];\n"
        + "export const CLIENT_CAPABILITIES = Object.freeze("
        + capabilities
        + ");\n"
        + "export const FEATURE_DECISION_CAPABILITY = "
        + json.dumps(feature_decisions["capability"])
        + " as const;\n"
        + "export const FEATURE_DECISION_CATALOG_DIGEST = "
        + json.dumps(catalog_digest)
        + " as const;\n"
        + "export const FEATURE_DECISION_CATALOG = Object.freeze("
        + json.dumps(catalog, ensure_ascii=False)
        + ") as readonly { readonly key: string; readonly valueType: 'boolean' | 'string' | 'integer' | 'number' | 'object' }[];\n"
        + "export const FEATURE_DECISION_LIMITS = Object.freeze("
        + json.dumps(feature_decisions["limits"], ensure_ascii=False)
        + ");\n"
    )


def rendered_neutral_fixture(bundle: dict[str, Any]) -> str:
    abi = bundle["components"]["abi"]
    primitive = abi["primitives"][0]
    sample = {"b": 1, "a": [True, "utf8"]}
    canonical = canonical_bytes(sample).decode("utf-8")
    sample_digest = digest_text(canonical)
    errors = [
        {
            key: error[key]
            for key in ("scope", "code", "category", "retryable", "terminal", "pausable")
        }
        for error in bundle["components"]["errors"]["errors"]
    ]
    envelope = {
        "primitiveId": primitive["id"],
        "primitiveName": primitive["name"],
        "fields": primitive["fields"],
        "notifyFields": abi["notifyFields"],
    }
    return (
        json.dumps(
            {
                "schemaVersion": 1,
                "contractVersion": bundle["contractVersion"],
                "contractDigest": contract_bundle_digest(bundle),
                "featureDecisionCatalogDigest": feature_decision_catalog_digest(
                    bundle["components"]["featureDecisions"]
                ),
                "featureDecisionCatalog": [
                    {"key": entry["key"], "type": entry["type"]}
                    for entry in bundle["components"]["featureDecisions"]["catalog"]
                ],
                "featureDecisionLimits": bundle["components"]["featureDecisions"]["limits"],
                "canonicalSamples": [
                    {
                        "value": sample,
                        "canonicalUtf8": canonical,
                        "digest": sample_digest,
                    }
                ],
                "errors": errors,
                "envelopes": [envelope],
            },
            indent=2,
            ensure_ascii=False,
        )
        + "\n"
    )


def output_files(bundle: dict[str, Any]) -> dict[Path, str]:
    outputs = {
        BUNDLE_PATH: json.dumps(bundle, indent=2, ensure_ascii=False) + "\n",
    }
    rendered_limits = LimitsRenderer().typescript(bundle["components"]["limits"])
    outputs[LIMITS_TYPESCRIPT_PATH] = rendered_limits
    outputs[ROOT / "hosting/src/transport_impl/contract_bundle.rs"] = rendered_rust(bundle)
    outputs[ROOT / "sdk/typescript/packages/client/.generated/contracts/bundle.ts"] = rendered_typescript(bundle)
    outputs[ROOT / "sdk/typescript/packages/client/.generated/contracts/bundle.json"] = json.dumps(bundle, indent=2, ensure_ascii=False) + "\n"
    outputs[BUNDLE_FIXTURE_PATH] = rendered_neutral_fixture(bundle)
    return outputs


def feature_decision_catalog_digest(component: dict[str, Any]) -> str:
    decisions = [
        {"key": entry["key"], "type": entry["type"]}
        for entry in component["catalog"]
    ]
    return digest({"schemaVersion": component["catalogSchemaVersion"], "decisions": decisions})


def update_manifest(bundle: dict[str, Any]) -> None:
    path = ROOT / "sdk/metadata/generated/generated-manifest.json"
    manifest = read_json(path)
    bundle_digest = contract_bundle_digest(bundle)
    manifest["contractDigest"] = bundle_digest
    manifest["contractBundleSource"] = "contracts/1.0.0/contract.json"
    previous_release = manifest.get("contractRelease")
    if not isinstance(previous_release, dict):
        previous_release = {}
    manifest["contractRelease"] = {
        "contractVersion": bundle["contractVersion"],
        "contractDigest": bundle_digest,
        "generator": bundle["release"]["generator"],
        "sdkArtifact": bundle["release"]["sdkArtifact"],
        "source": bundle["release"]["source"],
        "sourceCommit": os.environ.get(
            "FLEKTOR_CONTRACT_SOURCE_COMMIT",
            previous_release.get("sourceCommit", "working-tree"),
        ),
    }
    contract_digests = manifest.setdefault("contractDigests", {})
    contract_digests["bundle"] = bundle_digest
    contract_digests["bundleSchema"] = digest_text(BUNDLE_SCHEMA_PATH.read_text(encoding="utf-8"))
    contract_digests["sdkAbiSchema"] = digest_text(
        (ROOT / "contracts/1.0.0/schemas/sdk-abi.schema.json").read_text(encoding="utf-8")
    )
    contract_digests["operationsSchema"] = digest_text(
        (ROOT / "contracts/1.0.0/schemas/operations.schema.json").read_text(encoding="utf-8")
    )
    contract_digests["errorsSchema"] = digest_text(
        (ROOT / "contracts/1.0.0/schemas/errors.schema.json").read_text(encoding="utf-8")
    )
    contract_digests["executionStatusSchema"] = digest_text(
        (ROOT / "contracts/1.0.0/schemas/execution-status.schema.json").read_text(
            encoding="utf-8"
        )
    )
    contract_digests["bundleBaseline"] = digest_text(
        BUNDLE_BASELINE_PATH.read_text(encoding="utf-8")
    )
    contract_digests["neutralFixture"] = digest_text(
        BUNDLE_FIXTURE_PATH.read_text(encoding="utf-8")
    )
    contract_digests["fixtureSchema"] = digest_text(
        (ROOT / "contracts/1.0.0/schemas/contract-bundle-fixture.schema.json").read_text(
            encoding="utf-8"
        )
    )
    contract_digests["featureDecisionSnapshotSchema"] = digest_text(
        FEATURE_DECISION_SCHEMA_PATH.read_text(encoding="utf-8")
    )
    manifest["publicSurfaceSource"] = [
        path.relative_to(ROOT).as_posix() for path in PUBLIC_SURFACE_PATHS
    ]
    manifest["publicSurfaceDigest"] = bundle_file_digest(PUBLIC_SURFACE_PATHS)
    manifest["sessionSources"] = [
        "sdk/metadata/inventory/session-contract.json",
        "sdk/metadata/inventory/session-inventory.json",
        "sdk/metadata/conformance/session-scenarios.json",
    ]
    contract_digests["sdkAbi"] = digest_text(
        (ROOT / "contracts/1.0.0/sdk-abi.json").read_text(encoding="utf-8")
    )
    contract_digests["operationsSchema"] = digest_text(
        (ROOT / "contracts/1.0.0/schemas/operations.schema.json").read_text(encoding="utf-8")
    )
    contract_digests["operations"] = digest_text(
        (ROOT / "contracts/1.0.0/operations.json").read_text(encoding="utf-8")
    )
    contract_digests["errors"] = digest_text(
        (ROOT / "contracts/1.0.0/errors.json").read_text(encoding="utf-8")
    )
    contract_digests["retryCatalog"] = digest_text(
        (ROOT / "contracts/1.0.0/retry-catalog.json").read_text(encoding="utf-8")
    )
    for digest_name in tuple(contract_digests):
        if digest_name.startswith("code"):
            contract_digests.pop(digest_name)
    contract_digests["codeExtension"] = bundle_file_digest(
        [
            ROOT / "hosting/code-contracts/extension-contract.json",
            ROOT / "hosting/code-contracts/extension-contract.schema.json",
            ROOT / "hosting/code-contracts/code-worker.json",
            ROOT / "hosting/code-contracts/retry-catalog.json",
            ROOT / "hosting/code-contracts/schemas/code-worker.schema.json",
            ROOT / "hosting/code-contracts/schemas/retry-catalog.schema.json",
            ROOT / "hosting/code-contracts/fixtures/code-worker.json",
            ROOT / "hosting/code-contracts/proto/flektor_code_v1.proto",
        ]
    )
    contract_digests["capabilityDescriptors"] = digest_text(
        (ROOT / "contracts/1.0.0/capability-descriptors.json").read_text(encoding="utf-8")
    )
    contract_digests["limits"] = digest_text(COMPONENT_PATHS["limits"].read_text(encoding="utf-8"))
    contract_digests["limitsSchema"] = digest_text(
        (ROOT / "contracts/1.0.0/schemas/limits.schema.json").read_text(encoding="utf-8")
    )
    contract_digests["proto"] = proto_bundle_digest(PROTO_PATHS)
    manifest["protoDigest"] = contract_digests["proto"]
    artifacts = manifest.setdefault("artifacts", {})
    artifacts.pop("crates/protocol/src/contract_bundle.rs", None)
    artifacts.pop("crates/hosts/protocol/src/contract_bundle.rs", None)
    artifacts.pop("transport/src/contract_bundle.rs", None)
    artifacts["hosting/src/transport_impl/contract_bundle.rs"] = digest_text(rendered_rust(bundle))
    write_generated_text(path, json.dumps(manifest, indent=2, ensure_ascii=False) + "\n")


def digest_text(text: str) -> str:
    return "sha256:" + hashlib.sha256(text.encode("utf-8")).hexdigest()


def write_generated_text(path: Path, content: str) -> None:
    newline = (
        "\n"
        if path.suffix == ".rs" or path.is_relative_to(ROOT / "sdk/typescript")
        else None
    )
    path.write_text(content, encoding="utf-8", newline=newline)


def write_generated_outputs(bundle: dict[str, Any]) -> None:
    for path, content in output_files(bundle).items():
        path.parent.mkdir(parents=True, exist_ok=True)
        write_generated_text(path, content)
    for path in OBSOLETE_LIMITS_TYPESCRIPT_PATHS:
        path.unlink(missing_ok=True)


def run_write_baseline(bundle: dict[str, Any]) -> None:
    write_generated_text(
        BUNDLE_BASELINE_PATH,
        json.dumps(compatibility_baseline(bundle), indent=2, ensure_ascii=False) + "\n",
    )


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--write", action="store_true")
    parser.add_argument("--validate", action="store_true")
    parser.add_argument("--write-baseline", action="store_true")
    parser.add_argument("--check", action="store_true")
    arguments = parser.parse_args()
    try:
        if arguments.validate:
            bundle = validate_bundle(read_json(BUNDLE_PATH))
            print(f"Contract bundle is valid: {BUNDLE_PATH.relative_to(ROOT)}")
            return 0

        bundle = validate_bundle(bundle_from_legacy_sources())
        if arguments.write_baseline:
            run_write_baseline(bundle)
            write_generated_outputs(bundle)
            update_manifest(bundle)
            print(
                "Generated contract bundle and refreshed compatibility baseline from canonical sources: "
                f"{BUNDLE_BASELINE_PATH.relative_to(ROOT)}"
            )
            return 0

        baseline = read_json(BUNDLE_BASELINE_PATH)
        validate_compatibility(bundle, baseline)
        if arguments.write:
            write_generated_outputs(bundle)
            update_manifest(bundle)
            print(f"Generated contract bundle outputs from canonical sources: {BUNDLE_PATH.relative_to(ROOT)}")
            return 0

        # Validate the checked-in generated bundle before reporting drift so contract-version
        # violations retain their specific diagnostic.
        validate_bundle(read_json(BUNDLE_PATH))
        mismatches = []
        for path, content in output_files(bundle).items():
            if not path.is_file() or path.read_text(encoding="utf-8") != content:
                mismatches.append(path.relative_to(ROOT).as_posix())
        for path in OBSOLETE_LIMITS_TYPESCRIPT_PATHS:
            if path.exists():
                mismatches.append(path.relative_to(ROOT).as_posix())
        manifest = read_json(ROOT / "sdk/metadata/generated/generated-manifest.json")
        if manifest.get("contractDigest") != contract_bundle_digest(bundle):
            mismatches.append("sdk/metadata/generated/generated-manifest.json: contractDigest")
        if manifest.get("contractDigests", {}).get("bundle") != contract_bundle_digest(bundle):
            mismatches.append("sdk/metadata/generated/generated-manifest.json: contractDigests.bundle")
        if manifest.get("contractDigests", {}).get("bundleBaseline") != digest_text(
            BUNDLE_BASELINE_PATH.read_text(encoding="utf-8")
        ):
            mismatches.append("sdk/metadata/generated/generated-manifest.json: contractDigests.bundleBaseline")
        if manifest.get("contractDigests", {}).get("neutralFixture") != digest_text(
            BUNDLE_FIXTURE_PATH.read_text(encoding="utf-8")
        ):
            mismatches.append("sdk/metadata/generated/generated-manifest.json: contractDigests.neutralFixture")
        if manifest.get("contractDigests", {}).get("featureDecisionSnapshotSchema") != digest_text(
            FEATURE_DECISION_SCHEMA_PATH.read_text(encoding="utf-8")
        ):
            mismatches.append(
                "sdk/metadata/generated/generated-manifest.json: contractDigests.featureDecisionSnapshotSchema"
            )
        if manifest.get("contractDigests", {}).get("limits") != digest_text(
            COMPONENT_PATHS["limits"].read_text(encoding="utf-8")
        ):
            mismatches.append("sdk/metadata/generated/generated-manifest.json: contractDigests.limits")
        if manifest.get("contractDigests", {}).get("limitsSchema") != digest_text(
            (ROOT / "contracts/1.0.0/schemas/limits.schema.json").read_text(encoding="utf-8")
        ):
            mismatches.append("sdk/metadata/generated/generated-manifest.json: contractDigests.limitsSchema")
        if manifest.get("contractDigests", {}).get("executionStatusSchema") != digest_text(
            (ROOT / "contracts/1.0.0/schemas/execution-status.schema.json").read_text(
                encoding="utf-8"
            )
        ):
            mismatches.append(
                "sdk/metadata/generated/generated-manifest.json: contractDigests.executionStatusSchema"
            )
        if mismatches:
            for mismatch in mismatches:
                print(f"error: generated contract output is stale: {mismatch}", file=sys.stderr)
            return 1
        print(f"Contract bundle outputs match: {BUNDLE_PATH.relative_to(ROOT)}")
        return 0
    except BundleError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
