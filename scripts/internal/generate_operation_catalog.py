#!/usr/bin/env python3
"""Generate the versioned operation catalog from live operator descriptors."""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
import sys
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[2]
OUTPUT = ROOT / "contracts/1.0.0/operation-catalog.json"
AUTHORING_SCHEMA = ROOT / "contracts/1.0.0/schemas/authoring.schema.json"
AUTHORING_OPERATIONS_SCHEMA = ROOT / "contracts/1.0.0/schemas/authoring-operations.schema.json"
PATTERNS = ROOT / "contracts/1.0.0/fixtures/operation-catalog-patterns.json"
DECISION_TABLE_EXAMPLE = ROOT / "connectors/decision-table/tests/fixtures/eligibility-asset.json"
OPERATIONS = ROOT / "contracts/1.0.0/operations.json"
CONNECTORS = ROOT / "contracts/1.0.0/first-party-connector-catalog.json"
ERRORS = ROOT / "contracts/1.0.0/errors.json"
DOMAIN = b"flektor.operation-catalog.v1\0"
EXAMPLES_DOMAIN = b"flektor.operation-catalog.examples.v1\0"
FALLBACK_ERRORS = [
    "INVALID_INPUT",
    "OPERATOR_UNAVAILABLE",
    "NODE_FAILED",
    "NODE_TIMEOUT",
]


class CatalogError(ValueError):
    pass


def stable_json(value: Any) -> bytes:
    return json.dumps(
        value, ensure_ascii=False, separators=(",", ":"), sort_keys=True
    ).encode("utf-8")


def digest(domain: bytes, value: Any) -> str:
    return "sha256:" + hashlib.sha256(domain + stable_json(value)).hexdigest()


def canonical_request_digest(value: Any) -> str:
    """Match the plugin API digest for a pinned JSON asset payload."""
    return "sha256:" + hashlib.sha256(stable_json(value)).hexdigest()


def read_json(path: Path) -> Any:
    return json.loads(path.read_text(encoding="utf-8"))


def export_descriptors() -> dict[str, Any]:
    result = subprocess.run(
        [
            "cargo",
            "run",
            "--quiet",
            "--locked",
            "-p",
            "flektor-operation-catalog-exporter",
        ],
        cwd=ROOT,
        check=False,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    if result.returncode != 0:
        raise CatalogError(
            "operation descriptor export failed: "
            + result.stderr.strip().splitlines()[-1]
        )
    try:
        value = json.loads(result.stdout)
    except json.JSONDecodeError as error:
        raise CatalogError("operation descriptor exporter returned invalid JSON") from error
    if not isinstance(value, dict):
        raise CatalogError("operation descriptor exporter must return an object")
    return value


def operation_name(descriptor: dict[str, Any], *, core: bool) -> str:
    if core:
        name = descriptor.get("kind")
        if not isinstance(name, str) or not name:
            raise CatalogError("core operator descriptor has no kind")
        return "core." + name.strip().lower()
    name = descriptor.get("kind")
    if not isinstance(name, str) or not name:
        raise CatalogError("connector descriptor has no kind")
    return name


def sensitive_example(key: str, value: Any) -> Any:
    if not isinstance(value, str):
        return value
    normalized = key.lower()
    if any(part in normalized for part in ("secret", "password", "token", "credential", "api_key", "apikey")):
        return "@secret.EXAMPLE"
    return value


def schema_example(schema: Any, root: Any = None, property_name: str = "") -> Any:
    if root is None:
        root = schema
    if not isinstance(schema, dict):
        return None
    if "$ref" in schema:
        reference = schema["$ref"]
        if not isinstance(reference, str) or not reference.startswith("#/"):
            raise CatalogError(f"external schema reference cannot be expanded: {reference}")
        current = root
        for part in reference[2:].split("/"):
            current = current.get(part.replace("~1", "/").replace("~0", "~")) if isinstance(current, dict) else None
        return schema_example(current, root, property_name)
    if "const" in schema:
        return schema["const"]
    if isinstance(schema.get("enum"), list) and schema["enum"]:
        return schema["enum"][0]
    if "default" in schema:
        return schema["default"]
    if "examples" in schema and isinstance(schema["examples"], list) and schema["examples"]:
        return schema["examples"][0]

    types = schema.get("type")
    if isinstance(types, list):
        types = next((item for item in types if item != "null"), types[0])

    if types == "object" or "properties" in schema or "required" in schema:
        value: dict[str, Any] = {}
        properties = schema.get("properties", {})
        if not isinstance(properties, dict):
            properties = {}
        root_properties = root.get("properties", {}) if isinstance(root, dict) else {}
        if not isinstance(root_properties, dict):
            root_properties = {}
        required = schema.get("required", [])
        if not isinstance(required, list):
            required = []
        for key in required:
            child_schema = properties.get(key, root_properties.get(key, {}))
            value[key] = sensitive_example(
                str(key), schema_example(child_schema, root, str(key))
            )
        for key, child_schema in properties.items():
            if key not in value and isinstance(child_schema, dict) and "default" in child_schema:
                value[key] = sensitive_example(
                    str(key), schema_example(child_schema, root, str(key))
                )
        for keyword in ("anyOf", "oneOf"):
            branches = schema.get(keyword)
            if isinstance(branches, list) and branches:
                branch_value = schema_example(branches[0], root, property_name)
                if isinstance(branch_value, dict):
                    branch_required = branches[0].get("required", [])
                    for key in branch_required if isinstance(branch_required, list) else []:
                        if branch_value.get(key) is None and key in root_properties:
                            branch_value[key] = schema_example(root_properties[key], root, str(key))
                    value.update(branch_value)
                break
        all_of = schema.get("allOf")
        if isinstance(all_of, list):
            for branch in all_of:
                branch_value = schema_example(branch, root, property_name)
                if isinstance(branch_value, dict):
                    value.update(branch_value)
        for key in required:
            if key not in value:
                child_schema = properties.get(key, root_properties.get(key, {}))
                generated = schema_example(child_schema, root, str(key))
                value[key] = sensitive_example(str(key), True if generated is None else generated)
        minimum_properties = schema.get("minProperties", 0)
        if isinstance(minimum_properties, int):
            for key, child_schema in properties.items():
                if len(value) >= minimum_properties:
                    break
                if key not in value:
                    value[key] = schema_example(child_schema, root, str(key))
            while len(value) < minimum_properties and schema.get("additionalProperties") is not False:
                value[f"example_{len(value) + 1}"] = "example"
        return value

    if types == "array" or "items" in schema:
        minimum = schema.get("minItems", 0)
        count = min(minimum if isinstance(minimum, int) else 0, 32)
        return [schema_example(schema.get("items", {}), root, property_name) for _ in range(count)]

    if types == "integer":
        return schema.get("minimum", 0)
    if types == "number":
        return schema.get("minimum", 0)
    if types == "boolean":
        return False
    if types == "null":
        return None
    if types == "string" or any(key in schema for key in ("minLength", "pattern", "format")):
        pattern = schema.get("pattern", "")
        minimum = schema.get("minLength", 1)
        minimum = minimum if isinstance(minimum, int) else 1
        if "@secret" in pattern or property_name.lower().endswith(("secret", "password", "token", "apikey", "api_key")):
            return "@secret.EXAMPLE"
        if "\\$" in pattern or pattern.startswith("^\\$"):
            return "$.example"
        if "date-time" == schema.get("format"):
            return "2026-11-22T12:00:00Z"
        if "hostname" == schema.get("format"):
            return "example.test"
        if "@sha256:" in pattern:
            return "example.test/image@sha256:" + "0" * 64
        sample = "example"
        if minimum > len(sample):
            sample = "x" * min(minimum, 128)
        if pattern and re.search(r"\[A-Z", pattern):
            sample = "EXAMPLE"
        return sample

    if "anyOf" in schema or "oneOf" in schema:
        branches = schema.get("anyOf", schema.get("oneOf"))
        if isinstance(branches, list) and branches:
            return schema_example(branches[0], root, property_name)
    if "allOf" in schema:
        value: dict[str, Any] = {}
        for branch in schema["allOf"]:
            branch_value = schema_example(branch, root, property_name)
            if isinstance(branch_value, dict):
                value.update(branch_value)
        return value
    return None


def build_operations(exported: dict[str, Any]) -> list[dict[str, Any]]:
    connector_catalog = read_json(CONNECTORS)
    connector_by_operation: dict[str, dict[str, Any]] = {}
    for connector in connector_catalog.get("connectors", []):
        for name in connector.get("operators", []):
            connector_by_operation[name] = connector
    stable_errors = {
        entry.get("code")
        for entry in read_json(ERRORS).get("errors", [])
        if isinstance(entry, dict)
    }
    engine_limits = exported.get("engineLimits")
    if not isinstance(engine_limits, dict):
        raise CatalogError("descriptor exporter omitted engine limits")
    descriptors: list[tuple[str, dict[str, Any], bool]] = []
    for item in exported.get("core", []):
        if not isinstance(item, dict) or not isinstance(item.get("descriptor"), dict):
            raise CatalogError("invalid core descriptor export")
        descriptors.append((item.get("name", ""), item["descriptor"], True))
    for descriptor in exported.get("connectors", []):
        if not isinstance(descriptor, dict):
            raise CatalogError("invalid connector descriptor export")
        descriptors.append((operation_name(descriptor, core=False), descriptor, False))

    rows: list[dict[str, Any]] = []
    seen: set[str] = set()
    for name, descriptor, core in descriptors:
        if not isinstance(name, str) or not name or name in seen:
            raise CatalogError(f"missing or duplicate operation name: {name}")
        seen.add(name)
        input_schema = descriptor.get("configSchema")
        output_schema = descriptor.get("outputSchema")
        if not isinstance(input_schema, dict) or not isinstance(output_schema, dict):
            raise CatalogError(f"{name} descriptor must include input and output schemas")
        if descriptor.get("effect") is None:
            raise CatalogError(f"{name} has no declared effect class")
        connector = connector_by_operation.get(name)
        if not core and connector is None:
            raise CatalogError(f"{name} is absent from the first-party connector catalog")
        errors = descriptor.get("errorCodes")
        if not isinstance(errors, list):
            errors = []
        errors = [code for code in errors if code in stable_errors]
        if not errors:
            errors = FALLBACK_ERRORS
        limits = dict(engine_limits)
        bounds = descriptor.get("payloadBounds")
        if isinstance(bounds, dict):
            limits.update(bounds)
        else:
            capability_limits = [
                capability.get("maxPayloadBytes")
                for capability in read_json(ROOT / "contracts/1.0.0/capability-descriptors.json").get("capabilities", [])
                if capability.get("name") in descriptor.get("capabilities", [])
            ]
            if capability_limits:
                limits["maxPayloadBytes"] = min(capability_limits)
        input_example = schema_example(input_schema)
        if not isinstance(input_example, dict):
            raise CatalogError(f"{name} schema did not produce an object example")
        if name == "FLEKTOR.DATA:FRAME":
            input_example = {
                "source": {
                    "type": "inline",
                    "format": "parquet",
                    "payload": {"kind": "inline", "value": "example"},
                },
                "output": {"format": "parquet"},
            }
        for key, value in list(input_example.items()):
            input_example[key] = sensitive_example(key, value)
        node_id = "example-" + re.sub(r"[^a-z0-9]+", "-", name.lower()).strip("-")
        example = {
            "id": "basic",
            "node": {"id": node_id, "operation": name, "input": input_example},
        }
        if name == "FLEKTOR.ASSET:DECISION_TABLE":
            asset_source = read_json(DECISION_TABLE_EXAMPLE)
            asset_id = asset_source.get("id")
            asset_version = asset_source.get("version")
            asset_payload = asset_source.get("payload")
            asset_values = asset_source.get("values")
            if (
                not isinstance(asset_id, str)
                or not asset_id
                or not isinstance(asset_version, int)
                or isinstance(asset_version, bool)
                or asset_version < 1
                or not isinstance(asset_payload, dict)
                or not isinstance(asset_values, dict)
            ):
                raise CatalogError("decision table example fixture is malformed")
            asset_digest = canonical_request_digest(asset_payload)
            example["id"] = "eligibility-conditions"
            example["node"]["input"] = {
                "asset": {
                    "id": asset_id,
                    "version": asset_version,
                    "digest": asset_digest,
                },
                "values": asset_values,
            }
            example["assets"] = [
                {
                    "id": asset_id,
                    "version": asset_version,
                    "digest": asset_digest,
                    "payload": asset_payload,
                }
            ]
        rows.append(
            {
                "name": name,
                "area": "core" if core else connector["namespace"],
                "summary": descriptor.get("label") or name,
                "description": descriptor.get("description") or descriptor.get("label") or name,
                "inputSchema": input_schema,
                "outputSchema": output_schema,
                "limits": limits,
                "capabilities": sorted(descriptor.get("capabilities", [])),
                "effect": descriptor["effect"],
                "effectVariants": descriptor.get("effectVariants", {}),
                "errors": list(errors),
                "examples": [example],
                "since": "1.0.0",
            }
        )
    rows.sort(key=lambda item: item["name"])
    expected = {
        item
        for connector in connector_catalog.get("connectors", [])
        for item in connector.get("operators", [])
    }
    actual = {item["name"] for item in rows if item["area"] != "core"}
    if actual != expected:
        raise CatalogError(
            f"connector descriptors differ from the published inventory: missing={sorted(expected - actual)}, extra={sorted(actual - expected)}"
        )
    return rows


def build_patterns(operations: list[dict[str, Any]]) -> list[dict[str, Any]]:
    source = read_json(PATTERNS)
    known_operations = {operation["name"] for operation in operations}
    rows: list[dict[str, Any]] = []
    seen: set[str] = set()
    for pattern in source:
        if not isinstance(pattern, dict):
            raise CatalogError("pattern example must be an object")
        name = pattern.get("pattern")
        operation_names = pattern.get("operations")
        document = pattern.get("document")
        if not isinstance(name, str) or not name or name in seen:
            raise CatalogError(f"missing or duplicate pattern name: {name}")
        seen.add(name)
        if not isinstance(operation_names, list) or any(item not in known_operations for item in operation_names):
            raise CatalogError(f"{name} references an operation outside the generated catalog")
        if not isinstance(document, dict) or not isinstance(document.get("nodes"), list):
            raise CatalogError(f"{name} must contain a workflow document")
        rows.append(
            {
                "pattern": name,
                "description": str(pattern.get("description", "")),
                "operations": sorted(set(operation_names)),
                "document": document,
            }
        )
    expected_patterns = {
        "linear",
        "branch",
        "fork-join",
        "fan-out",
        "retry",
        "timeout",
        "wait-for-event",
        "wait-with-callback",
        "saga-with-defers",
        "human-approval",
        "scheduled-child-call",
        "error-routing",
    }
    if seen != expected_patterns:
        raise CatalogError(f"pattern inventory mismatch: missing={sorted(expected_patterns - seen)}")
    return sorted(rows, key=lambda item: item["pattern"])


def build_catalog() -> dict[str, Any]:
    exported = export_descriptors()
    operations = build_operations(exported)
    patterns = build_patterns(operations)
    wire_operations = [
        {
            "name": operation["name"],
            "inputSchema": operation["inputSchema"],
            "outputSchema": operation["outputSchema"],
            "capabilities": operation["capabilities"],
            "effect": operation["effect"],
            "effectVariants": operation["effectVariants"],
            "limits": {
                key: operation["limits"][key]
                for key in ("inputBytes", "outputBytes", "stateBytes", "effectBytes")
            },
        }
        for operation in operations
    ]
    payload = {"version": "1.0.0", "operations": wire_operations}
    return {
        "$schema": "./schemas/operation-catalog.schema.json",
        "schemaVersion": 1,
        "version": "1.0.0",
        "contractVersion": "1.0.0",
        "digest": digest(DOMAIN, payload),
        "examplesDigest": digest(EXAMPLES_DOMAIN, {"operations": [
            {"name": operation["name"], "examples": operation["examples"]}
            for operation in operations
        ], "patterns": patterns}),
        "operations": operations,
        "patterns": patterns,
    }


def authoring_input_schema(schema: Any, operation_name: str, namespace: str) -> Any:
    """Copy an operation schema while moving its local definitions into a unique scope."""
    if not isinstance(schema, dict):
        return None
    rewritten = json.loads(json.dumps(schema))
    definitions = rewritten.get("$defs", {})
    if not isinstance(definitions, dict):
        raise CatalogError(f"{operation_name} input schema has invalid definitions")
    rewritten.pop("$defs", None)

    def visit(value: Any) -> None:
        if isinstance(value, dict):
            reference = value.get("$ref")
            if isinstance(reference, str):
                if not reference.startswith("#/$defs/"):
                    raise CatalogError(
                        f"{operation_name} input schema uses an unsupported reference: {reference}"
                    )
                value["$ref"] = (
                    f"#/$defs/authoringOperationInputs/{namespace}/$defs/"
                    f"{reference[len('#/$defs/'):]}"
                )
            for child in value.values():
                visit(child)
        elif isinstance(value, list):
            for child in value:
                visit(child)

    visit(definitions)
    visit(rewritten)
    return {"$defs": definitions, "schema": rewritten}


def build_authoring_operations_schema(
    catalog: dict[str, Any], authoring_schema: dict[str, Any]
) -> dict[str, Any]:
    """Derive an operation-discriminated document schema from the versioned catalog."""
    schema = json.loads(json.dumps(authoring_schema))
    definitions = schema.get("$defs")
    if not isinstance(definitions, dict) or not isinstance(definitions.get("node"), dict):
        raise CatalogError("authoring schema must define $defs.node")

    base_node = definitions["node"]
    base_node.pop("allOf", None)
    core_kinds = sorted(
        {
            "STATE" if operation["name"] == "core.state" else operation["name"][5:]
            for operation in catalog.get("operations", [])
            if isinstance(operation, dict)
            and isinstance(operation.get("name"), str)
            and operation["name"].startswith("core.")
        }
    )
    operation_property = base_node.get("properties", {}).get("operation")
    if not isinstance(operation_property, dict):
        raise CatalogError("authoring schema node must define an operation property")
    operation_property["x-flektor-operation-kinds"] = core_kinds

    branches: list[dict[str, Any]] = []
    input_definitions: dict[str, Any] = {}
    missing_inputs = 0
    operations = catalog.get("operations")
    if not isinstance(operations, list):
        raise CatalogError("operation catalog must contain an operations array")
    for index, operation in enumerate(operations):
        if not isinstance(operation, dict) or not isinstance(operation.get("name"), str):
            raise CatalogError("operation catalog contains an invalid operation")
        name = operation["name"]
        namespace = f"operation{index:03d}"
        rewritten = authoring_input_schema(
            operation.get("inputSchema"), name, namespace
        )
        if rewritten is None:
            input_schema: dict[str, Any] = {}
            missing_inputs += 1
        else:
            input_definitions[namespace] = {"$defs": rewritten["$defs"]}
            input_schema = {
                "$ref": f"#/$defs/authoringOperationInputs/{namespace}/schema"
            }
            input_definitions[namespace]["schema"] = rewritten["schema"]

        branch: dict[str, Any] = {
            "allOf": [{"$ref": "#/$defs/authoringNodeBase"}],
            "properties": {
                "operation": {"const": name},
                "input": input_schema,
            },
            "required": ["operation"],
        }
        if operation.get("inputSchema") is None:
            branch["x-flektor-input-schema-missing"] = True
        branches.append(branch)

    definitions["authoringNodeBase"] = base_node
    definitions["authoringOperationInputs"] = input_definitions
    definitions["node"] = {"oneOf": branches}
    schema["$id"] = "https://flektor.dev/contracts/1.0.0/schemas/authoring-operations.schema.json"
    schema["title"] = "Flektor workflow authoring document with operation schemas"
    schema["description"] = (
        "Generated from the versioned operation catalog. Operation inputs are validated by their "
        "catalog schemas; graph and semantic constraints remain in the Rust and TypeScript validators."
    )
    schema["x-flektor-catalog-digest"] = catalog.get("digest")
    schema["x-flektor-missing-input-schema-count"] = missing_inputs
    return schema


def render_json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, indent=2) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--write", action="store_true")
    mode.add_argument("--check", action="store_true")
    args = parser.parse_args()
    try:
        catalog = build_catalog()
        output = render_json(catalog)
        derived_schema = render_json(
            build_authoring_operations_schema(catalog, read_json(AUTHORING_SCHEMA))
        )
        if args.write:
            OUTPUT.write_text(output, encoding="utf-8")
            AUTHORING_OPERATIONS_SCHEMA.write_text(derived_schema, encoding="utf-8")
            print(f"Generated {len(read_json(OUTPUT)['operations'])} operations and 12 authoring patterns")
            return 0
        if not OUTPUT.exists() or OUTPUT.read_text(encoding="utf-8") != output:
            print("operation-catalog.json is stale; run ./scripts/sync_generated.sh --write --only operation-catalog,contracts", file=sys.stderr)
            return 1
        if (
            not AUTHORING_OPERATIONS_SCHEMA.exists()
            or AUTHORING_OPERATIONS_SCHEMA.read_text(encoding="utf-8") != derived_schema
        ):
            print("authoring-operations.schema.json is stale; run ./scripts/sync_generated.sh --write --only operation-catalog,contracts", file=sys.stderr)
            return 1
        print("Operation catalog, authoring examples, and derived authoring schema match their sources")
        return 0
    except (CatalogError, OSError, subprocess.CalledProcessError, json.JSONDecodeError) as error:
        print(str(error), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
