#!/usr/bin/env python3
"""Generate reference pages from versioned Flektor schemas and catalogs."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from check_first_release_scope import release_availability, render_availability


ROOT = Path(__file__).resolve().parents[2]
OUTPUTS = {
    "inventory": ROOT / "docs/reference/README.md",
    "configuration": ROOT / "docs/reference/configuration.md",
    "errors": ROOT / "docs/reference/error-catalog.md",
    "metrics": ROOT / "docs/reference/metrics.md",
    "operations": ROOT / "docs/reference/operations.md",
    "availability": ROOT / "docs/reference/release-availability.md",
}
RUNTIME_SCHEMA = "contracts/1.0.0/schemas/runtime-config.schema.json"
HOST_SCHEMA = "contracts/1.0.0/schemas/host-options.schema.json"
ERROR_CATALOG = "contracts/1.0.0/errors.json"
OBSERVABILITY = "contracts/1.0.0/fixtures/observability-snapshot.json"
OPERATION_CATALOG = "contracts/1.0.0/operation-catalog.json"
ADMIN_CATALOG = "contracts/1.0.0/operations.json"


class ReferenceDocsError(ValueError):
    """Raised when a canonical catalog cannot be rendered as reference documentation."""


def load_json(relative: str) -> dict[str, Any]:
    try:
        value = json.loads((ROOT / relative).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise ReferenceDocsError(f"cannot read {relative}: {error}") from error
    if not isinstance(value, dict):
        raise ReferenceDocsError(f"{relative} must contain a JSON object")
    return value


def cell(value: Any) -> str:
    if value is None:
        return "—"
    if isinstance(value, bool):
        return "yes" if value else "no"
    if isinstance(value, (list, tuple)):
        text = ", ".join(str(item) for item in value) if value else "—"
    elif isinstance(value, dict):
        text = json.dumps(value, sort_keys=True, separators=(",", ":"))
    else:
        text = str(value)
    return text.replace("|", "\\|").replace("\n", " ").strip()


def value_type(schema: dict[str, Any]) -> str:
    value = schema.get("type")
    if isinstance(value, list):
        return " / ".join(str(item) for item in value)
    if isinstance(value, str):
        return value
    if "$ref" in schema:
        return "object"
    if "enum" in schema:
        return "enum"
    if "anyOf" in schema or "oneOf" in schema:
        return "union"
    return "any"


def constraints(schema: dict[str, Any]) -> str:
    fields = (
        ("format", "format"),
        ("minimum", "min"),
        ("maximum", "max"),
        ("minLength", "min length"),
        ("maxLength", "max length"),
        ("minItems", "min items"),
        ("maxItems", "max items"),
        ("default", "default"),
        ("enum", "values"),
        ("x-flektor-mutability", "mutability"),
        ("x-flektor-level", "level"),
        ("x-flektor-invariants", "invariants"),
    )
    return "; ".join(f"{label}: {cell(schema[key])}" for key, label in fields if key in schema) or "—"


def resolve_ref(schema: dict[str, Any], root: dict[str, Any]) -> dict[str, Any]:
    reference = schema.get("$ref")
    if not isinstance(reference, str) or not reference.startswith("#/"):
        return schema
    value: Any = root
    for part in reference[2:].split("/"):
        value = value[part.replace("~1", "/").replace("~0", "~")]
    return value if isinstance(value, dict) else schema


def flatten_properties(
    node: dict[str, Any],
    root: dict[str, Any],
    prefix: str = "",
    required: set[str] | None = None,
    active_refs: frozenset[str] = frozenset(),
) -> list[tuple[str, str, str, str, str]]:
    properties = node.get("properties", {})
    if not isinstance(properties, dict):
        return []
    required_names = set(required or node.get("required", []))
    rows = []
    for name, original in sorted(properties.items()):
        if not isinstance(original, dict):
            continue
        path = f"{prefix}.{name}" if prefix else str(name)
        target = original
        reference = original.get("$ref")
        if isinstance(reference, str):
            if reference in active_refs:
                rows.append((path, "object", "optional", "recursive definition", cell(original.get("description"))))
                continue
            target = resolve_ref(original, root)
            nested_refs = active_refs | {reference}
        else:
            nested_refs = active_refs
        rows.append(
            (
                path,
                value_type(target),
                "required" if name in required_names else "optional",
                constraints(target),
                cell(target.get("description", original.get("description"))),
            )
        )
        rows.extend(flatten_properties(target, root, path, active_refs=nested_refs))
        items = target.get("items")
        if isinstance(items, dict) and isinstance(items.get("properties"), dict):
            rows.extend(flatten_properties(items, root, f"{path}[]", active_refs=nested_refs))
    return rows


def render_configuration() -> str:
    runtime = load_json(RUNTIME_SCHEMA)
    host = load_json(HOST_SCHEMA)
    lines = [
        "# Configuration reference",
        "",
        "This page is generated from the versioned Runtime Configuration and HostOptions JSON Schemas. Update the owning Rust registry or schema source, regenerate the schemas, then run `./scripts/sync_generated.sh --write --only references`.",
        "",
        "## Runtime configuration snapshot",
        "",
        f"Schema version: `{runtime.get('$id', 'unspecified')}`.",
        "",
        "| Field | Type | Constraints |",
        "| --- | --- | --- |",
    ]
    lines.extend(
        f"| `{name}` | {value_type(schema)} | {constraints(schema)} |"
        for name, schema in sorted(runtime.get("properties", {}).items())
        if isinstance(schema, dict)
    )
    lines.extend(
        [
            "",
            "Runtime values are grouped under `values`; the rows below show their dotted configuration keys.",
            "",
            "| Key | Type | Presence | Constraints | Description |",
            "| --- | --- | --- | --- | --- |",
        ]
    )
    runtime_values = runtime.get("properties", {}).get("values", {})
    if isinstance(runtime_values, dict):
        lines.extend(
            f"| `{path}` | {kind} | {presence} | {limits} | {description} |"
            for path, kind, presence, limits, description in flatten_properties(runtime_values, runtime, "values")
        )
    lines.extend(
        [
            "",
            "## HostOptions",
            "",
            f"Schema version: `{host.get('x-flektor-schema-version', 'unspecified')}`. This schema is the flat public JSON shape consumed by the Rust SDK and Host.",
            "",
            "| Option | Type | Presence | Constraints | Description |",
            "| --- | --- | --- | --- | --- |",
        ]
    )
    lines.extend(
        f"| `{path}` | {kind} | {presence} | {limits} | {description} |"
        for path, kind, presence, limits, description in flatten_properties(host, host)
    )
    lines.extend(
        [
            "",
            f"Sources: [`{RUNTIME_SCHEMA}`](../../{RUNTIME_SCHEMA}), [`{HOST_SCHEMA}`](../../{HOST_SCHEMA}).",
            "",
        ]
    )
    return "\n".join(lines)


def render_errors() -> str:
    catalog = load_json(ERROR_CATALOG)
    errors = catalog.get("errors")
    if not isinstance(errors, list):
        raise ReferenceDocsError(f"{ERROR_CATALOG} has no errors array")
    rows = sorted(errors, key=lambda item: (item.get("scope", ""), item.get("code", "")))
    lines = [
        "# Error catalog",
        "",
        "This page is generated from the versioned error catalog. Error codes and classifications are contract data; update their owning source and run `./scripts/sync_generated.sh --write --only references`.",
        "",
        f"Contract version: `{catalog.get('version', 'unspecified')}`. Entries: **{len(rows)}**.",
        "",
        "| Scope | Code | Category | Retryable | Terminal | Since | Description | Recommended action |",
        "| --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for error in rows:
        since = error.get("since", {})
        since_text = f"{since.get('major', '?')}.{since.get('minor', '?')}" if isinstance(since, dict) else str(since)
        lines.append(
            "| {} | `{}` | {} | {} | {} | {} | {} | {} |".format(
                cell(error.get("scope")),
                cell(error.get("code")),
                cell(error.get("category")),
                cell(error.get("retryable")),
                cell(error.get("terminal")),
                cell(since_text),
                cell(error.get("description")),
                cell(error.get("recommendedAction")),
            )
        )
    lines.extend(["", f"Source: [`{ERROR_CATALOG}`](../../{ERROR_CATALOG}).", ""])
    return "\n".join(lines)


def render_metrics() -> str:
    catalog = load_json(OBSERVABILITY)
    metrics = catalog.get("metrics")
    if not isinstance(metrics, list):
        raise ReferenceDocsError(f"{OBSERVABILITY} has no metrics array")
    rows = sorted(metrics, key=lambda item: item.get("name", ""))
    lines = [
        "# Metrics reference",
        "",
        "This page lists the versioned metric names, units, kinds, and allowed label keys. The observability guard checks production emissions and alert references against the same catalog.",
        "",
        f"Contract version: `{catalog.get('contractVersion', 'unspecified')}`. Metrics: **{len(rows)}**.",
        "",
        "| Metric | Kind | Unit | Allowed labels |",
        "| --- | --- | --- | --- |",
    ]
    lines.extend(
        f"| `{cell(row.get('name'))}` | {cell(row.get('kind'))} | {cell(row.get('unit'))} | {cell(row.get('labelKeys', []))} |"
        for row in rows
    )
    lines.extend(["", f"Source: [`{OBSERVABILITY}`](../../{OBSERVABILITY}).", ""])
    return "\n".join(lines)


def render_operations() -> str:
    catalog = load_json(OPERATION_CATALOG)
    admin = load_json(ADMIN_CATALOG)
    operations = catalog.get("operations")
    if not isinstance(operations, list):
        raise ReferenceDocsError(f"{OPERATION_CATALOG} has no operations array")
    rows = sorted(operations, key=lambda item: item.get("name", ""))
    lines = [
        "# Operations reference",
        "",
        "This page combines the versioned workflow operator catalog with the versioned Host Admin and Control operation catalogs. Schemas, limits, effects, authorization, and stable identifiers remain defined by those contract inputs.",
        "",
        f"Operation catalog `{catalog.get('version', 'unspecified')}` contains **{len(rows)}** workflow operations.",
        "",
        "## Workflow operations",
        "",
        "| Operation | Summary | Effect | Capabilities | Since |",
        "| --- | --- | --- | --- | --- |",
    ]
    for operation in rows:
        effect = operation.get("effect", {})
        effect_name = effect.get("class", "configuration-selected") if isinstance(effect, dict) else effect
        lines.append(
            f"| `{cell(operation.get('name'))}` | {cell(operation.get('summary'))} | {cell(effect_name)} | {cell(operation.get('capabilities', []))} | {cell(operation.get('since'))} |"
        )

    host_ops = admin.get("hostAdminOperations", [])
    lines.extend(
        [
            "",
            "## Host Admin operations",
            "",
            f"The catalog contains **{len(host_ops)}** operations. Changes are authorized by the associated permission and follow the recorded change, rollback, audit, and stability policies.",
            "",
            "| Operation | Permission | Stability | Change | Rollback | Audit |",
            "| --- | --- | --- | --- | --- | --- |",
        ]
    )
    for operation in sorted(host_ops, key=lambda item: item.get("name", "")):
        lines.append(
            "| `{}` | `{}` | {} | {} | {} | {} |".format(
                cell(operation.get("name")),
                cell(operation.get("permission")),
                cell(operation.get("stability")),
                cell(operation.get("changeClass")),
                cell(operation.get("rollback")),
                cell(operation.get("auditPolicy")),
            )
        )

    control_ops = [
        ("read", operation) for operation in admin.get("controlReadOperations", [])
    ] + [("mutation", operation) for operation in admin.get("controlOperations", [])]
    lines.extend(
        [
            "",
            "## Control service operations",
            "",
            "| Kind | Operation | Stability | Idempotent | Receipt | Data source / keys |",
            "| --- | --- | --- | --- | --- | --- |",
        ]
    )
    for kind, operation in sorted(control_ops, key=lambda item: item[1].get("name", "")):
        detail = operation.get("dataSource", operation.get("keyFields", []))
        lines.append(
            f"| {kind} | `{cell(operation.get('name'))}` | {cell(operation.get('stability'))} | {cell(operation.get('idempotent'))} | {cell(operation.get('receipt'))} | {cell(detail)} |"
        )
    lines.extend(
        [
            "",
            "## Authorization roles",
            "",
            "| Role | Permissions |",
            "| --- | --- |",
        ]
    )
    for role in sorted(admin.get("adminRoles", []), key=lambda item: item.get("name", "")):
        lines.append(f"| `{cell(role.get('name'))}` | {cell(role.get('permissions', []))} |")
    lines.extend(
        [
            "",
            f"Sources: [`{OPERATION_CATALOG}`](../../{OPERATION_CATALOG}), [`{ADMIN_CATALOG}`](../../{ADMIN_CATALOG}).",
            "",
        ]
    )
    return "\n".join(lines)


def render_inventory() -> str:
    rows = [
        ("Configuration", "[Configuration reference](configuration.md)", f"`{RUNTIME_SCHEMA}`, `{HOST_SCHEMA}", "`references`"),
        ("Expression operators", "[Expression operator reference](expression-operators.md)", "`engine/core/src/expressions/catalog.rs`", "`expressions`"),
        ("Error catalog", "[Error catalog](error-catalog.md)", f"`{ERROR_CATALOG}`", "`references`"),
        ("CLI", "[CLI reference](cli.md)", "Clap command model in `apps/cli/`", "`cli`"),
        ("Metrics", "[Metrics reference](metrics.md)", f"`{OBSERVABILITY}`", "`references`"),
        ("Operations", "[Operations reference](operations.md)", f"`{OPERATION_CATALOG}`, `{ADMIN_CATALOG}`", "`references`"),
        ("Release availability", "[Release availability](release-availability.md)", "Release manifests, native Host inventory, publication catalog, and receipts", "`references`"),
        ("Feature status", "[Feature status](status.md) and [SDK differences](sdk-differences.md)", "Versioned connector and SDK capability matrices", "`references`"),
    ]
    lines = [
        "# Reference documentation inventory",
        "",
        "These pages are generated from their canonical sources. Check them with `./scripts/check.sh generated`.",
        "",
        "| Topic | Reference | Canonical source | Generated scope |",
        "| --- | --- | --- | --- |",
    ]
    lines.extend(f"| {topic} | {page} | {source} | `{scope}` |" for topic, page, source, scope in rows)
    lines.extend(
        [
            "",
            "Regenerate configuration, errors, metrics, operations, availability, and this inventory with `./scripts/sync_generated.sh --write --only references`. Regenerate CLI help with `./scripts/sync_generated.sh --write --only cli`. The generated status and SDK difference pages are also checked in the `references` scope.",
            "",
        ]
    )
    return "\n".join(lines)


def render() -> dict[Path, str]:
    return {
        OUTPUTS["inventory"]: render_inventory(),
        OUTPUTS["configuration"]: render_configuration(),
        OUTPUTS["errors"]: render_errors(),
        OUTPUTS["metrics"]: render_metrics(),
        OUTPUTS["operations"]: render_operations(),
        OUTPUTS["availability"]: render_availability(release_availability(ROOT)[1]),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--write", action="store_true", help="write generated reference pages")
    mode.add_argument("--check", action="store_true", help="check reference pages for drift")
    arguments = parser.parse_args()
    try:
        expected = render()
        if arguments.write:
            for path, contents in expected.items():
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(contents, encoding="utf-8")
            print(f"Wrote {len(expected)} generated reference pages.")
            return 0
        stale = [path for path, contents in expected.items() if not path.is_file() or path.read_text(encoding="utf-8") != contents]
        if stale:
            for path in stale:
                print(f"stale generated reference: {path.relative_to(ROOT)}", file=sys.stderr)
            print("Repair with: ./scripts/sync_generated.sh --write --only references", file=sys.stderr)
            return 1
        print(f"Generated reference pages are current ({len(expected)} pages).")
        return 0
    except ReferenceDocsError as error:
        print(str(error), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
