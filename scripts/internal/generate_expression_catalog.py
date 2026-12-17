#!/usr/bin/env python3
"""Generate the TypeScript expression builders and feature catalog from Rust metadata."""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[2]
FEATURE_GUIDE = ROOT / "docs/features/03-values-types-and-serialization.md"
TYPESCRIPT_OUTPUT = ROOT / "sdk/typescript/packages/core/src/expressions.generated.ts"
TYPESCRIPT_TYPES_OUTPUT = ROOT / "sdk/typescript/packages/core/src/expressions.types.generated.ts"
TYPESCRIPT_PART_PREFIX = "expressions.generated.part"
OPERATORS_PER_TYPESCRIPT_PART = 5
BEGIN_MARKER = "<!-- BEGIN GENERATED EXPRESSION CATALOG -->"
END_MARKER = "<!-- END GENERATED EXPRESSION CATALOG -->"


class CatalogError(ValueError):
    pass


def export_catalog(root: Path = ROOT) -> dict[str, Any]:
    result = subprocess.run(
        [
            "cargo",
            "run",
            "-p",
            "flektor-core",
            "--example",
            "export_operator_catalog",
            "--quiet",
        ],
        cwd=root,
        check=True,
        capture_output=True,
        text=True,
    )
    try:
        catalog = json.loads(result.stdout)
    except json.JSONDecodeError as error:
        raise CatalogError("Rust operator catalog did not emit valid JSON") from error
    validate_catalog(catalog)
    return catalog


def validate_catalog(catalog: Any) -> None:
    if not isinstance(catalog, dict) or not isinstance(catalog.get("catalogVersion"), int):
        raise CatalogError("catalogVersion must be an integer")
    if not isinstance(catalog.get("timeZoneDatabaseVersion"), str) or not catalog[
        "timeZoneDatabaseVersion"
    ].strip():
        raise CatalogError("timeZoneDatabaseVersion must be a non-empty string")
    operators = catalog.get("operators")
    if not isinstance(operators, list) or not operators:
        raise CatalogError("operators must be a non-empty array")
    names: set[str] = set()
    for descriptor in operators:
        if not isinstance(descriptor, dict):
            raise CatalogError("each operator descriptor must be an object")
        name = descriptor.get("name")
        if not isinstance(name, str) or not name.startswith("$") or name in names:
            raise CatalogError(f"invalid or duplicate operator name: {name!r}")
        names.add(name)
        if not isinstance(descriptor.get("summary"), str) or not descriptor["summary"].strip():
            raise CatalogError(f"{name}: summary is required")
        resources = descriptor.get("resources")
        if not isinstance(resources, dict) or any(
            not isinstance(resources.get(field), str) or not resources[field].strip()
            for field in ("complexity", "allocation", "outputBound")
        ):
            raise CatalogError(f"{name}: complexity, allocation, and output bound are required")
        if not isinstance(descriptor.get("introducedIn"), int) or descriptor["introducedIn"] < 1:
            raise CatalogError(f"{name}: introducedIn must be positive")
        if not isinstance(descriptor.get("pure"), bool):
            raise CatalogError(f"{name}: purity must be boolean")
        example = descriptor.get("example")
        if not isinstance(example, dict) or list(example) != [name]:
            raise CatalogError(f"{name}: example must contain exactly the operator")
        shape = descriptor.get("shape")
        if not isinstance(shape, dict) or shape.get("kind") not in {
            "unary",
            "fixedArray",
            "variadicArray",
            "object",
            "aggregate",
            "formula",
        }:
            raise CatalogError(f"{name}: unsupported shape")


def option_type(name: str, descriptor: dict[str, Any]) -> str:
    shape = descriptor["shape"]
    if shape["kind"] == "object":
        required = list(shape.get("required", []))
        optional = list(shape.get("optional", []))
    elif shape["kind"] == "aggregate":
        required, optional = ["from"], ["where", "select"]
    else:
        required, optional = ["formula"], ["vars"]

    lines = [f"export type {name} = {{"]
    for field_name in [*required, *optional]:
        field_type = "string" if shape["kind"] == "formula" and field_name == "formula" else "ValueExpr"
        optional_marker = "?" if field_name in optional else ""
        lines.append(f"  {field_name}{optional_marker}: {field_type};")
    lines.append("};")
    return "\n".join(lines)


def builder(descriptor: dict[str, Any]) -> str:
    name = descriptor["name"][1:]
    shape = descriptor["shape"]
    kind = shape["kind"]
    if kind in {"object", "aggregate", "formula"}:
        options = f"{name[0].upper()}{name[1:]}Options"
        return f"  {name}: (options: {options}) => ({{ ${name}: options }} as Expression),"
    if kind == "variadicArray":
        return f"  {name}: (...values: ValueExpr[]) => ({{ ${name}: values }} as Expression),"
    if kind == "unary":
        return f"  {name}: (value: ValueExpr) => ({{ ${name}: [value] }} as Expression),"
    arity = shape["arity"]
    parameters = {
        "if": ["condition", "whenTrue", "whenFalse"],
        "replace": ["source", "search", "replacement"],
        "contains": ["value", "search"],
    }.get(name, ["left", "right", "third"])
    arguments = parameters[:arity]
    signature = ", ".join(f"{argument}: ValueExpr" for argument in arguments)
    values = ", ".join(arguments)
    return f"  {name}: ({signature}) => ({{ ${name}: [{values}] }} as Expression),"


def option_type_name(descriptor: dict[str, Any]) -> str:
    name = descriptor["name"][1:]
    return f"{name[0].upper()}{name[1:]}Options"


def render_typescript_types() -> str:
    return (
        "import type { JsonValue } from './types/json.js';\n\n"
        "export type ValueExpr = JsonValue;\n"
        "export type Expression = { [operator: `$${string}`]: ValueExpr };\n"
    )


def render_typescript_part(operators: list[dict[str, Any]], part_index: int) -> str:
    options = [
        option_type(option_type_name(item), item)
        for item in operators
        if item["shape"]["kind"] in {"object", "aggregate", "formula"}
    ]
    metadata = json.dumps(operators, ensure_ascii=False, indent=2)
    functions = "\n".join(builder(item) for item in operators)
    return (
        "import type { Expression, ValueExpr } from './expressions.types.generated.js';\n\n"
        + "\n\n".join(options)
        + "\n\n"
        f"export const operatorCatalogPart{part_index:02} = "
        + metadata
        + " as const;\n\n"
        f"export const exprPart{part_index:02} = {{\n"
        + functions
        + "\n} as const;\n"
    )


def render_typescript(catalog: dict[str, Any]) -> dict[Path, str]:
    operators = catalog["operators"]
    parts = [
        operators[index : index + OPERATORS_PER_TYPESCRIPT_PART]
        for index in range(0, len(operators), OPERATORS_PER_TYPESCRIPT_PART)
    ]
    imports = [
        f"import {{ exprPart{index:02}, operatorCatalogPart{index:02} }} from './{TYPESCRIPT_PART_PREFIX}{index:02}.js';"
        for index in range(len(parts))
    ]
    expressions = [f"...exprPart{index:02}" for index in range(len(parts))]
    catalogs = [f"...operatorCatalogPart{index:02}" for index in range(len(parts))]
    option_exports = [
        f"export type {{ {option_type_name(item)} }} from './{TYPESCRIPT_PART_PREFIX}{index // OPERATORS_PER_TYPESCRIPT_PART:02}.js';"
        for index, item in enumerate(operators)
        if item["shape"]["kind"] in {"object", "aggregate", "formula"}
    ]
    aggregator = (
        "\n".join(imports)
        + "\n\nexport type { Expression, ValueExpr } from './expressions.types.generated.js';\n"
        + "\n".join(option_exports)
        + "\n\n"
        + f"export const expressionCatalogVersion = {catalog['catalogVersion']} as const;\n"
        + "export const timeZoneDatabaseVersion = "
        + json.dumps(catalog["timeZoneDatabaseVersion"])
        + " as const;\n\n"
        + "export const operatorCatalog = [\n  "
        + ",\n  ".join(catalogs)
        + "\n] as const;\n\n"
        + "export const expr = {\n  "
        + ",\n  ".join(expressions)
        + "\n} as const;\n"
    )
    generated = {
        TYPESCRIPT_TYPES_OUTPUT: render_typescript_types(),
        TYPESCRIPT_OUTPUT: aggregator,
    }
    for index, operators_in_part in enumerate(parts):
        generated[TYPESCRIPT_OUTPUT.with_name(f"{TYPESCRIPT_PART_PREFIX}{index:02}.ts")] = (
            render_typescript_part(operators_in_part, index)
        )
    return generated


def shape_label(shape: dict[str, Any]) -> str:
    kind = shape["kind"]
    if kind == "fixedArray":
        return f"array({shape['arity']})"
    if kind == "object":
        required = ", ".join(shape.get("required", []))
        optional = ", ".join(shape.get("optional", []))
        return f"object; required: {required}; optional: {optional or 'none'}"
    if kind == "aggregate":
        return "object, array, reference, or dynamic expression; object fields: required from; optional where, select"
    if kind == "formula":
        return "string or object; required: formula; optional: vars"
    return kind


def render_markdown(catalog: dict[str, Any]) -> str:
    rows = [
        "| Operator | Shape and fields | Result | Since | Pure | Complexity | Allocation | Output bound | Summary | Valid example |",
        "| --- | --- | --- | ---: | :---: | --- | --- | --- | --- | --- |",
    ]
    for descriptor in catalog["operators"]:
        example = json.dumps(descriptor["example"], ensure_ascii=False, separators=(",", ":"))
        rows.append(
            "| `{}` | {} | {} | {} | {} | {} | {} | {} | {} | `{}` |".format(
                descriptor["name"],
                shape_label(descriptor["shape"]),
                descriptor["result"],
                descriptor["introducedIn"],
                "yes" if descriptor["pure"] else "no",
                descriptor["resources"]["complexity"],
                descriptor["resources"]["allocation"],
                descriptor["resources"]["outputBound"],
                descriptor["summary"].replace("|", "\\|"),
                example.replace("|", "\\|"),
            )
        )
    header = (
        f"Catalog version {catalog['catalogVersion']}; IANA time zone database "
        f"{catalog['timeZoneDatabaseVersion']}.\n\n"
    )
    return header + "\n".join(rows)


def replace_generated_section(document: str, generated: str) -> str:
    start = document.find(BEGIN_MARKER)
    end = document.find(END_MARKER)
    if start < 0 or end < 0 or end < start:
        raise CatalogError("feature 03 is missing generated expression catalog markers")
    content_start = start + len(BEGIN_MARKER)
    return document[:content_start] + "\n\n" + generated + "\n\n" + document[end:]


def outputs(catalog: dict[str, Any], feature_guide: str) -> dict[Path, str]:
    return render_typescript(catalog) | {
        FEATURE_GUIDE: replace_generated_section(feature_guide, render_markdown(catalog)),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--write", action="store_true")
    mode.add_argument("--check", action="store_true")
    arguments = parser.parse_args()

    try:
        generated = outputs(export_catalog(), FEATURE_GUIDE.read_text(encoding="utf-8"))
        stale = []
        expected = {path.resolve() for path in generated}
        part_paths = TYPESCRIPT_OUTPUT.parent.glob(f"{TYPESCRIPT_PART_PREFIX}*.ts")
        stale_parts = [path for path in part_paths if path.resolve() not in expected]
        for path, content in generated.items():
            if arguments.write:
                with path.open("w", encoding="utf-8", newline="\n") as output:
                    output.write(content)
            elif not path.exists() or path.read_text(encoding="utf-8") != content:
                stale.append(path.relative_to(ROOT).as_posix())
        if arguments.write:
            for path in stale_parts:
                path.unlink()
        else:
            stale.extend(path.relative_to(ROOT).as_posix() for path in stale_parts)
        if stale:
            print("Expression catalog outputs are stale: " + ", ".join(stale), file=sys.stderr)
            return 1
        if arguments.write:
            print("Generated TypeScript expression builders and feature 03 catalog.")
        else:
            print("Generated expression catalog outputs match.")
        return 0
    except (CatalogError, OSError, subprocess.CalledProcessError) as error:
        print(f"Expression catalog generation failed: {error}", file=sys.stderr)
        if isinstance(error, subprocess.CalledProcessError) and error.stderr:
            print(error.stderr, file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
