#!/usr/bin/env python3
"""Check the public support-ring inventory against its source manifests."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[2]
RINGS = {"core", "extended", "incubating"}
SURFACES = {
    "rustFeatures",
    "typescriptExports",
    "typescriptPackages",
    "operatorKinds",
    "contractFiles",
}


class SupportRingError(ValueError):
    pass


def read_json(path: Path) -> dict[str, Any]:
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise SupportRingError(f"{path.relative_to(ROOT)} must contain a JSON object")
    return value


def named_items(value: Any, label: str) -> dict[str, dict[str, Any]]:
    if not isinstance(value, list):
        raise SupportRingError(f"{label} must be an array")
    result: dict[str, dict[str, Any]] = {}
    for item in value:
        if not isinstance(item, dict):
            raise SupportRingError(f"{label} entries must be objects")
        name = item.get("name")
        ring = item.get("ring")
        if not isinstance(name, str) or not name:
            raise SupportRingError(f"{label} entries need a non-empty name")
        if name in result:
            raise SupportRingError(f"{label} contains duplicate name {name!r}")
        if ring not in RINGS:
            raise SupportRingError(f"{label} entry {name!r} has an invalid ring")
        result[name] = item
    return result


def require_exact(actual: set[str], expected: set[str], label: str) -> None:
    missing = sorted(expected - actual)
    extra = sorted(actual - expected)
    if missing or extra:
        details = []
        if missing:
            details.append(f"missing {missing}")
        if extra:
            details.append(f"unexpected {extra}")
        raise SupportRingError(f"{label} inventory differs from source manifests: {'; '.join(details)}")


def cargo_package() -> dict[str, Any]:
    result = subprocess.run(
        ["cargo", "metadata", "--no-deps", "--format-version", "1"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode:
        raise SupportRingError(f"cargo metadata failed: {result.stderr.strip()}")
    metadata = json.loads(result.stdout)
    packages = [package for package in metadata["packages"] if package["name"] == "flektor-sdk"]
    if len(packages) != 1:
        raise SupportRingError("cargo metadata must report exactly one flektor-sdk package")
    return packages[0]


def existing_source_paths(value: Any) -> set[str]:
    paths: set[str] = set()
    if isinstance(value, str):
        if "/" in value and Path(value).suffix:
            paths.add(Path(value).as_posix())
    elif isinstance(value, list):
        for item in value:
            paths.update(existing_source_paths(item))
    elif isinstance(value, dict):
        for item in value.values():
            paths.update(existing_source_paths(item))
    return paths


def validate() -> None:
    matrix = read_json(ROOT / "contracts/1.0.0/sdk-capability-matrix.json")
    if matrix.get("version") != "1.0.0" or matrix.get("contractVersion") != "1.0.0":
        raise SupportRingError("support ring inventory must target contract 1.0.0")
    public = matrix.get("publicSurface")
    if not isinstance(public, dict) or set(public) != SURFACES:
        raise SupportRingError("publicSurface must declare each required support-ring inventory")
    inventories = {
        name: named_items(public[name], name) for name in sorted(SURFACES)
    }

    for row in matrix.get("rows", []):
        if not isinstance(row, dict) or row.get("ring") not in RINGS:
            raise SupportRingError("every SDK capability row must have a valid support ring")

    connectors = read_json(ROOT / "contracts/1.0.0/connector-status.json").get("connectors")
    if not isinstance(connectors, list):
        raise SupportRingError("connector status must contain a connector array")
    connector_ids: set[str] = set()
    for connector in connectors:
        if not isinstance(connector, dict):
            raise SupportRingError("connector status entries must be objects")
        package_id = connector.get("packageId")
        if not isinstance(package_id, str) or not package_id or package_id in connector_ids:
            raise SupportRingError("connector package ids must be non-empty and unique")
        if connector.get("ring") not in RINGS:
            raise SupportRingError(f"connector {package_id!r} must have a valid support ring")
        connector_ids.add(package_id)

    sdk = cargo_package()
    features = sdk.get("features", {})
    if not isinstance(features, dict):
        raise SupportRingError("cargo metadata did not report flektor-sdk features")
    rust_items = inventories["rustFeatures"]
    require_exact(set(rust_items), set(features), "Rust feature")
    for name, item in rust_items.items():
        alias = item.get("legacyAliasFor")
        if name.startswith("unstable-") and item["ring"] != "incubating":
            raise SupportRingError(f"unstable Rust feature {name!r} must be incubating")
        if item["ring"] == "incubating" and not name.startswith("unstable-"):
            if not isinstance(alias, str) or features.get(name) != [alias]:
                raise SupportRingError(f"incubating Rust feature {name!r} must be an unstable alias")
            if alias not in rust_items or rust_items[alias]["ring"] != "incubating":
                raise SupportRingError(f"legacy Rust feature {name!r} targets an unknown incubating feature")
        elif alias is not None:
            if item["ring"] != "incubating" or features.get(name) != [alias]:
                raise SupportRingError(f"Rust feature {name!r} has an invalid legacy alias declaration")
            if alias not in rust_items or not alias.startswith("unstable-"):
                raise SupportRingError(f"Rust feature {name!r} alias target must be an unstable feature")

    sdk_package = read_json(ROOT / "sdk/typescript/packages/sdk/package.json")
    exports = sdk_package.get("exports")
    if not isinstance(exports, dict):
        raise SupportRingError("TypeScript SDK package must declare an exports object")
    export_items = inventories["typescriptExports"]
    require_exact(set(export_items), set(exports), "TypeScript export")
    for name, item in export_items.items():
        if item["ring"] == "incubating" and not name.startswith("./unstable/"):
            raise SupportRingError(f"incubating TypeScript export {name!r} must use the unstable subpath")

    authoring_package = read_json(ROOT / "sdk/typescript/packages/authoring/package.json")
    package_items = inventories["typescriptPackages"]
    package_manifests = sorted((ROOT / "sdk/typescript/packages").glob("*/package.json"))
    package_names = {
        package.get("name")
        for manifest in package_manifests
        if not (package := read_json(manifest)).get("private", False)
    }
    require_exact(set(package_items), package_names, "public TypeScript package")
    for name, item in package_items.items():
        target = item.get("legacyAliasFor")
        if name == authoring_package.get("name"):
            if item["ring"] != "incubating" or target != "@flektor-io/sdk/unstable/authoring":
                raise SupportRingError(f"transitional TypeScript package {name!r} must be the unstable authoring alias")
            if "./unstable/authoring" not in exports:
                raise SupportRingError("unstable TypeScript authoring export is missing")
        elif target is not None or item["ring"] == "incubating":
            raise SupportRingError(f"public TypeScript package {name!r} has an invalid alias or ring")

    operation_catalog = read_json(ROOT / "contracts/1.0.0/operation-catalog.json")
    operations = operation_catalog.get("operations")
    if not isinstance(operations, list):
        raise SupportRingError("operation catalog must contain an operations array")
    operator_names = {operation.get("name") for operation in operations if isinstance(operation, dict)}
    if None in operator_names or len(operator_names) != len(operations):
        raise SupportRingError("operation catalog operator names must be present and unique")
    require_exact(set(inventories["operatorKinds"]), operator_names, "operator kind")

    bundle = read_json(ROOT / "contracts/1.0.0/contract.json")
    expected_files = {
        path.relative_to(ROOT).as_posix()
        for path in (ROOT / "contracts/1.0.0").rglob("*")
        if path.is_file()
    }
    expected_files.update(existing_source_paths(bundle.get("nativeSources", {})))
    file_items = inventories["contractFiles"]
    require_exact(set(file_items), expected_files, "contract file")


def main() -> int:
    try:
        validate()
    except (OSError, KeyError, TypeError, ValueError, json.JSONDecodeError) as error:
        print(f"support ring inventory error: {error}", file=sys.stderr)
        return 1
    print("Public support ring inventory matches its source manifests.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
