#!/usr/bin/env python3
"""Validate that each v1 connector has a promotion test and release evidence lane."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
CATALOG_PATH = ROOT / "contracts/1.0.0/first-party-connector-catalog.json"
STATUS_PATH = ROOT / "contracts/1.0.0/connector-status.json"
MATRIX_PATH = ROOT / "scripts/internal/connector-promotion-matrix.json"
PUBLICATION_PATH = ROOT / "plugins/manager/publication-catalog.json"
EVIDENCE_CLASSES = {"real-service-ci", "local-fake", "mock-only", "none"}
PERMISSION_FIELDS = {
    "network",
    "filesystemRead",
    "filesystemWrite",
    "environment",
    "secrets",
    "subprocess",
}


def load_json(path: Path) -> dict:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise ValueError(f"cannot read {path.relative_to(ROOT)}") from error
    if not isinstance(value, dict):
        raise ValueError(f"{path.relative_to(ROOT)} must contain an object")
    return value


def validate_permission_catalog(catalog: dict, publication: dict) -> None:
    catalog_by_id = {
        entry.get("packageId"): entry for entry in catalog.get("connectors", [])
    }
    publication_by_id = {
        entry.get("packageId"): entry for entry in publication.get("packages", [])
    }
    if set(catalog_by_id) != set(publication_by_id):
        raise ValueError("permission catalogs must cover the same first-party connectors")
    for package_id, contract_entry in catalog_by_id.items():
        contract_permissions = contract_entry.get("consentPermissions")
        publication_permissions = publication_by_id[package_id].get("permissions")
        for source, permissions in (
            ("connector contract", contract_permissions),
            ("publication catalog", publication_permissions),
        ):
            if not isinstance(permissions, dict) or set(permissions) != PERMISSION_FIELDS:
                raise ValueError(
                    f"{package_id}: {source} must declare the complete consent permission schema"
                )
            for field in PERMISSION_FIELDS - {"subprocess"}:
                values = permissions[field]
                if (
                    not isinstance(values, list)
                    or any(not isinstance(value, str) or not value.strip() for value in values)
                    or len(values) != len(set(values))
                ):
                    raise ValueError(f"{package_id}: consent permission field {field} is invalid")
            if not isinstance(permissions["subprocess"], bool):
                raise ValueError(f"{package_id}: consent subprocess permission is invalid")
        if contract_permissions != publication_permissions:
            raise ValueError(
                f"{package_id}: publication consent permissions do not match the versioned connector contract"
            )


def matrix() -> list[dict]:
    catalog = load_json(CATALOG_PATH)
    status = load_json(STATUS_PATH)
    document = load_json(MATRIX_PATH)
    publication = load_json(PUBLICATION_PATH)
    if document.get("schemaVersion") != 1:
        raise ValueError("connector promotion matrix schemaVersion must be 1")
    connectors = document.get("connectors")
    if not isinstance(connectors, list) or not connectors:
        raise ValueError("connector promotion matrix must contain connectors")
    catalog_ids = {entry.get("packageId") for entry in catalog.get("connectors", [])}
    publication_ids = {
        entry.get("packageId") for entry in publication.get("packages", [])
    }
    status_by_id = {entry.get("packageId"): entry for entry in status.get("connectors", [])}
    catalog_by_id = {entry.get("packageId"): entry for entry in catalog.get("connectors", [])}
    matrix_ids = [entry.get("packageId") for entry in connectors]
    if len(matrix_ids) != len(set(matrix_ids)) or set(matrix_ids) != catalog_ids:
        raise ValueError("promotion matrix must cover each published v1 connector exactly once")
    if publication_ids != catalog_ids:
        raise ValueError("native publication packages must match the v1 connector catalog")
    validate_permission_catalog(catalog, publication)
    missing_sidecars = sorted(
        package_id
        for package_id in publication_ids
        if "sidecar" not in catalog_by_id.get(package_id, {}).get("execution", [])
    )
    if missing_sidecars:
        raise ValueError(
            "first-party execution modes omit published sidecars: "
            + ", ".join(missing_sidecars)
        )
    for entry in connectors:
        required = ("packageId", "cargoPackage", "testTarget", "testFile", "setup")
        if any(not isinstance(entry.get(field), str) or not entry[field] for field in required):
            raise ValueError("promotion matrix contains an incomplete connector entry")
        features = entry.get("features")
        if not isinstance(features, list) or any(not isinstance(feature, str) for feature in features):
            raise ValueError(f"{entry['packageId']}: features must be a string list")
        if entry["setup"] not in {"local", "docker", "kind", "testcontainers"}:
            raise ValueError(f"{entry['packageId']}: unknown promotion test setup")
        test_file = ROOT / entry["testFile"]
        if not test_file.is_file() or test_file.stem != entry["testTarget"]:
            raise ValueError(f"{entry['packageId']}: promotion target does not match an existing test")
        additional = entry.get("additionalTestTargets", [])
        if not isinstance(additional, list) or any(
            not isinstance(target, str)
            or not test_file.with_name(f"{target}.rs").is_file()
            for target in additional
        ):
            raise ValueError(f"{entry['packageId']}: additional targets must be existing tests")
        status_entry = status_by_id.get(entry["packageId"])
        if status_entry is None or entry["testFile"] not in status_entry.get("serviceTests", []):
            raise ValueError(f"{entry['packageId']}: promotion test is missing from connector status")
        evidence = status_entry.get("providerEvidence")
        if (
            not isinstance(evidence, list)
            or not evidence
            or any(value not in EVIDENCE_CLASSES for value in evidence)
            or (status_entry.get("status") == "operational" and "none" in evidence)
        ):
            raise ValueError(f"{entry['packageId']}: provider evidence classification is invalid")
        if entry.get("includeIgnored") and not entry.get("testFilter"):
            raise ValueError(f"{entry['packageId']}: ignored promotion test needs an exact filter")
    return connectors


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--github-output", type=Path)
    options = parser.parse_args()
    try:
        connectors = matrix()
    except ValueError as error:
        print(str(error), file=sys.stderr)
        return 1
    serialized = json.dumps(connectors, separators=(",", ":"))
    if options.github_output:
        with options.github_output.open("a", encoding="utf-8") as output:
            output.write(f"connectors={serialized}\n")
    print(f"Connector promotion matrix passed for {len(connectors)} v1 connectors.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
