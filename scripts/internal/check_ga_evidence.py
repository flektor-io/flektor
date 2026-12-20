#!/usr/bin/env python3

from __future__ import annotations

import json
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
MATRIX = ROOT / "contracts/1.0.0/ga-evidence-matrix.json"


def fail(message: str) -> None:
    raise SystemExit(message)


def load_json(path: Path) -> dict:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        fail(f"cannot read {path.relative_to(ROOT)}: {error}")
    if not isinstance(value, dict):
        fail(f"{path.relative_to(ROOT)} must be an object")
    return value


def main() -> None:
    matrix = load_json(MATRIX)
    if matrix.get("schemaVersion") != 1:
        fail("GA evidence matrix schemaVersion must be 1")
    if matrix.get("contractVersion") != "1.0.0":
        fail("GA evidence matrix contractVersion must be 1.0.0")
    unsupported = matrix.get("unsupportedCombinations")
    if not isinstance(unsupported, list) or len(unsupported) < 3:
        fail("GA evidence matrix must record unsupported combinations")
    for item in unsupported:
        if item.get("status") != "unsupported":
            fail("compatibility combinations must be explicit unsupported records")
    gates = matrix.get("gates")
    if not isinstance(gates, list) or [gate.get("id") for gate in gates] != [1, 2, 3, 4, 5]:
        fail("GA evidence matrix must include gates 1-5 in order")
    for gate in gates:
        evidence = gate.get("evidence")
        if not isinstance(evidence, list) or not evidence:
            fail(f"gate {gate.get('id')} evidence is required")
        for path in evidence:
            if not (ROOT / path).is_file():
                fail(f"gate {gate.get('id')} missing evidence: {path}")
    capability = load_json(ROOT / "contracts/1.0.0/sdk-capability-matrix.json")
    expected_languages = ["rust", "typescript"]
    if capability.get("languages") != expected_languages:
        fail("SDK capability matrix must enumerate only the stable Rust and TypeScript SDKs")
    remote = ("typescript",)
    required_rows = [
        row
        for row in capability["rows"]
        if all(row.get(language) == "required" for language in remote)
    ]
    if len(required_rows) < 5:
        fail("SDK capability matrix is missing required remote rows")
    local_host = next(
        (row for row in capability["rows"] if row.get("id") == "stateless-local-host"),
        None,
    )
    if local_host is None or any(
        local_host.get(language) != "required" for language in expected_languages
    ):
        fail("stateless local Host must be required for both stable SDKs")
    catalog = load_json(ROOT / "contracts/1.0.0/first-party-connector-catalog.json")
    packages = {item["packageId"] for item in catalog["connectors"]}
    if packages != {
        "flektor-http",
        "flektor-s3",
        "flektor-sql",
        "flektor-shell",
        "flektor-docker",
        "flektor-kubernetes",
        "flektor-ssh",
        "flektor-python",
        "flektor-dataframe",
        "flektor-data-validation",
        "flektor-decision-table",
        "flektor-reconcile",
        "flektor-messaging",
        "flektor-cache",
        "flektor-data-plane",
    }:
        fail("first-party v1 catalog does not match the expected fifteen connectors")
    if catalog.get("laterCandidates") != []:
        fail("v1 catalog must not advertise later candidates")
    if catalog.get("unsupportedInThisPilot", []) != []:
        fail("the v1 catalog must not carry deferred connector candidates")
    print(
        "Evidence manifest structure passed for gates 1-5; "
        "this check does not run tests or verify CI results."
    )


if __name__ == "__main__":
    main()
