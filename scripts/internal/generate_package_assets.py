#!/usr/bin/env python3
"""Copy versioned inputs into the standalone published packages."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Sequence


ROOT = Path(__file__).resolve().parents[2]
ASSETS = {
    "contracts/1.0.0/operation-catalog.json": "engine/core/resources/operation-catalog.json",
    "contracts/1.0.0/errors.json": "engine/core/resources/errors.json",
    "contracts/1.0.0/fixtures/authoring-parity.json": "engine/core/resources/fixtures/authoring-parity.json",
    "contracts/1.0.0/fixtures/authoring-structural.json": "engine/core/resources/fixtures/authoring-structural.json",
    "contracts/1.0.0/fixtures/for-each-combinations.json": "engine/core/resources/fixtures/for-each-combinations.json",
    "contracts/1.0.0/capability-descriptors.json": "engine/runtime/resources/capability-descriptors.json",
    "contracts/1.0.0/proto/flektor_admin_v1.proto": "hosting/proto/contracts/flektor_admin_v1.proto",
    "contracts/1.0.0/proto/flektor_engine_v1.proto": "hosting/proto/contracts/flektor_engine_v1.proto",
    "contracts/1.0.0/proto/flektor_execution_v1.proto": "hosting/proto/contracts/flektor_execution_v1.proto",
    "contracts/1.0.0/proto/flektor_workflow_api_v1.proto": "hosting/proto/contracts/flektor_workflow_api_v1.proto",
    "transport/proto/flektor_capability_v1.proto": "hosting/proto/transport/proto/flektor_capability_v1.proto",
    "transport/proto/flektor_control_v1.proto": "hosting/proto/transport/proto/flektor_control_v1.proto",
    "transport/proto/flektor_port_bridge_v1.proto": "hosting/proto/transport/proto/flektor_port_bridge_v1.proto",
    "transport/proto/flektor_runtime_control_v1.proto": "hosting/proto/transport/proto/flektor_runtime_control_v1.proto",
    "hosting/code-contracts/proto/flektor_code_v1.proto": "hosting/proto/code/flektor_code_v1.proto",
    "contracts/1.0.0/sdk-abi.json": "hosting/code-contracts/sdk-abi.json",
    "engine/runtime/src/adapters/tests/fixtures/snapshot-view.json": "hosting/resources/fixtures/snapshot-view.json",
    "contracts/1.0.0/fixtures/connect-json-mapping.json": "hosting/resources/contract-fixtures/connect-json-mapping.json",
    "contracts/1.0.0/fixtures/control-service-n-1-query-executions.json": "hosting/resources/contract-fixtures/control-service-n-1-query-executions.json",
    "contracts/1.0.0/fixtures/worker-protocol.json": "hosting/resources/contract-fixtures/worker-protocol.json",
    "contracts/1.0.0/fixtures/deployment-admin-conformance.json": "hosting/resources/contract-fixtures/deployment-admin-conformance.json",
    "contracts/1.0.0/operations.json": "hosting/resources/contracts/operations.json",
    "contracts/1.0.0/limits.json": "hosting/resources/contracts/limits.json",
    "contracts/1.0.0/deployment-profiles.json": "hosting/resources/contracts/deployment-profiles.json",
    "contracts/1.0.0/retry-catalog.json": "hosting/resources/contracts/retry-catalog.json",
    "contracts/1.0.0/schemas/flektor.audit.append.v1-request.schema.json": "hosting/resources/contracts/schemas/flektor.audit.append.v1-request.schema.json",
    "contracts/1.0.0/schemas/flektor.audit.append.v1-response.schema.json": "hosting/resources/contracts/schemas/flektor.audit.append.v1-response.schema.json",
    "contracts/1.0.0/schemas/flektor.audit.query.v1-request.schema.json": "hosting/resources/contracts/schemas/flektor.audit.query.v1-request.schema.json",
    "contracts/1.0.0/schemas/flektor.audit.query.v1-response.schema.json": "hosting/resources/contracts/schemas/flektor.audit.query.v1-response.schema.json",
    "contracts/1.0.0/sdk-capability-matrix.json": "hosting/resources/contracts/sdk-capability-matrix.json",
    "contracts/1.0.0/contract-baseline.json": "hosting/resources/contracts/contract-baseline.json",
}
ADDITIONAL_ASSETS = (
    ("contracts/1.0.0/errors.json", "engine/host-api/src/domain/error/errors.json"),
    ("contracts/1.0.0/operation-catalog.json", "sdk/rust/resources/operation-catalog.json"),
    ("contracts/1.0.0/operations.json", "sdk/rust/resources/operations.json"),
    ("contracts/1.0.0/errors.json", "apps/cli/resources/errors.json"),
    ("contracts/1.0.0/operation-catalog.json", "apps/cli/resources/operation-catalog.json"),
    ("contracts/1.0.0/capability-descriptors.json", "connectors/http/provider/resources/capability-descriptors.json"),
    ("contracts/1.0.0/capability-descriptors.json", "connectors/s3/provider/resources/capability-descriptors.json"),
)


def asset_copies() -> tuple[tuple[str, str], ...]:
    return (*ASSETS.items(), *ADDITIONAL_ASSETS)


def write() -> int:
    for source_name, output_name in asset_copies():
        source = ROOT / source_name
        output = ROOT / output_name
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_bytes(source.read_bytes())
    return 0


def check() -> int:
    stale: list[str] = []
    for source_name, output_name in asset_copies():
        source = ROOT / source_name
        output = ROOT / output_name
        if not output.is_file() or output.read_bytes() != source.read_bytes():
            stale.append(output_name)
    if stale:
        print(
            "package assets are missing or stale: "
            + ", ".join(stale)
            + "; regenerate with ./scripts/sync_generated.sh --write --only package-assets",
            file=sys.stderr,
        )
        return 1
    print("Standalone package assets match their versioned contract sources.")
    return 0


def main(arguments: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--write", action="store_true")
    action.add_argument("--check", action="store_true")
    options = parser.parse_args(arguments)
    return write() if options.write else check()


if __name__ == "__main__":
    raise SystemExit(main())
