#!/usr/bin/env python3

"""Verify the file digests recorded in sdk/metadata/generated/generated-manifest.json."""

import hashlib
import json
import re
import sys
from pathlib import Path

import generate_contract_bundle


ROOT = Path(__file__).resolve().parents[2]
MANIFEST_PATH = ROOT / "sdk/metadata/generated/generated-manifest.json"
DIGEST_RE = re.compile(r"^sha256:[0-9a-f]{64}$")


def digest(path: Path) -> str:
    data = path.read_bytes().replace(b"\r\n", b"\n")
    return "sha256:" + hashlib.sha256(data).hexdigest()


def bundle_digest(paths: list[Path]) -> str:
    hasher = hashlib.sha256()
    for path in sorted(paths):
        data = path.read_bytes().replace(b"\r\n", b"\n")
        hasher.update(path.relative_to(ROOT).as_posix().encode("utf-8"))
        hasher.update(b"\0")
        hasher.update(len(data).to_bytes(8, "big"))
        hasher.update(data)
    return "sha256:" + hasher.hexdigest()


def main() -> int:
    manifest = json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
    errors: list[str] = []

    for field in ("protoDigest", "publicSurfaceDigest", "authoringSchemaDigest", "contractDigest"):
        value = manifest.get(field)
        if not isinstance(value, str) or not DIGEST_RE.fullmatch(value):
            errors.append(f"{field} is not a canonical sha256 digest")

    source_name = manifest.get("authoringSource")
    expected_schema = manifest.get("authoringSchemaDigest")
    if not isinstance(source_name, str):
        errors.append("authoringSource is missing")
    else:
        source = ROOT / source_name
        if not source.is_file():
            errors.append(f"missing authoring source: {source_name}")
        elif expected_schema != digest(source):
            errors.append(f"authoringSchemaDigest does not match {source_name}")

    semantic_source = ROOT / "sdk/rust/src/authoring_semantic.rs"
    if semantic_source.is_file() and isinstance(expected_schema, str):
        content = semantic_source.read_text(encoding="utf-8")
        match = re.search(
            r'pub const AUTHORING_SCHEMA_DIGEST: &str =\s*"(sha256:[0-9a-f]{64})";',
            content,
        )
        if match is None:
            errors.append("authoring semantic source does not expose its schema digest")
        elif match.group(1) != expected_schema:
            errors.append("embedded authoring schema digest does not match its source")

    bundle_name = manifest.get("contractBundleSource")
    expected_bundle = manifest.get("contractDigest")
    if not isinstance(bundle_name, str):
        errors.append("contractBundleSource is missing")
    else:
        bundle = ROOT / bundle_name
        if not bundle.is_file():
            errors.append(f"missing contract bundle source: {bundle_name}")
        elif expected_bundle != generate_contract_bundle.contract_bundle_digest(
            json.loads(bundle.read_text(encoding="utf-8"))
        ):
            errors.append(f"contractDigest does not match {bundle_name}")

    release = manifest.get("contractRelease")
    if not isinstance(release, dict):
        errors.append("contractRelease is missing")
    else:
        for field in ("contractVersion", "contractDigest", "generator", "sdkArtifact", "source", "sourceCommit"):
            if not isinstance(release.get(field), str) or not release[field]:
                errors.append(f"contractRelease.{field} is missing")
        if release.get("contractVersion") != manifest.get("contractVersion"):
            errors.append("contractRelease.contractVersion does not match manifest")
        if release.get("contractDigest") != manifest.get("contractDigest"):
            errors.append("contractRelease.contractDigest does not match manifest")

    contract_digests = manifest.get("contractDigests")
    if isinstance(contract_digests, dict):
        contract_sources = {
            "authoringSchema": [ROOT / "contracts/1.0.0/schemas/authoring.schema.json"],
            "sdkAbiSchema": [ROOT / "contracts/1.0.0/schemas/sdk-abi.schema.json"],
            "operationsSchema": [ROOT / "contracts/1.0.0/schemas/operations.schema.json"],
            "errorsSchema": [ROOT / "contracts/1.0.0/schemas/errors.schema.json"],
            "executionStatusSchema": [ROOT / "contracts/1.0.0/schemas/execution-status.schema.json"],
            "sdkAbi": [ROOT / "contracts/1.0.0/sdk-abi.json"],
            "operations": [ROOT / "contracts/1.0.0/operations.json"],
            "errors": [ROOT / "contracts/1.0.0/errors.json"],
            "retryCatalog": [ROOT / "contracts/1.0.0/retry-catalog.json"],
            "codeExtension": [
                ROOT / "hosting/code-contracts/extension-contract.json",
                ROOT / "hosting/code-contracts/extension-contract.schema.json",
                ROOT / "hosting/code-contracts/code-worker.json",
                ROOT / "hosting/code-contracts/retry-catalog.json",
                ROOT / "hosting/code-contracts/schemas/code-worker.schema.json",
                ROOT / "hosting/code-contracts/schemas/retry-catalog.schema.json",
                ROOT / "hosting/code-contracts/fixtures/code-worker.json",
                ROOT / "hosting/code-contracts/proto/flektor_code_v1.proto",
            ],
            "capabilityDescriptors": [ROOT / "contracts/1.0.0/capability-descriptors.json"],
            "limits": [ROOT / "contracts/1.0.0/limits.json"],
            "limitsSchema": [ROOT / "contracts/1.0.0/schemas/limits.schema.json"],
            "bundle": [ROOT / "contracts/1.0.0/contract.json"],
            "bundleSchema": [ROOT / "contracts/1.0.0/schemas/contract.schema.json"],
            "bundleBaseline": [ROOT / "contracts/1.0.0/contract-baseline.json"],
            "neutralFixture": [ROOT / "contracts/1.0.0/fixtures/contract-bundle-neutral.json"],
            "fixtureSchema": [ROOT / "contracts/1.0.0/schemas/contract-bundle-fixture.schema.json"],
            "proto": [
                *ROOT.joinpath("contracts/1.0.0/proto").glob("*.proto"),
                *ROOT.joinpath("hosting/proto/transport/proto").glob("*.proto"),
                *ROOT.joinpath("hosting/proto/plugin").glob("*.proto"),
            ],
        }
        for name, paths in contract_sources.items():
            expected = contract_digests.get(name)
            if not isinstance(expected, str) or not DIGEST_RE.fullmatch(expected):
                errors.append(f"contractDigests.{name} is not a canonical sha256 digest")
            elif any(not path.is_file() for path in paths):
                errors.append(f"missing source for contractDigests.{name}")
            else:
                actual = digest(paths[0]) if len(paths) == 1 else bundle_digest(paths)
                if name == "proto":
                    aliases = {
                        path: path.relative_to(ROOT).as_posix().replace(
                            "hosting/proto/transport/proto/", "crates/hosts/protocol/proto/"
                        )
                        for path in paths
                        if path.is_relative_to(ROOT / "hosting/proto/transport/proto")
                    }
                    aliases.update(
                        {
                            path: path.relative_to(ROOT).as_posix().replace(
                                "hosting/proto/plugin/", "crates/plugins/host/proto/"
                            )
                            for path in paths
                            if path.is_relative_to(ROOT / "hosting/proto/plugin")
                        }
                    )
                    hasher = hashlib.sha256()
                    for path in sorted(
                        paths,
                        key=lambda item: aliases.get(item, item.relative_to(ROOT).as_posix()),
                    ):
                        data = path.read_bytes().replace(b"\r\n", b"\n")
                        source_name = aliases.get(path, path.relative_to(ROOT).as_posix())
                        hasher.update(source_name.encode("utf-8"))
                        hasher.update(b"\0")
                        hasher.update(len(data).to_bytes(8, "big"))
                        hasher.update(data)
                    actual = "sha256:" + hasher.hexdigest()
                if name == "bundle":
                    actual = generate_contract_bundle.contract_bundle_digest(
                        json.loads(paths[0].read_text(encoding="utf-8"))
                    )
                if expected != actual:
                    errors.append(f"contractDigests.{name} does not match its sources")

        if manifest.get("protoDigest") != contract_digests.get("proto"):
            errors.append("protoDigest must match contractDigests.proto")
        if manifest.get("contractDigest") != contract_digests.get("bundle"):
            errors.append("contractDigest must match contractDigests.bundle")

        public_sources = manifest.get("publicSurfaceSource")
        if isinstance(public_sources, list) and all(isinstance(item, str) for item in public_sources):
            paths = [ROOT / item for item in public_sources]
            if any(not path.is_file() for path in paths):
                errors.append("publicSurfaceSource contains a missing file")
            elif manifest.get("publicSurfaceDigest") != bundle_digest(paths):
                errors.append("publicSurfaceDigest does not match publicSurfaceSource")

    artifacts = manifest.get("artifacts", {})
    if not isinstance(artifacts, dict):
        errors.append("artifacts must be an object")
    else:
        for name, expected in artifacts.items():
            path = ROOT / name
            if not path.is_file():
                errors.append(f"missing generated artifact: {name}")
            elif expected != digest(path):
                errors.append(f"digest mismatch for generated artifact: {name}")

    session_sources = manifest.get("sessionSources")
    expected_session_sources = [
        "sdk/metadata/inventory/session-contract.json",
        "sdk/metadata/inventory/session-inventory.json",
        "sdk/metadata/conformance/session-scenarios.json",
    ]
    if session_sources != expected_session_sources:
        errors.append("sessionSources must list the session contract, inventory, and scenario sources")
    elif any(not (ROOT / source).is_file() for source in session_sources):
        errors.append("sessionSources contains a missing file")

    if errors:
        for error in errors:
            print(f"error: {error}", file=sys.stderr)
        return 1

    print(f"Generated manifest digests match: {MANIFEST_PATH.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
