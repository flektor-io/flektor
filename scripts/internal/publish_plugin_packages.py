#!/usr/bin/env python3
"""Publish official plugin packages independently of SDK language registries."""

from __future__ import annotations

import argparse
import base64
import hashlib
import io
import json
import subprocess
import sys
import tarfile
import tempfile
import tomllib
from typing import Any
from datetime import datetime, timedelta, timezone
from pathlib import Path
from pathlib import PurePosixPath
from urllib.parse import urlparse


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_CATALOG = REPOSITORY_ROOT / "plugins/manager/publication-catalog.json"
FIRST_PARTY_ROOTS = REPOSITORY_ROOT / "hosting/trust-roots/first-party.json"
FIRST_PARTY_CONNECTORS = REPOSITORY_ROOT / "contracts/1.0.0/first-party-connector-catalog.json"
BUILDER = "flektor-plugin-publication/2"
MAX_ARCHIVE_BYTES = 64 * 1024 * 1024
MAX_UNPACKED_BYTES = 256 * 1024 * 1024
MAX_SEQUENCE = (1 << 64) - 1
CATALOG_SCHEMA = "flektor.plugin-publication/v2"
PACKAGE_TYPES = {"connector", "adapter", "runtime", "runner", "tool"}
EXECUTION_PROFILES = {"trusted-native", "isolated"}
EXECUTION_MODES = {"sidecar", "wasm_component"}
PLUGIN_PERMISSIONS = {
    "network",
    "filesystemRead",
    "filesystemWrite",
    "environment",
    "subprocess",
    "secrets",
}
SUPPORTED_OPERATING_SYSTEMS = {"linux", "macos", "windows", "other"}


class PublicationError(ValueError):
    pass


def load_catalog(path: Path) -> dict:
    catalog = json.loads(path.read_text(encoding="utf-8"))
    if catalog.get("schema") != CATALOG_SCHEMA:
        raise PublicationError("unsupported plugin publication catalog schema")
    packages = catalog.get("packages")
    if not isinstance(packages, list) or not packages:
        raise PublicationError("publication catalog must declare packages")
    targets = catalog.get("targets")
    if not isinstance(targets, list) or not targets:
        raise PublicationError("publication catalog must declare build targets")
    return catalog


def official_package_ids() -> set[str]:
    try:
        inventory = json.loads(FIRST_PARTY_CONNECTORS.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise PublicationError("official first-party connector inventory cannot be read") from error
    connectors = inventory.get("connectors") if isinstance(inventory, dict) else None
    if not isinstance(connectors, list):
        raise PublicationError("official first-party connector inventory is invalid")
    package_ids = {
        connector.get("packageId")
        for connector in connectors
        if isinstance(connector, dict) and isinstance(connector.get("packageId"), str)
    }
    if len(package_ids) != len(connectors) or not package_ids:
        raise PublicationError("official first-party connector inventory has invalid package IDs")
    return package_ids


def operator_namespace(kind: str) -> str:
    if ":" not in kind:
        raise PublicationError(f"operator `{kind}` is not namespaced")
    namespace, operator = kind.split(":", 1)
    if not namespace or not operator:
        raise PublicationError(f"operator `{kind}` is not namespaced")
    return namespace.lower()


def validate_permissions(permissions: dict) -> None:
    if not isinstance(permissions, dict) or set(permissions) != PLUGIN_PERMISSIONS:
        raise PublicationError("plugin permissions must declare the complete permission schema")
    for field in ("network", "filesystemRead", "filesystemWrite", "environment", "secrets"):
        values = permissions.get(field)
        if not isinstance(values, list) or any(not isinstance(value, str) or not value.strip() for value in values):
            raise PublicationError(f"plugin permissions field {field} is invalid")
    if not isinstance(permissions.get("subprocess"), bool):
        raise PublicationError("plugin subprocess permission must be a boolean")


def validate_environment_requirements(package_id: str, requirements: Any) -> None:
    if not isinstance(requirements, dict) or set(requirements) != {
        "services",
        "supportedOperatingSystems",
    }:
        raise PublicationError(f"{package_id}: environment requirements are invalid")
    operating_systems = requirements["supportedOperatingSystems"]
    if (
        not isinstance(operating_systems, list)
        or not operating_systems
        or any(value not in SUPPORTED_OPERATING_SYSTEMS for value in operating_systems)
        or len(operating_systems) != len(set(operating_systems))
    ):
        raise PublicationError(f"{package_id}: supported operating systems are invalid")
    services = requirements["services"]
    if not isinstance(services, list):
        raise PublicationError(f"{package_id}: environment services are invalid")
    names = set()
    for service in services:
        if not isinstance(service, dict) or set(service) != {"name", "minimumVersion"}:
            raise PublicationError(f"{package_id}: environment service declaration is invalid")
        name = service.get("name")
        minimum_version = service.get("minimumVersion")
        if (
            not isinstance(name, str)
            or not name
            or len(name) > 128
            or not name.isascii()
            or any(
                not (character.islower() or character.isdigit() or character in "-._")
                for character in name
            )
            or name in names
            or (
                not isinstance(minimum_version, str)
                or not minimum_version.strip()
                or len(minimum_version) > 64
                or any(ord(character) < 32 or ord(character) == 127 for character in minimum_version)
            )
        ):
            raise PublicationError(f"{package_id}: environment service declaration is invalid")
        names.add(name)


def operating_system_for_target(target_triple: str) -> str:
    if "linux" in target_triple:
        return "linux"
    if "apple-darwin" in target_triple:
        return "macos"
    if "windows" in target_triple:
        return "windows"
    return "other"


def validate_adapter_descriptor(package_id: str, descriptor: Any) -> None:
    if not isinstance(descriptor, dict) or set(descriptor) - {
        "ports",
        "authorities",
        "atomicGroups",
        "contractVersion",
        "schemaVersion",
        "capabilities",
        "limits",
        "dependencies",
    }:
        raise PublicationError(f"{package_id}: adapter descriptor is invalid")
    ports = descriptor.get("ports")
    authorities = descriptor.get("authorities")
    groups = descriptor.get("atomicGroups", [])
    capabilities = descriptor.get("capabilities", [])
    limits = descriptor.get("limits", {})
    dependencies = descriptor.get("dependencies", [])
    if (
        not isinstance(ports, list)
        or not 1 <= len(ports) <= 64
        or not all(_is_descriptor_atom(value) for value in ports)
        or len(set(ports)) != len(ports)
        or not isinstance(authorities, list)
        or not 1 <= len(authorities) <= 64
        or not all(_is_descriptor_atom(value) for value in authorities)
        or len(set(authorities)) != len(authorities)
        or not isinstance(groups, list)
        or len(groups) > 64
        or not isinstance(capabilities, list)
        or len(capabilities) > 256
        or not all(_is_descriptor_atom(value) for value in capabilities)
        or len(set(capabilities)) != len(capabilities)
        or not isinstance(limits, dict)
        or len(limits) > 128
        or any(not _is_descriptor_atom(name) or type(value) is not int or value <= 0 for name, value in limits.items())
        or not isinstance(dependencies, list)
        or len(dependencies) > 64
        or not all(_is_descriptor_atom(value) for value in dependencies)
        or len(set(dependencies)) != len(dependencies)
        or package_id in dependencies
        or type(descriptor.get("contractVersion")) is not int
        or descriptor["contractVersion"] <= 0
        or type(descriptor.get("schemaVersion")) is not int
        or descriptor["schemaVersion"] <= 0
    ):
        raise PublicationError(f"{package_id}: adapter descriptor is invalid")
    normalized_groups = set()
    for group in groups:
        if (
            not isinstance(group, list)
            or not 2 <= len(group) <= len(ports)
            or not all(_is_descriptor_atom(value) for value in group)
            or len(set(group)) != len(group)
            or not set(group).issubset(ports)
            or tuple(sorted(group)) in normalized_groups
        ):
            raise PublicationError(f"{package_id}: adapter descriptor atomic groups are invalid")
        normalized_groups.add(tuple(sorted(group)))


def _is_descriptor_atom(value: Any) -> bool:
    return (
        isinstance(value, str)
        and 0 < len(value) <= 128
        and all(character.isascii() and (character.isalnum() or character in "-_.:") for character in value)
    )


def normalize_adapter_descriptor(descriptor: dict) -> dict:
    normalized = {
        "ports": sorted(descriptor["ports"]),
        "authorities": sorted(descriptor["authorities"]),
        "atomicGroups": sorted(sorted(group) for group in descriptor.get("atomicGroups", [])),
        "contractVersion": descriptor["contractVersion"],
        "schemaVersion": descriptor["schemaVersion"],
        "capabilities": sorted(descriptor.get("capabilities", [])),
        "limits": dict(sorted(descriptor.get("limits", {}).items())),
        "dependencies": sorted(descriptor.get("dependencies", [])),
    }
    return normalized


def validate_package(entry: dict, targets: dict[str, dict]) -> None:
    package_id = entry.get("packageId")
    namespace = entry.get("namespace")
    version = entry.get("version")
    operators = entry.get("operators")
    if not isinstance(package_id, str) or not package_id:
        raise PublicationError("packageId is required")
    if not isinstance(namespace, str) or not namespace:
        raise PublicationError(f"{package_id}: namespace is required")
    if not isinstance(version, str) or not version:
        raise PublicationError(f"{package_id}: version is required")
    if not isinstance(entry.get("type"), str) or entry["type"] not in PACKAGE_TYPES:
        raise PublicationError(f"{package_id}: package type is invalid")
    if entry.get("license") != "MIT":
        raise PublicationError(f"{package_id}: SPDX license expression is required")
    for field in ("cargoPackage", "binaryName"):
        if not isinstance(entry.get(field), str) or not entry[field].strip():
            raise PublicationError(f"{package_id}: {field} is required")
    build_features = entry.get("buildFeatures", [])
    if (
        not isinstance(build_features, list)
        or any(not isinstance(value, str) or not value.strip() for value in build_features)
        or len(build_features) != len(set(build_features))
    ):
        raise PublicationError(f"{package_id}: build features are invalid")
    if not isinstance(operators, list) or (
        not operators and entry["type"] not in {"runner", "adapter"}
    ):
        raise PublicationError(f"{package_id}: operators are required")
    if entry["type"] == "runner" and operators:
        raise PublicationError(f"{package_id}: runner packages cannot declare connector operators")
    if entry["type"] == "adapter" and operators:
        raise PublicationError(f"{package_id}: adapter packages cannot declare connector operators")
    if entry["type"] == "adapter":
        validate_adapter_descriptor(package_id, entry.get("adapterDescriptor"))
    elif "adapterDescriptor" in entry:
        raise PublicationError(f"{package_id}: only adapter packages can declare an adapter descriptor")
    if package_id.casefold() == namespace.casefold():
        raise PublicationError(f"{package_id}: package_id must not equal namespace")
    for kind in operators:
        if not isinstance(kind, str) or not kind:
            raise PublicationError(f"{package_id}: operator kind is invalid")
        if kind.casefold() == package_id.casefold():
            raise PublicationError(f"{package_id}: package_id must not equal operator kind")
        declared_namespace = operator_namespace(kind)
        if declared_namespace.casefold() == package_id.casefold():
            raise PublicationError(f"{package_id}: package_id must not equal operator namespace")
        dotted = namespace.casefold()
        if declared_namespace != dotted:
            raise PublicationError(
                f"{package_id}: operator `{kind}` is outside namespace `{namespace}`"
            )
    required_permissions = entry.get("requiredPermissions")
    if not isinstance(required_permissions, list) or any(
        not isinstance(value, str) or not value.strip() for value in required_permissions
    ):
        raise PublicationError(f"{package_id}: required provider permissions are invalid")
    validate_permissions(entry.get("permissions"))
    validate_environment_requirements(package_id, entry.get("environmentRequirements"))
    dependencies = entry.get("dependencies")
    if not isinstance(dependencies, list):
        raise PublicationError(f"{package_id}: dependencies must be a list")
    dependency_ids: set[str] = set()
    for dependency in dependencies:
        if not isinstance(dependency, dict):
            raise PublicationError(f"{package_id}: dependency declaration is invalid")
        dependency_id = dependency.get("packageId")
        version_range = dependency.get("versionCompatibility")
        if not isinstance(dependency_id, str) or not dependency_id.strip():
            raise PublicationError(f"{package_id}: dependency packageId is required")
        if not isinstance(version_range, str) or not version_range.strip():
            raise PublicationError(f"{package_id}: dependency versionCompatibility is required")
        if dependency_id in dependency_ids:
            raise PublicationError(f"{package_id}: duplicate dependency packageId")
        dependency_ids.add(dependency_id)
    variants = entry.get("variants")
    if not isinstance(variants, list) or not variants:
        raise PublicationError(f"{package_id}: variants are required")
    seen_variants: set[tuple[str, str, str, str | None]] = set()
    native_targets: set[str] = set()
    portable_wasm = False
    for variant in variants:
        if not isinstance(variant, dict):
            raise PublicationError(f"{package_id}: artifact variant is invalid")
        lane = variant.get("lane")
        profile = variant.get("profile")
        mode = variant.get("mode")
        variant_targets = variant.get("targets")
        if lane not in {"native", "wasm"}:
            raise PublicationError(f"{package_id}: variant lane must be native or wasm")
        if profile not in EXECUTION_PROFILES or mode not in EXECUTION_MODES:
            raise PublicationError(f"{package_id}: variant execution profile or mode is invalid")
        if not isinstance(variant_targets, list) or not variant_targets:
            raise PublicationError(f"{package_id}: variant targets are required")
        if (lane == "native") != (mode == "sidecar"):
            raise PublicationError(f"{package_id}: variant lane and mode do not match")
        if lane == "wasm" and profile != "isolated":
            raise PublicationError(f"{package_id}: Wasm variants require the isolated profile")
        for target in variant_targets:
            if target not in targets:
                raise PublicationError(f"{package_id}: variant references an unknown target")
            if lane == "native" and operating_system_for_target(targets[target]["triple"]) not in entry[
                "environmentRequirements"
            ]["supportedOperatingSystems"]:
                raise PublicationError(
                    f"{package_id}: environment requirements exclude a target operating system"
                )
            key = (lane, profile, mode, target)
            if key in seen_variants:
                raise PublicationError(f"{package_id}: duplicate artifact variant")
            seen_variants.add(key)
            if lane == "native":
                native_targets.add(target)
            else:
                portable_wasm = True
    if native_targets and portable_wasm:
        raise PublicationError(
            f"{package_id}: native and portable Wasm variants overlap compatible targets"
        )


def validate_catalog(catalog: dict, expected_package_ids: set[str] | None = None) -> None:
    if catalog.get("schema") != CATALOG_SCHEMA:
        raise PublicationError("unsupported plugin publication catalog schema")
    if not isinstance(catalog.get("repository"), str) or not catalog["repository"].startswith("https://"):
        raise PublicationError("publication repository must be an HTTPS URL")
    for field in ("engineCompatibility", "protocolCompatibility", "contractCompatibility", "abiCompatibility"):
        if not isinstance(catalog.get(field), str) or not catalog[field].strip():
            raise PublicationError(f"publication catalog {field} is required")
    targets_by_triple = {}
    for target in catalog.get("targets", []):
        if not isinstance(target, dict):
            raise PublicationError("publication target declaration is invalid")
        triple = target.get("triple")
        runner = target.get("runner")
        suffix = target.get("executableSuffix")
        if not all(isinstance(value, str) and value.strip() for value in (triple, runner)):
            raise PublicationError("publication target requires triple and runner")
        if suffix not in {"", ".exe"} or triple in targets_by_triple:
            raise PublicationError("publication target suffix or identity is invalid")
        targets_by_triple[triple] = target
    if not targets_by_triple:
        raise PublicationError("publication catalog must declare build targets")
    seen: set[str] = set()
    operators: dict[str, str] = {}
    for entry in catalog["packages"]:
        validate_package(entry, targets_by_triple)
        identity = f"{entry['packageId']}@{entry['version']}"
        if identity in seen:
            raise PublicationError(f"duplicate package identity: {identity}")
        seen.add(identity)
        package_id = entry["packageId"]
        for kind in entry["operators"]:
            normalized_kind = kind.casefold()
            prior_package = operators.get(normalized_kind)
            if prior_package is not None and prior_package != package_id:
                raise PublicationError(f"duplicate operator kind: {kind}")
            if prior_package == package_id:
                raise PublicationError(f"duplicate operator kind in package: {kind}")
            operators[normalized_kind] = package_id
    package_ids = {entry["packageId"] for entry in catalog["packages"]}
    if expected_package_ids is not None and package_ids != expected_package_ids:
        missing = sorted(expected_package_ids - package_ids)
        unexpected = sorted(package_ids - expected_package_ids)
        details = []
        if missing:
            details.append(f"missing {', '.join(missing)}")
        if unexpected:
            details.append(f"unexpected {', '.join(unexpected)}")
        raise PublicationError(
            "publication catalog does not match the official first-party connector inventory: "
            + "; ".join(details)
        )
    for entry in catalog["packages"]:
        for dependency in entry["dependencies"]:
            if dependency["packageId"] not in package_ids:
                raise PublicationError(
                    f"{entry['packageId']}: dependency is absent from the publication catalog"
                )


def validate_provider_package_versions(catalog: dict, root: Path = REPOSITORY_ROOT) -> None:
    """Keep official catalog identities aligned with the provider Cargo manifests."""
    try:
        workspace_manifest = tomllib.loads((root / "Cargo.toml").read_text(encoding="utf-8"))
        workspace_version = workspace_manifest["workspace"]["package"]["version"]
    except (OSError, KeyError, tomllib.TOMLDecodeError) as error:
        raise PublicationError("workspace package version cannot be read") from error

    for entry in catalog["packages"]:
        connector_id = entry["packageId"].removeprefix("flektor-")
        manifest_path = root / "connectors" / connector_id / "provider" / "Cargo.toml"
        try:
            package = tomllib.loads(manifest_path.read_text(encoding="utf-8"))["package"]
        except (OSError, KeyError, tomllib.TOMLDecodeError) as error:
            raise PublicationError(
                f"{entry['packageId']}: provider Cargo manifest cannot be read"
            ) from error
        manifest_version = package.get("version")
        if isinstance(manifest_version, dict) and manifest_version.get("workspace") is True:
            manifest_version = workspace_version
        if package.get("name") != entry["cargoPackage"]:
            raise PublicationError(
                f"{entry['packageId']}: provider Cargo package does not match the catalog"
            )
        if entry["version"] != manifest_version:
            raise PublicationError(
                f"{entry['packageId']}: catalog version does not match provider Cargo package version"
            )


def validate_release_roots(path: Path = FIRST_PARTY_ROOTS) -> None:
    document = json.loads(path.read_text(encoding="utf-8"))
    roots = document.get("roots")
    if not isinstance(roots, list) or not roots:
        raise PublicationError("first-party trust roots must declare at least one root")
    seen_ids: set[str] = set()
    roots_by_id: dict[str, dict[str, Any]] = {}
    for root in roots:
        if not isinstance(root, dict):
            raise PublicationError("first-party trust root must be an object")
        root_id = root.get("id")
        if not isinstance(root_id, str) or not root_id.strip():
            raise PublicationError("first-party trust root id is required")
        if root_id.casefold().startswith("test-only"):
            raise PublicationError("release publication cannot use a test-only first-party root")
        if root_id in seen_ids:
            raise PublicationError(f"duplicate first-party trust root id: {root_id}")
        seen_ids.add(root_id)
        public_key = decode_ed25519_public_key(root.get("publicKey"), f"{root_id}: trust root")
        status = root.get("status", "active")
        if status not in {"active", "revoked"}:
            raise PublicationError(f"{root_id}: trust root status is invalid")
        expiry = parse_key_expiry(root.get("notAfter"), f"{root_id}: trust root")
        roots_by_id[root_id] = {
            "publicKey": public_key,
            "status": status,
            "notAfter": expiry,
        }

    active_roots = sum(
        root["status"] == "active"
        and (root["notAfter"] is None or root["notAfter"] > datetime.now(timezone.utc))
        for root in roots_by_id.values()
    )
    release_keys = document.get("releaseKeys", [])
    if not isinstance(release_keys, list):
        raise PublicationError("first-party release keys must be a list")
    active_release_keys = 0
    for release_key in release_keys:
        if not isinstance(release_key, dict):
            raise PublicationError("first-party release key must be an object")
        key_id = release_key.get("id")
        root_id = release_key.get("rootId")
        signature = release_key.get("signature")
        if not isinstance(key_id, str) or not key_id.strip() or any(character in key_id for character in "\r\n"):
            raise PublicationError("first-party release key ID is invalid")
        if key_id in seen_ids:
            raise PublicationError(f"duplicate first-party trust key ID: {key_id}")
        seen_ids.add(key_id)
        if key_id.casefold().startswith("test-only"):
            raise PublicationError("release publication cannot use a test-only first-party release key")
        if not isinstance(root_id, str) or root_id not in roots_by_id:
            raise PublicationError(f"{key_id}: release key references an unknown trust root")
        if not isinstance(signature, str):
            raise PublicationError(f"{key_id}: release key certificate signature is invalid")
        try:
            signature_bytes = base64.b64decode(signature, validate=True)
        except (ValueError, TypeError) as error:
            raise PublicationError(f"{key_id}: release key certificate signature is invalid") from error
        if len(signature_bytes) != 64:
            raise PublicationError(f"{key_id}: release key certificate signature must contain 64 bytes")
        public_key = decode_ed25519_public_key(release_key.get("publicKey"), f"{key_id}: release key")
        expiry = parse_key_expiry(release_key.get("notAfter"), f"{key_id}: release key")
        if expiry is None:
            raise PublicationError(f"{key_id}: release key certificate requires an expiry")
        status = release_key.get("status", "active")
        if status not in {"active", "revoked"}:
            raise PublicationError(f"{key_id}: release key status is invalid")
        issuer = roots_by_id[root_id]
        payload = release_key_certificate_payload(root_id, key_id, public_key, expiry)
        verify_release_key_certificate(issuer["publicKey"], payload, signature_bytes, key_id)
        issuer_active = issuer["status"] == "active" and (
            issuer["notAfter"] is None or issuer["notAfter"] > datetime.now(timezone.utc)
        )
        key_active = status == "active" and (expiry is None or expiry > datetime.now(timezone.utc))
        active_release_keys += issuer_active and key_active

    if active_roots == 0:
        raise PublicationError("release publication requires an active first-party trust root")
    if not active_release_keys:
        raise PublicationError("release publication requires an active root-certified release key")


def decode_ed25519_public_key(value: Any, label: str) -> bytes:
    try:
        public_key = base64.b64decode(value, validate=True)
    except (ValueError, TypeError) as error:
        raise PublicationError(f"{label} public key must be base64") from error
    if len(public_key) != 32:
        raise PublicationError(f"{label} Ed25519 public key must contain 32 bytes")
    return public_key


def parse_key_expiry(value: Any, label: str) -> datetime | None:
    if value is None:
        return None
    if not isinstance(value, str) or not value.endswith("Z"):
        raise PublicationError(f"{label} expiry must be a UTC timestamp ending in Z")
    try:
        parsed = datetime.fromisoformat(value[:-1] + "+00:00")
    except ValueError as error:
        raise PublicationError(f"{label} expiry is invalid") from error
    if parsed.microsecond:
        raise PublicationError(f"{label} expiry must have whole-second precision")
    return parsed


def release_key_certificate_payload(
    root_id: str,
    key_id: str,
    public_key: bytes,
    expiry: datetime,
) -> bytes:
    expiry_text = expiry.strftime("%Y-%m-%dT%H:%M:%SZ")
    encoded_key = base64.b64encode(public_key).decode("ascii")
    return f"flektor.plugin-release-key/v1\n{root_id}\n{key_id}\n{encoded_key}\n{expiry_text}".encode(
        "utf-8"
    )


def verify_release_key_certificate(
    root_public_key: bytes,
    payload: bytes,
    signature: bytes,
    key_id: str,
) -> None:
    if not verify_ed25519(root_public_key, payload, signature):
        raise PublicationError(f"{key_id}: release key certificate does not match its trust root")


def verify_ed25519(public_key: bytes, payload: bytes, signature: bytes) -> bool:
    der_prefix = bytes.fromhex("302a300506032b6570032100")
    pem_body = base64.encodebytes(der_prefix + public_key).decode("ascii")
    public_key_pem = f"-----BEGIN PUBLIC KEY-----\n{pem_body}-----END PUBLIC KEY-----\n"
    with tempfile.TemporaryDirectory(prefix="flektor-release-key-") as temporary_directory:
        temporary = Path(temporary_directory)
        public_key_path = temporary / "root.pem"
        payload_path = temporary / "payload"
        signature_path = temporary / "signature"
        public_key_path.write_text(public_key_pem, encoding="ascii")
        payload_path.write_bytes(payload)
        signature_path.write_bytes(signature)
        try:
            result = subprocess.run(
                [
                    "openssl",
                    "pkeyutl",
                    "-verify",
                    "-pubin",
                    "-inkey",
                    str(public_key_path),
                    "-rawin",
                    "-in",
                    str(payload_path),
                    "-sigfile",
                    str(signature_path),
                ],
                capture_output=True,
                check=False,
            )
        except FileNotFoundError as error:
            raise PublicationError("OpenSSL is required to verify a signature") from error
    return result.returncode == 0


def sha256_file(path: Path) -> str:
    hasher = hashlib.sha256()
    with path.open("rb") as source:
        for chunk in iter(lambda: source.read(1024 * 1024), b""):
            hasher.update(chunk)
    digest = hasher.hexdigest()
    return f"sha256:{digest}"


def canonical_json(value: Any) -> bytes:
    return json.dumps(
        value,
        ensure_ascii=False,
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    ).encode("utf-8")


def descriptor_digest(descriptors: list[dict]) -> str:
    ordered = sorted(
        descriptors,
        key=lambda descriptor: (
            next(
                (
                    descriptor[key]
                    for key in ("kind", "name", "id")
                    if isinstance(descriptor.get(key), str)
                ),
                "",
            ),
            canonical_json(descriptor),
        ),
    )
    return f"sha256:{hashlib.sha256(canonical_json(ordered)).hexdigest()}"


def permissions_digest(permissions: dict) -> str:
    fields = (
        "network",
        "filesystemRead",
        "filesystemWrite",
        "environment",
        "secrets",
    )
    normalized = {}
    for field in fields[:4]:
        values = permissions.get(field)
        if not isinstance(values, list) or any(not isinstance(value, str) for value in values):
            raise PublicationError(f"plugin permissions field {field} is invalid")
        cleaned = [value.strip() for value in values]
        if any(not value for value in cleaned):
            raise PublicationError(f"plugin permissions field {field} contains an empty value")
        normalized[field] = sorted(set(cleaned))
    if "*" in normalized["environment"]:
        raise PublicationError("plugin environment permissions require an explicit allowlist")
    subprocess_permission = permissions.get("subprocess")
    if not isinstance(subprocess_permission, bool):
        raise PublicationError("plugin subprocess permission must be a boolean")
    normalized["subprocess"] = subprocess_permission
    values = permissions.get("secrets")
    if not isinstance(values, list) or any(not isinstance(value, str) for value in values):
        raise PublicationError("plugin permissions field secrets is invalid")
    cleaned = [value.strip() for value in values]
    if any(not value for value in cleaned):
        raise PublicationError("plugin permissions field secrets contains an empty value")
    normalized["secrets"] = sorted(set(cleaned))
    encoded = json.dumps(normalized, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    return f"sha256:{hashlib.sha256(encoded.encode('utf-8')).hexdigest()}"


def validate_https_url(value: str, field: str) -> None:
    parsed = urlparse(value)
    if (
        parsed.scheme != "https"
        or not parsed.hostname
        or parsed.username is not None
        or parsed.password is not None
        or parsed.fragment
    ):
        raise PublicationError(f"{field} must be HTTPS without credentials or fragments")


def package_manifest(archive: Path) -> tuple[dict, int, dict[str, str]]:
    try:
        source = archive.open("rb")
        try:
            decompressor = subprocess.Popen(
                ["zstd", "--quiet", "--decompress", "--stdout"],
                stdin=source,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            )
        finally:
            source.close()
    except OSError as error:
        raise PublicationError("zstd is required to inspect plugin package archives") from error
    manifest_bytes = None
    unpacked_size = 0
    file_digests: dict[str, str] = {}
    try:
        with tarfile.open(fileobj=decompressor.stdout, mode="r|") as package:
            for member in package:
                if not member.isfile():
                    raise PublicationError("plugin archive contains a non-regular entry")
                path = PurePosixPath(member.name)
                if path.is_absolute() or ".." in path.parts or "\\" in member.name:
                    raise PublicationError("plugin archive contains an unsafe path")
                if member.name in file_digests or (member.name == "manifest.json" and manifest_bytes is not None):
                    raise PublicationError("plugin archive contains a duplicate path")
                unpacked_size += member.size
                if unpacked_size > MAX_UNPACKED_BYTES:
                    raise PublicationError("plugin archive exceeds its unpacked size limit")
                content = package.extractfile(member)
                if content is None:
                    raise PublicationError("plugin archive file cannot be read")
                if member.name == "manifest.json":
                    manifest_bytes = content.read(member.size + 1)
                    if len(manifest_bytes) != member.size:
                        raise PublicationError("plugin archive manifest size is inconsistent")
                else:
                    hasher = hashlib.sha256()
                    remaining = member.size
                    while remaining:
                        chunk = content.read(min(1024 * 1024, remaining))
                        if not chunk:
                            raise PublicationError("plugin archive file size is inconsistent")
                        hasher.update(chunk)
                        remaining -= len(chunk)
                    file_digests[member.name] = f"sha256:{hasher.hexdigest()}"
                if len(file_digests) > 256:
                    raise PublicationError("plugin archive exceeds its file count limit")
        return_code = decompressor.wait()
        stderr = decompressor.stderr.read()
    except PublicationError:
        decompressor.kill()
        decompressor.wait()
        raise
    except (OSError, tarfile.TarError) as error:
        decompressor.kill()
        decompressor.wait()
        raise PublicationError("plugin package archive is not a valid tar.zst") from error
    finally:
        if decompressor.stdout is not None:
            decompressor.stdout.close()
        if decompressor.stderr is not None:
            decompressor.stderr.close()
    if return_code != 0:
        raise PublicationError(f"zstd could not decode plugin archive ({return_code})")
    if manifest_bytes is None:
        raise PublicationError("plugin archive is missing manifest.json")
    try:
        manifest = json.loads(manifest_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as error:
        raise PublicationError("plugin archive manifest is invalid JSON") from error
    if not isinstance(manifest, dict) or manifest.get("schema") != "flektor.plugin-package/v1":
        raise PublicationError("plugin archive manifest schema is unsupported")
    if not isinstance(manifest.get("operators"), list) or not all(
        isinstance(operator, dict) for operator in manifest["operators"]
    ):
        raise PublicationError("plugin archive operator descriptors are invalid")
    if manifest.get("files") != file_digests:
        raise PublicationError("plugin archive file hashes do not match its manifest")
    return manifest, unpacked_size, file_digests


def expanded_variants(catalog: dict, entry: dict) -> list[dict]:
    targets = {target["triple"]: target for target in catalog["targets"]}
    variants = []
    for variant in entry["variants"]:
        for target in variant["targets"]:
            target_spec = targets[target]
            target_name = target if variant["lane"] == "native" else "wasm"
            executable = entry.get("componentPath", "component.wasm") if variant["lane"] == "wasm" else (
                f"bin/{entry['binaryName']}{target_spec['executableSuffix']}"
            )
            variants.append(
                {
                    "lane": variant["lane"],
                    "profile": variant["profile"],
                    "mode": variant["mode"],
                    "targetTriple": target if variant["lane"] == "native" else None,
                    "targetName": target_name,
                    "runner": target_spec["runner"],
                    "executablePath": executable,
                    "mirrors": variant.get("mirrors", []),
                }
            )
    return variants


def sidecar_package_metadata(metadata_path: Path, entry: dict) -> tuple[dict, list[dict]]:
    try:
        document = json.loads(metadata_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise PublicationError(f"{metadata_path.name}: sidecar package metadata is unavailable") from error
    manifest = document.get("manifest") if isinstance(document, dict) else None
    operators = document.get("operators") if isinstance(document, dict) else None
    if not isinstance(manifest, dict) or not isinstance(operators, list):
        raise PublicationError("sidecar package metadata is incomplete")
    identity = manifest.get("identity")
    if (
        not isinstance(identity, dict)
        or identity.get("packageId") != entry["packageId"]
        or identity.get("packageVersion") != entry["version"]
        or manifest.get("namespace") != entry["namespace"]
    ):
        raise PublicationError("sidecar package identity does not match the catalog")
    if sorted(manifest.get("permissions", [])) != sorted(entry["requiredPermissions"]):
        raise PublicationError("sidecar package permissions do not match the catalog")
    operator_kinds = sorted(operator.get("kind") for operator in operators if isinstance(operator, dict))
    if operator_kinds != sorted(entry["operators"]):
        raise PublicationError("sidecar operator descriptors do not match the catalog")
    if manifest.get("operatorDescriptorsDigest") != descriptor_digest(operators):
        raise PublicationError("sidecar descriptor digest does not match its descriptors")
    capabilities = manifest.get("capabilities")
    if not isinstance(capabilities, list) or any(not isinstance(value, str) or not value for value in capabilities):
        raise PublicationError("sidecar package capabilities are invalid")
    return manifest, operators


def compress_tar(tar_bytes: bytes) -> bytes:
    try:
        result = subprocess.run(
            ["zstd", "--quiet", "--compress", "--stdout", "--threads=1", "-19"],
            input=tar_bytes,
            check=True,
            capture_output=True,
        )
    except (OSError, subprocess.CalledProcessError) as error:
        raise PublicationError("zstd could not create a plugin package archive") from error
    return result.stdout


def create_archives(
    catalog: dict,
    builds_dir: Path,
    archives_dir: Path,
    *,
    source_revision: str,
) -> list[Path]:
    archives_dir.mkdir(parents=True, exist_ok=True)
    created = []
    for entry in catalog["packages"]:
        for variant in expanded_variants(catalog, entry):
            if variant["lane"] != "native":
                raise PublicationError("Wasm package builds must be provided as verified archives")
            build_root = builds_dir / entry["packageId"] / variant["targetName"]
            binary_path = build_root / "binary"
            metadata_path = build_root / "package-metadata.json"
            if not binary_path.is_file() or binary_path.stat().st_size == 0:
                raise PublicationError(
                    f"{entry['packageId']}@{entry['version']} is missing target build {variant['targetName']}"
                )
            if entry["type"] == "runner":
                sidecar_manifest = {"capabilities": []}
                operators = []
            else:
                sidecar_manifest, operators = sidecar_package_metadata(metadata_path, entry)
            permissions_hash = permissions_digest(entry["permissions"])
            executable_hash = sha256_file(binary_path)
            package_manifest_document = {
                "schema": "flektor.plugin-package/v1",
                "packageId": entry["packageId"],
                "version": entry["version"],
                "targetTriple": variant["targetTriple"],
                "lane": variant["lane"],
                "executionProfile": variant["profile"],
                "executable": variant["executablePath"],
                "engineCompatibility": catalog["engineCompatibility"],
                "protocolCompatibility": catalog["protocolCompatibility"],
                "permissions": entry["permissions"],
                "capabilities": sorted(set(sidecar_manifest["capabilities"])),
                "operators": operators,
                "environmentRequirements": entry["environmentRequirements"],
                "files": {
                    variant["executablePath"]: executable_hash,
                    "LICENSE": sha256_file(REPOSITORY_ROOT / "LICENSE"),
                    "THIRD-PARTY-NOTICES.txt": sha256_file(
                        REPOSITORY_ROOT / "THIRD-PARTY-NOTICES.txt"
                    ),
                },
                "provenance": {
                    "sourceRevision": source_revision,
                    "repository": catalog["repository"],
                    "builder": catalog.get("builder", BUILDER),
                },
            }
            serialized_manifest = canonical_json(package_manifest_document)
            tar_bytes = io.BytesIO()
            package_files = {
                variant["executablePath"]: binary_path,
                "LICENSE": REPOSITORY_ROOT / "LICENSE",
                "THIRD-PARTY-NOTICES.txt": REPOSITORY_ROOT / "THIRD-PARTY-NOTICES.txt",
            }
            if len(package_files) != 3:
                raise PublicationError(f"{entry['packageId']}: package paths collide")
            with tarfile.open(fileobj=tar_bytes, mode="w", format=tarfile.USTAR_FORMAT) as package:
                manifest_info = tarfile.TarInfo("manifest.json")
                manifest_info.size = len(serialized_manifest)
                manifest_info.mode = 0o644
                manifest_info.mtime = 0
                manifest_info.uid = 0
                manifest_info.gid = 0
                manifest_info.uname = ""
                manifest_info.gname = ""
                package.addfile(manifest_info, io.BytesIO(serialized_manifest))
                for relative_path, source_path in sorted(package_files.items()):
                    file_info = tarfile.TarInfo(relative_path)
                    file_info.size = source_path.stat().st_size
                    file_info.mode = 0o755 if relative_path == variant["executablePath"] else 0o644
                    file_info.mtime = 0
                    file_info.uid = 0
                    file_info.gid = 0
                    file_info.uname = ""
                    file_info.gname = ""
                    with source_path.open("rb") as source:
                        package.addfile(file_info, source)
            asset_name = f"{entry['packageId']}-{entry['version']}-{variant['targetName']}.tar.zst"
            archive_path = archives_dir / asset_name
            archive_path.write_bytes(compress_tar(tar_bytes.getvalue()))
            created.append(archive_path)
    return created


def artifact_for(
    entry: dict,
    variant: dict,
    archives_dir: Path,
    base_url: str,
    *,
    source_revision: str,
    catalog: dict,
) -> tuple[dict, str, str]:
    asset_name = f"{entry['packageId']}-{entry['version']}-{variant['targetName']}.tar.zst"
    archive = archives_dir / asset_name
    if not archive.is_file():
        raise PublicationError(f"{asset_name}: required package asset is missing")
    if archive.stat().st_size > MAX_ARCHIVE_BYTES:
        raise PublicationError(f"{asset_name}: compressed archive exceeds the installer limit")
    manifest, unpacked_size, file_digests = package_manifest(archive)
    if (
        manifest.get("packageId") != entry["packageId"]
        or manifest.get("version") != entry["version"]
        or manifest.get("lane") != variant["lane"]
        or manifest.get("targetTriple") != (variant["targetTriple"] or "")
        or manifest.get("executionProfile") != variant["profile"]
        or manifest.get("executable") != variant["executablePath"]
    ):
        raise PublicationError(f"{asset_name}: manifest variant does not match the catalog")
    expected_provenance = {
        "sourceRevision": source_revision,
        "repository": catalog["repository"],
        "builder": catalog.get("builder", BUILDER),
    }
    if manifest.get("provenance") != expected_provenance:
        raise PublicationError(f"{asset_name}: package provenance does not match the release")
    if manifest.get("permissions") != entry["permissions"]:
        raise PublicationError(f"{asset_name}: package permissions do not match the catalog")
    if manifest.get("environmentRequirements") != entry["environmentRequirements"]:
        raise PublicationError(f"{asset_name}: package environment requirements do not match the catalog")
    manifest_kinds = sorted(operator.get("kind") for operator in manifest["operators"])
    if manifest_kinds != sorted(entry["operators"]):
        raise PublicationError(f"{asset_name}: manifest operators do not match the catalog")
    capabilities = manifest.get("capabilities")
    if not isinstance(capabilities, list) or any(not isinstance(value, str) for value in capabilities):
        raise PublicationError(f"{asset_name}: manifest capabilities are invalid")
    executable_sha256 = file_digests.get(variant["executablePath"])
    if executable_sha256 is None:
        raise PublicationError(f"{asset_name}: executable file is absent from the archive")
    for license_file in ("LICENSE", "THIRD-PARTY-NOTICES.txt"):
        if file_digests.get(license_file) != sha256_file(REPOSITORY_ROOT / license_file):
            raise PublicationError(f"{asset_name}: distributed license file is missing or changed")
    download_url = f"{base_url.rstrip('/')}/{asset_name}"
    validate_https_url(download_url, "artifact download URL")
    mirror_urls = variant.get("mirrors", [])
    if not isinstance(mirror_urls, list) or any(not isinstance(url, str) for url in mirror_urls):
        raise PublicationError(f"{asset_name}: mirror URL list is invalid")
    if len(mirror_urls) != len(set(mirror_urls)):
        raise PublicationError(f"{asset_name}: mirror URLs contain duplicates")
    for mirror in mirror_urls:
        validate_https_url(mirror, "artifact mirror URL")
        if mirror == download_url:
            raise PublicationError(f"{asset_name}: mirror duplicates the primary URL")
    artifact = {
        "lane": variant["lane"],
        "profile": variant["profile"],
        "mode": variant["mode"],
        "targetTriple": variant["targetTriple"],
        "executablePath": variant["executablePath"],
        "executableSha256": executable_sha256,
        "assetName": asset_name,
        "downloadUrl": download_url,
        "mirrorUrls": mirror_urls,
        "sha256": sha256_file(archive),
        "compressedSize": archive.stat().st_size,
        "unpackedSize": unpacked_size,
        "capabilities": sorted(set(capabilities)),
        "permissions": manifest["permissions"],
        "operatorDescriptorsDigest": descriptor_digest(manifest["operators"]),
    }
    return artifact, artifact["operatorDescriptorsDigest"], permissions_digest(manifest["permissions"])


def build_index(
    catalog: dict,
    *,
    release: str,
    source_revision: str,
    archives_dir: Path | None,
    base_url: str,
    generated_at: datetime,
    registry: str = "official",
    sequence: int = 1,
    revoked_roots: list[str] | None = None,
    next_roots: list[str] | None = None,
) -> dict:
    if sequence <= 0 or sequence > MAX_SEQUENCE:
        raise PublicationError("plugin index sequence is outside the supported range")
    if archives_dir is None:
        raise PublicationError("an archive directory is required to build an index")
    validate_https_url(base_url, "artifact base URL")
    expected_assets = {
        f"{entry['packageId']}-{entry['version']}-{variant['targetName']}.tar.zst"
        for entry in catalog["packages"]
        for variant in expanded_variants(catalog, entry)
    }
    actual_assets = {path.name for path in archives_dir.glob("*.tar.zst")}
    unexpected_assets = actual_assets - expected_assets
    if unexpected_assets:
        raise PublicationError(
            "archive directory contains undeclared package assets: "
            + ", ".join(sorted(unexpected_assets))
        )
    packages = []
    for entry in catalog["packages"]:
        variants = expanded_variants(catalog, entry)
        artifacts = []
        descriptors_digest = None
        permissions_hash = permissions_digest(entry["permissions"])
        for variant in variants:
            artifact, variant_descriptor_digest, variant_permissions_hash = artifact_for(
                entry,
                variant,
                archives_dir,
                base_url,
                source_revision=source_revision,
                catalog=catalog,
            )
            if descriptors_digest is None:
                descriptors_digest = variant_descriptor_digest
            elif descriptors_digest != variant_descriptor_digest:
                raise PublicationError(f"{entry['packageId']}: target descriptors differ across variants")
            if permissions_hash != variant_permissions_hash:
                raise PublicationError(f"{entry['packageId']}: target permissions differ from the catalog")
            artifacts.append(artifact)
        if not artifacts or descriptors_digest is None:
            raise PublicationError(f"{entry['packageId']}: no verified artifact variants were produced")
        packages.append(
            {
                "packageId": entry["packageId"],
                "namespace": entry["namespace"],
                "version": entry["version"],
                "metadata": {
                    "packageType": entry["type"],
                    "license": entry["license"],
                    "provenance": {
                        "sourceRevision": source_revision,
                        "repository": catalog["repository"],
                        "builder": catalog.get("builder", BUILDER),
                    },
                    "contractCompatibility": catalog["contractCompatibility"],
                    "abiCompatibility": catalog["abiCompatibility"],
                    "dependencies": entry["dependencies"],
                    **(
                        {"adapterDescriptor": normalize_adapter_descriptor(entry["adapterDescriptor"])}
                        if entry["type"] == "adapter"
                        else {}
                    ),
                },
                "engineCompatibility": catalog["engineCompatibility"],
                "protocolCompatibility": catalog["protocolCompatibility"],
                "artifacts": artifacts,
                "permissionsHash": permissions_hash,
                "operatorDescriptorsDigest": descriptors_digest,
                "operatorKinds": entry["operators"],
            }
        )
    return {
        "schema": "flektor.plugin-index/v1",
        "registry": registry,
        "sequence": sequence,
        "generatedAt": generated_at.replace(microsecond=0).isoformat().replace("+00:00", "Z"),
        "expiresAt": (generated_at + timedelta(days=30))
        .replace(microsecond=0)
        .isoformat()
        .replace("+00:00", "Z"),
        "release": release,
        "sourceRevision": source_revision,
        "revokedRoots": revoked_roots or [],
        "nextRoots": next_roots or [],
        "packages": packages,
    }


def select_updated_packages(catalog: dict, previous: dict, updated: set[str]) -> dict:
    """Limit a catalog to the updated packages, and prove that no other package changed."""
    declared = {entry["packageId"] for entry in catalog["packages"]}
    if unknown := sorted(updated - declared):
        raise PublicationError(f"updated packages are absent from the catalog: {', '.join(unknown)}")
    published = previous.get("packages")
    if not isinstance(published, list) or not all(isinstance(entry, dict) for entry in published):
        raise PublicationError("previous plugin index has no package list")
    identities = {(entry.get("packageId"), entry.get("version")) for entry in published}
    for entry in catalog["packages"]:
        identity = (entry["packageId"], entry["version"])
        name = f"{identity[0]}@{identity[1]}"
        if entry["packageId"] in updated and identity in identities:
            raise PublicationError(f"{name}: this version is already published and cannot change")
        if entry["packageId"] not in updated and identity not in identities:
            raise PublicationError(f"{name}: this version is not published and was not selected")
    return {**catalog, "packages": [e for e in catalog["packages"] if e["packageId"] in updated]}


def carry_published_packages(index: dict, previous: dict) -> dict:
    """Put every earlier package version, unchanged, before the new ones."""
    renewed = {(entry["packageId"], entry["version"]) for entry in index["packages"]}
    earlier = [
        entry for entry in previous.get("packages", []) if (entry["packageId"], entry["version"]) not in renewed
    ]
    packages = [*earlier, *index["packages"]]
    assets = [artifact["assetName"] for entry in packages for artifact in entry["artifacts"]]
    if len(assets) != len(set(assets)):
        raise PublicationError("updated package reuses the asset name of a published package")
    return {**index, "packages": packages}


def write_publication(
    catalog: dict,
    index: dict,
    output: Path,
    *,
    source_revision: str,
    release: str,
    previous_index_sha256: str | None = None,
) -> None:
    output.mkdir(parents=True, exist_ok=True)
    catalog_path = output / "catalog.json"
    index_path = output / "index.json"
    provenance_path = output / "provenance.json"
    checksums_path = output / "checksums.json"
    catalog_path.write_text(json.dumps(catalog, indent=2) + "\n", encoding="utf-8")
    index_path.write_text(json.dumps(index, indent=2) + "\n", encoding="utf-8")
    provenance = {
        "schema": "flektor.plugin-publication-provenance/v1",
        "builder": catalog.get("builder", BUILDER),
        "repository": catalog.get("repository"),
        "release": release,
        "sourceRevision": source_revision,
        "previousIndexSha256": previous_index_sha256,
        "packages": [
            {
                "packageId": entry["packageId"],
                "version": entry["version"],
                "namespace": entry["namespace"],
                "operators": entry["operators"],
                "type": entry["type"],
                "license": entry["license"],
                "dependencies": entry["dependencies"],
                "variants": expanded_variants(catalog, entry),
            }
            for entry in catalog["packages"]
        ],
    }
    provenance_path.write_text(json.dumps(provenance, indent=2) + "\n", encoding="utf-8")
    checksums = {
        path.name: sha256_file(path)
        for path in (catalog_path, index_path, provenance_path)
    }
    checksums_path.write_text(json.dumps(checksums, indent=2) + "\n", encoding="utf-8")


def default_asset_base_url(catalog: dict, release: str) -> str:
    return f"{catalog['repository'].rstrip('/')}/releases/download/{release}"


def parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--catalog", type=Path, default=DEFAULT_CATALOG)
    parser.add_argument("--output", type=Path)
    parser.add_argument("--archives-dir", type=Path)
    parser.add_argument("--builds-dir", type=Path)
    parser.add_argument("--previous-index", type=Path)
    parser.add_argument(
        "--update-package",
        action="append",
        default=[],
        metavar="PACKAGE_ID",
        help="publish only this package and keep every record of --previous-index; repeatable",
    )
    parser.add_argument("--release", default="1.0.0-local")
    parser.add_argument("--source-revision", default="local")
    parser.add_argument(
        "--base-url",
        help="HTTPS package asset directory (defaults to the selected GitHub Release)",
    )
    parser.add_argument("--registry", default="official")
    parser.add_argument("--revoke-root", action="append", default=[])
    parser.add_argument("--next-root", action="append", default=[])
    parser.add_argument("--for-release", action="store_true")
    parser.add_argument("--check", action="store_true")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(sys.argv[1:] if argv is None else argv)
    if args.for_release and args.registry != "official":
        raise PublicationError("release index registry identity must be official")
    catalog = load_catalog(args.catalog)
    expected_package_ids = None
    official_catalog = args.catalog.resolve() == DEFAULT_CATALOG.resolve()
    if official_catalog or args.for_release:
        expected_package_ids = official_package_ids()
    validate_catalog(catalog, expected_package_ids=expected_package_ids)
    if official_catalog or args.for_release:
        validate_provider_package_versions(catalog)
    if args.for_release:
        validate_release_roots()
    if args.check and args.output is None:
        print(f"plugin publication catalog is valid ({len(catalog['packages'])} packages)")
        return 0
    if args.output is None:
        raise PublicationError("--output is required unless --check is set")
    if not args.source_revision.strip():
        raise PublicationError("source revision is required")
    if args.update_package and args.previous_index is None:
        raise PublicationError("--update-package requires --previous-index")
    published_catalog = catalog
    previous: dict = {}
    previous_index_sha256 = None
    base_url = args.base_url or default_asset_base_url(catalog, args.release)
    sequence = 1
    previous_revoked_roots: list[str] = []
    previous_next_roots: list[str] = []
    if args.previous_index is not None:
        try:
            previous = json.loads(args.previous_index.read_text(encoding="utf-8"))
        except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
            raise PublicationError("previous plugin index cannot be read as JSON") from error
        if not isinstance(previous, dict):
            raise PublicationError("previous plugin index must be a JSON object")
        if previous.get("schema") != "flektor.plugin-index/v1" or previous.get("registry") != args.registry:
            raise PublicationError("previous plugin index is invalid or belongs to another registry")
        previous_sequence = previous.get("sequence")
        if (
            not isinstance(previous_sequence, int)
            or isinstance(previous_sequence, bool)
            or previous_sequence <= 0
            or previous_sequence >= MAX_SEQUENCE
        ):
            raise PublicationError("previous plugin index has an invalid sequence")
        sequence = previous_sequence + 1
        previous_revoked_roots = previous.get("revokedRoots", [])
        previous_next_roots = previous.get("nextRoots", [])
        if any(
            not isinstance(values, list)
            or any(not isinstance(value, str) or not value.strip() for value in values)
            for values in (previous_revoked_roots, previous_next_roots)
        ):
            raise PublicationError("previous plugin index root state is invalid")
        previous_index_sha256 = sha256_file(args.previous_index)
    if args.update_package:
        published_catalog = select_updated_packages(catalog, previous, set(args.update_package))
    if args.builds_dir is not None:
        if args.archives_dir is None:
            raise PublicationError("--archives-dir is required with --builds-dir")
        create_archives(
            published_catalog,
            args.builds_dir,
            args.archives_dir,
            source_revision=args.source_revision,
        )
    generated_at = datetime.now(timezone.utc)
    index = build_index(
        published_catalog,
        release=args.release,
        source_revision=args.source_revision,
        archives_dir=args.archives_dir,
        base_url=base_url,
        generated_at=generated_at,
        registry=args.registry,
        sequence=sequence,
        revoked_roots=list(dict.fromkeys([*previous_revoked_roots, *args.revoke_root])),
        next_roots=list(dict.fromkeys([*previous_next_roots, *args.next_root])),
    )
    if previous:
        index = carry_published_packages(index, previous)
    write_publication(
        published_catalog,
        index,
        args.output,
        source_revision=args.source_revision,
        release=args.release,
        previous_index_sha256=previous_index_sha256,
    )
    print(f"wrote plugin publication to {args.output}")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except PublicationError as error:
        print(f"plugin publication error: {error}", file=sys.stderr)
        raise SystemExit(1)
