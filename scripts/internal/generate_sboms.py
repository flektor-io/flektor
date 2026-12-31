#!/usr/bin/env python3
"""Generate validated CycloneDX documents for release artifacts."""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tarfile
import uuid
import zipfile
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from typing import Any, Iterable, Sequence
from urllib.parse import quote

from release_version_schema import ReleaseManifest

try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib


RUST_PUBLIC_PACKAGES = {
    "flektor-contracts": "engine/host-api/Cargo.toml",
    "flektor-plugin-sdk": "plugins/api/Cargo.toml",
    "flektor-core": "engine/core/Cargo.toml",
    "flektor-runtime": "engine/runtime/Cargo.toml",
    "flektor-host": "hosting/Cargo.toml",
    "flektor-sdk": "sdk/rust/Cargo.toml",
    "flektor-connector-http": "connectors/http/Cargo.toml",
    "flektor-connector-s3": "connectors/s3/Cargo.toml",
    "flektor-connector-decision-table": "connectors/decision-table/Cargo.toml",
    "flektor-infrastructure-identity-oidc": "infrastructure/identity/oidc/Cargo.toml",
    "flektor-connector-http-provider": "connectors/http/provider/Cargo.toml",
    "flektor-connector-s3-provider": "connectors/s3/provider/Cargo.toml",
    "flektor-cli": "apps/cli/Cargo.toml",
}


CLI_EXECUTABLES = frozenset({"flektorctl", "flektorctl.exe"})
# Every subject of a release SBOM is a first-party MIT artifact.
FIRST_PARTY_LICENSES = [{"license": {"id": "MIT"}}]
TYPESCRIPT_WORKSPACE = "sdk/typescript"
TYPESCRIPT_SDK_WORKSPACE = "packages/sdk"


class Ecosystem(str, Enum):
    RUST = "rust"
    TYPESCRIPT = "typescript"

    @property
    def lockfiles(self) -> tuple[str, ...]:
        return {
            Ecosystem.RUST: ("Cargo.lock",),
            Ecosystem.TYPESCRIPT: ("sdk/typescript/bun.lock",),
        }[self]


class SbomGeneratorKind(str, Enum):
    CARGO_CYCLONEDX = "cargo-cyclonedx"
    SYFT = "syft"


@dataclass(frozen=True, order=True)
class ComponentIdentity:
    name: str
    version: str
    group: str = ""

    @classmethod
    def from_component(cls, component: dict[str, Any]) -> ComponentIdentity | None:
        name = component.get("name")
        version = component.get("version")
        if not isinstance(name, str) or not isinstance(version, str):
            return None
        group = component.get("group", "")
        purl = component.get("purl", "")
        if not group and isinstance(purl, str) and purl.startswith("pkg:maven/"):
            coordinate = purl.removeprefix("pkg:maven/").split("@", 1)[0]
            if "/" in coordinate:
                group = coordinate.rsplit("/", 1)[0]
        return cls(cls.normalize(name), version, cls.normalize(group) if group else "")

    @staticmethod
    def normalize(value: str) -> str:
        return value.strip().casefold().replace("_", "-")

    def matches(self, other: ComponentIdentity) -> bool:
        return (
            self.name == other.name
            and self.version == other.version
            and (not self.group or self.group == other.group)
        )


@dataclass(frozen=True)
class ArtifactSbom:
    identifier: str
    artifact: Path
    ecosystem: Ecosystem
    generator: SbomGeneratorKind
    output: Path
    native_targets: tuple[str, ...] = ()
    cargo_manifest: Path | None = None
    additional_cargo_manifests: tuple[Path, ...] = ()
    cargo_target: str | None = None
    cargo_all_features: bool = False
    cargo_features: tuple[str, ...] = ()
    native_binary: bool = False
    include_lockfiles: bool = True

    @property
    def component_name(self) -> str:
        return {
            **{f"rust-{name}": name for name in RUST_PUBLIC_PACKAGES},
            "rust-flektor-sdk": "flektor-sdk",
            "npm-sdk": "@flektor-io/sdk",
        }.get(self.identifier, self.artifact.name)


@dataclass(frozen=True)
class SbomPlan:
    repository_root: Path
    artifact_root: Path
    output_root: Path
    sdk_version: str
    native_assets: tuple[dict[str, str], ...]
    artifacts: tuple[ArtifactSbom, ...]

    @classmethod
    def for_release(
        cls,
        repository_root: Path,
        artifact_root: Path,
        output_root: Path,
        allow_missing: bool = False,
    ) -> SbomPlan:
        support = json.loads((repository_root / "sdk/metadata/inventory/native-host-support.json").read_text(encoding="utf-8"))
        targets = tuple(
            {"triple": item["triple"], "library": item["library"]}
            for item in support["targets"]
            if item.get("release", True)
        )
        profiles = tuple(support["profiles"])
        artifact_profile = support["artifact"]["profile"]
        artifact_feature_set = support["artifact"]["featureSet"]
        version = support["sdkVersion"]
        artifacts: list[ArtifactSbom] = []

        for target in targets:
            identifier = target["triple"]
            path = artifact_root / "native" / f"flektor-native-host-{identifier}-{artifact_profile}.zip"
            if not allow_missing and not path.is_file():
                raise FileNotFoundError(f"release package is missing: {path.name}")
            artifacts.append(
                ArtifactSbom(
                    identifier=f"native-{identifier}-{artifact_profile}",
                    artifact=path,
                    ecosystem=Ecosystem.RUST,
                    generator=SbomGeneratorKind.CARGO_CYCLONEDX,
                    output=output_root / "sboms" / f"native-{identifier}-{artifact_profile}.cdx.json",
                    cargo_manifest=repository_root / "apps/loopback/Cargo.toml",
                    additional_cargo_manifests=(repository_root / "apps/process-launcher/Cargo.toml",),
                    cargo_target=identifier,
                    cargo_features=(artifact_feature_set,),
                    native_binary=True,
                )
            )

        for target in targets:
            triple = target["triple"]
            extension = "zip" if triple.endswith("-msvc") else "tar.gz"
            path = next(
                iter(sorted((artifact_root / "cli").glob(f"flektorctl-*-{triple}.{extension}"))),
                artifact_root / "cli" / f"flektorctl-{version}-{triple}.{extension}",
            )
            if not allow_missing and not path.is_file():
                raise FileNotFoundError(f"release CLI package is missing: {path.name}")
            artifacts.append(
                ArtifactSbom(
                    identifier=f"cli-{triple}",
                    artifact=path,
                    ecosystem=Ecosystem.RUST,
                    generator=SbomGeneratorKind.SYFT,
                    output=output_root / "sboms" / f"cli-{triple}.cdx.json",
                )
            )

        for package_name, manifest_relative in RUST_PUBLIC_PACKAGES.items():
            manifest = repository_root / manifest_relative
            if not manifest.is_file():
                raise FileNotFoundError(f"Rust owner package manifest is missing: {manifest}")
            package_version = ReleaseManifest.package_version(repository_root, manifest_relative, package_name)
            package = cls._one(
                (artifact_root / "rust").glob(f"{package_name}-[0-9]*.crate"),
                f"{package_name} crate",
                allow_missing,
                artifact_root / "rust" / f"{package_name}-{package_version}.crate",
            )
            if package.name != f"{package_name}-{package_version}.crate":
                raise ValueError(f"staged version does not match {package_name}")
            artifacts.append(
                ArtifactSbom(
                    f"rust-{package_name}",
                    package,
                    Ecosystem.RUST,
                    SbomGeneratorKind.CARGO_CYCLONEDX,
                    output_root / f"sboms/rust-{package_name}.cdx.json",
                    cargo_manifest=manifest,
                    cargo_all_features=True,
                )
            )

        npm_package = cls._one(
            (artifact_root / "typescript").glob(f"flektor-io-sdk-{version}.tgz"),
            "TypeScript SDK npm tarball",
            allow_missing,
            artifact_root / "typescript" / f"flektor-io-sdk-{version}.tgz",
        )
        artifacts.append(
            ArtifactSbom(
                "npm-sdk", npm_package, Ecosystem.TYPESCRIPT, SbomGeneratorKind.SYFT,
                output_root / "sboms/npm-sdk.cdx.json",
            )
        )
        native_assets = tuple(
            {"triple": item["triple"], "profile": profile}
            for item in targets
            for profile in profiles
        )
        expected_count = 2 * len(targets) + len(RUST_PUBLIC_PACKAGES) + 1
        if not allow_missing and len(artifacts) != expected_count:
            raise ValueError(f"release SBOM plan has {len(artifacts)} artifacts; expected {expected_count}")
        return cls(repository_root, artifact_root, output_root, version, native_assets, tuple(artifacts))

    @classmethod
    def _one(cls, paths: Iterable[Path], label: str, allow_missing: bool, placeholder: Path) -> Path:
        items = tuple(paths)
        if len(items) == 1:
            return items[0]
        if allow_missing and not items:
            return placeholder
        raise ValueError(f"expected one {label}; found {len(items)}")

    def matrix(self) -> list[dict[str, str]]:
        return [
            {
                "id": item.identifier,
                "artifact": item.artifact.relative_to(self.artifact_root).as_posix(),
                "sbom": item.output.relative_to(self.repository_root).as_posix(),
            }
            for item in self.artifacts
        ]


@dataclass(frozen=True)
class LockfileInventory:
    repository_root: Path

    def expected(self, ecosystem: Ecosystem) -> set[ComponentIdentity]:
        packages: set[ComponentIdentity] = set()
        for relative in ecosystem.lockfiles:
            path = self.repository_root / relative
            if not path.is_file():
                raise FileNotFoundError(f"required {ecosystem.value} lockfile is missing: {relative}")
            if relative == "Cargo.lock":
                data = tomllib.loads(path.read_text(encoding="utf-8"))
                for package in data.get("package", []):
                    if package.get("source"):
                        packages.add(ComponentIdentity(ComponentIdentity.normalize(package["name"]), package["version"]))
            elif relative.endswith("bun.lock"):
                packages.update(self._published_typescript_packages(path))
        return packages

    @staticmethod
    def _published_typescript_packages(path: Path) -> set[ComponentIdentity]:
        """Follow the published SDK dependencies. The lockfile also holds the development tools."""
        source = re.sub(r",(\s*[}\]])", r"\1", path.read_text(encoding="utf-8"))
        lock = json.loads(source)
        locked = lock.get("packages", {})
        sdk = lock["workspaces"][TYPESCRIPT_SDK_WORKSPACE]
        packages: set[ComponentIdentity] = set()
        visited: set[tuple[str, ...]] = set()
        pending = [((), name) for field in ("dependencies", "optionalDependencies") for name in sdk.get(field, {})]
        while pending:
            parent, name = pending.pop()
            # Bun nests a package under its parent only when the hoisted version does not match.
            candidates = [(*parent[:depth], name) for depth in range(len(parent), -1, -1)]
            key = next((item for item in candidates if "/".join(item) in locked), None)
            if key is None:
                raise ValueError(f"TypeScript lockfile does not contain {name}")
            if key in visited:
                continue
            visited.add(key)
            entry = locked["/".join(key)]
            package, _, version = entry[0].rpartition("@")
            if version.startswith("workspace:"):
                continue
            metadata = next((item for item in entry[1:] if isinstance(item, dict)), {})
            if metadata.get("cpu") == "none":
                # Bun records an architecture that it cannot install, and Flektor has no runtime for it.
                continue
            packages.add(ComponentIdentity(ComponentIdentity.normalize(package), version))
            pending.extend(
                (key, dependency)
                for field in ("dependencies", "optionalDependencies")
                for dependency in metadata.get(field, {})
            )
        return packages

    def missing(self, ecosystem: Ecosystem, document: dict[str, Any]) -> list[ComponentIdentity]:
        actual = SbomDocument.components(document)
        expected = self.expected(ecosystem)
        return sorted(
            item for item in expected
            if not any(item.matches(candidate) for candidate in actual)
        )


@dataclass(frozen=True)
class LockedLicenses:
    """Read the license that each locked package declares. The lockfiles do not record it."""

    repository_root: Path
    cargo: str = "cargo"

    def read(self, ecosystem: Ecosystem) -> dict[ComponentIdentity, str]:
        return self._cargo() if ecosystem is Ecosystem.RUST else self._typescript()

    def _cargo(self) -> dict[ComponentIdentity, str]:
        result = subprocess.run(
            [self.cargo, "metadata", "--format-version", "1", "--locked", "--offline", "--all-features"],
            cwd=self.repository_root, check=True, capture_output=True, text=True,
        )
        return {
            # Older crates separate alternative licenses with a slash.
            ComponentIdentity(ComponentIdentity.normalize(package["name"]), package["version"]): re.sub(
                r"\s*/\s*", " OR ", package["license"]
            )
            for package in json.loads(result.stdout)["packages"]
            if package.get("license")
        }

    def _typescript(self) -> dict[ComponentIdentity, str]:
        licenses: dict[ComponentIdentity, str] = {}
        for manifest in (self.repository_root / TYPESCRIPT_WORKSPACE).glob("**/node_modules/**/package.json"):
            try:
                package = json.loads(manifest.read_text(encoding="utf-8"))
            except (OSError, ValueError):
                continue
            if not isinstance(package, dict):
                continue
            name, version, declared = (package.get(field) for field in ("name", "version", "license"))
            if all(isinstance(value, str) and value for value in (name, version, declared)):
                licenses[ComponentIdentity(ComponentIdentity.normalize(name), version)] = declared
        return licenses


@dataclass(frozen=True)
class SbomDocument:
    repository_root: Path

    @classmethod
    def components(cls, document: dict[str, Any]) -> set[ComponentIdentity]:
        found: set[ComponentIdentity] = set()
        pending = list(document.get("components", []))
        while pending:
            component = pending.pop()
            if not isinstance(component, dict):
                continue
            identity = ComponentIdentity.from_component(component)
            if identity is not None:
                found.add(identity)
            pending.extend(component.get("components", []))
        return found

    def prepare(self, document: dict[str, Any]) -> dict[str, Any]:
        if document.get("bomFormat") != "CycloneDX":
            raise ValueError("SBOM is not a CycloneDX document")
        if str(document.get("specVersion")) != "1.5":
            raise ValueError("SBOM must use CycloneDX 1.5")
        metadata = document.setdefault("metadata", {})
        epoch = os.environ.get("SOURCE_DATE_EPOCH")
        timestamp = (
            datetime.fromtimestamp(int(epoch), timezone.utc).isoformat()
            if epoch is not None
            else datetime.now(timezone.utc).isoformat()
        )
        metadata.setdefault("timestamp", timestamp)
        if "serialNumber" not in document:
            document["serialNumber"] = f"urn:uuid:{uuid.uuid4()}"
        sanitized = self._sanitize(document)
        component = sanitized.get("metadata", {}).get("component")
        if not isinstance(component, dict) or not component.get("name") or not component.get("version"):
            raise ValueError("SBOM metadata must identify the release artifact")
        self._complete_components(sanitized)
        self._validate_components(sanitized)
        self._reject_secrets(sanitized)
        return sanitized

    def _complete_components(self, document: dict[str, Any]) -> None:
        pending = [document["metadata"]["component"], *document.get("components", [])]
        while pending:
            component = pending.pop()
            if not isinstance(component, dict):
                continue
            if not component.get("name"):
                component["name"] = self._name_from_purl(component.get("purl"))
            if not component.get("version"):
                component["version"] = "NOASSERTION"
            licenses = component.get("licenses")
            if not licenses:
                component["licenses"] = [{"license": {"name": "NOASSERTION"}}]
            pending.extend(component.get("components", []))

    @staticmethod
    def _name_from_purl(value: Any) -> str:
        if not isinstance(value, str) or not value.startswith("pkg:"):
            return "NOASSERTION"
        return value.split("/", 1)[-1].split("@", 1)[0].split("?", 1)[0] or "NOASSERTION"

    def _validate_components(self, document: dict[str, Any]) -> None:
        pending = [document["metadata"]["component"], *document.get("components", [])]
        while pending:
            component = pending.pop()
            if not isinstance(component, dict):
                continue
            if not component.get("name") or not component.get("version") or not component.get("licenses"):
                raise ValueError("SBOM components must contain a name, version, and license")
            pending.extend(component.get("components", []))

    def _sanitize(self, document: Any) -> Any:
        if isinstance(document, dict):
            cleaned: dict[str, Any] = {}
            for key, value in document.items():
                item = self._sanitize(value)
                if item is not None:
                    cleaned[key] = item
            return cleaned
        if isinstance(document, list):
            return [item for value in document if (item := self._sanitize(value)) is not None]
        if isinstance(document, str):
            value = document
            roots = (
                self.repository_root,
                Path(os.environ.get("RUNNER_TEMP", "/private/tmp")),
                Path(os.environ.get("GITHUB_WORKSPACE", "/workspace")),
            )
            for root in roots:
                try:
                    # Keep the relative path of a local package: its reference must stay unique.
                    value = value.replace(f"file://{root}/", "").replace(f"file://{root.resolve()}/", "")
                    value = value.replace(str(root), ".").replace(str(root.resolve()), ".")
                except OSError:
                    continue
            value = re.sub(r"file://[^\s,;)}]+", "[path]", value)
            if value.startswith("file://"):
                value = value.removeprefix("file://")
            if Path(value).is_absolute() or re.match(r"^[A-Za-z]:[\\/]", value):
                return "[path]"
            value = re.sub(
                r"(?<![A-Za-z0-9])(?:/(?:Users|home|private|tmp|var|runner|workspace|github|opt|mnt)/|[A-Za-z]:\\Users\\)[^\s,;)}]+",
                "[path]",
                value,
            )
            return value
        return document

    def _reject_secrets(self, document: Any) -> None:
        patterns = (
            re.compile(r"\bgh[pousr]_[A-Za-z0-9_]{20,}\b"),
            re.compile(r"\bgithub_pat_[A-Za-z0-9_]{20,}\b"),
            re.compile(r"\bAKIA[0-9A-Z]{16}\b"),
            re.compile(r"://[^/@:]+:[^/@]+@"),
            re.compile(r"\bBearer\s+[A-Za-z0-9._~+/=-]{16,}", re.IGNORECASE),
        )
        pending = [document]
        while pending:
            value = pending.pop()
            if isinstance(value, dict):
                pending.extend(value.values())
            elif isinstance(value, list):
                pending.extend(value)
            elif isinstance(value, str) and any(pattern.search(value) for pattern in patterns):
                raise ValueError("SBOM contains a credential-like value")


@dataclass(frozen=True)
class SbomGenerator:
    repository_root: Path
    syft: str = "syft"
    cargo: str = "cargo"
    cyclonedx_image: str = "cyclonedx/cyclonedx-cli@sha256:252c2e26f468c25fea1e63ecde1bc3198ad6e9dbb57f5ed3236bddcb2281b3a7"
    docker: str = "docker"

    def run(self, plan: SbomPlan) -> list[dict[str, str]]:
        plan.output_root.mkdir(parents=True, exist_ok=True)
        inventory = LockfileInventory(self.repository_root)
        documents = SbomDocument(self.repository_root)
        native_sboms: dict[str, Path] = {}
        lockfile_boms: dict[Ecosystem, Path] = {}
        matrix: list[dict[str, str]] = []
        for artifact in plan.artifacts:
            inputs: list[Path] = []
            if artifact.generator is SbomGeneratorKind.CARGO_CYCLONEDX:
                inputs.append(self._cargo_bom(artifact, plan.output_root))
                if artifact.native_binary:
                    inputs = [self._native_bom(artifact, inputs[0], plan.output_root, plan.sdk_version)]
                    inputs.extend(
                        self._cargo_bom(
                            artifact,
                            plan.output_root,
                            manifest=manifest,
                            suffix=f"launcher-{index}",
                            include_features=False,
                        )
                        for index, manifest in enumerate(artifact.additional_cargo_manifests)
                    )
            else:
                inputs.append(
                    self._syft_bom(artifact.artifact, artifact.identifier, plan.output_root, plan.sdk_version)
                )
            if artifact.include_lockfiles:
                if artifact.ecosystem not in lockfile_boms:
                    lockfile_boms[artifact.ecosystem] = self._lockfile_bom(
                        artifact.ecosystem, inventory, plan.output_root
                    )
                inputs.append(lockfile_boms[artifact.ecosystem])
            self._merge(inputs, artifact, plan)
            document = json.loads(artifact.output.read_text(encoding="utf-8"))
            document["metadata"]["component"].update(
                name=artifact.component_name, licenses=FIRST_PARTY_LICENSES
            )
            normalized = documents.prepare(document)
            missing = (
                inventory.missing(artifact.ecosystem, normalized)
                if artifact.include_lockfiles
                else []
            )
            if missing:
                sample = ", ".join(f"{item.name}@{item.version}" for item in missing[:5])
                raise ValueError(f"{artifact.identifier} SBOM misses {len(missing)} locked components: {sample}")
            artifact.output.write_text(json.dumps(normalized, indent=2, sort_keys=True) + "\n", encoding="utf-8")
            self._validate(artifact.output, plan.repository_root)
            if artifact.identifier.startswith("native-"):
                for native_asset in plan.native_assets:
                    if artifact.identifier.startswith(f"native-{native_asset['triple']}-"):
                        native_sboms[f"{native_asset['triple']}/{native_asset['profile']}"] = artifact.output
            matrix.append(
                {
                    "id": artifact.identifier,
                    "artifact": artifact.artifact.relative_to(plan.artifact_root).as_posix(),
                    "sbom": artifact.output.relative_to(plan.repository_root).as_posix(),
                }
            )
        missing_assets = {f"{item['triple']}/{item['profile']}" for item in plan.native_assets} - native_sboms.keys()
        if missing_assets:
            raise ValueError("native SBOM generation did not cover the release target/profile matrix")
        return matrix

    def _lockfile_bom(
        self,
        ecosystem: Ecosystem,
        inventory: LockfileInventory,
        output_root: Path,
    ) -> Path:
        purl_type = {
            Ecosystem.RUST: "cargo",
            Ecosystem.TYPESCRIPT: "npm",
        }[ecosystem]
        licenses = LockedLicenses(self.repository_root, self.cargo).read(ecosystem)
        components: list[dict[str, Any]] = []
        for identity in sorted(inventory.expected(ecosystem)):
            name = quote(identity.name, safe=".-_/")
            purl = f"pkg:{purl_type}/{name}@{quote(identity.version, safe='.-_+')}"
            components.append(
                {
                    "type": "library",
                    "bom-ref": purl,
                    "name": identity.name,
                    "version": identity.version,
                    "purl": purl,
                    "licenses": [{"expression": licenses[identity]}]
                    if identity in licenses
                    else [{"license": {"name": "NOASSERTION"}}],
                }
            )
        document = {
            "bomFormat": "CycloneDX",
            "specVersion": "1.5",
            "serialNumber": f"urn:uuid:{uuid.uuid4()}",
            "version": 1,
            "metadata": {
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "component": {
                    "type": "file",
                    "name": f"{ecosystem.value} dependency lock inventory",
                    "version": "1",
                    "licenses": FIRST_PARTY_LICENSES,
                },
            },
            "components": components,
        }
        destination = output_root / "intermediate" / f"lock-inventory-{ecosystem.value}.cdx.json"
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(json.dumps(document, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        return destination

    def _cargo_bom(
        self,
        artifact: ArtifactSbom,
        output_root: Path,
        *,
        manifest: Path | None = None,
        suffix: str | None = None,
        include_features: bool = True,
    ) -> Path:
        manifest = manifest or artifact.cargo_manifest
        if manifest is None:
            raise ValueError("Cargo SBOM requires a manifest")
        prefix = f"flektor-sbom-{artifact.identifier}"
        if suffix is not None:
            prefix = f"{prefix}-{suffix}"
        generated = manifest.parent / f"{prefix}.json"
        generated.unlink(missing_ok=True)
        command = [
            self.cargo, "cyclonedx", "--manifest-path", str(manifest), "--format", "json",
            "--spec-version", "1.5", "--override-filename", prefix,
        ]
        if artifact.cargo_all_features:
            command.append("--all-features")
        if include_features and artifact.cargo_features:
            command.extend(("--features", ",".join(artifact.cargo_features)))
        if artifact.cargo_target:
            command.extend(("--target", artifact.cargo_target))
        environment = os.environ.copy()
        environment["SOURCE_DATE_EPOCH"] = "0"
        environment["CARGO_NET_OFFLINE"] = "true"
        try:
            subprocess.run(command, cwd=self.repository_root, env=environment, check=True)
            if not generated.is_file():
                raise FileNotFoundError("cargo-cyclonedx did not produce its JSON document")
            destination = output_root / "intermediate" / f"{artifact.identifier}.cargo.cdx.json"
            destination.parent.mkdir(parents=True, exist_ok=True)
            document = json.loads(generated.read_text(encoding="utf-8"))
            package = document["metadata"]["component"]
            for target in package.get("components", []):
                # The library and binary targets have the license of their package.
                target.setdefault("licenses", package.get("licenses", []))
            destination.write_text(json.dumps(document, indent=2, sort_keys=True) + "\n", encoding="utf-8")
            return destination
        finally:
            generated.unlink(missing_ok=True)

    def _native_bom(
        self, artifact: ArtifactSbom, cargo_bom: Path, output_root: Path, sdk_version: str
    ) -> Path:
        document = json.loads(cargo_bom.read_text(encoding="utf-8"))
        metadata = document.setdefault("metadata", {})
        metadata["component"] = {
            "type": "file",
            "name": artifact.artifact.name,
            "version": sdk_version,
            "licenses": FIRST_PARTY_LICENSES,
            "properties": [
                {"name": "flektor.target", "value": artifact.cargo_target or ""},
                {
                    "name": "flektor.artifact-profile",
                    "value": "universal",
                },
                {"name": "flektor.logical-profiles", "value": "runtime,testing,service"},
            ],
        }
        destination = output_root / "intermediate" / f"{artifact.identifier}.native.cdx.json"
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_text(json.dumps(document, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        return destination

    def _syft_bom(self, source: Path, name: str, output_root: Path, sdk_version: str) -> Path:
        destination = output_root / "intermediate" / f"{self._safe_name(name)}.syft.cdx.json"
        destination.parent.mkdir(parents=True, exist_ok=True)
        subprocess.run(
            [
                self.syft,
                "scan",
                f"file:{source}",
                "--source-name",
                name,
                "-o",
                f"cyclonedx-json@1.5={destination}",
            ],
            cwd=self.repository_root,
            env={**os.environ, "SYFT_CHECK_FOR_APP_UPDATE": "false"},
            check=True,
        )
        document = json.loads(destination.read_text(encoding="utf-8"))
        document["metadata"]["component"]["licenses"] = FIRST_PARTY_LICENSES
        self._describe_cli_executable(document, sdk_version)
        destination.write_text(json.dumps(document, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        return destination

    @staticmethod
    def _describe_cli_executable(document: dict[str, Any], sdk_version: str) -> None:
        # Syft lists our own Windows executable as a package without a version or license.
        for component in document.get("components", []):
            name = Path(component.get("name", "")).name
            if component.get("purl") or name not in CLI_EXECUTABLES:
                continue
            component.update(name=name, version=sdk_version, licenses=FIRST_PARTY_LICENSES)

    def _merge(self, inputs: Sequence[Path], artifact: ArtifactSbom, plan: SbomPlan) -> None:
        if not inputs:
            raise ValueError(f"no SBOM inputs were produced for {artifact.identifier}")
        artifact.output.parent.mkdir(parents=True, exist_ok=True)
        command = self._cyclonedx_prefix(plan.repository_root)
        # The CycloneDX CLI reads an argument that starts with "@" as a response file.
        name = artifact.component_name.removeprefix("@")
        command.extend(
            (
                "merge", "--input-files", *(self._container_path(path, plan.repository_root) for path in inputs),
                "--output-file", self._container_path(artifact.output, plan.repository_root),
                "--output-format", "json", "--output-version", "v1_5", "--hierarchical",
                "--group", "io.flektor", "--name", name, "--version", plan.sdk_version,
            )
        )
        subprocess.run(command, cwd=plan.repository_root, check=True)

    def _validate(self, path: Path, repository_root: Path) -> None:
        command = self._cyclonedx_prefix(repository_root)
        command.extend(
            (
                "validate", "--input-file", self._container_path(path, repository_root),
                "--input-format", "json", "--input-version", "v1_5", "--fail-on-errors",
            )
        )
        subprocess.run(command, cwd=repository_root, check=True)

    def _cyclonedx_prefix(self, repository_root: Path) -> list[str]:
        executable = shutil.which("cyclonedx-cli")
        if executable:
            return [executable]
        # On Linux the merged document belongs to the container user, and this process rewrites it.
        return [
            self.docker, "run", "--rm", "--user", f"{os.getuid()}:{os.getgid()}",
            "--volume", f"{repository_root.resolve()}:/workspace",
            "--workdir", "/workspace", self.cyclonedx_image,
        ]

    @classmethod
    def _container_path(cls, path: Path, repository_root: Path) -> str:
        try:
            relative = path.resolve().relative_to(repository_root.resolve())
        except ValueError as error:
            raise ValueError("CycloneDX CLI input must remain under the repository workspace") from error
        return f"/workspace/{relative.as_posix()}"

    @staticmethod
    def _safe_name(value: str) -> str:
        return re.sub(r"[^A-Za-z0-9._-]+", "-", value).strip("-")


@dataclass(frozen=True)
class SbomCli:
    repository_root: Path

    @classmethod
    def parser(cls) -> argparse.ArgumentParser:
        parser = argparse.ArgumentParser(description="Generate a CycloneDX SBOM plan for release artifacts.")
        parser.add_argument("--plan", choices=("release",), required=True)
        parser.add_argument("--artifact-root", type=Path, default=Path("target/release-artifacts"))
        parser.add_argument("--output-root", type=Path, default=Path("target/supply-chain"))
        parser.add_argument("--dry-run", action="store_true")
        parser.add_argument("--matrix-output", type=Path)
        return parser

    def run(self, arguments: Sequence[str]) -> int:
        parsed = self.parser().parse_args(arguments)
        artifact_root = self._resolve(parsed.artifact_root)
        output_root = self._resolve(parsed.output_root)
        plan = SbomPlan.for_release(
            self.repository_root, artifact_root, output_root, allow_missing=parsed.dry_run
        )
        if parsed.dry_run:
            print(json.dumps(plan.matrix(), indent=2))
            return 0
        matrix = SbomGenerator(self.repository_root).run(plan)
        if parsed.matrix_output:
            self._write_matrix(parsed.matrix_output, matrix)
        print(f"Generated and validated {len(matrix)} CycloneDX release SBOMs.")
        return 0

    def _resolve(self, path: Path) -> Path:
        return path if path.is_absolute() else self.repository_root / path

    @classmethod
    def _write_matrix(cls, path: Path, matrix: list[dict[str, str]]) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(matrix, separators=(",", ":")) + "\n", encoding="utf-8")


def main() -> int:
    return SbomCli(Path(__file__).resolve().parents[2]).run(sys.argv[1:])


if __name__ == "__main__":
    raise SystemExit(main())
