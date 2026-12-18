#!/usr/bin/env python3
"""Enforce the release license policy against the generated CycloneDX SBOMs."""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from collections import Counter
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from third_party_licenses import ComponentIdentity, Ecosystem, LicensePolicy, REPOSITORY_ROOT, SPDX_NAME_MAP


ECOSYSTEM_PREFIXES = {
    "rust-": "Rust",
    "npm-sdk": "TypeScript",
    "native-": "Rust",
    "cli-": "Rust",
}
TOOL_VERSION = "1.0.0"


@dataclass(frozen=True, order=True)
class AuditedComponent:
    name: str
    version: str
    license_id: str
    purl: str


@dataclass(frozen=True)
class AuditedArtifact:
    path: Path
    identifier: str
    ecosystem: str
    components: tuple[AuditedComponent, ...]


class CycloneDxLicenseReader:
    def __init__(self, policy: LicensePolicy):
        self.policy = policy

    def read(self, sbom: Path, ecosystem: str) -> AuditedArtifact:
        document = json.loads(sbom.read_text(encoding="utf-8"))
        root_component = document.get("metadata", {}).get("component")
        components = list(self._components(document.get("components", [])))
        if isinstance(root_component, dict):
            components.append(root_component)
        unique: dict[tuple[str, str, str], AuditedComponent] = {}
        errors: list[str] = []
        for component in components:
            name = self._component_name(component)
            version = component.get("version")
            if not name or not isinstance(version, str) or not version:
                continue
            expression = self._license_expression(component.get("licenses"))
            selected = self._selected_license(name, version, expression, ecosystem)
            if selected is None:
                errors.append(f"{name} {version} has unknown or disallowed license {expression or 'UNKNOWN'}")
                continue
            purl = component.get("purl") if isinstance(component.get("purl"), str) else ""
            item = AuditedComponent(name, version, selected, purl)
            unique[(name.casefold(), version, purl)] = item
        if errors:
            raise ValueError(f"{sbom.name}: " + "; ".join(errors))
        if not unique:
            raise ValueError(f"{sbom.name}: SBOM contains no auditable components")
        identifier = sbom.name.removesuffix(".cdx.json")
        return AuditedArtifact(sbom, identifier, ecosystem, tuple(sorted(unique.values())))

    @classmethod
    def _components(cls, entries: Iterable[dict[str, Any]]) -> Iterable[dict[str, Any]]:
        for component in entries:
            yield component
            children = component.get("components")
            if isinstance(children, list):
                yield from cls._components(children)

    @staticmethod
    def _component_name(component: dict[str, Any]) -> str:
        name = component.get("name")
        if isinstance(name, str) and name:
            group = component.get("group")
            if not group and isinstance(component.get("purl"), str):
                match = re.match(r"pkg:maven/([^/]+)/([^/@]+)", component["purl"])
                group = match.group(1) if match else None
            return name
        return ""

    @staticmethod
    def _license_expression(entries: Any) -> str | None:
        if not isinstance(entries, list) or not entries:
            return None
        expressions: list[str] = []
        for entry in entries:
            if not isinstance(entry, dict):
                continue
            expression = entry.get("expression")
            if isinstance(expression, str) and expression:
                expressions.append(expression)
                continue
            license_item = entry.get("license")
            if not isinstance(license_item, dict):
                continue
            value = license_item.get("id") or license_item.get("name")
            if isinstance(value, str) and value:
                mapped = SPDX_NAME_MAP.get(value.casefold(), value)
                expressions.append(mapped)
        return " OR ".join(dict.fromkeys(expressions)) or None

    def _selected_license(self, name: str, version: str, expression: str | None, ecosystem: str) -> str | None:
        return self.policy.choose(expression, ComponentIdentity(name, version), Ecosystem(ecosystem))


class LicenseReport:
    def __init__(self, policy: LicensePolicy, tool_version: str = TOOL_VERSION):
        self.policy = policy
        self.tool_version = tool_version
        self.reader = CycloneDxLicenseReader(policy)

    def build(self, sbom_root: Path, generated_at: str | None = None) -> dict[str, Any]:
        artifacts: list[AuditedArtifact] = []
        for sbom in sorted(sbom_root.glob("*.cdx.json")):
            identifier = sbom.name.removesuffix(".cdx.json")
            ecosystem = next(
                (value for prefix, value in ECOSYSTEM_PREFIXES.items() if identifier == prefix or identifier.startswith(prefix)),
                None,
            )
            if ecosystem is None:
                continue
            artifacts.append(self.reader.read(sbom, ecosystem))
        ecosystems = {artifact.ecosystem for artifact in artifacts}
        required = {"Rust", "TypeScript"}
        missing = required - ecosystems
        if missing:
            raise ValueError("release SBOM set is missing ecosystems: " + ", ".join(sorted(missing)))
        counts = Counter(component.license_id for artifact in artifacts for component in artifact.components)
        policy_exceptions = {
            (
                artifact.ecosystem,
                component.name,
                component.version,
                component.license_id,
            ): exception
            for artifact in artifacts
            for component in artifact.components
            if (
                exception := self.policy.exception_for(
                    ComponentIdentity(component.name, component.version),
                    component.license_id,
                    Ecosystem(artifact.ecosystem),
                )
            )
        }
        timestamp = generated_at or os.environ.get("SOURCE_DATE_EPOCH")
        if timestamp is None:
            date = datetime.now(timezone.utc).date().isoformat()
        elif re.fullmatch(r"\d{4}-\d{2}-\d{2}", timestamp):
            date = timestamp
        else:
            date = datetime.fromtimestamp(int(timestamp), timezone.utc).date().isoformat()
        return {
            "schemaVersion": 1,
            "tool": {"name": "check_licenses_ecosystems.py", "version": self.tool_version},
            "generatedDate": date,
            "licenseCounts": dict(sorted(counts.items())),
            "policyExceptions": [
                {
                    "ecosystem": key[0],
                    "component": f"{key[1]}@{key[2]}",
                    "license": key[3],
                    "reason": exception.reason,
                    "expires": exception.expires.isoformat(),
                }
                for key, exception in sorted(policy_exceptions.items())
            ],
            "artifacts": [
                {
                    "id": artifact.identifier,
                    "ecosystem": artifact.ecosystem,
                    "componentCount": len(artifact.components),
                    "licenseCounts": dict(sorted(Counter(item.license_id for item in artifact.components).items())),
                    "components": [
                        {"name": item.name, "version": item.version, "license": item.license_id, "purl": item.purl}
                        for item in artifact.components
                    ],
                }
                for artifact in artifacts
            ],
        }


class LicenseAuditCommand:
    def __init__(self, arguments: argparse.Namespace):
        self.arguments = arguments

    @classmethod
    def parse(cls, argv: list[str] | None = None) -> LicenseAuditCommand:
        parser = argparse.ArgumentParser(description=__doc__)
        parser.add_argument("--sbom-root", type=Path, required=True)
        parser.add_argument("--output", type=Path, required=True)
        parser.add_argument("--repository-root", type=Path, default=REPOSITORY_ROOT)
        parser.add_argument("--generated-date")
        return cls(parser.parse_args(argv))

    def run(self) -> int:
        try:
            policy = LicensePolicy.from_deny_file(self.arguments.repository_root / "deny.toml")
            report = LicenseReport(policy).build(self.arguments.sbom_root, self.arguments.generated_date)
            self.arguments.output.parent.mkdir(parents=True, exist_ok=True)
            self.arguments.output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        except (OSError, ValueError, json.JSONDecodeError) as error:
            print(f"license audit failed: {error}", file=sys.stderr)
            return 1
        print(f"audited {len(report['artifacts'])} release SBOMs; wrote {self.arguments.output}")
        return 0


if __name__ == "__main__":
    raise SystemExit(LicenseAuditCommand.parse().run())
