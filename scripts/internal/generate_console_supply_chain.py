#!/usr/bin/env python3
"""Generate the CycloneDX SBOM and third-party notices shipped with Flektor Console."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import subprocess
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import quote

from third_party_licenses import (
    CargoAboutCollector,
    ComponentIdentity,
    CopyrightExtractor,
    Ecosystem,
    LicenseExpressionReader,
    LicensePolicy,
    LicenseTextReader,
    NoticeComponent,
    NoticeDocument,
)


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
CONSOLE_ROOT = REPOSITORY_ROOT / "apps/console"
WEB_ROOT = CONSOLE_ROOT / "web"
SBOM_PATH = CONSOLE_ROOT / "flektor-console.cdx.json"
NOTICE_PATH = CONSOLE_ROOT / "THIRD-PARTY-NOTICES.txt"


class ConsoleSupplyChain:
    def __init__(self, repository_root: Path = REPOSITORY_ROOT, rust_target: str | None = None):
        self.repository_root = repository_root
        self.console_root = repository_root / "apps/console"
        self.web_root = self.console_root / "web"
        self.rust_target = rust_target

    def generate(self) -> tuple[str, str]:
        manifest_path = self.console_root / "Cargo.toml"
        self.rust_target = self.rust_target or self._host_target()
        bun_lock = self._bun_lock(self.web_root / "bun.lock")
        self._validate_installed_web_licenses(bun_lock)
        cargo_root, cargo_components, cargo_edges = self._cargo_graph()
        web_components, web_edges, web_roots = self._web_graph(bun_lock)
        self._validate_licenses(cargo_root, cargo_components, web_components)
        root_ref = cargo_root["bom-ref"]
        dependencies = {root_ref: sorted((*cargo_edges.pop(root_ref, set()), *web_roots))}
        for source, targets in {**cargo_edges, **web_edges}.items():
            dependencies[source] = sorted(targets)
        components = sorted(
            [*cargo_components.values(), *web_components.values()],
            key=lambda component: component["bom-ref"],
        )
        canonical_components = json.dumps(components, sort_keys=True, separators=(",", ":"))
        serial = uuid.uuid5(uuid.NAMESPACE_URL, hashlib.sha256(canonical_components.encode()).hexdigest())
        epoch = int(os.environ.get("SOURCE_DATE_EPOCH", "0"))
        timestamp = datetime.fromtimestamp(epoch, timezone.utc).isoformat().replace("+00:00", "Z")
        document = {
            "bomFormat": "CycloneDX",
            "specVersion": "1.5",
            "serialNumber": f"urn:uuid:{serial}",
            "version": 1,
            "metadata": {
                "timestamp": timestamp,
                "component": cargo_root,
                "properties": [
                    {"name": "flektor.source.cargo-lock", "value": "Cargo.lock"},
                    {"name": "flektor.source.web-lock", "value": "apps/console/web/bun.lock"},
                    {"name": "flektor.artifact", "value": "optional Rust binary with embedded web assets"},
                    {"name": "flektor.rust-target", "value": self.rust_target},
                ],
            },
            "components": components,
            "dependencies": [
                {"ref": reference, "dependsOn": targets}
                for reference, targets in sorted(dependencies.items())
            ],
        }
        notice = self._notice(cargo_components, web_components)
        return json.dumps(document, indent=2, sort_keys=True) + "\n", notice

    def update(self, write: bool) -> list[str]:
        sbom, notices = self.generate()
        expected = {SBOM_PATH: sbom, NOTICE_PATH: notices}
        errors: list[str] = []
        for path, content in expected.items():
            if write:
                path.parent.mkdir(parents=True, exist_ok=True)
                with path.open("w", encoding="utf-8", newline="\n") as output:
                    output.write(content)
            elif not path.is_file() or path.read_text(encoding="utf-8") != content:
                errors.append(f"{path.relative_to(self.repository_root)} is missing or stale")
        return errors

    def _host_target(self) -> str:
        output = subprocess.run(
            ["rustc", "-vV"],
            cwd=self.repository_root,
            check=True,
            capture_output=True,
            text=True,
        )
        for line in output.stdout.splitlines():
            if line.startswith("host: "):
                return line.removeprefix("host: ")
        raise ValueError("rustc did not report the host target")

    @staticmethod
    def _bun_lock(path: Path) -> dict[str, Any]:
        source = re.sub(r",(\s*[}\]])", r"\1", path.read_text(encoding="utf-8"))
        return json.loads(source)

    @staticmethod
    def _license_field(expression: str | dict[str, Any] | None) -> list[dict[str, Any]]:
        if isinstance(expression, dict):
            expression = expression.get("type")
        if not expression:
            return []
        normalized = " OR ".join(item.strip() for item in expression.split("/"))
        return [{"expression": normalized}]

    @classmethod
    def _cargo_component(cls, package: dict[str, Any]) -> dict[str, Any]:
        name = package["name"]
        version = package["version"]
        purl = f"pkg:cargo/{quote(name, safe='-._~')}@{quote(version, safe='-._+')}"
        component: dict[str, Any] = {
            "type": "library",
            "bom-ref": purl,
            "name": name,
            "version": version,
            "purl": purl,
        }
        licenses = cls._license_field(package.get("license"))
        if licenses:
            component["licenses"] = licenses
        return component

    def _cargo_graph(
        self,
    ) -> tuple[dict[str, Any], dict[str, dict[str, Any]], dict[str, set[str]]]:
        output = subprocess.run(
            [
                "cargo",
                "tree",
                "--locked",
                "--manifest-path",
                str(self.console_root / "Cargo.toml"),
                "--package",
                "flektor-console",
                "--target",
                self.rust_target or self._host_target(),
                "--edges",
                "normal,build",
                "--prefix",
                "depth",
                "--no-dedupe",
                "--format",
                "{p}|{l}",
            ],
            cwd=self.repository_root,
            check=True,
            capture_output=True,
            text=True,
        )
        return self._cargo_graph_from_tree(output.stdout)

    def _cargo_graph_from_tree(
        self, tree: str
    ) -> tuple[dict[str, Any], dict[str, dict[str, Any]], dict[str, set[str]]]:
        root_component: dict[str, Any] | None = None
        components: dict[str, dict[str, Any]] = {}
        edges: dict[str, set[str]] = {}
        stack: list[str] = []
        for line in tree.splitlines():
            match = re.fullmatch(r"(\d+)([A-Za-z0-9_.+-]+) v([^ |]+)(?: \([^)]*\))?\|(.*)", line)
            if match is None:
                raise ValueError(f"cargo tree emitted an unsupported node row: {line}")
            depth = int(match.group(1))
            name, version, license_expression = match.group(2), match.group(3), match.group(4).strip()
            component = self._cargo_component(
                {"name": name, "version": version, "license": license_expression or None}
            )
            reference = component["bom-ref"]
            if depth == 0:
                component["type"] = "application"
                root_component = component
            else:
                if depth > len(stack):
                    raise ValueError("cargo tree dependency depth is discontinuous")
                parent = stack[depth - 1]
                edges.setdefault(parent, set()).add(reference)
                components[reference] = component
            edges.setdefault(reference, set())
            del stack[depth:]
            stack.append(reference)
        if root_component is None:
            raise ValueError("cargo tree did not return the console package")
        return root_component, components, edges

    def _web_graph(
        self, lock: dict[str, Any]
    ) -> tuple[dict[str, dict[str, Any]], dict[str, set[str]], list[str]]:
        workspace = lock["workspaces"][""]
        runtime_dependencies = workspace.get("dependencies", {})
        packages = lock["packages"]
        components: dict[str, dict[str, Any]] = {}
        edges: dict[str, set[str]] = {}
        visited: set[str] = set()

        def package_ref(name: str, locked: list[Any]) -> str:
            identifier = locked[0].rpartition("@")[2]
            return f"pkg:npm/{quote(name, safe='-._~/')}@{quote(identifier, safe='-._+')}"

        def visit(name: str) -> str:
            locked = packages.get(name)
            if not isinstance(locked, list) or not locked:
                raise ValueError(f"web dependency {name} is not present in bun.lock")
            reference = package_ref(name, locked)
            if reference in visited:
                return reference
            visited.add(reference)
            package_manifest = self.web_root / "node_modules" / Path(*name.split("/")) / "package.json"
            package = json.loads(package_manifest.read_text(encoding="utf-8"))
            version = str(package.get("version", ""))
            if not reference.endswith(f"@{quote(version, safe='-._+')}"):
                raise ValueError(f"installed web dependency {name} does not match bun.lock")
            component: dict[str, Any] = {
                "type": "library",
                "bom-ref": reference,
                "name": name,
                "version": version,
                "purl": reference,
            }
            licenses = self._license_field(package.get("license"))
            if licenses:
                component["licenses"] = licenses
            components[reference] = component
            metadata = locked[2] if len(locked) > 2 and isinstance(locked[2], dict) else {}
            children = set(metadata.get("dependencies", {}))
            edges[reference] = {visit(child) for child in sorted(children)}
            return reference

        roots = [visit(name) for name in sorted(runtime_dependencies)]
        if not roots:
            raise ValueError("console web manifest has no runtime dependencies")
        return components, edges, roots

    def _validate_installed_web_licenses(self, lock: dict[str, Any]) -> None:
        """Check licenses for all installed browser packages, including build tools."""
        packages = lock["packages"]
        locked_versions: dict[str, set[str]] = {}
        for entry in packages.values():
            if not isinstance(entry, list) or not entry or not isinstance(entry[0], str):
                raise ValueError("bun.lock contains an unsupported package entry")
            name, separator, version = entry[0].rpartition("@")
            if not separator or not name or not version:
                raise ValueError(f"bun.lock contains an invalid package identifier: {entry[0]}")
            locked_versions.setdefault(name, set()).add(version)

        package_root = self.web_root / "node_modules"
        if not package_root.is_dir():
            raise ValueError("Console web node_modules is missing; run bun install --frozen-lockfile")

        installed: list[tuple[ComponentIdentity, str | dict[str, Any] | None]] = []
        for entry in sorted(package_root.iterdir()):
            if entry.name.startswith("."):
                continue
            package_dirs = sorted(entry.iterdir()) if entry.name.startswith("@") and entry.is_dir() else [entry]
            for package_dir in package_dirs:
                package_manifest = package_dir / "package.json"
                if not package_manifest.is_file():
                    raise ValueError(f"installed web package is missing package.json: {package_dir.name}")
                package = json.loads(package_manifest.read_text(encoding="utf-8"))
                name = str(package.get("name", ""))
                version = str(package.get("version", ""))
                if not name or not version:
                    raise ValueError(f"installed web package has no name or version: {package_dir}")
                if version not in locked_versions.get(name, set()):
                    raise ValueError(f"installed web package {name} {version} does not match bun.lock")
                installed.append((ComponentIdentity(name, version), package.get("license")))

        if not installed:
            raise ValueError("no installed Console web packages were found")

        policy = LicensePolicy.from_deny_file(self.repository_root / "deny.toml")
        for identity, expression in installed:
            license_field = self._license_field(expression)
            normalized = license_field[0]["expression"] if license_field else None
            if policy.choose(normalized, identity, Ecosystem.TYPESCRIPT) is None:
                raise ValueError(
                    f"installed web dependency {identity.name} {identity.version} has "
                    f"unknown or disallowed license {normalized or 'UNKNOWN'}"
                )

    def _notice(
        self,
        cargo_components: dict[str, dict[str, Any]],
        web_components: dict[str, dict[str, Any]],
    ) -> str:
        policy = LicensePolicy.from_deny_file(self.repository_root / "deny.toml")
        rust_components = CargoAboutCollector(self.repository_root, policy).collect(
            self.console_root / "Cargo.toml", target=self.rust_target
        )
        rust_inventory = {
            (component.identity.normalized_name, component.identity.version)
            for component in rust_components
        }
        workspace_packages = self._workspace_package_names()
        expected_rust = self._third_party_cargo_inventory(cargo_components, workspace_packages)
        missing = sorted(expected_rust - rust_inventory)
        if missing:
            raise ValueError(
                "cargo-about notices omit dependencies in the console SBOM graph "
                f"(SBOM-only: {missing[:5]!r})"
            )
        document = NoticeDocument(rust_components)
        expressions = LicenseExpressionReader(policy)
        copyrights = CopyrightExtractor()
        license_reader = LicenseTextReader()
        for component in sorted(web_components.values(), key=lambda value: value["bom-ref"]):
            name = component["name"]
            license_expression = component.get("licenses", [{}])[0].get("expression")
            license_path = self.web_root / "node_modules" / Path(*name.split("/")) / "LICENSE"
            if not license_path.is_file():
                raise ValueError(f"bundled web dependency {name} is missing its license text")
            license_text = license_reader.read_directory(license_path.parent)
            license_id = expressions.choose(
                license_expression,
                license_text,
                ComponentIdentity(name, component["version"]),
                Ecosystem.TYPESCRIPT,
            )
            document.extend(
                [
                    NoticeComponent(
                        ComponentIdentity(name, component["version"]),
                        Ecosystem.TYPESCRIPT,
                        license_id,
                        copyrights.extract(license_text),
                        license_text or "",
                    )
                ]
            )
        return document.render()

    @staticmethod
    def _third_party_cargo_inventory(
        cargo_components: dict[str, dict[str, Any]], workspace_packages: set[str]
    ) -> set[tuple[str, str]]:
        return {
            (component["name"].casefold().replace("_", "-"), component["version"])
            for component in cargo_components.values()
            if component["name"] not in workspace_packages
        }

    def _workspace_package_names(self) -> set[str]:
        result = subprocess.run(
            [
                "cargo",
                "metadata",
                "--no-deps",
                "--format-version",
                "1",
                "--locked",
                "--manifest-path",
                str(self.console_root / "Cargo.toml"),
            ],
            cwd=self.repository_root,
            check=True,
            capture_output=True,
            text=True,
        )
        metadata = json.loads(result.stdout)
        member_ids = set(metadata["workspace_members"])
        return {
            package["name"]
            for package in metadata["packages"]
            if package["id"] in member_ids
        }

    def _validate_licenses(
        self,
        cargo_root: dict[str, Any],
        cargo_components: dict[str, dict[str, Any]],
        web_components: dict[str, dict[str, Any]],
    ) -> None:
        policy = LicensePolicy.from_deny_file(self.repository_root / "deny.toml")
        for ecosystem, components in (
            (Ecosystem.RUST, [cargo_root, *cargo_components.values()]),
            (Ecosystem.TYPESCRIPT, list(web_components.values())),
        ):
            for component in components:
                expression = component.get("licenses", [{}])[0].get("expression")
                identity = ComponentIdentity(component["name"], component["version"])
                if policy.choose(expression, identity, ecosystem) is None:
                    raise ValueError(
                        f"{ecosystem.value} dependency {identity.name} {identity.version} has "
                        f"unknown or disallowed license {expression or 'UNKNOWN'}"
                    )


class ConsoleSupplyChainCommand:
    @staticmethod
    def main(argv: list[str] | None = None) -> int:
        parser = argparse.ArgumentParser(description=__doc__)
        mode = parser.add_mutually_exclusive_group(required=True)
        mode.add_argument("--write", action="store_true", help="write generated SBOM and notices")
        mode.add_argument("--check", action="store_true", help="check generated SBOM and notices")
        parser.add_argument("--target", help="Rust target triple; defaults to rustc's host target")
        arguments = parser.parse_args(argv)
        try:
            errors = ConsoleSupplyChain(rust_target=arguments.target).update(arguments.write)
        except (OSError, ValueError, KeyError, subprocess.CalledProcessError, json.JSONDecodeError) as error:
            print(f"console supply-chain generation failed: {error}", file=sys.stderr)
            return 1
        if errors:
            print("\n".join(errors), file=sys.stderr)
            return 1
        action = "wrote" if arguments.write else "verified"
        print(f"{action} Console CycloneDX SBOM and third-party notices")
        return 0


if __name__ == "__main__":
    raise SystemExit(ConsoleSupplyChainCommand.main())
