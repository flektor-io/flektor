from __future__ import annotations

import json
import tempfile
from pathlib import Path


class ReleaseRepositoryFixture:
    def __init__(self) -> None:
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary_directory.name)
        self._write(
            "scripts/internal/release-manifests.json",
            {
                "schemaVersion": 1,
                "manifests": [
                    {
                        "path": "Cargo.toml",
                        "kind": "cargo-workspace",
                        "selector": "workspace.package.version",
                        "ecosystem": "cargo",
                        "product": "flektor-sdk",
                        "versionGroup": "sdk",
                        "publishedPath": "sdk/rust/Cargo.toml",
                        "artifact": "flektor-sdk",
                        "install": "cargo add flektor-sdk@{version}",
                        "verify": "cargo test --locked",
                    },
                    {
                        "path": "plugins/api/Cargo.toml",
                        "kind": "cargo-package",
                        "selector": "package.version",
                        "ecosystem": "cargo",
                        "product": "flektor-plugin-sdk",
                        "versionGroup": "flektor-plugin-sdk",
                        "publishedPath": "plugins/api/Cargo.toml",
                        "artifact": "flektor-plugin-sdk",
                        "install": "cargo add flektor-plugin-sdk@{version}",
                        "verify": "cargo test --locked",
                    },
                    {
                        "path": "engine/host-api/Cargo.toml",
                        "kind": "cargo-package",
                        "selector": "package.version",
                        "ecosystem": "cargo",
                        "product": "flektor-contracts",
                        "versionGroup": "sdk",
                        "publishedPath": "engine/host-api/Cargo.toml",
                        "artifact": "flektor-contracts",
                        "install": "cargo add flektor-contracts@{version}",
                        "verify": "cargo test --locked",
                    },
                    {
                        "path": "engine/core/Cargo.toml",
                        "kind": "cargo-package",
                        "selector": "package.version",
                        "ecosystem": "cargo",
                        "product": "flektor-core",
                        "versionGroup": "sdk",
                        "publishedPath": "engine/core/Cargo.toml",
                        "artifact": "flektor-core",
                        "install": "cargo add flektor-core@{version}",
                        "verify": "cargo test --locked",
                    },
                    {
                        "path": "engine/runtime/Cargo.toml",
                        "kind": "cargo-package",
                        "selector": "package.version",
                        "ecosystem": "cargo",
                        "product": "flektor-runtime",
                        "versionGroup": "sdk",
                        "publishedPath": "engine/runtime/Cargo.toml",
                        "artifact": "flektor-runtime",
                        "install": "cargo add flektor-runtime@{version}",
                        "verify": "cargo test --locked",
                    },
                    {
                        "path": "hosting/Cargo.toml",
                        "kind": "cargo-package",
                        "selector": "package.version",
                        "ecosystem": "cargo",
                        "product": "flektor-host",
                        "versionGroup": "sdk",
                        "publishedPath": "hosting/Cargo.toml",
                        "artifact": "flektor-host",
                        "install": "cargo add flektor-host@{version}",
                        "verify": "cargo test --locked",
                    },
                    {
                        "path": "Cargo.toml",
                        "kind": "cargo-workspace-dependencies",
                        "selector": "workspace.dependencies.path.*.version",
                        "ecosystem": "cargo",
                        "product": "workspace dependencies",
                    },
                    {
                        "path": "sdk/typescript/packages/sdk/package.json",
                        "kind": "npm",
                        "selector": "version",
                        "ecosystem": "npm",
                        "product": "@flektor-io/sdk",
                        "publishedPath": "sdk/typescript/packages/sdk/package.json",
                        "artifact": "@flektor-io/sdk",
                        "install": "npm install @flektor-io/sdk@{version}",
                        "verify": "npm ls @flektor-io/sdk",
                    },
                ],
                "experimentalPaths": [],
                "releaseArtifacts": [
                    {
                        "ecosystem": "contract",
                        "artifact": "Flektor contract bundle",
                        "versionFile": "contracts/1.0.0/contract-baseline.json",
                        "versionSelector": "contractVersion",
                        "install": "Use the bundle embedded in the matching SDK distribution",
                        "verify": "./scripts/check.sh contracts",
                    },
                ],
            },
        )
        self._write(
            "Cargo.toml",
            '[workspace.package]\nversion = "1.2.3"\n\n'
            '[workspace.dependencies]\n'
            'flektor-sdk = { path = "sdk/rust", version = "1.2.3" }\n'
            'flektor-plugin-api = { package = "flektor-plugin-sdk", path = "plugins/api", version = "1.2.3" }\n'
            'flektor-plugin-sdk = { path = "plugins/api", version = "1.2.3" }\n'
            'flektor-contracts = { path = "engine/host-api", version = "1.2.3" }\n'
            'flektor-core = { path = "engine/core", version = "1.2.3" }\n'
            'flektor-runtime = { path = "engine/runtime", version = "1.2.3" }\n'
            'flektor-host = { path = "hosting", version = "1.2.3" }\n'
            'serde = { version = "1", features = ["derive"] }\n',
        )
        self._write(
            "sdk/typescript/packages/sdk/package.json",
            '{\n  "name": "@flektor-io/sdk",\n  "version": "1.2.3",\n  "private": false\n}\n',
        )
        self._write(
            "sdk/rust/Cargo.toml",
            '[package]\nname = "flektor-sdk"\nversion.workspace = true\npublish = false\n',
        )
        self._write(
            "plugins/api/Cargo.toml",
            '[package]\nname = "flektor-plugin-sdk"\nversion = "1.2.3"\npublish = false\n',
        )
        self._write(
            "engine/host-api/Cargo.toml",
            '[package]\nname = "flektor-contracts"\nversion.workspace = true\n',
        )
        self._write(
            "engine/core/Cargo.toml",
            '[package]\nname = "flektor-core"\nversion.workspace = true\n',
        )
        self._write(
            "engine/runtime/Cargo.toml",
            '[package]\nname = "flektor-runtime"\nversion.workspace = true\n',
        )
        self._write(
            "hosting/Cargo.toml",
            '[package]\nname = "flektor-host"\nversion.workspace = true\n',
        )
        (self.root / "CHANGELOG.md").write_text(
            "# Changelog\n\n## 2.0.0\n\n"
            "### Breaking changes\n\n"
            "- **feat(sdk):** change the public package (`abc12345`)\n",
            encoding="utf-8",
        )
        self._write("contracts/1.0.0/contract-baseline.json", {"contractVersion": "1.0.0"})

    def cleanup(self) -> None:
        self.temporary_directory.cleanup()

    def _write(self, relative_path: str, contents: object) -> None:
        path = self.root / relative_path
        path.parent.mkdir(parents=True, exist_ok=True)
        if isinstance(contents, dict):
            path.write_text(json.dumps(contents, indent=2) + "\n", encoding="utf-8")
        else:
            path.write_text(str(contents), encoding="utf-8")
