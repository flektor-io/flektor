from __future__ import annotations

import json
import os
import shutil
import subprocess
from pathlib import Path
from typing import Sequence

try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib

from .models import ArtifactSet

RUST_PUBLIC_PACKAGES = (
    "flektor-plugin-sdk",
    "flektor-contracts",
    "flektor-core",
    "flektor-runtime",
    "flektor-host",
    "flektor-sdk",
)


class ArtifactBuilder:
    def __init__(self, repository_root: Path, output_root: Path) -> None:
        self.repository_root = repository_root
        self.output_root = output_root

    def build(self, languages: Sequence[str]) -> ArtifactSet:
        shutil.rmtree(self.output_root, ignore_errors=True)
        self.output_root.mkdir(parents=True)
        if any(language != "rust" for language in languages):
            self._build_native_host_assets()

        builders = {
            "rust": self._build_rust,
            "typescript": self._build_typescript,
        }
        artifacts: dict[str, Path] = {}
        for language in languages:
            try:
                builder = builders[language]
            except KeyError as error:
                raise ValueError(f"unsupported quickstart language: {language}") from error
            artifacts[language] = builder()
        return ArtifactSet(artifacts)

    def _build_native_host_assets(self) -> None:
        print("Building and staging the local Core bridge artifact", flush=True)
        self._run(
            ["python3", "scripts/release/package_native_hosts.py"],
            extra_environment={"FLEKTOR_SKIP_NATIVE_BUILD": "0"},
        )

    def _build_rust(self) -> Path:
        print("Packaging the publishable Rust crates", flush=True)
        artifact = self.output_root / "rust"
        artifact.mkdir()
        for package in RUST_PUBLIC_PACKAGES:
            command = ["cargo"]
            patch_packages = RUST_PUBLIC_PACKAGES
            if package == "flektor-host":
                patch_packages += ("flektor-hosting-testkit",)
            for dependency in patch_packages:
                dependency_root = Path(self._manifest_path(dependency)).parent.as_posix()
                command.extend(
                    [
                        "--config",
                        f'patch.crates-io.{dependency}.path="{dependency_root}"',
                    ]
                )
            if package in ("flektor-host", "flektor-sdk"):
                # Their optional `rdkafka` dependency resolves to the vendored source, which the
                # lockfile has, so the offline packaging needs no registry entry for it.
                command.extend(
                    [
                        "--config",
                        "patch.crates-io.rdkafka.path="
                        '"connectors/messaging/provider/vendor/rdkafka"',
                    ]
                )
            command.extend(
                [
                    "package",
                    "--package",
                    package,
                    "--locked",
                    "--offline",
                    "--no-verify",
                    "--allow-dirty",
                    "--target-dir",
                    "target",
                ]
            )
            self._run(command)
            package_manifest = tomllib.loads(
                (self.repository_root / self._manifest_path(package)).read_text(
                    encoding="utf-8"
                )
            )
            package_version = package_manifest["package"]["version"]
            if isinstance(package_version, dict) and package_version.get("workspace"):
                workspace_manifest = tomllib.loads(
                    (self.repository_root / "Cargo.toml").read_text(encoding="utf-8")
                )
                package_version = workspace_manifest["workspace"]["package"]["version"]
            archive = (
                self.repository_root
                / "target/package"
                / f"{package}-{package_version}.crate"
            )
            if not archive.is_file():
                raise FileNotFoundError(f"Cargo package did not produce {archive}")
            shutil.copyfile(archive, artifact / archive.name)
        return artifact

    @staticmethod
    def _manifest_path(package: str) -> str:
        return {
            "flektor-plugin-sdk": "plugins/api/Cargo.toml",
            "flektor-contracts": "engine/host-api/Cargo.toml",
            "flektor-core": "engine/core/Cargo.toml",
            "flektor-runtime": "engine/runtime/Cargo.toml",
            "flektor-host": "hosting/Cargo.toml",
            "flektor-sdk": "sdk/rust/Cargo.toml",
            "flektor-hosting-testkit": "hosting/testkit/Cargo.toml",
        }[package]

    def _build_typescript(self) -> Path:
        sdk_root = self.repository_root / "sdk/typescript"
        package_root = sdk_root / "packages/sdk"
        print("Building the TypeScript SDK tarball", flush=True)
        self._run(["bun", "install", "--frozen-lockfile"], cwd=sdk_root)
        self._run(["bun", "run", "generate"], cwd=sdk_root)
        self._run(["bun", "run", "generate:wasm"], cwd=sdk_root)
        self._run(["bun", "run", "generate:wasm-kernel"], cwd=sdk_root)
        self._run(
            ["bun", "run", "build"],
            cwd=package_root,
            extra_environment={"RAYON_NUM_THREADS": "1"},
        )
        pack_directory = self.output_root / "typescript"
        pack_directory.mkdir()
        result = subprocess.run(
            ["npm", "pack", "--json", "--pack-destination", str(pack_directory)],
            cwd=package_root,
            check=True,
            capture_output=True,
            text=True,
        )
        archive_name = json.loads(result.stdout)[0]["filename"]
        archive = pack_directory / archive_name
        if not archive.is_file():
            raise FileNotFoundError(f"npm pack did not produce {archive}")
        return archive

    def _run(
        self,
        command: Sequence[str],
        cwd: Path | None = None,
        extra_environment: dict[str, str] | None = None,
    ) -> None:
        environment = None
        if extra_environment:
            environment = os.environ.copy()
            environment.update(extra_environment)
        subprocess.run(
            command,
            cwd=cwd or self.repository_root,
            env=environment,
            check=True,
        )
