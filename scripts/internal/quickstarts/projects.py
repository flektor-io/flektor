from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
import tarfile
from pathlib import Path

from .models import ArtifactSet, ExternalProject, QuickstartSpec
from .artifacts import RUST_PUBLIC_PACKAGES


class ProjectBoundary:
    def __init__(self, repository_root: Path) -> None:
        self.repository_root = repository_root.resolve()

    def validate(self, project: Path, require_external: bool = True) -> None:
        if require_external and project.resolve().is_relative_to(self.repository_root):
            raise ValueError("quickstart consumer must be outside the repository checkout")
        for source in project.rglob("*"):
            relative_parts = source.relative_to(project).parts
            if {"target", "node_modules", ".git"}.intersection(relative_parts):
                continue
            if not source.is_file():
                continue
            try:
                content = source.read_text(encoding="utf-8")
            except UnicodeDecodeError:
                continue
            if str(self.repository_root) in content:
                raise ValueError(f"quickstart references the repository checkout: {source.name}")
        self._validate_manifests(project)

    @staticmethod
    def _validate_manifests(project: Path) -> None:
        cargo_manifest = project / "Cargo.toml"
        if cargo_manifest.is_file() and re.search(
            r"(?m)^\s*flektor-sdk\s*=.*\bpath\s*=", cargo_manifest.read_text(encoding="utf-8")
        ):
            raise ValueError("quickstart Cargo.toml must depend on the published SDK")

        node_manifest = project / "package.json"
        if node_manifest.is_file():
            package = json.loads(node_manifest.read_text(encoding="utf-8"))
            dependencies = package.get("dependencies", {})
            sdk = dependencies.get("@flektor-io/sdk", "")
            if str(sdk).startswith(("file:", "workspace:")):
                raise ValueError("quickstart package.json must depend on the published SDK")


def npm_uses_install_script_policy(version: str) -> bool:
    match = re.match(r"^(\d+)\.", version.strip())
    if match is None:
        raise ValueError(f"cannot parse npm version: {version!r}")
    return int(match.group(1)) >= 11


def replace_published_rust_sdk_dependency(content: str, package_path: str) -> str:
    content, replacements = re.subn(
        r'(flektor-sdk\s*=\s*\{\s*)version\s*=\s*"[^"]+"',
        rf"\1path = {package_path}",
        content,
    )
    if replacements == 0:
        content, replacements = re.subn(
            r'(?m)^(flektor-sdk[ \t]*=[ \t]*)"[^"]+"[ \t]*$',
            rf"\1{{ path = {package_path} }}",
            content,
        )
    if replacements == 0:
        raise ValueError("Rust quickstart manifest does not declare a published SDK dependency")
    return content


class ProjectInstaller:
    def __init__(self, repository_root: Path, boundary: ProjectBoundary) -> None:
        self.repository_root = repository_root
        self.boundary = boundary

    def prepare(
        self,
        spec: QuickstartSpec,
        temporary_root: Path,
        artifacts: ArtifactSet,
    ) -> ExternalProject:
        self.boundary.validate(spec.project, require_external=False)
        destination = temporary_root / spec.language
        shutil.copytree(spec.project, destination)
        self.boundary.validate(destination)
        artifact = artifacts.for_language(spec.language)
        environment = os.environ.copy()
        if spec.language == "typescript":
            environment["FLEKTOR_CACHE_DIR"] = str(destination.parent / "runtime-cache")
        commands = self._install(spec.language, destination, artifact, environment)
        return ExternalProject(
            language=spec.language,
            root=destination,
            source=destination / spec.source.relative_to(spec.project),
            commands=commands,
            environment=environment,
        )

    def _install(
        self,
        language: str,
        project: Path,
        artifact: Path,
        environment: dict[str, str],
    ) -> tuple[tuple[str, ...], ...]:
        if language == "rust":
            self._install_rust(project, artifact, environment)
            return self._rust_commands(project)
        if language == "typescript":
            self._install_typescript(project, artifact, environment)
            # The guide runs the same program directly in Node.js, without a build step.
            shutil.copyfile(project / "src/main.ts", project / "src/main.mjs")
            return (
                ("node", "src/main.mjs"),
                ("npm", "run", "test"),
                ("npm", "run", "build"),
                ("npm", "start"),
            )
        raise ValueError(f"unsupported quickstart language: {language}")

    @staticmethod
    def _rust_commands(project: Path) -> tuple[tuple[str, ...], ...]:
        commands: list[tuple[str, ...]] = []
        for test in ("workflow_testing", "consumer_tasks"):
            if (project / f"tests/{test}.rs").is_file():
                commands.append(("cargo", "test", "--offline", "--locked", "--test", test))
        commands.append(("cargo", "run", "--offline", "--locked"))
        return tuple(commands)

    def _install_rust(self, project: Path, artifact: Path, environment: dict[str, str]) -> None:
        extracted_packages = project.parent / "rust-artifact"
        extracted_packages.mkdir(parents=True, exist_ok=True)
        package_roots: dict[str, Path] = {}
        for package_name in RUST_PUBLIC_PACKAGES:
            archives = sorted(artifact.glob(f"{package_name}-[0-9]*.crate"))
            if len(archives) != 1:
                raise ValueError(
                    f"Rust artifact bundle must contain one {package_name} archive; found {len(archives)}"
                )
            package_roots[package_name] = self._extract_crate(
                archives[0], extracted_packages / package_name
            )
        extracted = package_roots["flektor-sdk"]
        manifest = project / "Cargo.toml"
        content = manifest.read_text(encoding="utf-8")
        path = json.dumps(extracted.as_posix())
        content = replace_published_rust_sdk_dependency(content, path)
        content += "\n[patch.crates-io]\n"
        for package_name in RUST_PUBLIC_PACKAGES:
            if package_name == "flektor-sdk":
                continue
            path = json.dumps(package_roots[package_name].as_posix())
            content += f'{package_name} = {{ path = {path} }}\n'
        manifest.write_text(content, encoding="utf-8")
        environment["CARGO_TARGET_DIR"] = str(project.parent.parent / "cargo-target")
        subprocess.run(
            ["cargo", "generate-lockfile", "--offline"],
            cwd=project,
            env=environment,
            check=True,
        )

    @staticmethod
    def _extract_crate(archive: Path, destination: Path) -> Path:
        destination.mkdir(parents=True, exist_ok=True)
        with tarfile.open(archive, "r:gz") as crate:
            members = crate.getmembers()
            root_name = members[0].name.split("/", 1)[0]
            for member in members:
                target = destination / member.name
                if not target.resolve().is_relative_to(destination.resolve()):
                    raise ValueError(f"Rust crate contains an escaping path: {member.name}")
                if member.isdir():
                    target.mkdir(parents=True, exist_ok=True)
                elif member.isfile():
                    target.parent.mkdir(parents=True, exist_ok=True)
                    source = crate.extractfile(member)
                    if source is not None:
                        target.write_bytes(source.read())
                else:
                    raise ValueError(f"Rust crate contains an unsupported entry: {member.name}")
        return destination / root_name

    @staticmethod
    def _install_typescript(
        project: Path, artifact: Path, environment: dict[str, str]
    ) -> None:
        manifest = project / "package.json"
        package = json.loads(manifest.read_text(encoding="utf-8"))
        package.setdefault("dependencies", {})["@flektor-io/sdk"] = f"file:{artifact.resolve()}"
        version = subprocess.run(
            ["npm", "--version"], check=True, capture_output=True, text=True
        ).stdout.strip()
        if npm_uses_install_script_policy(version):
            allow_scripts = package.setdefault("allowScripts", {})
            if not isinstance(allow_scripts, dict):
                raise ValueError("npm package.json allowScripts must be an object")
            allow_scripts["koffi"] = True
        manifest.write_text(json.dumps(package, indent=2) + "\n", encoding="utf-8")
        subprocess.run(
            ["npm", "install", "--no-audit", "--no-fund"],
            cwd=project,
            env=environment,
            check=True,
        )
