from __future__ import annotations

import json
import re
import tomllib
from dataclasses import dataclass
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
REGISTRY_PATH = Path("scripts/internal/release-manifests.json")
SEMVER = re.compile(
    r"^(?P<major>0|[1-9]\d*)\.(?P<minor>0|[1-9]\d*)\.(?P<patch>0|[1-9]\d*)"
    r"(?:-(?P<label>alpha|beta|rc)\.(?P<prerelease>0|[1-9]\d*))?$"
)
SUPPORTED_KINDS = {
    "cargo-package",
    "cargo-workspace",
    "cargo-workspace-dependencies",
    "npm",
}
EXPECTED_SELECTORS = {
    "cargo-package": "package.version",
    "cargo-workspace": "workspace.package.version",
    "cargo-workspace-dependencies": "workspace.dependencies.path.*.version",
    "npm": "version",
}
EXPECTED_ECOSYSTEMS = {
    "cargo-package": "cargo",
    "cargo-workspace": "cargo",
    "cargo-workspace-dependencies": "cargo",
    "npm": "npm",
}
RELEASED_CARGO_DEPENDENCIES = {
    "flektor-sdk",
    "flektor-contracts",
    "flektor-core",
    "flektor-runtime",
    "flektor-host",
    "flektor-plugin-api",
    "flektor-plugin-sdk",
    "flektor-http",
    "flektor-s3",
    "flektor-decision-table",
    "flektor-identity-oidc",
    "flektor-provider-http",
    "flektor-provider-aws-s3",
}
IGNORED_DIRECTORIES = {
    ".git",
    ".claude",
    ".codex",
    "node_modules",
    "target",
    "dist",
    "build",
    ".generated",
    "examples",
    "vendor",
    "scripts",
    "tests",
}


class ReleaseVersionError(Exception):
    pass


class VersionMapping:
    @staticmethod
    def parts(version: str) -> tuple[int, int, int, str | None, str | None]:
        match = SEMVER.fullmatch(version)
        if match is None:
            raise ReleaseVersionError(
                f"release version {version!r} must use X.Y.Z or "
                "X.Y.Z-alpha.N, X.Y.Z-beta.N, X.Y.Z-rc.N"
            )
        return (
            int(match.group("major")),
            int(match.group("minor")),
            int(match.group("patch")),
            match.group("label"),
            match.group("prerelease"),
        )

@dataclass(frozen=True)
class ReleaseManifest:
    path: str
    kind: str
    selector: str
    ecosystem: str | None = None
    product: str | None = None
    published_path: str | None = None
    version_group: str = "sdk"

    @classmethod
    def from_mapping(cls, value: dict[str, object]) -> ReleaseManifest:
        return cls(
            path=str(value["path"]),
            kind=str(value["kind"]),
            selector=str(value["selector"]),
            ecosystem=str(value["ecosystem"]) if value.get("ecosystem") else None,
            product=str(value["product"]) if value.get("product") else None,
            published_path=(
                str(value["publishedPath"]) if value.get("publishedPath") else None
            ),
            version_group=str(value.get("versionGroup", "sdk")),
        )

    def read(self, root: Path) -> dict[str, str]:
        path = root / self.path
        if not path.is_file():
            raise ReleaseVersionError(f"release manifest is missing: {self.path}")
        contents = self._read_text(path)
        if self.kind.startswith("cargo-"):
            self._toml(contents, self.path)
        if self.kind == "cargo-package":
            try:
                version = self._toml_section_version(contents, "package")
            except ReleaseVersionError:
                _, _, section = self._section(contents, "package")
                inherited = re.search(
                    r"(?m)^[ \t]*version[ \t]*\.workspace[ \t]*=[ \t]*true[ \t]*(?=\r?$)",
                    section,
                )
                if inherited is None:
                    raise
                version = self._cargo_workspace_version(
                    self._read_text(root / "Cargo.toml")
                )
            return {self.selector: version}
        if self.kind == "cargo-workspace":
            return {self.selector: self._cargo_workspace_version(contents)}
        if self.kind == "cargo-workspace-dependencies":
            return self._cargo_dependency_versions(contents)
        if self.kind == "npm":
            try:
                value = json.loads(contents)["version"]
            except (json.JSONDecodeError, KeyError, TypeError) as error:
                raise ReleaseVersionError(
                    f"{self.path}: selector {self.selector} is missing"
                ) from error
            if not isinstance(value, str):
                raise ReleaseVersionError(f"{self.path}: selector {self.selector} must be a string")
            return {self.selector: value}
        raise ReleaseVersionError(f"{self.path}: unsupported manifest kind {self.kind!r}")

    def write(self, contents: str, version: str) -> str:
        if self.kind.startswith("cargo-"):
            self._toml(contents, self.path)
        if self.kind == "cargo-package":
            _, _, section = self._section(contents, "package")
            if re.search(
                r"(?m)^[ \t]*version[ \t]*\.workspace[ \t]*=[ \t]*true[ \t]*(?=\r?$)",
                section,
            ):
                return contents
            return self._replace_section_version(contents, "package", version)
        if self.kind == "cargo-workspace":
            return self._replace_section_version(contents, "workspace.package", version)
        if self.kind == "cargo-workspace-dependencies":
            return self._replace_cargo_dependency_versions(contents, version)
        if self.kind == "npm":
            pattern = re.compile(
                r'^([ \t]{2}"version"[ \t]*:[ \t]*")[^"]*("[ \t]*,?)(?=\r?$)',
                re.MULTILINE,
            )
            return self._sub_one(pattern, contents, rf"\g<1>{version}\g<2>", self.path)
        raise ReleaseVersionError(f"{self.path}: unsupported manifest kind {self.kind!r}")

    @staticmethod
    def _toml(contents: str, source: str) -> dict:
        try:
            return tomllib.loads(contents)
        except tomllib.TOMLDecodeError as error:
            raise ReleaseVersionError(f"{source}: invalid TOML: {error}") from error

    @classmethod
    def package_version(cls, root: Path, relative: str, expected_name: str) -> str:
        """Resolve a packaged owner's version, including workspace inheritance."""
        package = cls._toml(cls._read_text(root / relative), relative).get("package", {})
        if package.get("name") != expected_name:
            raise ReleaseVersionError(f"{relative}: expected package {expected_name}")
        value = package.get("version")
        if isinstance(value, dict) and set(value) == {"workspace"} and value["workspace"] is True:
            workspace = cls._toml(cls._read_text(root / "Cargo.toml"), "Cargo.toml")
            value = workspace.get("workspace", {}).get("package", {}).get("version")
        if not isinstance(value, str):
            raise ReleaseVersionError(f"{relative}: missing or invalid package version")
        VersionMapping.parts(value)
        return value

    @staticmethod
    def _read_text(path: Path) -> str:
        with path.open("r", encoding="utf-8", newline="") as source:
            return source.read()

    @staticmethod
    def _section(contents: str, section: str) -> tuple[int, int, str]:
        header = re.compile(rf"(?m)^\[{re.escape(section)}\]\s*$")
        match = header.search(contents)
        if match is None:
            raise ReleaseVersionError(f"TOML section [{section}] is missing")
        following = re.search(r"(?m)^\[", contents[match.end() :])
        end = match.end() + following.start() if following else len(contents)
        return match.end(), end, contents[match.end() : end]

    @classmethod
    def _cargo_workspace_version(cls, contents: str) -> str:
        _, _, section = cls._section(contents, "workspace.package")
        return cls._field_version(section, "version", "Cargo.toml [workspace.package]")

    @classmethod
    def _cargo_dependency_versions(cls, contents: str) -> dict[str, str]:
        _, _, section = cls._section(contents, "workspace.dependencies")
        entries = re.finditer(
            r"(?m)^[ \t]*(?P<name>[A-Za-z0-9_-]+)[ \t]*=[ \t]*\{(?P<body>[^\n}]*)\}",
            section,
        )
        versions = {}
        for entry in entries:
            body = entry.group("body")
            if re.search(r"\bpath[ \t]*=", body) is None:
                continue
            version = re.search(r'\bversion[ \t]*=[ \t]*"(?P<version>[^"]+)"', body)
            if version:
                key = f"workspace.dependencies.{entry.group('name')}.version"
                versions[key] = version.group("version")
        return versions

    @staticmethod
    def _field_version(section: str, field: str, source: str) -> str:
        match = re.search(
            rf'(?m)^[ \t]*{re.escape(field)}[ \t]*=[ \t]*"([^"]+)"[ \t]*(?=\r?$)',
            section,
        )
        if match is None:
            raise ReleaseVersionError(f"{source}: selector {field} is missing")
        return match.group(1)

    @classmethod
    def _toml_section_version(cls, contents: str, section_name: str) -> str:
        _, _, section = cls._section(contents, section_name)
        return cls._field_version(section, "version", f"[{section_name}]")

    @classmethod
    def _replace_section_version(cls, contents: str, section_name: str, version: str) -> str:
        start, end, section = cls._section(contents, section_name)
        updated = cls._sub_one(
            re.compile(r'(?m)^([ \t]*version[ \t]*=[ \t]*")[^"]*("[ \t]*)(?=\r?$)'),
            section,
            rf"\g<1>{version}\g<2>",
            f"[{section_name}]",
        )
        return contents[:start] + updated + contents[end:]

    @classmethod
    def _replace_cargo_dependency_versions(cls, contents: str, version: str) -> str:
        start, end, section = cls._section(contents, "workspace.dependencies")
        dependency_names = {
            entry.group("name")
            for line in section.splitlines()
            if (entry := re.match(r"[ \t]*(?P<name>[A-Za-z0-9_-]+)[ \t]*=[ \t]*\{", line))
            and re.search(r"\bpath[ \t]*=", line)
            and re.search(r'\bversion[ \t]*=[ \t]*"[^"]+"', line)
            and entry.group("name") in RELEASED_CARGO_DEPENDENCIES
        }
        return cls._replace_named_cargo_dependency_versions(
            contents, {name: version for name in dependency_names}
        )

    @classmethod
    def _replace_named_cargo_dependency_versions(
        cls, contents: str, versions: dict[str, str]
    ) -> str:
        start, end, section = cls._section(contents, "workspace.dependencies")
        pattern = re.compile(r'\bversion[ \t]*=[ \t]*"[^"]+"')
        lines = []
        replaced: set[str] = set()
        for line in section.splitlines(keepends=True):
            entry = re.match(r"[ \t]*(?P<name>[A-Za-z0-9_-]+)[ \t]*=[ \t]*\{", line)
            if entry and entry.group("name") in versions and re.search(r"\bpath[ \t]*=", line):
                name = entry.group("name")
                line, replacements = pattern.subn(
                    f'version = "{versions[name]}"', line, count=1
                )
                if replacements == 1:
                    replaced.add(name)
            lines.append(line)
        updated = "".join(lines)
        missing = set(versions) - replaced
        if missing:
            raise ReleaseVersionError(
                "Cargo.toml [workspace.dependencies] is missing version selectors for: "
                + ", ".join(sorted(missing))
            )
        return contents[:start] + updated + contents[end:]

    @staticmethod
    def _sub_one(pattern: re.Pattern[str], contents: str, replacement: str, source: str) -> str:
        updated, count = pattern.subn(replacement, contents)
        if count != 1:
            raise ReleaseVersionError(f"{source}: version selector did not match exactly once")
        return updated
