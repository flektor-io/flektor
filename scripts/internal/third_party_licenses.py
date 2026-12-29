#!/usr/bin/env python3
"""Build deterministic third-party notices from locked SDK dependencies."""

from __future__ import annotations

import hashlib
import itertools
import json
import re
import subprocess
import tarfile
import zipfile
from dataclasses import dataclass, field
from datetime import date, datetime, timezone
from enum import Enum
from pathlib import Path, PurePosixPath
from typing import Any, Iterable, Sequence

try:
    import tomllib
except ModuleNotFoundError:
    import tomli as tomllib


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
NOTICE_FILENAME = "THIRD-PARTY-NOTICES.txt"
LICENSE_FILENAME_PATTERN = re.compile(r"(^|/)(license|licence|notice|copying)([-_.].*)?$", re.I)
COPYRIGHT_PATTERN = re.compile(r"(?im)^\s*(?:copyright\s*(?:\(c\)|©)?\s*|©\s*)\d{4}(?:[-–]\d{4})?\s+[^\r\n]{1,160}$")
SPDX_NAME_MAP = {
    "apache license, version 2.0": "Apache-2.0",
    "the apache software license, version 2.0": "Apache-2.0",
    "apache license 2.0": "Apache-2.0",
    "mit license": "MIT",
    "mit": "MIT",
    "bsd 3-clause \"new\" or \"revised\" license": "BSD-3-Clause",
    "bsd 3-clause license": "BSD-3-Clause",
    "bsd 2-clause \"simplified\" license": "BSD-2-Clause",
    "isc license": "ISC",
    "isc": "ISC",
    "zlib license": "Zlib",
    "mozilla public license 2.0": "MPL-2.0",
}


class Ecosystem(str, Enum):
    RUST = "Rust"
    TYPESCRIPT = "TypeScript"


@dataclass(frozen=True, order=True)
class ComponentIdentity:
    name: str
    version: str

    @property
    def normalized_name(self) -> str:
        return self.name.strip().casefold().replace("_", "-")


@dataclass(frozen=True)
class NoticeComponent:
    identity: ComponentIdentity
    ecosystem: Ecosystem
    license_id: str
    copyright_holders: tuple[str, ...]
    license_text: str
    note: str | None = None

    def sort_key(self) -> tuple[str, str, str]:
        return (self.identity.normalized_name, self.identity.version, self.ecosystem.value)


@dataclass(frozen=True)
class LicenseException:
    ecosystem: Ecosystem
    name: str
    version: str
    license_id: str
    reason: str
    expires: date
    license_text_file: str | None = None

    def matches(self, identity: ComponentIdentity, ecosystem: Ecosystem | None = None) -> bool:
        return (
            identity.normalized_name == self.name.strip().casefold().replace("_", "-")
            and identity.version == self.version
            and (ecosystem is None or ecosystem == self.ecosystem)
        )


@dataclass(frozen=True)
class LicensePolicy:
    allowed: tuple[str, ...]
    exceptions: tuple[LicenseException, ...] = ()

    @classmethod
    def from_deny_file(cls, path: Path) -> LicensePolicy:
        data = tomllib.loads(path.read_text(encoding="utf-8"))
        allowed = tuple(data.get("licenses", {}).get("allow", ()))
        if not allowed:
            raise ValueError(f"{path} does not define licenses.allow")
        exception_path = path.with_name("license-policy.toml")
        exception_data = tomllib.loads(exception_path.read_text(encoding="utf-8")) if exception_path.is_file() else {}
        exceptions = tuple(
            LicenseException(
                Ecosystem(item["ecosystem"]),
                item["name"],
                item["version"],
                item["license"],
                item["reason"],
                date.fromisoformat(item["expires"]),
                item.get("text_file"),
            )
            for item in exception_data.get("exceptions", [])
        )
        return cls(allowed, exceptions)

    def choose(
        self,
        expression: str | None,
        identity: ComponentIdentity | None = None,
        ecosystem: Ecosystem | None = None,
        as_of: date | None = None,
    ) -> str | None:
        if not expression or expression.casefold() in {"unknown", "noassertion", "none"}:
            return None
        valid_exceptions = tuple(
            item for item in self.exceptions
            if item.expires >= (as_of or datetime.now(timezone.utc).date())
            and identity is not None
            and item.matches(identity, ecosystem)
        )
        allowed = set(self.allowed)
        allowed.update(item.license_id for item in valid_exceptions)
        choices = LicenseExpressionParser.parse(expression).allowed_choices(allowed)
        if not choices:
            return None
        selected = min(choices, key=self._choice_rank)
        return " AND ".join(sorted(selected, key=lambda value: (self._priority(value), value)))

    def exception_for(
        self,
        identity: ComponentIdentity,
        license_id: str,
        ecosystem: Ecosystem | None = None,
        as_of: date | None = None,
    ) -> LicenseException | None:
        current_date = as_of or datetime.now(timezone.utc).date()
        return next(
            (
                item for item in self.exceptions
                if item.license_id == license_id and item.expires >= current_date and item.matches(identity, ecosystem)
            ),
            None,
        )

    def _choice_rank(self, selected: frozenset[str]) -> tuple[int, int, tuple[str, ...]]:
        return (len(selected), sum(self._priority(item) for item in selected), tuple(sorted(selected)))

    @staticmethod
    def _priority(license_id: str) -> int:
        try:
            return ("MIT", "Apache-2.0", "BSD-3-Clause", "BSD-2-Clause").index(license_id)
        except ValueError:
            return 20


@dataclass
class NoticeDocument:
    components: list[NoticeComponent] = field(default_factory=list)

    def extend(self, components: Iterable[NoticeComponent]) -> None:
        by_identity = {
            (component.identity.normalized_name, component.identity.version, component.ecosystem): component
            for component in self.components
        }
        for component in components:
            key = (component.identity.normalized_name, component.identity.version, component.ecosystem)
            by_identity[key] = component
        self.components = list(by_identity.values())

    def render(self) -> str:
        sorted_components = sorted(self.components, key=NoticeComponent.sort_key)
        text_groups: dict[str, tuple[str, list[str]]] = {}
        lines = [
            "THIRD-PARTY NOTICES",
            "===================",
            "",
            "Flektor includes the third-party components listed below. The license text for each",
            "distinct license is included once after the component inventory.",
            "",
            "Components",
            "----------",
        ]
        for component in sorted_components:
            lines.extend(
                [
                    f"{component.identity.name} {component.identity.version} ({component.ecosystem.value})",
                    f"  License: {component.license_id}",
                    "  Copyright: " + ("; ".join(holder.rstrip() for holder in component.copyright_holders) if component.copyright_holders else "No copyright statement supplied in package metadata or license text."),
                ]
            )
            if component.note:
                lines.append(f"  Review: {component.note}")
            license_text = self._normalize_license_text(component.license_text)
            digest = hashlib.sha256(license_text.encode("utf-8")).hexdigest()
            if digest not in text_groups:
                text_groups[digest] = (license_text, [])
            labels = text_groups[digest][1]
            if component.license_id not in labels:
                labels.append(component.license_id)
            lines.append("")
        lines.extend(["License texts", "-------------", ""])
        for text, labels in sorted(text_groups.values(), key=lambda item: tuple(sorted(item[1]))):
            lines.extend([f"[{', '.join(sorted(labels))}]", "", text.rstrip(), ""])
        rendered_lines = "\n".join(lines).splitlines()
        return "\n".join(line.rstrip() for line in rendered_lines).rstrip() + "\n"

    @staticmethod
    def _normalize_license_text(text: str) -> str:
        normalized_lines = text.replace("\r\n", "\n").replace("\r", "\n").split("\n")
        return "\n".join(line.rstrip() for line in normalized_lines)


class LicenseTextReader:
    def read_directory(self, directory: Path) -> str | None:
        candidates = sorted(
            (path for path in directory.rglob("*") if path.is_file() and self._is_license_path(path)),
            key=self._path_priority,
        )
        for path in candidates:
            try:
                text = path.read_text(encoding="utf-8", errors="replace").strip()
            except OSError:
                continue
            if text:
                return text
        return None

    def read_directory_for(self, directory: Path, expression: str) -> str | None:
        identifiers = [item.strip().strip("() ") for item in re.split(r"\s+AND\s+", expression)]
        return self._combine_matching(
            [path.read_text(encoding="utf-8", errors="replace").strip() for path in self._directory_candidates(directory)],
            identifiers,
        )

    def read_archive_for(self, path: Path, expression: str) -> str | None:
        identifiers = [item.strip().strip("() ") for item in re.split(r"\s+AND\s+", expression)]
        texts: list[str] = []
        try:
            if zipfile.is_zipfile(path):
                with zipfile.ZipFile(path) as archive:
                    for name in sorted(archive.namelist(), key=self._string_path_priority):
                        if self._is_license_path(Path(name)) and not name.endswith("/"):
                            texts.append(archive.read(name).decode("utf-8", errors="replace").strip())
            else:
                with tarfile.open(path, "r:*") as archive:
                    members = sorted(
                        (item for item in archive.getmembers() if item.isfile() and self._is_license_path(Path(item.name))),
                        key=lambda item: self._string_path_priority(item.name),
                    )
                    for member in members:
                        stream = archive.extractfile(member)
                        if stream is not None:
                            with stream:
                                texts.append(stream.read().decode("utf-8", errors="replace").strip())
        except (OSError, tarfile.TarError, zipfile.BadZipFile):
            return None
        return self._combine_matching(texts, identifiers)

    def _directory_candidates(self, directory: Path) -> list[Path]:
        candidates = [path for path in directory.rglob("*") if path.is_file() and self._is_license_path(path)]
        return sorted(candidates, key=self._path_priority)

    @staticmethod
    def _combine_matching(texts: Iterable[str], identifiers: Sequence[str]) -> str | None:
        available = [text for text in texts if text]
        selected: list[str] = []
        for identifier in identifiers:
            matching = next((text for text in available if LicenseExpressionReader.infer(text) == identifier), None)
            if matching is None:
                return None
            if matching not in selected:
                selected.append(matching)
        return "\n\n".join(selected) if selected else None

    def read_archive(self, path: Path) -> str | None:
        try:
            if zipfile.is_zipfile(path):
                with zipfile.ZipFile(path) as archive:
                    entries = [name for name in archive.namelist() if self._is_license_path(Path(name))]
                    for name in sorted(entries, key=self._string_path_priority):
                        if "!" in name or name.endswith("/"):
                            continue
                        data = archive.read(name)
                        text = data.decode("utf-8", errors="replace").strip()
                        if text:
                            return text
            with tarfile.open(path, "r:*") as archive:
                entries = [member for member in archive.getmembers() if member.isfile() and self._is_license_path(Path(member.name))]
                for member in sorted(entries, key=lambda item: self._string_path_priority(item.name)):
                    stream = archive.extractfile(member)
                    if stream is not None:
                        with stream:
                            text = stream.read().decode("utf-8", errors="replace").strip()
                        if text:
                            return text
        except (OSError, tarfile.TarError, zipfile.BadZipFile):
            return None
        return None

    @staticmethod
    def _is_license_path(path: Path) -> bool:
        return bool(LICENSE_FILENAME_PATTERN.search(path.as_posix()))

    @staticmethod
    def _string_path_priority(value: str) -> tuple[int, int, str]:
        name = PurePosixPath(value).name.casefold()
        priority = 0 if name == "license" else 1 if name.startswith("license") else 2 if "notice" in name else 3
        return (priority, len(value.split("/")), value.casefold())

    @classmethod
    def _path_priority(cls, path: Path) -> tuple[int, int, str]:
        return cls._string_path_priority(path.as_posix())


class CopyrightExtractor:
    def extract(self, text: str | None, metadata: Iterable[str] = ()) -> tuple[str, ...]:
        found = [item.strip() for item in COPYRIGHT_PATTERN.findall(text or "") if item.strip()]
        found.extend(item.strip() for item in metadata if item and item.strip())
        return tuple(dict.fromkeys(found))


class LicenseExpressionReader:
    def __init__(self, policy: LicensePolicy):
        self.policy = policy

    def choose(
        self,
        expression: str | None,
        text: str | None = None,
        identity: ComponentIdentity | None = None,
        ecosystem: Ecosystem | None = None,
    ) -> str:
        selected = self.policy.choose(expression, identity, ecosystem)
        if selected:
            return selected
        inferred = self.infer(text or "")
        selected = self.policy.choose(inferred, identity, ecosystem)
        if selected:
            return selected
        context = (
            f" for {identity.name} {identity.version} ({ecosystem.value})"
            if identity is not None and ecosystem is not None
            else ""
        )
        raise ValueError(f"license is unknown or disallowed: {expression or 'UNKNOWN'}{context}")

    @staticmethod
    def infer(text: str) -> str | None:
        lowered = text.casefold()
        if "llvm exceptions to the apache 2.0 license" in lowered:
            return "Apache-2.0 WITH LLVM-exception"
        if "mit no attribution" in lowered:
            return "MIT-0"
        if "permission is hereby granted, free of charge" in lowered or "mit license" in lowered:
            return "MIT"
        if "apache license" in lowered and "version 2.0" in lowered:
            return "Apache-2.0"
        if "redistribution and use in source and binary forms" in lowered:
            if "neither the name" in lowered or "neither the names" in lowered:
                return "BSD-3-Clause"
            return "BSD-2-Clause"
        if "permission to use, copy, modify, and/or distribute" in lowered:
            if "provided that the above copyright notice and this permission notice appear in all copies" in lowered:
                return "ISC"
            return "0BSD"
        if "mozilla public license" in lowered:
            return "MPL-2.0"
        if "this software is provided 'as-is'" in lowered or 'this software is provided "as-is"' in lowered:
            return "Zlib"
        if "unicode license v3" in lowered:
            return "Unicode-3.0"
        if "this is free and unencumbered software released into the public domain" in lowered:
            return "Unlicense"
        if "cc0 1.0 universal" in lowered:
            return "CC0-1.0"
        if "community data license agreement permissive 2.0" in lowered:
            return "CDLA-Permissive-2.0"
        return None


class LicenseTextCatalog:
    @staticmethod
    def text_for(expression: str, texts: dict[str, str]) -> str | None:
        identifiers = [item.strip() for item in expression.split(" AND ")]
        if any(identifier not in texts for identifier in identifiers):
            return None
        return "\n\n".join(dict.fromkeys(texts[identifier] for identifier in identifiers))


@dataclass(frozen=True)
class LicenseExpressionParser:
    operator: str
    children: tuple[LicenseExpressionParser, ...] = ()
    identifier: str | None = None

    @classmethod
    def parse(cls, expression: str) -> LicenseExpressionParser:
        tokens = re.findall(r"\(|\)|\bAND\b|\bOR\b|\bWITH\b|[A-Za-z0-9][A-Za-z0-9.+:-]*", expression)
        parser = _LicenseExpressionTokenParser(tokens)
        result = parser.read_or()
        if parser.position != len(tokens):
            raise ValueError(f"invalid SPDX expression: {expression}")
        return result

    def allowed_choices(self, allowed: set[str]) -> list[frozenset[str]]:
        if self.operator == "license":
            return [frozenset((self.identifier,))] if self.identifier in allowed else []
        choices = [child.allowed_choices(allowed) for child in self.children]
        if self.operator == "or":
            return list(dict.fromkeys(choice for child_choices in choices for choice in child_choices))
        if any(not child_choices for child_choices in choices):
            return []
        combinations = itertools.product(*choices)
        return list(dict.fromkeys(frozenset().union(*combination) for combination in combinations))


class _LicenseExpressionTokenParser:
    def __init__(self, tokens: Sequence[str]):
        self.tokens = tokens
        self.position = 0

    def read_or(self) -> LicenseExpressionParser:
        expressions = [self.read_and()]
        while self._take("OR"):
            expressions.append(self.read_and())
        return expressions[0] if len(expressions) == 1 else LicenseExpressionParser("or", tuple(expressions))

    def read_and(self) -> LicenseExpressionParser:
        expressions = [self.read_primary()]
        while self._take("AND"):
            expressions.append(self.read_primary())
        return expressions[0] if len(expressions) == 1 else LicenseExpressionParser("and", tuple(expressions))

    def read_primary(self) -> LicenseExpressionParser:
        if self._take("("):
            expression = self.read_or()
            if not self._take(")"):
                raise ValueError("unclosed SPDX license expression group")
            return expression
        if self.position >= len(self.tokens):
            raise ValueError("unexpected end of SPDX license expression")
        identifier = self.tokens[self.position]
        if identifier in {"AND", "OR", "WITH", ")"}:
            raise ValueError("unexpected SPDX operator")
        self.position += 1
        if self._take("WITH"):
            if self.position >= len(self.tokens):
                raise ValueError("missing SPDX exception identifier")
            identifier = f"{identifier} WITH {self.tokens[self.position]}"
            self.position += 1
        return LicenseExpressionParser("license", identifier=identifier)

    def _take(self, expected: str) -> bool:
        if self.position < len(self.tokens) and self.tokens[self.position] == expected:
            self.position += 1
            return True
        return False


class CargoAboutCollector:
    def __init__(self, repository_root: Path, policy: LicensePolicy):
        self.repository_root = repository_root
        self.policy = policy
        self.expressions = LicenseExpressionReader(policy)
        self.copyrights = CopyrightExtractor()
        self._cache: dict[tuple[Path, tuple[str, ...], str | None], dict[str, Any]] = {}

    def collect(self, manifest: Path, features: Sequence[str] = (), target: str | None = None) -> list[NoticeComponent]:
        data = self._about(manifest, features, target)
        components: list[NoticeComponent] = []
        for item in data.get("crates", []):
            package = item.get("package", {})
            if package.get("source") is None:
                continue
            name = str(package.get("name", ""))
            version = str(package.get("version", ""))
            selected = self.expressions.choose(
                item.get("license"), None, ComponentIdentity(name, version), Ecosystem.RUST
            )
            license_text = self._license_text_for(data, package, selected)
            if not license_text:
                raise ValueError(f"cargo-about omitted license text {selected} for {name} {version}")
            authors = package.get("authors", [])
            holders = tuple(f"Copyright holders listed by Cargo: {author}" for author in authors if author)
            components.append(
                NoticeComponent(
                    ComponentIdentity(name, version), Ecosystem.RUST, selected,
                    self.copyrights.extract(license_text, holders), license_text,
                )
            )
        return components

    @staticmethod
    def _license_text_for(data: dict[str, Any], package: dict[str, Any], expression: str) -> str | None:
        identifiers = [item.strip() for item in expression.split(" AND ")]
        selected_texts: list[str] = []
        for identifier in identifiers:
            matching = next(
                (
                    license_item["text"]
                    for license_item in data.get("licenses", [])
                    if license_item.get("id") == identifier
                    and any(
                        used.get("crate", {}).get("name") == package.get("name")
                        and used.get("crate", {}).get("version") == package.get("version")
                        for used in license_item.get("used_by", [])
                    )
                    and license_item.get("text")
                ),
                None,
            )
            if matching is None:
                matching = next(
                    (entry.get("text") for entry in data.get("licenses", []) if entry.get("id") == identifier and entry.get("text")),
                    None,
                )
            if matching is None and " WITH " in identifier:
                matching = CargoAboutCollector._find_license_text(data, identifier)
            if matching is None:
                return None
            selected_texts.append(str(matching))
        return "\n\n".join(dict.fromkeys(selected_texts)) or None

    @staticmethod
    def _find_license_text(data: dict[str, Any], identifier: str) -> str | None:
        for item in data.get("crates", []):
            manifest = item.get("package", {}).get("manifest_path")
            if not isinstance(manifest, str):
                continue
            directory = Path(manifest).parent
            for path in directory.iterdir() if directory.is_dir() else ():
                if path.is_file() and LicenseTextReader._is_license_path(path):
                    try:
                        text = path.read_text(encoding="utf-8", errors="replace").strip()
                    except OSError:
                        continue
                    if LicenseExpressionReader.infer(text) == identifier:
                        return text
        return None

    def license_texts(self, manifest: Path) -> dict[str, str]:
        data = self._about(manifest, (), None)
        texts: dict[str, str] = {}
        for item in data.get("licenses", []):
            identifier = item.get("id")
            text = item.get("text")
            if identifier and text and (identifier not in texts or item.get("first_of_kind")):
                texts[str(identifier)] = str(text)
        return texts

    def _about(self, manifest: Path, features: Sequence[str], target: str | None) -> dict[str, Any]:
        key = (manifest, tuple(features), target)
        if key in self._cache:
            return self._cache[key]
        command = [
            "cargo-about", "generate", "--manifest-path", str(manifest), "--config",
            str(self.repository_root / "about.toml"), "--format", "json", "--locked",
        ]
        if features:
            command.extend(["--features", " ".join(features)])
        elif manifest == self.repository_root / "Cargo.toml":
            command.append("--all-features")
        if target:
            command.extend(["--target", target])
        result = subprocess.run(command, cwd=self.repository_root, check=True, capture_output=True, text=True)
        data = json.loads(result.stdout)
        self._cache[key] = data
        return data


class TypeScriptCollector:
    def __init__(self, repository_root: Path, policy: LicensePolicy, canonical_texts: dict[str, str]):
        self.repository_root = repository_root
        self.policy = policy
        self.expressions = LicenseExpressionReader(policy)
        self.copyrights = CopyrightExtractor()
        self.canonical_texts = canonical_texts
        self.node_modules = repository_root / "sdk/typescript/node_modules"

    def collect(self) -> list[NoticeComponent]:
        manifest = self.repository_root / "sdk/typescript/packages/sdk/package.json"
        root = json.loads(manifest.read_text(encoding="utf-8"))
        queue = [
            (name, manifest.parent)
            for name in (*root.get("dependencies", {}), *root.get("optionalDependencies", {}))
        ]
        return self._collect_dependencies(queue)

    def _collect_dependencies(self, queue: list[tuple[str, Path]]) -> list[NoticeComponent]:
        visited: set[tuple[str, str]] = set()
        components: list[NoticeComponent] = []
        while queue:
            name, start = queue.pop()
            if name.startswith("@flektor-io/"):
                continue
            package_manifest = self._package_manifest(name, start)
            if not package_manifest.is_file():
                continue
            package = json.loads(package_manifest.read_text(encoding="utf-8"))
            if package.get("os") or package.get("cpu"):
                # Only the binaries of the current host are installed. The package that selects them is listed.
                continue
            version = str(package.get("version", ""))
            key = (name, version)
            if key in visited:
                continue
            visited.add(key)
            directory = package_manifest.parent
            license_text = LicenseTextReader().read_directory(directory)
            license_value = package.get("license")
            if isinstance(license_value, dict):
                license_value = license_value.get("type")
            identity = ComponentIdentity(name, version)
            license_id = self.expressions.choose(
                str(license_value) if license_value else None, license_text, identity, Ecosystem.TYPESCRIPT
            )
            selected_text = LicenseTextReader().read_directory_for(directory, license_id)
            license_text = selected_text or LicenseTextCatalog.text_for(license_id, self.canonical_texts)
            if not license_text:
                raise ValueError(f"license text is unavailable for TypeScript dependency {name} {version}")
            components.append(
                NoticeComponent(
                    identity, Ecosystem.TYPESCRIPT, license_id,
                    self.copyrights.extract(license_text, self._author_values(package.get("author"))),
                    license_text,
                )
            )
            queue.extend((dependency, directory) for dependency in package.get("dependencies", {}))
            queue.extend(
                (dependency, directory)
                for dependency in package.get("optionalDependencies", {})
                if self._package_manifest(dependency, directory).is_file()
            )
        return components

    def _package_manifest(self, name: str, start: Path) -> Path:
        current = start
        while current != self.repository_root and current != current.parent:
            candidate = current / "node_modules" / Path(*name.split("/")) / "package.json"
            if candidate.is_file():
                return candidate
            current = current.parent
        return self.node_modules / Path(*name.split("/")) / "package.json"

    @staticmethod
    def _author_values(author: Any) -> tuple[str, ...]:
        if isinstance(author, str):
            return (author,)
        if isinstance(author, dict):
            return tuple(str(value) for value in author.values())
        return ()


class NoticeGenerationPlan:
    OUTPUTS = {
        "rust": "THIRD-PARTY-NOTICES.txt",
        "typescript": "sdk/typescript/packages/sdk/THIRD-PARTY-NOTICES.txt",
    }

    def __init__(self, repository_root: Path = REPOSITORY_ROOT):
        self.repository_root = repository_root
        self.policy = LicensePolicy.from_deny_file(repository_root / "deny.toml")

    def build(self, native_output: Path | None = None) -> dict[Path, str]:
        cargo = CargoAboutCollector(self.repository_root, self.policy)
        rust = cargo.collect(self.repository_root / "Cargo.toml")
        support = json.loads(
            (self.repository_root / "sdk/metadata/inventory/native-host-support.json").read_text(
                encoding="utf-8"
            )
        )
        native_targets = support["targets"]
        artifact_feature_set = support["artifact"]["featureSet"]
        target_components = {}
        for item in native_targets:
            target = str(item["triple"])
            # The native archive holds the bridge library and the process launcher.
            document = NoticeDocument()
            document.extend(
                cargo.collect(
                    self.repository_root / "apps/loopback/Cargo.toml", (artifact_feature_set,), target
                )
            )
            document.extend(
                cargo.collect(self.repository_root / "apps/process-launcher/Cargo.toml", (), target)
            )
            target_components[target] = document.components
        native_union = NoticeDocument()
        for components in target_components.values():
            native_union.extend(components)

        canonical_texts = cargo.license_texts(self.repository_root / "Cargo.toml")
        typescript = TypeScriptCollector(
            self.repository_root, self.policy, canonical_texts
        ).collect()
        typescript_notice = NoticeDocument()
        typescript_notice.extend(native_union.components)
        typescript_notice.extend(typescript)

        outputs = {
            self.repository_root / self.OUTPUTS["rust"]: NoticeDocument(rust).render(),
            self.repository_root / self.OUTPUTS["typescript"]: typescript_notice.render(),
        }
        if native_output is not None:
            for target, components in target_components.items():
                outputs[native_output / target / NOTICE_FILENAME] = NoticeDocument(components).render()
                cli = cargo.collect(self.repository_root / "apps/cli/Cargo.toml", (), target)
                outputs[native_output / "cli" / target / NOTICE_FILENAME] = NoticeDocument(cli).render()
        return outputs

    def update(self, write: bool, native_output: Path | None = None) -> list[str]:
        errors: list[str] = []
        for path, expected in self.build(native_output).items():
            is_native_output = native_output is not None and path.is_relative_to(native_output)
            if write or is_native_output:
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(expected, encoding="utf-8", newline="\n")
            elif not path.is_file() or path.read_text(encoding="utf-8") != expected:
                relative = (
                    path.relative_to(self.repository_root)
                    if path.is_relative_to(self.repository_root)
                    else path
                )
                errors.append(f"{relative} is missing or stale")
        return errors
