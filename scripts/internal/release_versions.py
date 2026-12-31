from __future__ import annotations

import json
import re
from pathlib import Path

from atomic_manifest_writer import AtomicManifestWriter, FileChange
from release_version_schema import (
    EXPECTED_ECOSYSTEMS,
    EXPECTED_SELECTORS,
    IGNORED_DIRECTORIES,
    RELEASED_CARGO_DEPENDENCIES,
    REGISTRY_PATH,
    REPOSITORY_ROOT,
    SUPPORTED_KINDS,
    ReleaseManifest,
    ReleaseVersionError,
    VersionMapping,
)


NATIVE_HOST_SUPPORT_PATH = "sdk/metadata/inventory/native-host-support.json"
SDK_PACKAGE_PATH = "sdk/typescript/packages/sdk/package.json"
RUNTIME_PIN = re.compile(r'"(?P<name>@flektor-io/(?:runtime|cli)-[a-z0-9-]+)": "(?P<version>[^"]+)"')
CLI_PACKAGE_PATH = "apps/cli/npm/cli/package.json"
PINNING_PACKAGES = (SDK_PACKAGE_PATH, CLI_PACKAGE_PATH)
VERSIONED_INVENTORIES = (
    (NATIVE_HOST_SUPPORT_PATH, "sdkVersion"),
    ("plugins/manager/publication-catalog.json", "version"),
)


class ReleaseVersions:
    def __init__(self, root: Path = REPOSITORY_ROOT) -> None:
        self.root = root
        self.registry_path = root / REGISTRY_PATH

    def manifests(self) -> list[ReleaseManifest]:
        try:
            registry = json.loads(self.registry_path.read_text(encoding="utf-8"))
            if registry.get("schemaVersion") != 1 or not isinstance(
                registry.get("manifests"), list
            ):
                raise ReleaseVersionError(f"{REGISTRY_PATH}: unsupported registry schema")
            return [ReleaseManifest.from_mapping(row) for row in registry["manifests"]]
        except (OSError, json.JSONDecodeError, TypeError, KeyError, ValueError) as error:
            raise ReleaseVersionError(f"could not load {REGISTRY_PATH}: {error}") from error

    def registry_errors(self) -> list[str]:
        try:
            manifests = self.manifests()
            registry = json.loads(self.registry_path.read_text(encoding="utf-8"))
        except ReleaseVersionError as error:
            return [str(error)]
        except (OSError, json.JSONDecodeError, TypeError, KeyError, ValueError) as error:
            return [f"could not load {REGISTRY_PATH}: {error}"]
        errors = []
        experimental_paths = registry.get("experimentalPaths", [])
        if not isinstance(experimental_paths, list) or not all(
            isinstance(path, str) for path in experimental_paths
        ):
            errors.append(f"{REGISTRY_PATH}: experimentalPaths must be an array of paths")
            experimental_paths = []
        if len(experimental_paths) != len(set(experimental_paths)):
            errors.append(f"{REGISTRY_PATH}: experimentalPaths contains duplicate paths")
        for path in experimental_paths:
            if not (self.root / path).is_file():
                errors.append(f"experimental SDK manifest is missing: {path}")
        selectors: set[tuple[str, str, str | None]] = set()
        published_paths = {
            manifest.published_path
            for manifest in manifests
            if manifest.published_path is not None
        }
        published_candidates = self._published_candidates()
        for manifest in manifests:
            if manifest.kind not in SUPPORTED_KINDS:
                errors.append(f"{manifest.path}: unsupported kind {manifest.kind!r}")
                continue
            expected_selector = EXPECTED_SELECTORS[manifest.kind]
            if manifest.selector != expected_selector:
                errors.append(
                    f"{manifest.path}: selector {manifest.selector!r} does not match "
                    f"{manifest.kind} selector {expected_selector!r}"
                )
            expected_ecosystem = EXPECTED_ECOSYSTEMS[manifest.kind]
            if manifest.ecosystem != expected_ecosystem:
                errors.append(
                    f"{manifest.path}: ecosystem {manifest.ecosystem!r} does not match "
                    f"{manifest.kind} ecosystem {expected_ecosystem!r}"
                )
            if not manifest.selector.strip():
                errors.append(f"{manifest.path}: selector is empty")
            selector_key = (manifest.path, manifest.selector, manifest.published_path)
            if selector_key in selectors:
                errors.append(
                    f"{manifest.path}: selector {manifest.selector} is listed more than once"
                )
            selectors.add(selector_key)
            if not (self.root / manifest.path).is_file():
                errors.append(f"release manifest is missing: {manifest.path}")
            if manifest.published_path and not (self.root / manifest.published_path).is_file():
                errors.append(f"published product manifest is missing: {manifest.published_path}")
        errors.extend(
            self._unregistered_published_paths(
                manifests,
                published_paths,
                published_candidates,
                set(experimental_paths),
            )
        )
        return errors

    def check(self, tag: str | None = None) -> list[str]:
        errors = self.registry_errors()
        if errors:
            return errors
        manifests = self.manifests()
        workspace_dependencies = {}
        product_versions: dict[str, str] = {}
        group_versions: dict[str, str] = {}
        for manifest in manifests:
            try:
                selected = manifest.read(self.root)
            except ReleaseVersionError as error:
                errors.append(str(error))
                continue
            for selector, raw_version in selected.items():
                if manifest.kind == "cargo-workspace-dependencies":
                    workspace_dependencies[selector] = raw_version
                try:
                    normalized = self._normalize(raw_version)
                except ReleaseVersionError as error:
                    errors.append(f"{manifest.path}: {selector} uses {raw_version!r}; {error}")
                    continue
                if manifest.kind != "cargo-workspace-dependencies" and manifest.product:
                    product_versions[manifest.product] = normalized
                    previous = group_versions.get(manifest.version_group)
                    if previous is not None and previous != normalized:
                        errors.append(
                            f"{manifest.path}: {selector} uses {normalized}; "
                            f"version group {manifest.version_group} expects {previous}"
                        )
                    group_versions[manifest.version_group] = normalized
        dependency_selector = "workspace.dependencies.flektor-sdk.version"
        if dependency_selector not in workspace_dependencies:
            errors.append(f"Cargo.toml: required selector {dependency_selector} is missing")
        expected = product_versions.get("flektor-sdk")
        if expected is None:
            expected = None
            errors.append("release registry has no version selectors")
        dependency_products = {
            "flektor-sdk": "flektor-sdk",
            "flektor-contracts": "flektor-sdk",
            "flektor-core": "flektor-sdk",
            "flektor-runtime": "flektor-sdk",
            "flektor-host": "flektor-sdk",
            "flektor-plugin-api": "flektor-plugin-sdk",
            "flektor-plugin-sdk": "flektor-plugin-sdk",
            "flektor-http": "flektor-sdk",
            "flektor-s3": "flektor-sdk",
            "flektor-decision-table": "flektor-sdk",
            "flektor-identity-oidc": "flektor-sdk",
            "flektor-provider-http": "flektor-sdk",
            "flektor-provider-aws-s3": "flektor-sdk",
        }
        for selector, raw_version in workspace_dependencies.items():
            dependency = selector.removeprefix("workspace.dependencies.").removesuffix(".version")
            if dependency not in RELEASED_CARGO_DEPENDENCIES:
                continue
            product = dependency_products[dependency]
            product_version = product_versions.get(product)
            if product_version is not None and raw_version != product_version:
                errors.append(
                    f"Cargo.toml: {selector} uses {raw_version}; "
                    f"{product} requires {product_version}"
                )
        if "flektor-plugin-sdk" not in product_versions:
            errors.append("release registry is missing a flektor-plugin-sdk version")
        if tag is not None:
            try:
                tag_version = self._version_from_tag(tag)
            except ReleaseVersionError as error:
                errors.append(str(error))
            else:
                if expected is not None and tag_version != expected:
                    errors.append(
                        "release tag "
                        f"{tag} does not match flektor-sdk version {expected}"
                    )
        errors.extend(
            f"{path}: {name} uses {pinned}; expected {expected}"
            for path, name, pinned in self._runtime_pins()
            if pinned != expected
        )
        support_path = self.root / NATIVE_HOST_SUPPORT_PATH
        if expected is not None and support_path.is_file():
            native = json.loads(ReleaseManifest._read_text(support_path)).get("sdkVersion")
            if native != expected:
                errors.append(f"{NATIVE_HOST_SUPPORT_PATH}: sdkVersion uses {native}; expected {expected}")
        return errors

    def version(self) -> str:
        for manifest in self.manifests():
            if manifest.kind == "cargo-workspace":
                value = next(iter(manifest.read(self.root).values()))
                VersionMapping.parts(value)
                return value
        raise ReleaseVersionError("release registry does not define the Cargo workspace version")

    def set(self, version: str) -> list[FileChange]:
        VersionMapping.parts(version)
        errors = self.registry_errors()
        if errors:
            raise ReleaseVersionError("\n".join(errors))
        manifests = self.manifests()
        contents_by_path: dict[Path, str] = {}
        for manifest in manifests:
            path = self.root / manifest.path
            contents_by_path.setdefault(path, ReleaseManifest._read_text(path))
        for manifest in manifests:
            path = self.root / manifest.path
            contents_by_path[path] = manifest.write(contents_by_path[path], version)
        current = self.version()
        for relative_path, field in VERSIONED_INVENTORIES:
            path = self.root / relative_path
            if path.is_file():
                contents_by_path[path] = ReleaseManifest._read_text(path).replace(
                    f'"{field}": "{current}"', f'"{field}": "{version}"'
                )
        for relative in PINNING_PACKAGES:
            package_path = self.root / relative
            if package_path in contents_by_path:
                contents_by_path[package_path] = RUNTIME_PIN.sub(
                    rf'"\g<name>": "{version}"', contents_by_path[package_path]
                )
        changes = [
            FileChange(path=path, before=ReleaseManifest._read_text(path), after=contents)
            for path, contents in contents_by_path.items()
            if ReleaseManifest._read_text(path) != contents
        ]
        AtomicManifestWriter.write(changes)
        return changes

    def set_product(self, product: str, version: str) -> list[FileChange]:
        VersionMapping.parts(version)
        errors = self.registry_errors()
        if errors:
            raise ReleaseVersionError("\n".join(errors))
        matches = [
            manifest
            for manifest in self.manifests()
            if manifest.kind == "cargo-package" and manifest.product == product
        ]
        if len(matches) != 1:
            raise ReleaseVersionError(
                f"independent Cargo product is not registered exactly once: {product}"
            )
        manifest = matches[0]
        package_path = self.root / manifest.path
        workspace_path = self.root / "Cargo.toml"
        dependency_names = {"flektor-plugin-sdk": ("flektor-plugin-api", "flektor-plugin-sdk")}.get(
            product
        )
        if dependency_names is None:
            raise ReleaseVersionError(
                f"independent Cargo product is not registered exactly once: {product}"
            )
        package_before = ReleaseManifest._read_text(package_path)
        workspace_before = ReleaseManifest._read_text(workspace_path)
        package_after = manifest.write(package_before, version)
        workspace_after = ReleaseManifest._replace_named_cargo_dependency_versions(
            workspace_before, {name: version for name in dependency_names}
        )
        changes = [
            FileChange(path=path, before=before, after=after)
            for path, before, after in (
                (package_path, package_before, package_after),
                (workspace_path, workspace_before, workspace_after),
            )
            if before != after
        ]
        AtomicManifestWriter.write(changes)
        return changes

    def _runtime_pins(self) -> list[tuple[str, str, str]]:
        pins = []
        for relative in PINNING_PACKAGES:
            path = self.root / relative
            if path.is_file():
                contents = ReleaseManifest._read_text(path)
                pins.extend(
                    (relative, match["name"], match["version"])
                    for match in RUNTIME_PIN.finditer(contents)
                )
        return pins

    def _normalize(self, version: str) -> str:
        VersionMapping.parts(version)
        return version

    @staticmethod
    def _version_from_tag(tag: str) -> str:
        if not tag.startswith("v"):
            raise ReleaseVersionError(f"release tag {tag!r} must start with v")
        version = tag[1:]
        VersionMapping.parts(version)
        return version

    def _unregistered_published_paths(
        self,
        manifests: list[ReleaseManifest],
        published_paths: set[str | None],
        candidates: list[tuple[str, Path, str]],
        experimental_paths: set[str],
    ) -> list[str]:
        errors = []
        discovered_paths = {path.as_posix() for _, path, _ in candidates}
        for ecosystem, path, product in candidates:
            if path.as_posix() in experimental_paths:
                continue
            if path.as_posix() not in published_paths:
                errors.append(f"published {ecosystem} product {product} is not registered: {path.as_posix()}")
        for manifest in manifests:
            if manifest.published_path and manifest.published_path not in discovered_paths:
                if manifest.ecosystem != "cargo":
                    errors.append(
                        "registered product manifest was not discovered: "
                        f"{manifest.published_path}"
                    )
        return errors

    def _published_candidates(self) -> list[tuple[str, Path, str]]:
        candidates = []
        for path in self._files("Cargo.toml"):
            contents = ReleaseManifest._read_text(path)
            package = self._toml_section(contents, "package")
            if package is None:
                continue
            name = self._toml_field(package, "name")
            publish = self._toml_field(package, "publish")
            if name and publish != "false":
                candidates.append(("cargo", path.relative_to(self.root), name))
        for path in self._files("package.json"):
            try:
                package = json.loads(ReleaseManifest._read_text(path))
            except json.JSONDecodeError:
                continue
            name = package.get("name")
            if isinstance(name, str) and package.get("private") is not True:
                candidates.append(("npm", path.relative_to(self.root), name))
        return candidates

    def _files(self, name: str, base: Path | None = None) -> list[Path]:
        search_root = base or self.root
        if not search_root.is_dir():
            return []
        return [
            path
            for path in search_root.rglob(name)
            if not IGNORED_DIRECTORIES.intersection(path.relative_to(self.root).parts)
        ]

    @staticmethod
    def _toml_section(contents: str, name: str) -> str | None:
        try:
            _, _, section = ReleaseManifest._section(contents, name)
        except ReleaseVersionError:
            return None
        return section

    @staticmethod
    def _toml_field(section: str, name: str) -> str | None:
        match = re.search(
            rf'(?m)^[ \t]*{re.escape(name)}[ \t]*=[ \t]*(?:"([^"]+)"|(true|false))[ \t]*(?=\r?$)',
            section,
        )
        if match is None:
            return None
        return match.group(1) or match.group(2)
