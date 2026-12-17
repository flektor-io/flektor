from __future__ import annotations

import json
from pathlib import Path

from changelog import ChangelogBuilder
from release_versioning import (
    ReleaseManifest,
    ReleaseVersionError,
    ReleaseVersions,
    VersionMapping,
)


class ReleaseNotesBuilder:
    def __init__(self, root: Path) -> None:
        self.root = root
        self.versions = ReleaseVersions(root)
        self.changelog = ChangelogBuilder(root)

    def errors(self, version: str) -> list[str]:
        try:
            VersionMapping.parts(version)
        except ReleaseVersionError as error:
            return [str(error)]
        errors = self.versions.check(tag=f"v{version}")
        changelog = self.root / "CHANGELOG.md"
        if changelog.is_file():
            section = self.changelog.section(version)
            if section is None:
                errors.append(f"CHANGELOG.md has no published section for version {version}")
        return errors

    def render(self, version: str) -> str:
        errors = self.errors(version)
        if errors:
            raise ReleaseVersionError("\n".join(errors))
        section = (
            self.changelog.section(version)
            if (self.root / "CHANGELOG.md").is_file()
            else None
        )
        change_sections = self._change_sections(section)
        breaking = self._breaking_section(section)
        entry_count = sum(line.startswith("- ") for line in section.splitlines()) if section else 0
        summary = (
            f"This release includes {entry_count} generated changelog item(s)."
            if section
            else "CHANGELOG.md is unavailable; no generated change summary is included."
        )
        lines = [
            f"# Flektor {version}",
            "",
            "## Summary",
            "",
            summary,
            "",
            "## Breaking changes",
            "",
            breaking
            or (
                "CHANGELOG.md is unavailable; breaking changes were not inspected."
                if section is None
                else "No breaking changes are listed for this release."
            ),
            "",
            "## Changes",
            "",
            change_sections
            or (
                "No non-breaking changelog entries are listed."
                if section is not None
                else "No generated CHANGELOG section is available."
            ),
            "",
            "## Artifacts and versions",
            "",
            "| Ecosystem | Artifact | Version | Version source |",
            "| --- | --- | --- | --- |",
        ]
        artifacts = self._artifacts(version)
        lines.extend(
            "| {ecosystem} | `{name}` | `{version}` | `{source}` |".format(**artifact)
            for artifact in artifacts
        )
        lines.extend(
            (
                "",
                "The contract bundle keeps its own compatibility version; "
                "an SDK release does not rewrite it.",
            )
        )
        lines.extend(("", "## Installation", ""))
        for artifact in artifacts:
            lines.append(f"- **{artifact['ecosystem']}:** `{artifact['install']}`")
        lines.extend(("", "## Verification", ""))
        for artifact in artifacts:
            lines.append(f"- **{artifact['ecosystem']}:** `{artifact['verify']}`")
        lines.append("- **Full repository:** `./scripts/check.sh`")
        lines.extend(
            (
                "",
                "## Changelog",
                "",
                "[View the generated CHANGELOG section]("
                f"https://github.com/flektor-io/flektor/blob/v{version}/CHANGELOG.md#{version}).",
                "",
            )
        )
        return "\n".join(lines)

    def _artifacts(self, version: str) -> list[dict[str, str]]:
        release_version = version
        registry_path = self.root / self.versions.registry_path
        registry = json.loads(registry_path.read_text(encoding="utf-8"))
        artifacts = []
        for entry in registry["manifests"]:
            if "artifact" not in entry:
                continue
            manifest = ReleaseManifest.from_mapping(entry)
            selected = manifest.read(self.root)
            raw_version = next(iter(selected.values()))
            canonical = raw_version
            expected_version = version if manifest.version_group == "sdk" else canonical
            if canonical != expected_version:
                raise ReleaseVersionError(
                    f"{manifest.path}: artifact {entry['artifact']} uses {canonical}; "
                    f"expected {expected_version}"
                )
            artifacts.append(
                {
                    "ecosystem": manifest.ecosystem or "unknown",
                    "name": str(entry["artifact"]),
                    "version": raw_version,
                    "source": manifest.path,
                    "install": str(entry["install"]).format(version=raw_version),
                    "verify": str(entry["verify"]).format(version=raw_version),
                }
            )
        for entry in registry.get("releaseArtifacts", []):
            artifact_version = release_version
            if entry.get("versionFile"):
                version_path = self.root / str(entry["versionFile"])
                try:
                    artifact_version = json.loads(version_path.read_text(encoding="utf-8"))[
                        str(entry["versionSelector"])
                    ]
                except (OSError, json.JSONDecodeError, KeyError, TypeError) as error:
                    raise ReleaseVersionError(
                        f"{entry['versionFile']}: release artifact version is unavailable"
                    ) from error
                source = str(entry["versionFile"])
            else:
                source = str(entry.get("tag", "release tag {version}")).format(
                    version=release_version
                )
            artifacts.append(
                {
                    "ecosystem": str(entry["ecosystem"]),
                    "name": str(entry["artifact"]),
                    "version": str(artifact_version),
                    "source": source,
                    "install": str(entry["install"]).format(version=artifact_version),
                    "verify": str(entry["verify"]).format(version=artifact_version),
                }
            )
        support_path = self.root / "sdk/metadata/inventory/native-host-support.json"
        if support_path.is_file():
            support = json.loads(support_path.read_text(encoding="utf-8"))
            runtime_version = str(support["sdkVersion"])
            if runtime_version != release_version:
                raise ReleaseVersionError(
                    f"sdk/metadata/inventory/native-host-support.json: runtime uses {runtime_version}; "
                    f"expected {release_version}"
                )
            artifact_profile = str(support["artifact"]["profile"])
            for target in support["targets"]:
                if not target.get("release", True):
                    continue
                asset = f"flektor-native-host-{target['triple']}-{artifact_profile}.zip"
                artifacts.append(
                    {
                        "ecosystem": "runtime",
                        "name": asset,
                        "version": runtime_version,
                        "source": "sdk/metadata/inventory/native-host-support.json",
                        "install": (
                            f"gh release download v{runtime_version} --repo flektor-io/flektor "
                            f"--pattern '{asset}'"
                        ),
                        "verify": (
                            "python3 -c 'import hashlib, json, zipfile; "
                            f"z=zipfile.ZipFile(\"{asset}\"); "
                            "m=json.loads(z.read(\"bridge-manifest.json\")); "
                            "assert hashlib.sha256(z.read(m[\"library\"])).hexdigest() "
                            "== m[\"librarySha256\"]'"
                        ),
                    }
                )
        return sorted(artifacts, key=lambda artifact: artifact["ecosystem"])

    def _breaking_section(self, section: str | None) -> str:
        if section is None:
            return ""
        entries = self._breaking_entries(section)
        return "\n".join(entries)

    @staticmethod
    def _breaking_entries(section: str) -> list[str]:
        lines = section.splitlines()
        try:
            start = lines.index("### Breaking changes") + 1
        except ValueError:
            return []
        entries = []
        for line in lines[start:]:
            if line.startswith("### "):
                break
            if line.startswith("- "):
                entries.append(line)
        return entries

    @classmethod
    def _change_sections(cls, section: str | None) -> str:
        if section is None:
            return ""
        lines = section.splitlines()[1:]
        output = []
        skip_breaking = False
        for line in lines:
            if line == "### Breaking changes":
                skip_breaking = True
                continue
            if line.startswith("### "):
                skip_breaking = False
            if not skip_breaking:
                output.append(line)
        return "\n".join(output).strip()
