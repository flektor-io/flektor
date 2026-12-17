#!/usr/bin/env python3
"""Render the connector and SDK capability status pages from versioned contracts."""

from __future__ import annotations

import argparse
import json
import os
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Sequence


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
STATUS_PATH = Path("docs/reference/status.md")
SDK_DIFFERENCES_PATH = Path("docs/reference/sdk-differences.md")
CONNECTOR_DOC_PATH = Path("docs/features/18-connectors.md")
CONNECTOR_START = "<!-- BEGIN GENERATED CONNECTOR STATUS -->"
CONNECTOR_END = "<!-- END GENERATED CONNECTOR STATUS -->"
EFFECT_START = "<!-- BEGIN GENERATED CONNECTOR EFFECTS -->"
EFFECT_END = "<!-- END GENERATED CONNECTOR EFFECTS -->"
LANGUAGES = ("rust", "typescript")


@dataclass(frozen=True)
class ConnectorStatus:
    package_id: str
    ring: str
    status: str
    provider_evidence: tuple[str, ...]
    documentation: str
    catalog: str


@dataclass(frozen=True)
class CapabilityRow:
    identifier: str
    group: str
    capability: str
    levels: tuple[str, ...]
    ring: str


class StatusRenderer:
    def __init__(self, root: Path = REPOSITORY_ROOT) -> None:
        self.root = root

    def connectors(self) -> list[ConnectorStatus]:
        statuses = self._load_json("contracts/1.0.0/connector-status.json")["connectors"]
        catalog = self._load_json("contracts/1.0.0/first-party-connector-catalog.json")
        slug_inventory = self._load_json("scripts/config/feature-guide-slugs.json")
        legacy_slugs = slug_inventory.get("legacySlugs", {})
        pilot_ids = {entry["packageId"] for entry in catalog["connectors"]}
        later_ids = set(catalog.get("laterCandidates", []))
        unpublished_ids = set(catalog.get("unsupportedInThisPilot", []))
        return [
            ConnectorStatus(
                package_id=entry["packageId"],
                ring=entry["ring"],
                status=entry["status"],
                provider_evidence=tuple(entry["providerEvidence"]),
                documentation="docs/features/{}".format(
                    legacy_slugs.get(
                        Path(entry["documentation"]).name,
                        Path(entry["documentation"]).name,
                    )
                ),
                catalog=(
                    "v1" if entry["packageId"] in pilot_ids
                    else "later candidate" if entry["packageId"] in later_ids
                    else "not published" if entry["packageId"] in unpublished_ids
                    else "not in v1"
                ),
            )
            for entry in sorted(statuses, key=lambda item: item["packageId"])
        ]

    def capabilities(self) -> list[CapabilityRow]:
        rows = self._load_json("contracts/1.0.0/sdk-capability-matrix.json")["rows"]
        return [
            CapabilityRow(
                identifier=row["id"],
                group=row["group"],
                capability=row["capability"],
                levels=tuple(row[language] for language in LANGUAGES),
                ring=row["ring"],
            )
            for row in rows
        ]

    def render(self) -> str:
        lines = [
            "# Feature status",
            "",
            "This page is generated from the versioned connector catalog, connector status, and SDK capability matrix.",
            "A catalog entry identifies pilot scope; it does not imply operational status.",
            "SDK availability differences are listed on the generated [SDK differences page](sdk-differences.md).",
            "",
            "## Connectors",
            "",
            "| Package | Ring | Catalog | Status | Provider test evidence | Reference |",
            "| --- | --- | --- | --- | --- | --- |",
        ]
        for connector in self.connectors():
            reference = self._documentation_link(connector.documentation)
            lines.append(
                f"| `{connector.package_id}` | {connector.ring} | {connector.catalog} | {connector.status} | "
                f"{', '.join(connector.provider_evidence)} | {reference} |"
            )
        lines.extend(
            (
                "",
                "## SDK capabilities",
                "",
                "Levels are defined by `contracts/1.0.0/sdk-capability-matrix.json`.",
                "",
                "| Capability | Group | Ring | Rust | TypeScript |",
                "| --- | --- | --- | --- | --- |",
            )
        )
        for row in self.capabilities():
            levels = " | ".join(row.levels)
            lines.append(f"| `{row.identifier}` — {row.capability} | {row.group} | {row.ring} | {levels} |")
        return "\n".join(lines) + "\n"

    def render_sdk_differences(self) -> str:
        rows = [row for row in self.capabilities() if row.levels[0] != row.levels[1]]
        lines = [
            "# SDK differences",
            "",
            "This page is generated from `contracts/1.0.0/sdk-capability-matrix.json`.",
            "It lists capabilities whose Rust and TypeScript support levels differ.",
            "",
        ]
        if not rows:
            lines.append("There are no capability differences in the current matrix.")
        else:
            lines.extend(
                (
                    "| Capability | Group | Ring | Rust | TypeScript |",
                    "| --- | --- | --- | --- | --- |",
                )
            )
            for row in rows:
                lines.append(
                    f"| `{row.identifier}` — {row.capability} | {row.group} | {row.ring} | "
                    f"{row.levels[0]} | {row.levels[1]} |"
                )
        return "\n".join(lines) + "\n"

    def check(self) -> list[str]:
        errors = []
        status_path = self.root / STATUS_PATH
        if not status_path.is_file() or status_path.read_text(encoding="utf-8") != self.render():
            errors.append("docs/reference/status.md differs from the generated connector and capability status")
        differences_path = self.root / SDK_DIFFERENCES_PATH
        if (
            not differences_path.is_file()
            or differences_path.read_text(encoding="utf-8") != self.render_sdk_differences()
        ):
            errors.append("docs/reference/sdk-differences.md differs from the generated SDK capability differences")
        connector_path = self.root / CONNECTOR_DOC_PATH
        if not connector_path.is_file():
            errors.append("docs/features/18-connectors.md is missing")
        else:
            contents = connector_path.read_text(encoding="utf-8")
            try:
                if self._replace_connector_status(contents, self._connector_table()) != contents:
                    errors.append("docs/features/18-connectors.md connector status table has drifted")
                if self._replace_connector_effects(contents, self._effect_table()) != contents:
                    errors.append("docs/features/18-connectors.md connector effect table has drifted")
            except ValueError as error:
                errors.append(str(error))
        return errors

    def write(self) -> list[str]:
        status_path = self.root / STATUS_PATH
        status_path.parent.mkdir(parents=True, exist_ok=True)
        status_path.write_text(self.render(), encoding="utf-8")
        differences_path = self.root / SDK_DIFFERENCES_PATH
        differences_path.parent.mkdir(parents=True, exist_ok=True)
        differences_path.write_text(self.render_sdk_differences(), encoding="utf-8")
        connector_path = self.root / CONNECTOR_DOC_PATH
        contents = connector_path.read_text(encoding="utf-8")
        connector_path.write_text(
            self._replace_connector_effects(
                self._replace_connector_status(contents, self._connector_table()),
                self._effect_table(),
            ),
            encoding="utf-8",
        )
        return []

    def _connector_table(self) -> str:
        lines = [
            "| Package | Ring | Status | Provider test evidence | Reference |",
            "| --- | --- | --- | --- | --- |",
        ]
        for connector in self.connectors():
            reference = Path(connector.documentation).name
            lines.append(
                f"| `{connector.package_id}` | {connector.ring} | {connector.status} | "
                f"{', '.join(connector.provider_evidence)} | [{reference}]({reference}) |"
            )
        return "\n".join(lines)

    def _effect_table(self) -> str:
        catalog = self._load_json("contracts/1.0.0/first-party-connector-catalog.json")
        lines = [
            "| Operation | Configuration | Effect class | Key placement | Dedup window |",
            "| --- | --- | --- | --- | --- |",
        ]
        classes = {"pure", "idempotent", "idempotent_by_key", "at_least_once"}
        for connector in sorted(catalog["connectors"], key=lambda item: item["packageId"]):
            operations = connector.get("operators", [])
            effects = connector.get("effects")
            if not isinstance(effects, dict) or set(effects) != set(operations):
                raise ValueError(
                    f"{connector['packageId']} effect entries must match its declared operations"
                )
            for operation in operations:
                declaration = effects[operation]
                effect = declaration.get("effect")
                variants = declaration.get("effectVariants", {})
                if not isinstance(effect, dict) or not isinstance(variants, dict):
                    raise ValueError(f"{operation} has an invalid effect declaration")
                if "class" in effect:
                    rows = [("—", effect)]
                    if variants:
                        raise ValueError(f"{operation} fixed effect cannot declare variants")
                else:
                    selector = effect.get("effectFrom")
                    if not isinstance(selector, str) or not selector or not variants:
                        raise ValueError(f"{operation} configuration-selected effect needs variants")
                    rows = [
                        (f"{selector}={name}", variant)
                        for name, variant in sorted(variants.items())
                    ]
                for configuration, variant in rows:
                    effect_class = variant.get("class")
                    if effect_class not in classes:
                        raise ValueError(f"{operation} has an unknown effect class")
                    placement = (
                        variant.get("keyPlacement")
                        or declaration.get("keyPlacement")
                        or effect.get("keyPlacement")
                        or "—"
                    )
                    window = (
                        variant.get("dedupWindow")
                        or variant.get("dedupWindowMs")
                        or declaration.get("dedupWindow")
                        or declaration.get("dedupWindowMs")
                        or effect.get("dedupWindow")
                        or effect.get("dedupWindowMs")
                    )
                    if window is None:
                        window = "not declared" if effect_class == "idempotent_by_key" else "—"
                    elif isinstance(window, int):
                        window = f"{window} ms"
                    lines.append(
                        f"| `{operation}` | {configuration} | `{effect_class}` | {placement} | {window} |"
                    )
        return "\n".join(lines)

    def _load_json(self, relative_path: str) -> dict:
        return json.loads((self.root / relative_path).read_text(encoding="utf-8"))

    @staticmethod
    def _documentation_link(path: str) -> str:
        reference = Path(path)
        relative = os.path.relpath(reference, STATUS_PATH.parent)
        return f"[{reference.name}]({Path(relative).as_posix()})"

    @staticmethod
    def _replace_connector_status(contents: str, replacement: str) -> str:
        start = contents.count(CONNECTOR_START)
        end = contents.count(CONNECTOR_END)
        if start != 1 or end != 1:
            raise ValueError("connector status markers must occur exactly once")
        start_index = contents.index(CONNECTOR_START) + len(CONNECTOR_START)
        end_index = contents.index(CONNECTOR_END)
        if end_index < start_index:
            raise ValueError("connector status markers are out of order")
        return contents[:start_index] + "\n" + replacement + "\n" + contents[end_index:]

    @staticmethod
    def _replace_connector_effects(contents: str, replacement: str) -> str:
        start = contents.count(EFFECT_START)
        end = contents.count(EFFECT_END)
        if start != 1 or end != 1:
            raise ValueError("connector effect markers must occur exactly once")
        start_index = contents.index(EFFECT_START) + len(EFFECT_START)
        end_index = contents.index(EFFECT_END)
        if end_index < start_index:
            raise ValueError("connector effect markers are out of order")
        return contents[:start_index] + "\n" + replacement + "\n" + contents[end_index:]


def parse_args(arguments: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--check", action="store_true", help="fail when generated status has drifted")
    action.add_argument("--write", action="store_true", help="write generated status files")
    parser.add_argument("--root", type=Path, default=REPOSITORY_ROOT)
    return parser.parse_args(arguments)


def main(arguments: Sequence[str] | None = None) -> int:
    options = parse_args(arguments)
    renderer = StatusRenderer(options.root)
    try:
        if options.write:
            renderer.write()
            return 0
        errors = renderer.check()
    except (KeyError, OSError, TypeError, ValueError, json.JSONDecodeError) as error:
        print(f"could not render feature status: {error}", file=sys.stderr)
        return 2
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print("Generated connector and capability status is current.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
