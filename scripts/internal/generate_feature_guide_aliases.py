#!/usr/bin/env python3
"""Generate legacy feature-guide path aliases and the compatibility index."""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = ROOT / "scripts/config/feature-guide-slugs.json"
FEATURE_ROOT = ROOT / "docs/features"
README_PATH = FEATURE_ROOT / "README.md"
START = "<!-- BEGIN GENERATED LEGACY FEATURE SLUGS -->"
END = "<!-- END GENERATED LEGACY FEATURE SLUGS -->"
ATX_HEADING = re.compile(r"^#{1,6}\s+(.+?)\s*#*\s*$")
HTML_ANCHOR = re.compile(r"<a\s+[^>]*?id=[\"']([^\"']+)[\"'][^>]*>", re.IGNORECASE)


class FeatureGuideError(ValueError):
    """Raised when feature slug compatibility inputs are inconsistent."""


def legacy_anchors(source: str) -> list[str]:
    anchors: list[str] = []
    seen: set[str] = set()
    occurrences: dict[str, int] = {}
    fence: tuple[str, int] | None = None
    for line in source.splitlines():
        marker = re.match(r"^\s*(`{3,}|~{3,})", line)
        if marker:
            value = marker[1]
            if fence is None:
                fence = (value[0], len(value))
            elif value[0] == fence[0] and len(value) >= fence[1]:
                fence = None
            continue
        if fence is not None:
            continue
        for match in HTML_ANCHOR.finditer(line):
            value = match[1]
            if value not in seen:
                anchors.append(value)
                seen.add(value)
        heading = ATX_HEADING.match(line)
        if heading is None:
            continue
        text = re.sub(r"!?\[([^\]]*)\]\([^)]*\)", r"\1", heading[1])
        text = re.sub(r"<[^>]+>", "", text)
        text = re.sub(r"`([^`]*)`", r"\1", text).casefold()
        slug = "".join(character for character in text if character.isalnum() or character in "-_ ")
        base = "-".join(slug.split())
        occurrence = occurrences.get(base, 0)
        occurrences[base] = occurrence + 1
        value = base if occurrence == 0 else f"{base}-{occurrence}"
        if value not in seen:
            anchors.append(value)
            seen.add(value)
    return anchors


def load_redirects(config_path: Path = CONFIG_PATH) -> dict[str, str]:
    try:
        config = json.loads(config_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise FeatureGuideError(f"cannot read {config_path}: {error}") from error
    if config.get("formatVersion") != 1 or not isinstance(config.get("legacySlugs"), dict):
        raise FeatureGuideError("feature-guide slug inventory must use formatVersion 1 and a legacySlugs object")
    redirects = config["legacySlugs"]
    if any(old == new for old, new in redirects.items()):
        raise FeatureGuideError("legacy slug inventory must contain only changed filenames")
    if len(set(redirects.values())) != len(redirects):
        raise FeatureGuideError("feature-guide slug inventory contains duplicate current filenames")
    for old, new in redirects.items():
        if Path(old).name != old or Path(new).name != new or not re.fullmatch(r"[0-9]{2}(?:-[0-9]{2})?-[a-z0-9-]+\.md", new):
            raise FeatureGuideError(f"invalid feature guide filename mapping: {old} -> {new}")
    return redirects


def render_alias(old: str, new: str, source: str) -> str:
    anchors = legacy_anchors(source)
    lines = [
        "# Legacy feature guide location",
        "",
        f"This guide moved to [{new}]({new}). This compatibility page preserves heading links that used `{old}`.",
        "",
        "## Preserved legacy anchors",
        "",
    ]
    lines.extend(f'<a id="{anchor}"></a>' for anchor in anchors)
    return "\n".join(lines) + "\n"


def render_table(redirects: dict[str, str]) -> str:
    lines = [
        START,
        "",
        "| Legacy path | Current guide |",
        "| --- | --- |",
    ]
    for old, new in sorted(redirects.items()):
        lines.append(f"| [`{old}`]({old}) | [{new}]({new}) |")
    lines.extend([END, ""])
    return "\n".join(lines)


def replace_table(contents: str, replacement: str) -> str:
    if contents.count(START) != 1 or contents.count(END) != 1:
        raise FeatureGuideError("feature README must contain exactly one generated legacy-slug marker pair")
    start = contents.index(START)
    end = contents.index(END) + len(END)
    if end < start:
        raise FeatureGuideError("feature README legacy-slug markers are out of order")
    return contents[:start] + replacement.rstrip("\n") + contents[end:]


def generated_outputs(redirects: dict[str, str]) -> dict[Path, str]:
    outputs: dict[Path, str] = {}
    for old, new in redirects.items():
        source_path = FEATURE_ROOT / new
        if not source_path.is_file():
            raise FeatureGuideError(f"current feature guide is missing: {source_path.relative_to(ROOT)}")
        source = source_path.read_text(encoding="utf-8")
        outputs[FEATURE_ROOT / old] = render_alias(old, new, source)
    try:
        contents = README_PATH.read_text(encoding="utf-8")
    except OSError as error:
        raise FeatureGuideError(f"cannot read {README_PATH.relative_to(ROOT)}: {error}") from error
    outputs[README_PATH] = replace_table(contents, render_table(redirects))
    return outputs


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--write", action="store_true", help="write legacy aliases and the compatibility table")
    mode.add_argument("--check", action="store_true", help="check compatibility aliases and table")
    arguments = parser.parse_args()
    try:
        expected = generated_outputs(load_redirects())
        if arguments.write:
            for path, contents in expected.items():
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(contents, encoding="utf-8")
            print(f"Wrote {len(expected) - 1} legacy feature aliases and the compatibility table.")
            return 0
        stale = [path for path, contents in expected.items() if not path.is_file() or path.read_text(encoding="utf-8") != contents]
        if stale:
            for path in stale:
                print(f"stale feature compatibility output: {path.relative_to(ROOT)}", file=sys.stderr)
            print("Repair with: ./scripts/sync_generated.sh --write --only feature-guides", file=sys.stderr)
            return 1
        print(f"Feature guide aliases are current ({len(expected) - 1} legacy paths).")
        return 0
    except FeatureGuideError as error:
        print(str(error), file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
