#!/usr/bin/env python3
"""Validate local Markdown destinations and GitHub-style heading anchors."""

from __future__ import annotations

import argparse
import html
import re
import sys
import unicodedata
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Optional, Sequence
from urllib.parse import unquote, urlsplit


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
DEFAULT_ROOTS = (
    "README.md",
    "AGENTS.md",
    "CONTRIBUTING.md",
    "ARCHITECTURE.md",
    "RELEASE.md",
    "scripts/README.md",
    "engine",
    "connectors",
    "plugins",
    "infrastructure",
    "transport",
    "hosting",
    "apps",
    "extensions",
    "sdk",
    "docs",
    "contracts",
)
EXCLUDED_DIRECTORIES = {
    ".git",
    ".gradle",
    ".venv",
    ".bun",
    "build",
    "dist",
    "node_modules",
    "target",
    "venv",
}
INLINE_LINK = re.compile(r"!?\[[^\]]*\]\(\s*(?:<([^>\n]+)>|([^\s)]+))")
REFERENCE_DEFINITION = re.compile(r"^\s{0,3}\[([^\]]+)\]:\s*(?:<([^>]+)>|(\S+))")
REFERENCE_USE = re.compile(r"!?\[[^\]]*\]\s*\[([^\]]*)\]")
FENCE = re.compile(r"^\s{0,3}(`{3,}|~{3,})")
ATX_HEADING = re.compile(r"^\s{0,3}#{1,6}\s+(.+?)\s*#*\s*$")
HTML_ANCHOR = re.compile(r"\b(?:id|name)=[\"']([^\"']+)[\"']", re.IGNORECASE)


@dataclass(frozen=True)
class LinkRef:
    source: Path
    line: int
    target: str


@dataclass(frozen=True)
class BrokenLink:
    reference: LinkRef
    reason: str

    def __str__(self) -> str:
        try:
            source = self.reference.source.relative_to(REPOSITORY_ROOT)
        except ValueError:
            source = self.reference.source
        return "%s:%d: %s (%s)" % (
            source,
            self.reference.line,
            self.reference.target,
            self.reason,
        )


class DocLinkChecker:
    """Collect and validate local links in Markdown files beneath a repository root."""

    def __init__(self, root: Path = REPOSITORY_ROOT) -> None:
        self.root = root.resolve()

    def collect(self, roots: Sequence[Path]) -> list[LinkRef]:
        """Collect inline links and reference definitions from Markdown files."""
        references: list[LinkRef] = []
        for source in self._markdown_files(roots):
            lines = self._visible_lines(source.read_text(encoding="utf-8").splitlines())
            definitions: dict[str, str] = {}
            definition_lines: set[int] = set()
            for index, line in enumerate(lines):
                match = REFERENCE_DEFINITION.match(line)
                if match is None:
                    continue
                target = match.group(2) or match.group(3)
                definitions[self._reference_label(match.group(1))] = target
                definition_lines.add(index)

            for index, line in enumerate(lines):
                if index in definition_lines:
                    continue
                searchable = re.sub(r"`+[^`]*`+", "", line)
                for match in INLINE_LINK.finditer(searchable):
                    references.append(LinkRef(source, index + 1, match.group(1) or match.group(2)))
                for match in REFERENCE_USE.finditer(searchable):
                    label = match.group(1) or match.group(0).split("]", 1)[0][1:]
                    target = definitions.get(self._reference_label(label))
                    if target is not None:
                        references.append(LinkRef(source, index + 1, target))
        return references

    def check(self, references: Sequence[LinkRef]) -> list[BrokenLink]:
        """Return local links whose destination or Markdown heading anchor is missing."""
        broken: list[BrokenLink] = []
        heading_cache: dict[Path, set[str]] = {}
        for reference in references:
            parsed = urlsplit(html.unescape(reference.target))
            if parsed.scheme or parsed.netloc or reference.target.startswith("//"):
                continue
            raw_path = unquote(parsed.path)
            if not raw_path:
                destination = reference.source
            elif raw_path.startswith("/"):
                destination = self.root / raw_path.lstrip("/")
            else:
                destination = reference.source.parent / raw_path
            destination = destination.resolve()
            if not destination.is_relative_to(self.root):
                broken.append(BrokenLink(reference, "destination is outside the repository"))
                continue
            if not destination.exists():
                broken.append(BrokenLink(reference, "destination does not exist"))
                continue
            if not parsed.fragment or not destination.is_file() or destination.suffix.lower() != ".md":
                continue
            anchors = heading_cache.get(destination)
            if anchors is None:
                anchors = self._heading_anchors(destination)
                heading_cache[destination] = anchors
            anchor = unquote(parsed.fragment)
            if anchor not in anchors:
                broken.append(BrokenLink(reference, "heading anchor does not exist"))
        return broken

    def _markdown_files(self, roots: Sequence[Path]) -> Iterable[Path]:
        found: set[Path] = set()
        for root in roots:
            candidate = root if root.is_absolute() else self.root / root
            candidate = candidate.resolve()
            if candidate.is_file():
                if candidate.suffix.lower() == ".md":
                    found.add(candidate)
            elif candidate.is_dir():
                for path in candidate.rglob("*.md"):
                    relative = path.relative_to(self.root)
                    if EXCLUDED_DIRECTORIES.isdisjoint(relative.parts):
                        found.add(path.resolve())
        return sorted(found)

    @staticmethod
    def _visible_lines(lines: Sequence[str]) -> list[str]:
        visible: list[str] = []
        fence_character: Optional[str] = None
        fence_size = 0
        for line in lines:
            match = FENCE.match(line)
            if match is not None:
                marker = match.group(1)
                if fence_character is None:
                    fence_character = marker[0]
                    fence_size = len(marker)
                elif marker[0] == fence_character and len(marker) >= fence_size:
                    fence_character = None
                    fence_size = 0
                visible.append("")
                continue
            visible.append("" if fence_character is not None else line)
        return visible

    @staticmethod
    def _reference_label(label: str) -> str:
        return " ".join(label.split()).casefold()

    @classmethod
    def _heading_anchors(cls, source: Path) -> set[str]:
        anchors: set[str] = set()
        occurrences: dict[str, int] = {}
        lines = cls._visible_lines(source.read_text(encoding="utf-8").splitlines())
        for line in lines:
            for match in HTML_ANCHOR.finditer(line):
                anchors.add(match.group(1))
            heading = ATX_HEADING.match(line)
            if heading is None:
                continue
            text = heading.group(1)
            text = re.sub(r"!?\[([^\]]*)\]\([^)]*\)", r"\1", text)
            text = re.sub(r"<[^>]+>", "", text)
            text = re.sub(r"`([^`]*)`", r"\1", text)
            text = html.unescape(text).casefold()
            slug = "".join(
                character
                for character in text
                if character.isalnum() or character in "-_ "
            )
            base = "-".join(slug.split())
            occurrence = occurrences.get(base, 0)
            occurrences[base] = occurrence + 1
            anchors.add(base if occurrence == 0 else "%s-%d" % (base, occurrence))
        return anchors


def main() -> int:
    parser = argparse.ArgumentParser(description="Check local Markdown links and anchors.")
    parser.add_argument(
        "--paths",
        nargs="+",
        type=Path,
        help="Markdown files or directories to check instead of the default documentation roots",
    )
    arguments = parser.parse_args()
    checker = DocLinkChecker()
    roots = arguments.paths or tuple(Path(path) for path in DEFAULT_ROOTS)
    references = checker.collect(roots)
    broken = checker.check(references)
    if broken:
        for item in broken:
            print(item, file=sys.stderr)
        return 1
    print("Checked %d local Markdown links." % len(references))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
