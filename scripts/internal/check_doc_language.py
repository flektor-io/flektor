#!/usr/bin/env python3
"""Check permanent Markdown and Rust comments for Spanish text."""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import Mapping, Sequence


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
EXCEPTIONS_PATH = Path("scripts/internal/language-exceptions.json")
MARKDOWN_FENCE = re.compile(r"^\s{0,3}(`{3,}|~{3,})")
SPANISH_ACCENTS = re.compile(r"[áéíóúñüÁÉÍÓÚÑÜ¿¡]")
SPANISH_WORDS = frozenset(
    "el la los las de del que para con una un unos unas por como más es son se en al "
    "su sus también esta este estos estas entre hasta desde sin sobre todas todo cada "
    "ser está están puede pueden cuando donde cuyo cuya cuales cual deben debe sea "
    "será serán cómo qué quién quienes ojalá hacia según mientras mediante desde "
    "permite permiten usa usan usando utilizado utilizada ejecutar ejecuta configura "
    "configura después antes durante cada varios varias cualquier cualquieras".split()
)
MIN_SPANISH_WORDS = 3
MIN_SPANISH_DENSITY = 0.10
RAW_STRING_START = re.compile(r"(?:br|cr|r)(\#*)\"")


@dataclass(frozen=True)
class LanguageFinding:
    path: str
    line: int
    reason: str
    excerpt: str

    def __str__(self) -> str:
        return f"{self.path}:{self.line}: {self.reason}: {self.excerpt}"


class LanguageChecker:
    """Find Spanish prose in tracked permanent docs and Rust comments."""

    def __init__(
        self,
        root: Path = REPOSITORY_ROOT,
        exceptions_path: Path = EXCEPTIONS_PATH,
        include: Sequence[str] = ("*.md", "**/*.md", "**/*.rs"),
        exclude: Sequence[str] = (),
        exceptions: Mapping[str, str] | None = None,
    ) -> None:
        self.root = root.resolve()
        self.exceptions_path = root / exceptions_path
        self.include = tuple(include)
        self.exclude = tuple(exclude)
        self.exceptions = dict(exceptions) if exceptions is not None else self._load_exceptions()

    def scan(self) -> list[LanguageFinding]:
        findings: list[LanguageFinding] = []
        for path in self._source_files():
            relative = path.relative_to(self.root).as_posix()
            if relative in self.exceptions or self._excluded(relative):
                continue
            if path.suffix == ".md":
                findings.extend(self._scan_markdown(path, relative))
            elif path.suffix == ".rs":
                findings.extend(self._scan_rust_comments(path, relative))
        return findings

    def _load_exceptions(self) -> dict[str, str]:
        if not self.exceptions_path.exists():
            return {}
        document = json.loads(self.exceptions_path.read_text(encoding="utf-8"))
        if document.get("formatVersion") != 1 or not isinstance(document.get("exceptions"), dict):
            raise ValueError("language exceptions must use formatVersion 1 and an exceptions object")
        exceptions = document["exceptions"]
        if any(
            not isinstance(path, str) or not isinstance(reason, str) or not reason.strip()
            for path, reason in exceptions.items()
        ):
            raise ValueError("every language exception must have a path and a non-empty reason")
        return {str(path): str(reason) for path, reason in exceptions.items()}

    def _source_files(self) -> list[Path]:
        result = subprocess.run(
            ["git", "ls-files", "-co", "--exclude-standard", "-z"],
            cwd=self.root,
            capture_output=True,
            check=False,
        )
        if result.returncode == 0:
            names = result.stdout.decode("utf-8", errors="surrogateescape").split("\0")
            paths = [self.root / name for name in names if name and self._included(name)]
            return sorted(path for path in paths if path.is_file())

        paths: set[Path] = set()
        for pattern in self.include:
            paths.update(path for path in self.root.glob(pattern) if path.is_file())
        return sorted(paths)

    def _included(self, name: str) -> bool:
        path = PurePosixPath(name)
        if path.suffix not in {".md", ".rs"}:
            return False
        return any(path.match(pattern) for pattern in self.include)

    def _excluded(self, relative: str) -> bool:
        path = PurePosixPath(relative)
        return any(
            relative == prefix.rstrip("/")
            or relative.startswith(prefix.rstrip("/") + "/")
            or path.match(prefix)
            for prefix in self.exclude
        )

    def _scan_markdown(self, path: Path, relative: str) -> list[LanguageFinding]:
        visible = self._visible_markdown_lines(path.read_text(encoding="utf-8").splitlines())
        return self._findings(relative, visible)

    def _scan_rust_comments(self, path: Path, relative: str) -> list[LanguageFinding]:
        source = path.read_text(encoding="utf-8")
        comments = self._rust_comments(source)
        return self._findings(relative, comments)

    @classmethod
    def _findings(cls, relative: str, lines: Sequence[tuple[int, str]]) -> list[LanguageFinding]:
        findings: list[LanguageFinding] = []
        paragraphs: list[tuple[int, str]] = []

        def inspect_paragraph() -> None:
            if not paragraphs:
                return
            text = " ".join(value for _, value in paragraphs)
            words = re.findall(r"\b[\wáéíóúñü]+\b", text.casefold())
            spanish = [word for word in words if word in SPANISH_WORDS]
            accented = SPANISH_ACCENTS.search(text) is not None
            has_spanish_density = (
                len(spanish) >= MIN_SPANISH_WORDS
                and len(spanish) / max(len(words), 1) >= MIN_SPANISH_DENSITY
            )
            if accented or has_spanish_density:
                reason = "Spanish accent" if accented else "Spanish function-word density"
                excerpt = " ".join(text.split())[:180]
                findings.append(LanguageFinding(relative, paragraphs[0][0], reason, excerpt))
            paragraphs.clear()

        for line_number, line in lines:
            if line.strip():
                paragraphs.append((line_number, line))
            else:
                inspect_paragraph()
        inspect_paragraph()
        return findings

    @staticmethod
    def _visible_markdown_lines(lines: Sequence[str]) -> list[tuple[int, str]]:
        visible: list[tuple[int, str]] = []
        fence_character: str | None = None
        fence_size = 0
        inline_code = re.compile(r"`+[^`]*`+")
        markdown_link = re.compile(r"!?\[([^\]]*)\]\([^)]*\)")
        legacy_anchor = re.compile(r'<a\s+id=["\'][^"\']+["\']\s*>\s*</a>', re.IGNORECASE)
        for line_number, line in enumerate(lines, start=1):
            match = MARKDOWN_FENCE.match(line)
            if match is not None:
                marker = match.group(1)
                if fence_character is None:
                    fence_character = marker[0]
                    fence_size = len(marker)
                elif marker[0] == fence_character and len(marker) >= fence_size:
                    fence_character = None
                    fence_size = 0
                visible.append((line_number, ""))
                continue
            if fence_character is not None:
                visible.append((line_number, ""))
                continue
            prose = inline_code.sub(" ", line)
            prose = markdown_link.sub(r"\1", prose)
            prose = legacy_anchor.sub(" ", prose)
            prose = re.sub(r"https?://\S+", " ", prose)
            visible.append((line_number, prose))
        return visible

    @staticmethod
    def _rust_comments(source: str) -> list[tuple[int, str]]:
        comments: list[tuple[int, str]] = []
        index = 0
        line = 1
        while index < len(source):
            raw = RAW_STRING_START.match(source, index)
            if raw is not None:
                terminator = '"' + raw.group(1)
                end = source.find(terminator, raw.end())
                end = len(source) if end < 0 else end + len(terminator)
                line += source.count("\n", index, end)
                index = end
                continue
            if source.startswith("//", index):
                end = source.find("\n", index)
                end = len(source) if end < 0 else end
                comments.append((line, source[index + 2 : end]))
                index = end
                continue
            if source.startswith("/*", index):
                start_line = line
                index += 2
                depth = 1
                content_start = index
                while index < len(source) and depth:
                    if source.startswith("/*", index):
                        depth += 1
                        index += 2
                    elif source.startswith("*/", index):
                        depth -= 1
                        if depth == 0:
                            comments.append((start_line, source[content_start:index]))
                        index += 2
                    else:
                        if source[index] == "\n":
                            line += 1
                        index += 1
                continue
            if source[index] == '"':
                end = LanguageChecker._skip_quoted(source, index, '"')
                line += source.count("\n", index, end)
                index = end
                continue
            if source[index] == "'":
                end = LanguageChecker._char_literal_end(source, index)
                if end is not None:
                    line += source.count("\n", index, end)
                    index = end
                    continue
            if source[index] == "\n":
                line += 1
            index += 1
        return comments

    @staticmethod
    def _skip_quoted(source: str, start: int, quote: str) -> int:
        index = start + 1
        while index < len(source):
            if source[index] == "\\":
                index += 2
            elif source[index] == quote:
                return index + 1
            else:
                index += 1
        return len(source)

    @staticmethod
    def _char_literal_end(source: str, start: int) -> int | None:
        index = start + 1
        while index < len(source) and source[index] != "\n":
            if source[index] == "\\":
                index += 2
            elif source[index] == "'":
                return index + 1
            else:
                index += 1
        return None


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=REPOSITORY_ROOT)
    arguments = parser.parse_args()
    try:
        findings = LanguageChecker(root=arguments.root).scan()
    except (OSError, ValueError, json.JSONDecodeError) as error:
        print(f"language check failed: {error}", file=sys.stderr)
        return 2
    for finding in findings:
        print(finding, file=sys.stderr)
    if findings:
        print(f"Found {len(findings)} Spanish-language findings.", file=sys.stderr)
        return 1
    print("Permanent Markdown and Rust comments passed the English-language check.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
