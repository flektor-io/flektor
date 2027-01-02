#!/usr/bin/env python3
"""Compile Rust examples in the consumer SDK and user guides."""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Sequence


ROOT = Path(__file__).resolve().parents[2]
FENCE = re.compile(r"^(`{3,}|~{3,})\s*([^\s`]*)\s*$")
IGNORE_REASON = re.compile(r"^\s*<!--\s*snippet-ignore:\s*(.+?)\s*-->\s*$")
MAIN = re.compile(r"\bfn\s+main\s*\(")
TOP_LEVEL_ITEM = re.compile(
    r"(?m)^\s*(?:#\[(?:[^\[\]\n]|\[[^\[\]\n]*\])*\]\s*)*(?:pub(?:\([^)]*\))?\s+)?"
    r"(?:async\s+)?(?:fn|struct|enum|trait|impl|type|const|static|mod)\s+"
)


@dataclass(frozen=True)
class RustSnippet:
    path: Path
    line: int
    code: str
    ignored: bool = False


def documentation_paths(root: Path = ROOT) -> list[Path]:
    paths = [*root.joinpath("sdk").rglob("*.md")]
    for directory in (root / "docs/getting-started", root / "docs/guides"):
        paths.extend(directory.rglob("*.md"))
    return sorted(
        path
        for path in paths
        if "node_modules" not in path.parts and "target" not in path.parts
    )


def extract_snippets(path: Path) -> list[RustSnippet]:
    lines = path.read_text(encoding="utf-8").splitlines()
    snippets: list[RustSnippet] = []
    index = 0
    while index < len(lines):
        opening = FENCE.match(lines[index])
        if opening is None:
            index += 1
            continue
        marker, info = opening.groups()
        language, *options = info.split(",")
        if language != "rust":
            index += 1
            continue
        start_line = index + 1
        closing = marker[0] * len(marker)
        index += 1
        start = index
        while index < len(lines) and lines[index].strip() != closing:
            index += 1
        if index >= len(lines):
            raise ValueError(f"unclosed Rust code fence at {path}:{start_line}")
        ignored = "ignore" in options
        if ignored:
            preceding = start_line - 2
            while preceding >= 0 and not lines[preceding].strip():
                preceding -= 1
            reason = IGNORE_REASON.match(lines[preceding]) if preceding >= 0 else None
            if reason is None:
                raise ValueError(
                    f"ignored Rust example needs a snippet-ignore reason at {path}:{start_line}"
                )
        snippets.append(
            RustSnippet(path, start_line, "\n".join(lines[start:index]) + "\n", ignored)
        )
        index += 1
    return snippets


def collect_snippets(root: Path = ROOT) -> list[RustSnippet]:
    return [snippet for path in documentation_paths(root) for snippet in extract_snippets(path)]


def _make_bin(code: str) -> str:
    if MAIN.search(code):
        return code
    if TOP_LEVEL_ITEM.search(code):
        return f"{code}\nfn main() {{}}\n"

    lines = code.splitlines()
    imports: list[str] = []
    body_start = 0
    index = 0
    while index < len(lines):
        if not lines[index].strip() or lines[index].lstrip().startswith("//"):
            imports.append(lines[index])
            index += 1
            continue
        if lines[index].lstrip().startswith("use "):
            while index < len(lines):
                imports.append(lines[index])
                complete = ";" in lines[index]
                index += 1
                if complete:
                    break
            body_start = index
            continue
        break
    body = "\n".join(lines[body_start:])
    return "\n".join(imports) + f"\nfn main() {{\n{body}\n}}\n"


def _run_cargo(command: list[str], root: Path, environment: dict[str, str]) -> str:
    result = subprocess.run(
        command, cwd=root, env=environment, check=False, capture_output=True, text=True
    )
    if result.returncode != 0:
        details = (result.stderr or result.stdout).strip()
        raise RuntimeError(f"Rust documentation command failed: {' '.join(command)}\n{details}")
    return result.stdout


def _test_count(output: str) -> int:
    matches = re.findall(r"running (\d+) tests?", output)
    if not matches:
        raise ValueError("Cargo doctest output did not report a test count")
    return sum(int(count) for count in matches)


def verify(root: Path = ROOT, cargo: str = "cargo") -> tuple[int, int, int, int]:
    snippets = collect_snippets(root)
    compiled = [snippet for snippet in snippets if not snippet.ignored]
    if not compiled:
        raise ValueError("no compilable Rust documentation snippets were found")

    environment = os.environ.copy()
    environment["CARGO_TARGET_DIR"] = str(root / "target")
    packages = {
        "flektor-contracts": root / "engine/host-api",
        "flektor-sdk": root / "sdk/rust",
        "flektor-plugin-sdk": root / "plugins/api",
    }
    sdk_docs = _run_cargo(
        [
            cargo,
            "test",
            "--manifest-path",
            str(packages["flektor-sdk"] / "Cargo.toml"),
            "--doc",
            "--features",
            "code",
            "--offline",
            "--locked",
        ],
        root,
        environment,
    )
    plugin_docs = _run_cargo(
        [
            cargo,
            "test",
            "--manifest-path",
            str(packages["flektor-plugin-sdk"] / "Cargo.toml"),
            "--doc",
            "--all-features",
            "--offline",
            "--locked",
        ],
        root,
        environment,
    )

    with tempfile.TemporaryDirectory(prefix="flektor-rust-docs-") as temporary:
        project = Path(temporary)
        manifest = project / "Cargo.toml"
        sdk_path = json.dumps(str(packages["flektor-sdk"]))
        plugin_path = json.dumps(str(packages["flektor-plugin-sdk"]))
        manifest.write_text(
            "\n".join(
                [
                    "[package]",
                    'name = "flektor-rust-doc-snippets"',
                    'version = "0.0.0"',
                    'edition = "2024"',
                    "",
                    "[dependencies]",
                    f"flektor-contracts = {{ path = {json.dumps(str(packages['flektor-contracts']))} }}",
                    f"flektor-sdk = {{ path = {sdk_path}, features = [\"code\", \"json-schema-derive\"] }}",
                    f"flektor-plugin-sdk = {{ path = {plugin_path} }}",
                    'async-trait = "0.1"',
                    'schemars = { version = "1.2.3", features = ["derive"] }',
                    'serde = { version = "1", features = ["derive"] }',
                    'serde_json = "1"',
                    'tokio = { version = "1", features = ["macros", "rt-multi-thread", "time"] }',
                    "",
                    "[patch.crates-io]",
                    f"flektor-plugin-sdk = {{ path = {plugin_path} }}",
                    "",
                    "[workspace]",
                    "",
                ]
            ),
            encoding="utf-8",
        )
        shutil.copyfile(root / "Cargo.lock", project / "Cargo.lock")
        bins = project / "src/bin"
        bins.mkdir(parents=True)
        for number, snippet in enumerate(compiled, start=1):
            (bins / f"snippet_{number:03}.rs").write_text(
                "#![allow(dead_code, unused_imports)]\n" + _make_bin(snippet.code),
                encoding="utf-8",
            )

        command = [cargo, "check", "--offline", "--manifest-path", str(manifest), "--bins"]
        result = subprocess.run(
            command, cwd=root, env=environment, check=False, capture_output=True, text=True
        )
        if result.returncode != 0:
            details = (result.stderr or result.stdout).strip()
            raise RuntimeError(f"Rust documentation snippets failed to compile:\n{details}")
    sdk_doctests = _test_count(sdk_docs)
    plugin_doctests = _test_count(plugin_docs)
    if sdk_doctests == 0 or plugin_doctests == 0:
        raise ValueError("both published crates must execute at least one doctest")
    return len(compiled), len(snippets) - len(compiled), sdk_doctests, plugin_doctests


def main(arguments: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cargo", default="cargo", help="Cargo executable")
    options = parser.parse_args(arguments)
    try:
        compiled, ignored, sdk_doctests, plugin_doctests = verify(cargo=options.cargo)
    except (OSError, RuntimeError, ValueError) as error:
        print(f"Rust documentation verification failed: {error}", file=sys.stderr)
        return 1
    print(
        f"compiled {compiled} Rust documentation snippets; {ignored} ignored with reasons; "
        f"doctests passed: flektor-sdk={sdk_doctests}, "
        f"flektor-plugin-sdk={plugin_doctests}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
