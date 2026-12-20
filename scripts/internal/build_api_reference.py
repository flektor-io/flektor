#!/usr/bin/env python3
"""Build a versioned SDK API reference site from pinned development tools."""

from __future__ import annotations

import argparse
import re
import shutil
import subprocess
from pathlib import Path
from typing import Sequence


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
VERSION_PATTERN = re.compile(r"^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:[-.][0-9A-Za-z.-]+)?$")
class ApiReferenceBuilder:
    def __init__(self, version: str, output: Path, root: Path = REPOSITORY_ROOT) -> None:
        normalized_version = version[1:] if version.startswith("v") else version
        if VERSION_PATTERN.fullmatch(normalized_version) is None:
            raise ValueError("version must use X.Y.Z or X.Y.Z-prerelease format")
        self.root = root
        self.version = normalized_version
        self.output = output.resolve()
        self.version_output = self.output / self.version

    def build(self) -> None:
        if self.output.exists():
            for path in self.output.iterdir():
                if path.is_dir() and (
                    path.name == "latest" or VERSION_PATTERN.fullmatch(path.name) is not None
                ):
                    shutil.rmtree(path)
        self.output.mkdir(parents=True, exist_ok=True)
        self.version_output.mkdir(parents=True, exist_ok=True)
        self._build_rust()
        self._build_typescript()
        self._write_index(self.version_output)
        latest = self.output / "latest"
        if latest.exists():
            shutil.rmtree(latest)
        shutil.copytree(self.version_output, latest)
        self._write_site_index()

    def _build_rust(self) -> None:
        self._run(
            ["cargo", "doc", "-p", "flektor-sdk", "--all-features", "--no-deps", "--locked"],
            self.root,
        )
        self._copy(self.root / "target/doc/flektor_sdk", self.version_output / "rust")

    def _build_typescript(self) -> None:
        self._run(
            [
                "bunx",
                "--no-install",
                "typedoc",
                "--entryPoints",
                "packages/sdk/src/index.ts",
                "--tsconfig",
                "packages/sdk/tsconfig.json",
                "--out",
                str(self.version_output / "typescript"),
                "--name",
                "@flektor-io/sdk",
            ],
            self.root / "sdk/typescript",
        )

    def _write_index(self, destination: Path) -> None:
        links = (
            ("Rust", "rust/index.html"),
            ("TypeScript", "typescript/index.html"),
        )
        rows = "\n".join(f'<li><a href="{url}">{name}</a></li>' for name, url in links)
        (destination / "index.html").write_text(
            f"<!doctype html>\n<html lang=\"en\"><meta charset=\"utf-8\">"
            f"<title>Flektor API {self.version}</title><h1>Flektor API {self.version}</h1>"
            f"<ul>\n{rows}\n</ul></html>\n",
            encoding="utf-8",
        )

    def _write_site_index(self) -> None:
        version_links = f'<li><a href="{self.version}/">{self.version}</a></li>'
        (self.output / "index.html").write_text(
            "<!doctype html>\n<html lang=\"en\"><meta charset=\"utf-8\">"
            "<title>Flektor API references</title><h1>Flektor API references</h1>"
            f'<p><a href="latest/">Latest release ({self.version})</a></p>'
            f"<ul>\n{version_links}\n</ul></html>\n",
            encoding="utf-8",
        )

    @staticmethod
    def _copy(source: Path, destination: Path) -> None:
        if not (source / "index.html").is_file():
            raise RuntimeError(f"API generator did not produce {source / 'index.html'}")
        shutil.copytree(source, destination, dirs_exist_ok=True)

    @staticmethod
    def _run(command: list[str], directory: Path) -> None:
        print("+ " + " ".join(command), flush=True)
        subprocess.run(command, cwd=directory, check=True)

    @classmethod
    def current_version(cls, root: Path = REPOSITORY_ROOT) -> str:
        cargo = (root / "Cargo.toml").read_text(encoding="utf-8")
        workspace = re.search(r"(?ms)^\[workspace\.package\]\s*(.*?)(?=^\[|\Z)", cargo)
        version = (
            re.search(r'^version\s*=\s*"([^"]+)"$', workspace.group(1), re.MULTILINE)
            if workspace is not None
            else None
        )
        if version is None:
            raise ValueError("workspace.package.version is missing from Cargo.toml")
        return version.group(1)


def parse_arguments(arguments: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", default=None, help="release tag or semantic version")
    parser.add_argument("--output-dir", type=Path, default=Path("target/api-reference"))
    parser.add_argument("--root", type=Path, default=REPOSITORY_ROOT)
    return parser.parse_args(arguments)


def main(arguments: Sequence[str] | None = None) -> int:
    options = parse_arguments(arguments)
    root = options.root.resolve()
    version = options.version or ApiReferenceBuilder.current_version(root)
    output = options.output_dir if options.output_dir.is_absolute() else root / options.output_dir
    ApiReferenceBuilder(version, output, root).build()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
