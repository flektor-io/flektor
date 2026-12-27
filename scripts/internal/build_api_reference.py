#!/usr/bin/env python3
"""Build a versioned SDK API reference site from pinned development tools."""

from __future__ import annotations

import argparse
import os
import re
import shutil
import subprocess
from pathlib import Path
from typing import Sequence


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
VERSION_PATTERN = re.compile(r"^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:[-.][0-9A-Za-z.-]+)?$")
RUST_CRATE = "flektor_sdk"
# Rustdoc pages load these from the directory above the crate.
RUSTDOC_SHARED = (
    "static.files",
    "search.index",
    "trait.impl",
    "crates.js",
    "src-files.js",
    "help.html",
    "settings.html",
)
SUPPORT_STATUS_URL = "https://github.com/flektor-io/flektor/blob/main/docs/reference/status.md"


class ApiReferenceBuilder:
    def __init__(
        self, version: str, output: Path, root: Path = REPOSITORY_ROOT, release: bool = False
    ) -> None:
        normalized_version = version[1:] if version.startswith("v") else version
        if VERSION_PATTERN.fullmatch(normalized_version) is None:
            raise ValueError("version must use X.Y.Z or X.Y.Z-prerelease format")
        self.root = root
        self.version = normalized_version
        self.release = release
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
        target = self.root / os.environ.get("CARGO_TARGET_DIR", "target")
        self._copy_rustdoc(target / "doc", self.version_output / "rust")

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

    @property
    def _status(self) -> str:
        if self.release:
            return "Release documentation."
        return "Preview. This is not the documentation of a published release."

    def _write_index(self, destination: Path) -> None:
        self._write_page(
            destination / "index.html",
            f"Flektor API {self.version}",
            '<ul>\n<li><a href="rust/index.html">Rust API reference</a></li>\n'
            '<li><a href="typescript/index.html">TypeScript API reference</a></li>\n</ul>',
        )

    def _write_site_index(self) -> None:
        latest = "Latest release" if self.release else "Preview"
        self._write_page(
            self.output / "index.html",
            "Flektor API references",
            f'<ul>\n<li><a href="latest/">{latest} ({self.version})</a></li>\n'
            f'<li><a href="{self.version}/">Permanent address of {self.version}</a></li>\n</ul>',
        )

    def _write_page(self, path: Path, title: str, body: str) -> None:
        path.write_text(
            '<!doctype html>\n<html lang="en">\n<head>\n<meta charset="utf-8">\n'
            '<meta name="viewport" content="width=device-width, initial-scale=1">\n'
            f"<title>{title}</title>\n</head>\n<body>\n<main>\n<h1>{title}</h1>\n"
            f"<p>{self._status} Version {self.version}. Language: English.</p>\n{body}\n"
            f'<p><a href="{SUPPORT_STATUS_URL}">Support level of each component</a></p>\n'
            "</main>\n</body>\n</html>\n",
            encoding="utf-8",
        )

    def _copy_rustdoc(self, source: Path, destination: Path) -> None:
        """Copy the SDK pages together with the styles, scripts and search index they load."""
        if not (source / RUST_CRATE / "index.html").is_file():
            raise RuntimeError(f"API generator did not produce {source / RUST_CRATE}")
        for name in (RUST_CRATE, f"src/{RUST_CRATE}", *RUSTDOC_SHARED):
            if (source / name).is_dir():
                shutil.copytree(source / name, destination / name, dirs_exist_ok=True)
            else:
                shutil.copy2(source / name, destination / name)
        self._write_page(
            destination / "index.html",
            f"Flektor Rust API {self.version}",
            f'<p><a href="{RUST_CRATE}/index.html">Open the <code>{RUST_CRATE}</code> crate</a></p>',
        )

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
    parser.add_argument(
        "--release", action="store_true", help="label the site as a release instead of a preview"
    )
    parser.add_argument("--root", type=Path, default=REPOSITORY_ROOT)
    return parser.parse_args(arguments)


def main(arguments: Sequence[str] | None = None) -> int:
    options = parse_arguments(arguments)
    root = options.root.resolve()
    version = options.version or ApiReferenceBuilder.current_version(root)
    output = options.output_dir if options.output_dir.is_absolute() else root / options.output_dir
    ApiReferenceBuilder(version, output, root, release=options.release).build()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
