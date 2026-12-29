"""Select an explicit Rust toolchain for repository and external consumer commands."""

from __future__ import annotations

import os
import re
import shutil
import subprocess
from pathlib import Path
from typing import Mapping, MutableMapping


CHANNEL = re.compile(r'(?m)^\s*channel\s*=\s*["\']([^"\']+)["\']\s*(?:#.*)?$')


def pinned_rust_toolchain(repository_root: Path) -> str:
    toolchain_file = repository_root / "rust-toolchain.toml"
    if not toolchain_file.is_file():
        raise ValueError(f"Rust toolchain declaration is missing: {toolchain_file}")
    match = CHANNEL.search(toolchain_file.read_text(encoding="utf-8"))
    if match is None:
        raise ValueError(f"Rust toolchain channel is missing from {toolchain_file}")
    return match.group(1)


def select_rust_toolchain(
    repository_root: Path,
    requested: str | None = None,
    environment: Mapping[str, str] | None = None,
) -> str:
    values = os.environ if environment is None else environment
    selected = (
        requested
        if requested is not None
        else values.get("RUSTUP_TOOLCHAIN") or pinned_rust_toolchain(repository_root)
    )
    selected = selected.strip()
    if not selected:
        raise ValueError("requested Rust toolchain cannot be empty")
    return selected


def configure_rust_toolchain(
    repository_root: Path,
    requested: str | None = None,
    environment: MutableMapping[str, str] | None = None,
) -> str:
    """Validate and select a toolchain; rustup will not fall back to the global default."""

    selected = select_rust_toolchain(repository_root, requested, environment)
    rustup = shutil.which("rustup")
    if rustup is None:
        raise RuntimeError("rustup is required to select the requested Rust toolchain")

    versions: dict[str, str] = {}
    for tool, arguments in (
        ("rustc", ["rustc", "-vV"]),
        ("Cargo", ["cargo", "--version"]),
    ):
        result = subprocess.run(
            [rustup, "run", selected, *arguments],
            check=False,
            capture_output=True,
            text=True,
        )
        if result.returncode != 0:
            details = (result.stderr or result.stdout).strip()
            raise RuntimeError(
                f"requested Rust toolchain {selected!r} is unavailable for {tool}: {details}"
            )
        versions[tool] = result.stdout.strip()

    target_environment = os.environ if environment is None else environment
    target_environment["RUSTUP_TOOLCHAIN"] = selected
    print(f"Rust toolchain: {selected}", flush=True)
    print(f"rustc -vV ({selected}):\n{versions['rustc']}", flush=True)
    print(f"Cargo ({selected}): {versions['Cargo']}", flush=True)
    return selected
