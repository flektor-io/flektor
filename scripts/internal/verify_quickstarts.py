#!/usr/bin/env python3
"""Build and run the supported SDK quickstarts outside the repository."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path
from typing import Sequence

from quickstarts.snippets import DocSnippetRunner
from quickstarts.verifier import LANGUAGES, STABLE_LANGUAGES, QuickstartVerifier
from rust_toolchain import configure_rust_toolchain


def parse_args(arguments: Sequence[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--languages",
        nargs="+",
        default=list(STABLE_LANGUAGES),
        help="SDK languages to verify",
    )
    parser.add_argument(
        "--workdir",
        type=Path,
        help="temporary consumer directory outside the repository checkout",
    )
    parser.add_argument(
        "--include-connectors",
        action="store_true",
        help="compile the connector guide example as an external Rust consumer",
    )
    parser.add_argument(
        "--toolchain",
        help="Rust toolchain for Cargo and rustc (defaults to rust-toolchain.toml)",
    )
    return parser.parse_args(arguments)


def main(arguments: Sequence[str] | None = None) -> int:
    options = parse_args(arguments)
    languages = tuple(options.languages)
    try:
        repository_root = Path(__file__).resolve().parents[2]
        configure_rust_toolchain(repository_root, options.toolchain)
        QuickstartVerifier(languages, options.workdir, options.include_connectors).run()
    except (OSError, RuntimeError, ValueError) as error:
        print(f"quickstart verification failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
