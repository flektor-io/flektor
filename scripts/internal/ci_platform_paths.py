#!/usr/bin/env python3
"""Decide whether a change needs the reduced macOS and Windows pull-request job."""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path
from typing import Iterable


ROOT = Path(__file__).resolve().parents[2]
PLATFORM_PREFIXES = (
    "apps/cli/",
    "apps/loopback/",
    "infrastructure/secrets/",
    "plugins/",
    "connectors/shell/",
    "connectors/docker/",
    "connectors/ssh/",
    "src/host/",
)
PLATFORM_PATHS = {
    "sdk/metadata/inventory/native-host-support.json",
    "scripts/release/package_native_hosts.py",
    ".github/workflows/platforms-pr.yml",
    ".github/workflows/platforms-nightly.yml",
    "scripts/internal/ci_platform_paths.py",
}


class PlatformPaths:
    """Changed repository paths that exercise sockets, permissions, or file paths."""

    def __init__(self, paths: Iterable[str]) -> None:
        self.paths = tuple(path.replace("\\", "/") for path in paths)

    def relevant(self) -> bool:
        """An unknown change set fails open so a diff error never skips the job."""

        if not self.paths:
            return True
        return any(self.matches(path) for path in self.paths)

    @staticmethod
    def matches(path: str) -> bool:
        return path in PLATFORM_PATHS or path.startswith(PLATFORM_PREFIXES)

    @classmethod
    def from_revisions(cls, base: str, head: str) -> PlatformPaths:
        """Read a NUL-delimited Git diff, failing open when it cannot be produced."""

        if not base or set(base) == {"0"}:
            return cls(())

        result = subprocess.run(
            ["git", "diff", "--name-only", "--no-renames", "-z", base, head],
            cwd=ROOT,
            check=False,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        if result.returncode != 0:
            message = result.stderr.decode(errors="replace").strip()
            print(f"Unable to inspect changed paths; running the platform job: {message}", file=sys.stderr)
            return cls(())
        return cls(path.decode(errors="surrogateescape") for path in result.stdout.split(b"\0") if path)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", required=True, help="base Git revision")
    parser.add_argument("--head", required=True, help="head Git revision")
    args = parser.parse_args()
    relevant = PlatformPaths.from_revisions(args.base, args.head).relevant()
    print(f"relevant={str(relevant).lower()}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
