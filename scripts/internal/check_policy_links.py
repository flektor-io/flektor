#!/usr/bin/env python3
"""Verify that release and compatibility guides point to the current policy."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
REQUIRED_LINKS = {
    "README.md": ("docs/reference/versioning-policy.md", "docs/releasing/README.md"),
    "RELEASE.md": ("docs/reference/versioning-policy.md", "docs/releasing/README.md"),
    "CONTRIBUTING.md": ("docs/reference/versioning-policy.md",),
    "docs/features/24-versioning-compatibility-and-contracts.md": ("../reference/versioning-policy.md",),
    "docs/features/README.md": ("24-versioning-compatibility-and-contracts.md",),
    "docs/reference/versioning-policy.md": (
        "../features/24-versioning-compatibility-and-contracts.md",
        "../releasing/README.md",
    ),
    "docs/releasing/README.md": ("../../RELEASE.md", "../reference/versioning-policy.md"),
}


class PolicyLinkChecker:
    def __init__(self, root: Path = REPOSITORY_ROOT) -> None:
        self.root = root

    def errors(self) -> list[str]:
        failures = []
        for relative_path, links in REQUIRED_LINKS.items():
            source = self.root / relative_path
            if not source.is_file():
                failures.append(f"{relative_path} is missing")
                continue
            contents = source.read_text(encoding="utf-8")
            missing = [link for link in links if link not in contents]
            if missing:
                failures.append(f"{relative_path} is missing links: {', '.join(missing)}")
        return failures


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=REPOSITORY_ROOT)
    args = parser.parse_args()
    try:
        errors = PolicyLinkChecker(args.root).errors()
    except OSError as error:
        print(f"could not check policy links: {error}", file=sys.stderr)
        return 2
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print("Versioning policy links are present.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
