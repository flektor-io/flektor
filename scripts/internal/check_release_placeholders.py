#!/usr/bin/env python3
"""Block release validation while the security contact is still a placeholder."""

from __future__ import annotations

import argparse
import re
import sys
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SECURITY_CONTACT_PLACEHOLDER = re.compile(r"\bSECURITY_CONTACT\b")


class ReleasePlaceholderChecker:
    def __init__(self, security_path: Path) -> None:
        self.security_path = security_path

    def errors(self, for_release: bool) -> list[str]:
        if not self.security_path.is_file():
            return [f"security policy is missing: {self.security_path}"]
        if not for_release:
            return []
        policy = self.security_path.read_text(encoding="utf-8")
        if SECURITY_CONTACT_PLACEHOLDER.search(policy):
            return [
                "SECURITY.md still contains SECURITY_CONTACT; set the security contact before release validation"
            ]
        if not re.search(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}", policy):
            return ["SECURITY.md requires a private fallback email before release"]
        return []


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--for-release",
        action="store_true",
        help="fail while SECURITY.md still contains the contact placeholder",
    )
    parser.add_argument(
        "--security-file",
        type=Path,
        default=REPOSITORY_ROOT / "SECURITY.md",
        help=argparse.SUPPRESS,
    )
    args = parser.parse_args()

    errors = ReleasePlaceholderChecker(args.security_file).errors(args.for_release)
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    if args.for_release:
        print("Security contact is present. Confirm delivery and monitoring separately.")
    else:
        print("Security policy exists; release contact validation runs in release mode.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
