#!/usr/bin/env python3
"""Generate Markdown release notes without publishing or network access."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from release_notes_builder import ReleaseNotesBuilder
from release_versioning import ReleaseVersionError


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("version", help="release version in X.Y.Z or supported prerelease form")
    parser.add_argument(
        "--output",
        type=Path,
        help="write notes to a Markdown file instead of stdout",
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=Path(__file__).resolve().parents[2],
        help=argparse.SUPPRESS,
    )
    args = parser.parse_args()
    try:
        notes = ReleaseNotesBuilder(args.root).render(args.version)
        if args.output:
            args.output.write_text(notes, encoding="utf-8")
        else:
            print(notes, end="")
    except (OSError, ReleaseVersionError) as error:
        print(error, file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
