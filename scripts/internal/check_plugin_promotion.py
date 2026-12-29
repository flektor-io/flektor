#!/usr/bin/env python3
"""Decide whether a prepared plugin index may replace the public one.

The check never writes. It compares the prepared publication with the index that is public now and
with the archives that readers can already download.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

from publish_plugin_packages import PublicationError, sha256_file

PROMOTE = "promote"
ALREADY_PUBLIC = "already-public"


def read_json(path: Path, label: str) -> dict:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, UnicodeDecodeError, json.JSONDecodeError) as error:
        raise PublicationError(f"{label} cannot be read as JSON") from error
    if not isinstance(value, dict):
        raise PublicationError(f"{label} must be a JSON object")
    return value


def check_archives(index: dict, assets: list[Path]) -> None:
    for entry in index["packages"]:
        for artifact in entry["artifacts"]:
            name = artifact["assetName"]
            found = next((root / name for root in assets if (root / name).is_file()), None)
            if found is None:
                raise PublicationError(f"{name}: the archive is not public yet")
            if found.stat().st_size != artifact["compressedSize"] or sha256_file(found) != artifact["sha256"]:
                raise PublicationError(f"{name}: the public archive differs from the index")


def check_promotion(publication: Path, current_index: Path | None, assets: list[Path]) -> str:
    """Return the next action, or raise when the prepared index must not be published."""
    candidate_path = publication / "index.json"
    candidate = read_json(candidate_path, "prepared plugin index")
    provenance = read_json(publication / "provenance.json", "publication provenance")
    current_sha256 = None if current_index is None else sha256_file(current_index)
    if current_sha256 == sha256_file(candidate_path):
        return ALREADY_PUBLIC
    if provenance.get("previousIndexSha256") != current_sha256:
        raise PublicationError(
            "another index was published after this one was prepared; prepare it again from the public index"
        )
    current_sequence = 0
    if current_index is not None:
        current_sequence = read_json(current_index, "public plugin index")["sequence"]
    if candidate["sequence"] != current_sequence + 1:
        raise PublicationError("prepared plugin index does not have the next sequence")
    check_archives(candidate, assets)
    return PROMOTE


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--publication", type=Path, required=True, help="output of publish_plugin_packages.py")
    parser.add_argument("--current-index", type=Path, help="public index.json; omit it only for the first one")
    parser.add_argument(
        "--assets", type=Path, action="append", required=True, help="directory of downloaded public archives"
    )
    args = parser.parse_args(argv)
    print(check_promotion(args.publication, args.current_index, args.assets))
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except PublicationError as error:
        print(f"plugin promotion error: {error}", file=sys.stderr)
        raise SystemExit(1)
