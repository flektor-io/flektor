#!/usr/bin/env python3
"""Reject GNU Linux runtime binaries that require glibc newer than the declared floor."""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
from pathlib import Path


VERSION = re.compile(r"GLIBC_(\d+)\.(\d+)(?:\.(\d+))?")


def parse_version(value: str) -> tuple[int, int, int]:
    match = re.fullmatch(r"(\d+)\.(\d+)(?:\.(\d+))?", value)
    if match is None:
        raise ValueError(f"invalid glibc version: {value}")
    return int(match[1]), int(match[2]), int(match[3] or 0)


def required_versions(output: str) -> list[tuple[int, int, int]]:
    versions = [
        (int(match[1]), int(match[2]), int(match[3] or 0))
        for match in VERSION.finditer(output)
    ]
    if not versions:
        raise ValueError("binary has no inspectable GLIBC version requirements")
    return versions


def inspect_binary(path: Path, maximum: tuple[int, int, int]) -> tuple[int, int, int]:
    result = subprocess.run(
        ["readelf", "--version-info", str(path)],
        check=False,
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise ValueError(f"readelf could not inspect {path}: {result.stderr.strip()}")
    highest = max(required_versions(result.stdout))
    if highest > maximum:
        raise ValueError(
            f"{path} requires GLIBC_{'.'.join(map(str, highest))}, above the "
            f"GLIBC_{'.'.join(map(str, maximum))} floor"
        )
    return highest


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--maximum", default="2.28")
    parser.add_argument("binaries", nargs="+", type=Path)
    arguments = parser.parse_args()
    try:
        maximum = parse_version(arguments.maximum)
        for binary in arguments.binaries:
            if not binary.is_file():
                raise ValueError(f"binary does not exist: {binary}")
            highest = inspect_binary(binary, maximum)
            print(f"{binary}: GLIBC_{'.'.join(map(str, highest))} <= GLIBC_{arguments.maximum}")
    except (OSError, ValueError) as error:
        print(f"check_glibc_floor: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
