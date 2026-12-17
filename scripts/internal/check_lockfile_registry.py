#!/usr/bin/env python3
"""Fail when the tracked lockfile inventory drifts from its security registry."""

from __future__ import annotations

from pathlib import Path

from lockfile_registry import LockfileRegistry


ROOT = Path(__file__).resolve().parents[2]


def main() -> int:
    registry = LockfileRegistry.load(ROOT / "security/lockfiles.toml")
    errors = registry.validate_tracked(ROOT)
    if errors:
        for error in errors:
            print("FAIL: {}".format(error))
        return 1
    print("PASS: {} tracked lockfiles are registered.".format(len(registry.entries)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
