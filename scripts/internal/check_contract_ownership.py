#!/usr/bin/env python3
"""Validate the versioned cross-repository contract ownership manifest."""

from __future__ import annotations

import json
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
MANIFEST = ROOT / "contracts/1.0.0/ownership.json"


def load_manifest() -> dict[str, object]:
    value = json.loads(MANIFEST.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError("ownership manifest must be an object")
    return value


def validate(manifest: dict[str, object]) -> None:
    if manifest.get("contractVersion") != "1.0.0":
        raise ValueError("ownership manifest must target contract 1.0.0")
    if manifest.get("normativeRepository") != "flektor":
        raise ValueError("flektor must remain the normative repository")
    domains = manifest.get("domains")
    if not isinstance(domains, list) or not domains:
        raise ValueError("ownership manifest must contain domains")
    names: set[str] = set()
    for domain in domains:
        if not isinstance(domain, dict):
            raise ValueError("ownership domain must be an object")
        name = domain.get("name")
        owner = domain.get("owner")
        sources = domain.get("sources")
        consumers = domain.get("consumers")
        if (
            not isinstance(name, str)
            or not name
            or name in names
            or not isinstance(owner, str)
            or owner not in {"flektor", "flektor-api"}
            or not isinstance(sources, list)
            or not isinstance(consumers, list)
            or not consumers
        ):
            raise ValueError(f"invalid ownership domain: {name!r}")
        names.add(name)
        for source in sources:
            if not isinstance(source, str) or not source:
                raise ValueError(f"invalid source in ownership domain: {name}")
            if not (ROOT / source).exists():
                raise ValueError(f"ownership source does not exist: {source}")
        for consumer in consumers:
            if not isinstance(consumer, str) or not consumer:
                raise ValueError(f"invalid consumer in ownership domain: {name}")


def main() -> int:
    try:
        validate(load_manifest())
    except (OSError, ValueError, json.JSONDecodeError) as error:
        print(f"contract ownership error: {error}", file=sys.stderr)
        return 1
    print("Contract ownership checks passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
