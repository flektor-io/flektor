#!/usr/bin/env python3

import json
import re
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
TYPES = ROOT / "engine/host-api/src/durable_types.rs"
FIXTURES = ROOT / "contracts/1.0.0/fixtures"


def constant(name: str) -> int:
    source = TYPES.read_text(encoding="utf-8")
    match = re.search(rf"pub const {name}: u16 = (\d+);", source)
    if match is None:
        raise ValueError(f"missing durable migration constant: {name}")
    return int(match.group(1))


def load(path: Path) -> dict:
    value = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError(f"{path.relative_to(ROOT)} must contain a JSON object")
    return value


def main() -> int:
    errors = []
    try:
        minimum = constant("MIN_DURABLE_CONTROL_SCHEMA_VERSION")
        barrier = constant("DURABLE_CONTROL_MIGRATION_BARRIER")
        current = constant("DURABLE_CONTROL_SCHEMA_VERSION")
    except (OSError, ValueError) as error:
        print(f"error: {error}", file=sys.stderr)
        return 1

    if minimum == 0 or not minimum <= barrier <= current:
        errors.append("durable migration constants do not define a valid window")

    supported = range(minimum, current + 1)
    fixtures = {}
    for version in supported:
        path = FIXTURES / f"durable-schema-v{version}.json"
        if not path.is_file():
            errors.append(f"missing durable schema fixture: {path.relative_to(ROOT)}")
            continue
        try:
            fixture = load(path)
            if fixture.get("schemaVersion") != version:
                errors.append(f"{path.relative_to(ROOT)} has the wrong schemaVersion")
            else:
                fixtures[version] = fixture
        except (OSError, ValueError, json.JSONDecodeError) as error:
            errors.append(str(error))

    pairs = list(range(minimum, current)) or [current]
    for from_version in pairs:
        to_version = from_version + 1 if from_version < current else current
        path = FIXTURES / f"durable-schema-v{from_version}-to-v{to_version}.json"
        if not path.is_file():
            errors.append(f"missing durable migration fixture pair: {path.relative_to(ROOT)}")
            continue
        try:
            pair = load(path)
            if pair.get("fromVersion") != from_version:
                errors.append(f"{path.relative_to(ROOT)} has the wrong fromVersion")
            if pair.get("toVersion") != to_version:
                errors.append(f"{path.relative_to(ROOT)} has the wrong toVersion")
            before = pair.get("before")
            after = pair.get("after")
            if not isinstance(before, dict) or before.get("schemaVersion") != from_version:
                errors.append(f"{path.relative_to(ROOT)} has an invalid before record")
            if not isinstance(after, dict) or after.get("schemaVersion") != to_version:
                errors.append(f"{path.relative_to(ROOT)} has an invalid after record")
            if isinstance(before, dict) and fixtures.get(from_version) != before:
                errors.append(f"{path.relative_to(ROOT)} does not match its before fixture")
            if isinstance(after, dict) and fixtures.get(to_version) != after:
                errors.append(f"{path.relative_to(ROOT)} does not match its after fixture")
            if from_version == to_version and before != after:
                errors.append(f"{path.relative_to(ROOT)} is not an identity migration")
        except (OSError, ValueError, json.JSONDecodeError) as error:
            errors.append(str(error))

    if errors:
        for error in errors:
            print(f"error: {error}", file=sys.stderr)
        return 1
    print(
        "Durable migration fixtures match the supported window: "
        f"{minimum}..{current} (barrier {barrier})"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
