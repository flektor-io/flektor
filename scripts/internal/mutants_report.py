#!/usr/bin/env python3
"""Fail when a cargo-mutants run leaves a surviving mutant that is not accepted with a reason."""

from __future__ import annotations

import argparse
import json
import posixpath
import re
import sys
from pathlib import Path


class SurvivingMutants:
    """Mutants that no test caught, identified without their drifting line numbers."""

    MISSED_LINE = re.compile(r"^(?P<file>[^:\s]+\.rs):\d+(?::\d+)?:\s*(?P<description>.+)$")

    def __init__(self, identifiers: list[str]) -> None:
        self.identifiers = sorted(set(identifiers))

    @classmethod
    def normalize(cls, path: str) -> str:
        """Normalize paths while preserving the owning Cargo package's source location."""

        return posixpath.normpath(path)

    @classmethod
    def from_missed_text(cls, text: str) -> "SurvivingMutants":
        identifiers = []
        for line in text.splitlines():
            match = cls.MISSED_LINE.match(line.strip())
            if match:
                identifiers.append(f"{cls.normalize(match['file'])}: {match['description'].strip()}")
        return cls(identifiers)


class AcceptedMutants:
    """`scripts/config/mutants-accepted.json`: survivors reviewed and justified by hand."""

    SCHEMA_VERSION = 1

    def __init__(self, reasons: dict[str, str]) -> None:
        self.reasons = reasons

    @classmethod
    def read(cls, path: Path) -> "AcceptedMutants":
        data = json.loads(path.read_text(encoding="utf-8"))
        if data.get("schemaVersion") != cls.SCHEMA_VERSION or not isinstance(data.get("entries"), list):
            raise ValueError("accepted mutants file has an unsupported or malformed schema")
        return cls({entry["mutant"]: str(entry.get("reason", "")) for entry in data["entries"]})

    def new_survivors(self, survivors: SurvivingMutants) -> list[str]:
        return [item for item in survivors.identifiers if item not in self.reasons]

    def unjustified(self) -> list[str]:
        return sorted(item for item, reason in self.reasons.items() if not reason.strip())

    def stale(self, survivors: SurvivingMutants) -> list[str]:
        return sorted(set(self.reasons) - set(survivors.identifiers))


class MutantRun:
    """Totals of a finished cargo-mutants run, used to reject a run that tested nothing."""

    def __init__(self, total_mutants: int) -> None:
        self.total_mutants = total_mutants

    @classmethod
    def read(cls, path: Path) -> "MutantRun":
        data = json.loads(path.read_text(encoding="utf-8"))
        return cls(int(data.get("total_mutants", 0)))

    def tested_anything(self) -> bool:
        return self.total_mutants > 0


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--missed", type=Path, default=Path("target/mutants/mutants.out/missed.txt"))
    parser.add_argument("--accepted", type=Path, default=Path("scripts/config/mutants-accepted.json"))
    parser.add_argument("--outcomes", type=Path, help="outcomes.json of the run; a run with no mutants fails")
    args = parser.parse_args()
    if args.outcomes is not None:
        if not args.outcomes.is_file() or not MutantRun.read(args.outcomes).tested_anything():
            print("the run produced no mutants, so it proves nothing", file=sys.stderr)
            return 1
    missed = args.missed.read_text(encoding="utf-8") if args.missed.is_file() else ""
    survivors = SurvivingMutants.from_missed_text(missed)
    accepted = AcceptedMutants.read(args.accepted)
    new = accepted.new_survivors(survivors)
    unjustified = accepted.unjustified()
    for item in accepted.stale(survivors):
        print(f"note: accepted mutant no longer survives, remove it: {item}")
    for item in new:
        print(f"new surviving mutant: {item}", file=sys.stderr)
    for item in unjustified:
        print(f"accepted mutant without a reason: {item}", file=sys.stderr)
    print(f"{len(survivors.identifiers)} surviving, {len(new)} new, {len(unjustified)} unjustified")
    return 1 if new or unjustified else 0


if __name__ == "__main__":
    raise SystemExit(main())
