"""Load and validate the tracked dependency lockfile registry."""

from __future__ import annotations

import subprocess
import tomllib
from dataclasses import dataclass
from enum import Enum
from pathlib import Path


class LockfileDisposition(str, Enum):
    BLOCKING = "blocking"
    REPORT_ONLY = "report-only"
    EXCLUDED = "excluded"


@dataclass(frozen=True)
class LockfileEntry:
    path: str
    ecosystem: str
    disposition: LockfileDisposition
    reason: str

    def to_json(self) -> dict[str, str]:
        return {
            "path": self.path,
            "ecosystem": self.ecosystem,
            "disposition": self.disposition.value,
            "reason": self.reason,
        }


class LockfileRegistry:
    """A checked-in inventory of every committed Cargo and Bun lockfile."""

    def __init__(self, entries: tuple[LockfileEntry, ...]) -> None:
        self.entries = entries

    @classmethod
    def load(cls, path: Path) -> "LockfileRegistry":
        return cls.parse(path.read_text(encoding="utf-8"))

    @classmethod
    def parse(cls, contents: str) -> "LockfileRegistry":
        document = tomllib.loads(contents)
        if document.get("version") != 1 or not isinstance(document.get("lockfiles"), list):
            raise ValueError("lockfile registry must use version 1 and a lockfiles array")
        entries = []
        paths = set()
        for record in document["lockfiles"]:
            if not isinstance(record, dict) or set(record) != {"path", "ecosystem", "disposition", "reason"}:
                raise ValueError("each lockfile registry entry needs path, ecosystem, disposition, and reason")
            path = record["path"]
            ecosystem = record["ecosystem"]
            reason = record["reason"]
            if not all(isinstance(value, str) and value.strip() for value in (path, ecosystem, reason)):
                raise ValueError("lockfile path, ecosystem, and reason must be non-empty strings")
            candidate = Path(path)
            if candidate.is_absolute() or ".." in candidate.parts or candidate.as_posix() != path:
                raise ValueError("lockfile registry paths must be normalized repository-relative paths")
            expected_ecosystem = {"Cargo.lock": "rust", "bun.lock": "typescript"}.get(candidate.name)
            if expected_ecosystem is None or ecosystem != expected_ecosystem:
                raise ValueError("lockfile ecosystem does not match the supported lockfile name")
            try:
                disposition = LockfileDisposition(record["disposition"])
            except (TypeError, ValueError) as error:
                raise ValueError("lockfile disposition must be blocking, report-only, or excluded") from error
            if path in paths:
                raise ValueError("duplicate lockfile registry path: {}".format(path))
            paths.add(path)
            entries.append(LockfileEntry(path, ecosystem, disposition, reason.strip()))
        return cls(tuple(sorted(entries, key=lambda entry: entry.path)))

    def validate_tracked(self, repository_root: Path) -> tuple[str, ...]:
        result = subprocess.run(
            ["git", "-C", str(repository_root), "ls-files", "-z"],
            capture_output=True,
            check=False,
        )
        if result.returncode != 0:
            raise RuntimeError("git ls-files failed while validating the lockfile registry")
        tracked = {
            path.decode("utf-8")
            for path in result.stdout.split(b"\0")
            if path and Path(path.decode("utf-8")).name in {"Cargo.lock", "bun.lock"}
        }
        registered = {entry.path for entry in self.entries}
        missing = sorted(tracked - registered)
        stale = sorted(registered - tracked)
        errors = ["unregistered tracked lockfile: {}".format(path) for path in missing]
        errors.extend("registry entry is not tracked: {}".format(path) for path in stale)
        return tuple(errors)
