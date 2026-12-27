#!/usr/bin/env python3
"""Report how the three advisory exception inventories differ on the locked Rust graph.

The report is read-only and never gates: cargo-deny, cargo-audit and the dated ecosystem policy
keep enforcing their own inputs, and no suppression is copied between them.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import re
import subprocess
import sys
import tempfile
import tomllib
from dataclasses import dataclass
from datetime import date
from enum import Enum
from pathlib import Path
from typing import Optional, Sequence

from audit_ecosystems import AuditException, AuditExceptionStore, AuditPolicy, CvssV3Score


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
# Workspace members under these paths never reach a published artifact.
UNSHIPPED_PREFIXES = (
    "apps/benchmarks/",
    "apps/playground/",
    "apps/tests/",
    "hosting/testkit/",
    "scripts/",
    "connectors/messaging/provider/vendor/",
)
DENY = "cargo-deny"
AUDIT = "cargo-audit"
DATED = "dated-policy"
TEST_ONLY_CLAIM = re.compile(r"dev[- ]dependenc|test harness|test[- ]only", re.IGNORECASE)
REMOVAL_SENTENCE = re.compile(r"^(Remove|Revisit)\b")

PackageId = tuple[str, str]


class Reach(str, Enum):
    """The widest way a locked package is compiled."""

    SHIPPED = "shipped"
    OPTIONAL = "optional"
    TEST_ONLY = "test-only"
    LOCKFILE_ONLY = "lockfile-only"


class LockedGraph:
    def __init__(self, reach: dict[PackageId, Reach]) -> None:
        self.reach = reach

    @classmethod
    def from_sets(
        cls,
        locked: set[PackageId],
        shipped: set[PackageId],
        optional: set[PackageId],
        everything: set[PackageId],
    ) -> "LockedGraph":
        def widest(package: PackageId) -> Reach:
            if package in shipped:
                return Reach.SHIPPED
            if package in optional:
                return Reach.OPTIONAL
            if package in everything:
                return Reach.TEST_ONLY
            return Reach.LOCKFILE_ONLY

        return cls({package: widest(package) for package in locked})

    @classmethod
    def collect(cls, root: Path) -> "LockedGraph":
        """Resolve shipped (default features), optional (all features) and dev-inclusive trees."""
        lock = tomllib.loads((root / "Cargo.lock").read_text(encoding="utf-8"))
        locked = {(item["name"], item["version"]) for item in lock["package"]}
        metadata = json.loads(_cargo(root, "metadata", "--format-version", "1", "--no-deps", "--locked"))
        roots = []
        for package in metadata["packages"]:
            manifest = Path(package["manifest_path"]).relative_to(metadata["workspace_root"]).as_posix()
            if not manifest.startswith(UNSHIPPED_PREFIXES):
                roots += ["-p", package["name"]]
        return cls.from_sets(
            locked,
            shipped=cls._tree(root, "normal,build", roots),
            optional=cls._tree(root, "normal,build", [*roots, "--all-features"]),
            everything=cls._tree(root, "normal,build,dev", ["--workspace", "--all-features"]),
        )

    @staticmethod
    def _tree(root: Path, edges: str, selection: list[str]) -> set[PackageId]:
        output = _cargo(
            root, "tree", "--locked", "--target", "all", "--prefix", "none",
            "--format", "{p}", "--edges", edges, *selection,
        )
        packages = set()
        for line in output.splitlines():
            fields = line.split()
            if len(fields) >= 2 and fields[1].startswith("v"):
                packages.add((fields[0], fields[1][1:]))
        return packages


def _cargo(root: Path, *arguments: str) -> str:
    result = subprocess.run(["cargo", *arguments], cwd=root, capture_output=True, text=True, check=False)
    if result.returncode != 0:
        raise RuntimeError("cargo {} failed: {}".format(arguments[0], result.stderr.strip()))
    return result.stdout


def collect_receipt(root: Path) -> dict:
    """Run cargo audit outside the repository so that no ignore list hides a match."""
    with tempfile.TemporaryDirectory() as directory:
        result = subprocess.run(
            ["cargo", "audit", "--json", "--file", str(root / "Cargo.lock")],
            cwd=directory,
            capture_output=True,
            text=True,
            check=False,
        )
    try:
        return json.loads(result.stdout)
    except json.JSONDecodeError as error:
        raise RuntimeError("cargo audit failed: {}".format(result.stderr.strip())) from error


@dataclass(frozen=True)
class ExceptionInputs:
    deny: dict[str, str]
    audit: frozenset[str]
    dated: tuple[AuditException, ...]

    PATHS = ("deny.toml", ".cargo/audit.toml", "security/audit-exceptions.toml")

    @classmethod
    def parse(cls, deny: str, audit: str, dated: str, today: date) -> "ExceptionInputs":
        deny_entries = {}
        for item in tomllib.loads(deny).get("advisories", {}).get("ignore", []):
            record = {"id": item} if isinstance(item, str) else item
            if "id" in record:
                deny_entries[record["id"]] = record.get("reason", "")
        return cls(
            deny=deny_entries,
            audit=frozenset(tomllib.loads(audit).get("advisories", {}).get("ignore", [])),
            dated=tuple(AuditExceptionStore(today).parse(dated)),
        )

    @classmethod
    def load(cls, root: Path, today: date) -> "ExceptionInputs":
        return cls.parse(*((root / path).read_text(encoding="utf-8") for path in cls.PATHS), today)


@dataclass(frozen=True)
class Advisory:
    package: str
    versions: tuple[str, ...]
    informational: Optional[str]
    severity: Optional[float]


class DependencyExceptionReport:
    def __init__(self, inputs: ExceptionInputs, receipt: dict, graph: LockedGraph, today: date) -> None:
        self.inputs = inputs
        self.graph = graph
        self.today = today
        database = receipt.get("database") or {}
        if not database.get("last-updated"):
            raise ValueError("the cargo audit receipt has no advisory feed date")
        self.feed = {"commit": database.get("last-commit"), "updated": database["last-updated"]}
        self.advisories = self._advisories(receipt)

    @staticmethod
    def _advisories(receipt: dict) -> dict[str, Advisory]:
        matches = list(receipt.get("vulnerabilities", {}).get("list", []))
        for warnings in receipt.get("warnings", {}).values():
            matches.extend(warnings)
        found: dict[str, Advisory] = {}
        for match in matches:
            record = match.get("advisory")
            if not record:
                continue
            previous = found.get(record["id"])
            versions = {match["package"]["version"], *(previous.versions if previous else ())}
            found[record["id"]] = Advisory(
                package=match["package"]["name"],
                versions=tuple(sorted(versions)),
                informational=record.get("informational"),
                severity=CvssV3Score.parse(record.get("cvss")),
            )
        return found

    def _row(self, identifier: str) -> dict:
        dated = [item for item in self.inputs.dated if item.identifier == identifier]
        advisory = self.advisories.get(identifier)
        reasons = {}
        if identifier in self.inputs.deny:
            reasons[DENY] = self.inputs.deny[identifier]
        if dated:
            reasons[DATED] = " ".join(item.reason for item in dated)
        present = [
            name
            for name, listed in (
                (DENY, identifier in self.inputs.deny),
                (AUDIT, identifier in self.inputs.audit),
                (DATED, bool(dated)),
            )
            if listed
        ]
        packages = []
        if advisory:
            packages = [
                {
                    "name": advisory.package,
                    "version": version,
                    "reach": self.graph.reach.get((advisory.package, version), Reach.LOCKFILE_ONLY).value,
                }
                for version in advisory.versions
            ]
        removal = sorted(
            {
                sentence
                for reason in reasons.values()
                for sentence in re.split(r"(?<=\.)\s+", reason)
                if REMOVAL_SENTENCE.match(sentence)
            }
        )
        owner = ", ".join(sorted({item.owner for item in dated})) or None
        review_by = min((item.expires for item in dated), default=None)
        missing = [
            name
            for name, value in (
                ("justification", any(reasons.values())),
                ("owner", owner),
                ("review date", review_by),
                ("removal condition", removal),
            )
            if not value
        ]
        absent = {
            tool: self._absence(tool, advisory, packages)
            for tool in (DENY, AUDIT, DATED)
            if tool not in present and advisory
        }
        flags = []
        if any(not item.active_on(self.today) for item in dated):
            flags.append("expired")
        if not advisory or any(item.package != advisory.package for item in dated):
            flags.append("unmatched")
        if absent:
            if not all(item["explained"] for item in absent.values()):
                flags.append("unexplained-difference")
            elif advisory.informational and all(reasons.values()) and reasons:
                flags.append("informational-difference")
        if advisory and not advisory.informational and advisory.severity is None:
            flags.append("unknown-severity")
        claims_test_only = any(TEST_ONLY_CLAIM.search(reason) for reason in reasons.values())
        if claims_test_only and any(item["reach"] in ("shipped", "optional") for item in packages):
            flags.append("test-only-claim-reachable")
        return {
            "id": identifier,
            "packages": packages or [{"name": item.package, "version": None, "reach": None} for item in dated],
            "class": (advisory.informational or "vulnerability") if advisory else None,
            "severity": advisory.severity if advisory else None,
            "present_in": present,
            "absent_from": absent,
            "owner": owner,
            "justification": reasons,
            "removal_condition": removal,
            "review_by": review_by.isoformat() if review_by else None,
            "missing_evidence": missing,
            "flags": flags,
        }

    @staticmethod
    def _absence(tool: str, advisory: Advisory, packages: list[dict]) -> dict:
        """Say whether the way a tool reads its inputs accounts for it lacking an entry."""
        if tool == DENY:
            if all(item["reach"] == Reach.LOCKFILE_ONLY.value for item in packages):
                return {"explained": True, "why": "cargo-deny reads compiled graphs; this package is lockfile-only"}
            return {"explained": False, "why": "the package is compiled, so cargo-deny evaluates it"}
        if advisory.informational:
            why = (
                "cargo audit reports informational advisories as warnings"
                if tool == AUDIT
                else "the dated policy covers only findings that block by severity"
            )
            return {"explained": True, "why": why}
        if tool == AUDIT:
            return {"explained": False, "why": "cargo audit fails on this vulnerability without an ignore"}
        if advisory.severity is None:
            return {"explained": False, "why": "the receipt has no CVSS v2 or v3 score to compare with the threshold"}
        if advisory.severity < AuditPolicy.BLOCK_AT:
            return {"explained": True, "why": "severity is below the dated policy's blocking threshold"}
        return {"explained": False, "why": "severity reaches the dated policy's blocking threshold"}

    def to_json(self) -> dict:
        identifiers = sorted(
            {*self.inputs.deny, *self.inputs.audit, *(item.identifier for item in self.inputs.dated)}
        )
        return {
            "generated_on": self.today.isoformat(),
            "feed": self.feed,
            "exceptions": [self._row(identifier) for identifier in identifiers],
        }


def render_markdown(payload: dict) -> str:
    feed = payload["feed"]
    lines = [
        "# Advisory exception differences",
        "",
        "Generated {}. Advisory feed {} updated {}.".format(
            payload["generated_on"], feed["commit"], feed["updated"]
        ),
        "",
        "| ID | Package (reach) | Class | Listed in | Owner | Review by | Flags | Missing evidence |",
        "| --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for row in payload["exceptions"]:
        packages = ", ".join(
            "{} {} ({})".format(item["name"], item["version"], item["reach"])
            if item["version"]
            else item["name"]
            for item in row["packages"]
        )
        cells = (
            row["id"], packages, row["class"], ", ".join(row["present_in"]), row["owner"],
            row["review_by"], ", ".join(row["flags"]), ", ".join(row["missing_evidence"]),
        )
        lines.append("| {} |".format(" | ".join(cell or "-" for cell in cells)))
    for row in payload["exceptions"]:
        lines.extend(("", "## " + row["id"], ""))
        for tool, reason in row["justification"].items():
            lines.append("- Justification ({}): {}".format(tool, reason))
        lines.append("- Removal condition: {}".format(" ".join(row["removal_condition"]) or "missing"))
        for tool, absence in row["absent_from"].items():
            state = "explained" if absence["explained"] else "unexplained"
            lines.append("- Not in {} ({}): {}".format(tool, state, absence["why"]))
    return "\n".join(lines) + "\n"


class ExceptionReportCli:
    def __init__(self) -> None:
        self.parser = argparse.ArgumentParser(description=__doc__)
        self.parser.add_argument(
            "--audit-report", type=Path, help="reuse a cargo audit --json receipt made without ignores"
        )
        self.parser.add_argument("--output", type=Path, help="also write the report as JSON")

    def run(self, arguments: Optional[Sequence[str]] = None) -> int:
        options = self.parser.parse_args(arguments)
        today = date.today()
        try:
            if options.audit_report:
                receipt = json.loads(options.audit_report.read_text(encoding="utf-8"))
            else:
                receipt = collect_receipt(REPOSITORY_ROOT)
            inputs = ExceptionInputs.load(REPOSITORY_ROOT, today)
            graph = LockedGraph.collect(REPOSITORY_ROOT)
            payload = DependencyExceptionReport(inputs, receipt, graph, today).to_json()
            if options.output:
                options.output.parent.mkdir(parents=True, exist_ok=True)
                options.output.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
        except (OSError, RuntimeError, ValueError) as error:
            print("dependency exception report failed: {}".format(error), file=sys.stderr)
            return 2
        print(render_markdown(payload), end="")
        return 0


if __name__ == "__main__":
    sys.exit(ExceptionReportCli().run())
