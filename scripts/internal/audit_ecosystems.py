#!/usr/bin/env python3
"""Audit locked dependencies and apply the repository's vulnerability policy."""

from __future__ import annotations

import argparse
import json
import math
import os
import subprocess
import sys
from dataclasses import dataclass
from datetime import date, timedelta
from enum import Enum
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

from lockfile_registry import LockfileDisposition, LockfileEntry, LockfileRegistry


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]


class Ecosystem(str, Enum):
    RUST = "rust"
    TYPESCRIPT = "typescript"

    @property
    def lockfile(self) -> Path:
        return {
            Ecosystem.RUST: Path("Cargo.lock"),
            Ecosystem.TYPESCRIPT: Path("sdk/typescript/bun.lock"),
        }[self]

    def lockfiles(self, repository_root: Path) -> Tuple[Path, ...]:
        registry_path = repository_root / "security/lockfiles.toml"
        if registry_path.is_file():
            return tuple(
                Path(entry.path)
                for entry in LockfileRegistry.load(registry_path).entries
                if entry.ecosystem == self.value and entry.disposition != LockfileDisposition.EXCLUDED
            )
        lockfile = self.lockfile
        return (lockfile,) if (repository_root / lockfile).is_file() else ()

    @property
    def osv_name(self) -> str:
        return {
            Ecosystem.RUST: "crates.io",
            Ecosystem.TYPESCRIPT: "npm",
        }[self]


class SeverityBand(str, Enum):
    CRITICAL = "critical"
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"
    UNKNOWN = "unknown"


@dataclass(frozen=True)
class AuditFinding:
    ecosystem: Ecosystem
    identifier: str
    package: str
    version: str
    severity: Optional[float]
    fixed: Optional[str]
    aliases: Tuple[str, ...] = ()
    lockfile: Optional[str] = None
    disposition: LockfileDisposition = LockfileDisposition.BLOCKING

    @property
    def severity_band(self) -> SeverityBand:
        if self.severity is None:
            return SeverityBand.UNKNOWN
        if self.severity >= 9.0:
            return SeverityBand.CRITICAL
        if self.severity >= 7.0:
            return SeverityBand.HIGH
        if self.severity >= 4.0:
            return SeverityBand.MEDIUM
        return SeverityBand.LOW

    def matches(self, exception: "AuditException") -> bool:
        return exception.package == self.package and exception.identifier in (
            self.identifier,
            *self.aliases,
        )

    def to_json(self) -> Dict[str, object]:
        return {
            "id": self.identifier,
            "aliases": list(self.aliases),
            "package": self.package,
            "version": self.version,
            "severity": self.severity,
            "severity_band": self.severity_band.value,
            "fixed": self.fixed,
            "lockfile": self.lockfile,
            "disposition": self.disposition.value,
        }


@dataclass(frozen=True)
class AuditException:
    identifier: str
    package: str
    reason: str
    expires: date
    owner: str

    def active_on(self, today: date) -> bool:
        return self.expires >= today

    def to_json(self) -> Dict[str, str]:
        return {
            "id": self.identifier,
            "package": self.package,
            "reason": self.reason,
            "expires": self.expires.isoformat(),
            "owner": self.owner,
        }


@dataclass(frozen=True)
class AuditVerdict:
    blocking_findings: Tuple[AuditFinding, ...]
    expired_exceptions: Tuple[AuditException, ...]

    @property
    def blocks(self) -> bool:
        return bool(self.blocking_findings or self.expired_exceptions)

    def to_json(self) -> Dict[str, object]:
        return {
            "blocking": self.blocks,
            "blocking_findings": [finding.to_json() for finding in self.blocking_findings],
            "expired_exceptions": [item.to_json() for item in self.expired_exceptions],
        }


class CvssV3Score:
    _METRICS = {
        "AV": {"N": 0.85, "A": 0.62, "L": 0.55, "P": 0.20},
        "AC": {"L": 0.77, "H": 0.44},
        "UI": {"N": 0.85, "R": 0.62},
        "S": {"U": 0.0, "C": 1.0},
        "CIA": {"N": 0.0, "L": 0.22, "H": 0.56},
    }

    @classmethod
    def parse(cls, value: object) -> Optional[float]:
        if isinstance(value, (int, float)) and 0.0 <= float(value) <= 10.0:
            return float(value)
        if not isinstance(value, str):
            return None
        try:
            score = float(value)
        except ValueError:
            score = cls._from_vector(value)
        return score if score is None or 0.0 <= score <= 10.0 else None

    @classmethod
    def _from_vector(cls, value: str) -> Optional[float]:
        if not (value.startswith("CVSS:3.0/") or value.startswith("CVSS:3.1/")):
            return None
        metrics = {}
        for item in value.split("/", 1)[1].split("/"):
            key, separator, metric = item.partition(":")
            if not separator or key in metrics:
                return None
            metrics[key] = metric
        required = ("AV", "AC", "PR", "UI", "S", "C", "I", "A")
        if any(key not in metrics for key in required):
            return None
        try:
            attack_vector = cls._METRICS["AV"][metrics["AV"]]
            attack_complexity = cls._METRICS["AC"][metrics["AC"]]
            user_interaction = cls._METRICS["UI"][metrics["UI"]]
            scope_changed = bool(cls._METRICS["S"][metrics["S"]])
            privileges = {
                ("N", False): 0.85,
                ("L", False): 0.62,
                ("H", False): 0.27,
                ("N", True): 0.85,
                ("L", True): 0.68,
                ("H", True): 0.50,
            }[(metrics["PR"], scope_changed)]
            confidentiality = cls._METRICS["CIA"][metrics["C"]]
            integrity = cls._METRICS["CIA"][metrics["I"]]
            availability = cls._METRICS["CIA"][metrics["A"]]
        except KeyError:
            return None
        impact_subscore = 1.0 - (1.0 - confidentiality) * (1.0 - integrity) * (1.0 - availability)
        if scope_changed:
            impact = 6.42 * (impact_subscore - 0.029) - 3.25 * (impact_subscore - 0.02) ** 15
        else:
            impact = 6.42 * impact_subscore
        if impact <= 0.0:
            return 0.0
        exploitability = 8.22 * attack_vector * attack_complexity * privileges * user_interaction
        base_score = min(1.08 * (impact + exploitability), 10.0) if scope_changed else min(impact + exploitability, 10.0)
        return math.ceil(base_score * 10.0 - 1e-8) / 10.0


class CvssV2Score:
    _METRICS = {
        "AV": {"N": 1.0, "A": 0.646, "L": 0.395},
        "AC": {"L": 0.71, "M": 0.61, "H": 0.35},
        "Au": {"N": 0.704, "S": 0.56, "M": 0.45},
        "CIA": {"N": 0.0, "P": 0.275, "C": 0.660},
    }

    @classmethod
    def parse(cls, value: object) -> Optional[float]:
        if not isinstance(value, str):
            return None
        vector = value.removeprefix("CVSS:2.0/").removeprefix("CVSS2#")
        metrics = {}
        for item in vector.split("/"):
            key, separator, metric = item.partition(":")
            if not separator or key in metrics:
                return None
            metrics[key] = metric
        required = ("AV", "AC", "Au", "C", "I", "A")
        if any(key not in metrics for key in required):
            return None
        try:
            attack_vector = cls._METRICS["AV"][metrics["AV"]]
            attack_complexity = cls._METRICS["AC"][metrics["AC"]]
            authentication = cls._METRICS["Au"][metrics["Au"]]
            confidentiality = cls._METRICS["CIA"][metrics["C"]]
            integrity = cls._METRICS["CIA"][metrics["I"]]
            availability = cls._METRICS["CIA"][metrics["A"]]
        except KeyError:
            return None
        impact = 10.41 * (1.0 - (1.0 - confidentiality) * (1.0 - integrity) * (1.0 - availability))
        if impact == 0.0:
            return 0.0
        exploitability = 20.0 * attack_vector * attack_complexity * authentication
        base_score = (0.6 * impact + 0.4 * exploitability - 1.5) * 1.176
        return math.floor(base_score * 10.0 + 0.5) / 10.0


class OsvFindingNormalizer:
    _SEVERITY_SCORES = {
        "LOW": 3.9,
        "MODERATE": 6.9,
        "MEDIUM": 6.9,
        "HIGH": 7.0,
        "CRITICAL": 9.0,
    }

    @staticmethod
    def normalize(
        payload: Dict[str, object],
        ecosystem: Ecosystem,
        lockfile: Optional[str] = None,
        disposition: LockfileDisposition = LockfileDisposition.BLOCKING,
    ) -> List[AuditFinding]:
        normalized: Dict[Tuple[str, str, str], AuditFinding] = {}
        for result in payload.get("results", []):
            if not isinstance(result, dict):
                continue
            for package_result in result.get("packages", []):
                if not isinstance(package_result, dict):
                    continue
                package_info = package_result.get("package", {})
                if not isinstance(package_info, dict):
                    continue
                package = str(package_info.get("name", ""))
                version = str(package_info.get("version", ""))
                groups = package_result.get("groups", [])
                alias_map = OsvFindingNormalizer._alias_map(groups)
                for vulnerability in package_result.get("vulnerabilities", []):
                    if not isinstance(vulnerability, dict):
                        continue
                    identifier = str(vulnerability.get("id", ""))
                    if not identifier:
                        continue
                    aliases = alias_map.get(identifier, (identifier,))
                    canonical_id = aliases[0]
                    finding = AuditFinding(
                        ecosystem=ecosystem,
                        identifier=canonical_id,
                        package=package,
                        version=version,
                        severity=OsvFindingNormalizer._severity(vulnerability),
                        fixed=OsvFindingNormalizer._fixed_version(vulnerability),
                        aliases=tuple(alias for alias in aliases if alias != canonical_id),
                        lockfile=lockfile,
                        disposition=disposition,
                    )
                    key = (canonical_id, package, version)
                    previous = normalized.get(key)
                    if previous is None or (finding.severity or 0.0) > (previous.severity or 0.0):
                        normalized[key] = finding
        return sorted(normalized.values(), key=lambda item: (item.identifier, item.package, item.version))

    @staticmethod
    def _severity(vulnerability: Dict[str, object]) -> Optional[float]:
        severity_items = vulnerability.get("severity", [])
        if not isinstance(severity_items, list):
            severity_items = []
        scores = []
        for item in severity_items:
            if not isinstance(item, dict):
                continue
            score = CvssV3Score.parse(item.get("score"))
            if score is None:
                score = CvssV2Score.parse(item.get("score"))
            if score is not None:
                scores.append(score)
        database_specific = vulnerability.get("database_specific", {})
        if isinstance(database_specific, dict):
            label = str(database_specific.get("severity", "")).upper()
            if label in OsvFindingNormalizer._SEVERITY_SCORES:
                scores.append(OsvFindingNormalizer._SEVERITY_SCORES[label])
        return max(scores) if scores else None

    @staticmethod
    def _alias_map(groups: object) -> Dict[str, Tuple[str, ...]]:
        aliases: Dict[str, Tuple[str, ...]] = {}
        if not isinstance(groups, list):
            return aliases
        for group in groups:
            if not isinstance(group, dict):
                continue
            identifiers = group.get("ids", [])
            if isinstance(identifiers, list):
                values = tuple(sorted({str(item) for item in identifiers if item}))
                for identifier in values:
                    aliases[identifier] = values
        return aliases

    @staticmethod
    def _fixed_version(vulnerability: Dict[str, object]) -> Optional[str]:
        for affected in vulnerability.get("affected", []):
            if not isinstance(affected, dict):
                continue
            for version_range in affected.get("ranges", []):
                if not isinstance(version_range, dict):
                    continue
                for event in version_range.get("events", []):
                    if isinstance(event, dict) and event.get("fixed"):
                        return str(event["fixed"])
        return None


class AuditExceptionStore:
    _REQUIRED_FIELDS = {"id", "package", "reason", "expires", "owner"}

    def __init__(self, today: date) -> None:
        self.today = today

    def load(self, path: Path) -> List[AuditException]:
        return self.parse(path.read_text(encoding="utf-8"))

    def parse(self, contents: str) -> List[AuditException]:
        records: List[Dict[str, str]] = []
        current: Optional[Dict[str, str]] = None
        for line_number, raw_line in enumerate(contents.splitlines(), start=1):
            line = raw_line.strip()
            if not line or line.startswith("#"):
                continue
            if line == "[[exceptions]]":
                current = {}
                records.append(current)
                continue
            if current is None:
                raise ValueError("audit exceptions must use [[exceptions]] tables")
            key, separator, raw_value = line.partition("=")
            if not separator:
                raise ValueError("invalid audit exception at line {}".format(line_number))
            key = key.strip()
            if key not in self._REQUIRED_FIELDS or key in current:
                raise ValueError("invalid or duplicate audit exception field '{}'".format(key))
            raw_value = raw_value.strip()
            try:
                decoder = json.JSONDecoder()
                value, end = decoder.raw_decode(raw_value)
            except json.JSONDecodeError as error:
                raise ValueError("invalid string for audit exception field '{}'".format(key)) from error
            trailing = raw_value[end:].strip()
            if trailing and not trailing.startswith("#"):
                raise ValueError("invalid trailing content for audit exception field '{}'".format(key))
            if not isinstance(value, str):
                raise ValueError("audit exception field '{}' must be a string".format(key))
            current[key] = value
        exceptions = []
        identities = set()
        for record in records:
            if set(record) != self._REQUIRED_FIELDS:
                raise ValueError("audit exception needs id, package, reason, expires, and owner")
            if not all(record[key].strip() for key in ("id", "package", "reason", "owner")):
                raise ValueError("audit exception id, package, reason, and owner must not be empty")
            try:
                expires = date.fromisoformat(record["expires"])
            except ValueError as error:
                raise ValueError("audit exception expires must be an ISO date") from error
            if expires > self.today + timedelta(days=90):
                raise ValueError("audit exception expires more than 90 days after its creation date")
            identity = (record["id"], record["package"])
            if identity in identities:
                raise ValueError("duplicate audit exception for '{}' and '{}'".format(*identity))
            identities.add(identity)
            exceptions.append(
                AuditException(
                    identifier=record["id"],
                    package=record["package"],
                    reason=record["reason"],
                    expires=expires,
                    owner=record["owner"],
                )
            )
        return exceptions


class AuditPolicy:
    BLOCK_AT = 7.0

    def evaluate(
        self, findings: Iterable[AuditFinding], exceptions: Sequence[AuditException], today: date
    ) -> AuditVerdict:
        active = [item for item in exceptions if item.active_on(today)]
        expired = tuple(item for item in exceptions if not item.active_on(today))
        blocking = tuple(
            finding
            for finding in findings
            if finding.severity is not None
            and finding.disposition == LockfileDisposition.BLOCKING
            and finding.severity >= self.BLOCK_AT
            and not any(finding.matches(exception) for exception in active)
        )
        return AuditVerdict(blocking_findings=blocking, expired_exceptions=expired)


class OsvScannerAudit:
    def __init__(self, repository_root: Path) -> None:
        self.repository_root = repository_root

    def version(self) -> str:
        result = subprocess.run(
            ["osv-scanner", "--version"], cwd=self.repository_root, capture_output=True, text=True, check=False
        )
        if result.returncode != 0:
            raise RuntimeError("osv-scanner --version failed: {}".format(result.stderr.strip()))
        return result.stdout.strip()

    def run(self, ecosystem: Ecosystem, entry: LockfileEntry) -> List[AuditFinding]:
        lockfile = Path(entry.path)
        result = subprocess.run(
            [
                "osv-scanner",
                "scan",
                "source",
                "--lockfile={}".format(lockfile.as_posix()),
                "--format=json",
                "--verbosity=error",
            ],
            cwd=self.repository_root,
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode not in (0, 1):
            raise RuntimeError("osv-scanner failed for {}: {}".format(ecosystem.value, result.stderr.strip()))
        try:
            payload = json.loads(result.stdout)
        except json.JSONDecodeError as error:
            raise RuntimeError("osv-scanner produced invalid JSON for {}".format(ecosystem.value)) from error
        if not isinstance(payload, dict):
            raise RuntimeError("osv-scanner produced a non-object report for {}".format(ecosystem.value))
        return OsvFindingNormalizer.normalize(payload, ecosystem, entry.path, entry.disposition)


class AuditReport:
    _BANDS = tuple(item.value for item in SeverityBand)
    _NOTES_START = "<!-- flektor-security-audit:start -->"
    _NOTES_END = "<!-- flektor-security-audit:end -->"

    def __init__(
        self,
        ecosystems: Sequence[Ecosystem],
        findings: Sequence[AuditFinding],
        exceptions: Sequence[AuditException],
        verdict: AuditVerdict,
        osv_version: str,
        generated_on: date,
        repository_root: Path,
        lockfile_entries: Optional[Sequence[LockfileEntry]] = None,
    ) -> None:
        self.ecosystems = ecosystems
        self.findings = findings
        self.exceptions = exceptions
        self.verdict = verdict
        self.osv_version = osv_version
        self.generated_on = generated_on
        self.repository_root = repository_root
        registry_path = repository_root / "security/lockfiles.toml"
        if lockfile_entries is not None:
            self.lockfile_entries = tuple(lockfile_entries)
        elif registry_path.is_file():
            self.lockfile_entries = LockfileRegistry.load(registry_path).entries
        else:
            self.lockfile_entries = tuple(
                LockfileEntry(
                    ecosystem.lockfile.as_posix(),
                    ecosystem.value,
                    LockfileDisposition.BLOCKING,
                    "Legacy primary lockfile.",
                )
                for ecosystem in self.ecosystems
                if (repository_root / ecosystem.lockfile).is_file()
            )

    def to_json(self) -> Dict[str, object]:
        reports: Dict[str, object] = {}
        for ecosystem in self.ecosystems:
            entries = [entry for entry in self.lockfile_entries if entry.ecosystem == ecosystem.value]
            ecosystem_findings = [item for item in self.findings if item.ecosystem == ecosystem]
            counts = {band: 0 for band in self._BANDS}
            for finding in ecosystem_findings:
                counts[finding.severity_band.value] += 1
            lockfile_reports = []
            for entry in entries:
                file_findings = [item for item in ecosystem_findings if item.lockfile == entry.path]
                file_counts = {band: 0 for band in self._BANDS}
                for finding in file_findings:
                    file_counts[finding.severity_band.value] += 1
                lockfile_reports.append(
                    {
                        **entry.to_json(),
                        "status": (
                            "excluded"
                            if entry.disposition == LockfileDisposition.EXCLUDED
                            else "audited"
                            if (self.repository_root / entry.path).is_file()
                            else "lockfile_missing"
                        ),
                        "counts": file_counts,
                        "findings": [finding.to_json() for finding in file_findings],
                    }
                )
            scanned_entries = [
                entry
                for entry in entries
                if entry.disposition != LockfileDisposition.EXCLUDED
                and (self.repository_root / entry.path).is_file()
            ]
            report = {
                "status": "audited" if scanned_entries else "lockfile_missing",
                "tool": "osv-scanner",
                "tool_version": self.osv_version,
                "lockfile": ecosystem.lockfile.as_posix(),
                "lockfiles": [entry.path for entry in scanned_entries],
                "lockfile_inventory": lockfile_reports,
                "counts": counts,
                "findings": [finding.to_json() for finding in ecosystem_findings],
            }
            if report["status"] == "lockfile_missing":
                report["message"] = "The dependency lockfile is missing."
                report["tool"] = None
                report["tool_version"] = None
            reports[ecosystem.value] = report
        return {
            "generated_on": self.generated_on.isoformat(),
            "tools": {"osv-scanner": self.osv_version},
            "lockfile_registry": [entry.to_json() for entry in self.lockfile_entries],
            "ecosystems": reports,
            "exceptions": [item.to_json() for item in self.exceptions],
            "verdict": self.verdict.to_json(),
        }

    @classmethod
    def from_json(cls, payload: Dict[str, object], generated_on: date) -> "AuditReport":
        ecosystems_data = payload["ecosystems"]
        ecosystems = [Ecosystem(name) for name in ecosystems_data]
        findings = []
        for ecosystem in ecosystems:
            for item in ecosystems_data[ecosystem.value]["findings"]:
                findings.append(
                    AuditFinding(
                        ecosystem=ecosystem,
                        identifier=item["id"],
                        package=item["package"],
                        version=item["version"],
                        severity=item["severity"],
                        fixed=item["fixed"],
                        aliases=tuple(item["aliases"]),
                        lockfile=item.get("lockfile"),
                        disposition=LockfileDisposition(item.get("disposition", "blocking")),
                    )
                )
        exceptions = [
            AuditException(
                identifier=item["id"],
                package=item["package"],
                reason=item["reason"],
                expires=date.fromisoformat(item["expires"]),
                owner=item["owner"],
            )
            for item in payload["exceptions"]
        ]
        verdict_data = payload["verdict"]
        blocking_keys = {
            (
                item["id"],
                item["package"],
                item.get("lockfile"),
                item.get("disposition", "blocking"),
            )
            for item in verdict_data["blocking_findings"]
        }
        blocking = tuple(
            finding
            for finding in findings
            if (
                finding.identifier,
                finding.package,
                finding.lockfile,
                finding.disposition.value,
            ) in blocking_keys
        )
        expired = tuple(
            item
            for item in exceptions
            if any(
                expired_item["id"] == item.identifier
                for expired_item in verdict_data["expired_exceptions"]
            )
        )
        tools = payload["tools"]
        return cls(
            ecosystems=ecosystems,
            findings=findings,
            exceptions=exceptions,
            verdict=AuditVerdict(blocking, expired),
            osv_version=tools["osv-scanner"],
            generated_on=generated_on,
            repository_root=REPOSITORY_ROOT,
            lockfile_entries=tuple(
                LockfileEntry(
                    path=item["path"],
                    ecosystem=item["ecosystem"],
                    disposition=LockfileDisposition(item["disposition"]),
                    reason=item["reason"],
                )
                for item in payload.get("lockfile_registry", [])
            ) or None,
        )

    def append_release_notes(self, existing: str) -> str:
        start = existing.find(self._NOTES_START)
        end = existing.find(self._NOTES_END)
        if start >= 0 and end >= start:
            existing = existing[:start].rstrip() + existing[end + len(self._NOTES_END) :]
        rows = [
            "## Dependency security audit",
            "",
            "Date: {}. Tool: osv-scanner {}.".format(
                self.generated_on.isoformat(), self.osv_version
            ),
            "",
            "| Ecosystem | Status | Critical | High | Medium | Low | Unknown |",
            "| --- | --- | ---: | ---: | ---: | ---: | ---: |",
        ]
        reports = self.to_json()["ecosystems"]
        for ecosystem in self.ecosystems:
            report = reports[ecosystem.value]
            counts = report["counts"]
            rows.append(
                "| {} | {} | {} | {} | {} | {} | {} |".format(
                    ecosystem.value,
                    report["status"],
                    *(counts[band] for band in ("critical", "high", "medium", "low", "unknown")),
                )
            )
        active_exceptions = [item for item in self.exceptions if item.active_on(self.generated_on)]
        rows.extend(("", "Active exceptions: {}.".format(len(active_exceptions)), "", self._NOTES_END))
        return "\n".join(
            [existing.rstrip(), "", self._NOTES_START, "", *rows]
        ).strip() + "\n"


class AuditRunner:
    def __init__(self, repository_root: Path = REPOSITORY_ROOT, today: Optional[date] = None) -> None:
        self.repository_root = repository_root
        self.today = today or date.today()
        self.scanner = OsvScannerAudit(repository_root)
        self.policy = AuditPolicy()
        registry_path = repository_root / "security/lockfiles.toml"
        if registry_path.is_file():
            self.registry = LockfileRegistry.load(registry_path)
        else:
            self.registry = LockfileRegistry(
                tuple(
                    LockfileEntry(
                        ecosystem.lockfile.as_posix(),
                        ecosystem.value,
                        LockfileDisposition.BLOCKING,
                        "Legacy primary lockfile.",
                    )
                    for ecosystem in Ecosystem
                )
            )

    def run(self, ecosystems: Sequence[Ecosystem]) -> AuditReport:
        exception_path = self.repository_root / "security/audit-exceptions.toml"
        exceptions = AuditExceptionStore(self.today).load(exception_path)
        if (self.repository_root / ".git").exists():
            errors = self.registry.validate_tracked(self.repository_root)
            if errors:
                raise RuntimeError("lockfile registry validation failed: " + "; ".join(errors))
        findings: List[AuditFinding] = []
        for ecosystem in ecosystems:
            for entry in self.registry.entries:
                if entry.ecosystem != ecosystem.value or entry.disposition == LockfileDisposition.EXCLUDED:
                    continue
                if (self.repository_root / entry.path).is_file():
                    findings.extend(self.scanner.run(ecosystem, entry))
        verdict = self.policy.evaluate(findings, exceptions, self.today)
        return AuditReport(
            ecosystems=ecosystems,
            findings=findings,
            exceptions=exceptions,
            verdict=verdict,
            osv_version=self.scanner.version(),
            generated_on=self.today,
            repository_root=self.repository_root,
            lockfile_entries=self.registry.entries,
        )


class AuditCli:
    def __init__(self) -> None:
        self.parser = argparse.ArgumentParser(description=__doc__)
        self.parser.add_argument(
            "--ecosystem",
            choices=["all", *(item.value for item in Ecosystem)],
            default="all",
        )
        self.parser.add_argument("--output", type=Path)
        self.parser.add_argument("--append-release-notes", type=Path)
        self.parser.add_argument("--report", type=Path)

    def run(self, arguments: Optional[Sequence[str]] = None) -> int:
        options = self.parser.parse_args(arguments)
        if options.append_release_notes:
            if not options.report:
                self.parser.error("--append-release-notes requires --report")
            return self._append_release_notes(options.report, options.append_release_notes)
        ecosystems = list(Ecosystem) if options.ecosystem == "all" else [Ecosystem(options.ecosystem)]
        try:
            report = AuditRunner().run(ecosystems)
        except (OSError, RuntimeError, ValueError) as error:
            print("security audit failed: {}".format(error), file=sys.stderr)
            return 2
        payload = report.to_json()
        rendered = json.dumps(payload, indent=2, sort_keys=True) + "\n"
        if options.output:
            options.output.parent.mkdir(parents=True, exist_ok=True)
            options.output.write_text(rendered, encoding="utf-8")
            self._write_summary(report)
        else:
            print(rendered, end="")
        return 1 if report.verdict.blocks else 0

    @staticmethod
    def _append_release_notes(report_path: Path, notes_path: Path) -> int:
        try:
            payload = json.loads(report_path.read_text(encoding="utf-8"))
            existing = notes_path.read_text(encoding="utf-8")
            generated_on = date.fromisoformat(str(payload["generated_on"]))
            report = AuditReport.from_json(payload, generated_on)
            notes_path.write_text(report.append_release_notes(existing), encoding="utf-8")
        except (OSError, KeyError, TypeError, ValueError, json.JSONDecodeError) as error:
            print("could not add the security audit to release notes: {}".format(error), file=sys.stderr)
            return 2
        return 0

    @classmethod
    def _write_summary(cls, report: AuditReport) -> None:
        payload = report.to_json()
        rows = ["### Dependency security audit", "", "| Ecosystem | Status | High/Critical |", "| --- | --- | ---: |"]
        for name, ecosystem in payload["ecosystems"].items():
            counts = ecosystem["counts"]
            rows.append(
                "| {} | {} | {} |".format(
                    name, ecosystem["status"], counts["critical"] + counts["high"]
                )
            )
        summary = "\n".join(rows) + "\n"
        summary_location = os.environ.get("GITHUB_STEP_SUMMARY")
        summary_path = Path(summary_location) if summary_location else None
        if summary_path and summary_path.is_file():
            with summary_path.open("a", encoding="utf-8") as summary_file:
                summary_file.write(summary)
        print(summary, end="")


def main() -> int:
    return AuditCli().run()


if __name__ == "__main__":
    raise SystemExit(main())
