#!/usr/bin/env python3
"""Run local secret, action-pin, and workflow security checks without exposing findings."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
import time
import tomllib
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
from typing import Any

from check_action_pins import inspect_action_files
from lockfile_registry import LockfileRegistry


ROOT = Path(__file__).resolve().parents[2]
EXPECTED_VERSIONS = {
    "actionlint": "1.7.12",
    "gitleaks": "8.30.1",
    "trivy": "0.77.0",
    "zizmor": "1.30.1",
}
VERSION = re.compile(r"\d+\.\d+\.\d+")
ACTIONLINT_DIAGNOSTIC = re.compile(r"^(.+?):(\d+):(\d+):")
TRIVY_TIMEOUT_SECONDS = 600


def fingerprint(tool: str, rule: str, path: str, line: int) -> str:
    value = "{}\0{}\0{}\0{}".format(tool, rule, path, line)
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class StaticException:
    tool: str
    rule: str
    path: str
    reason: str
    owner: str
    expires: date


class StaticExceptionStore:
    def __init__(self, today: date) -> None:
        self.today = today

    def load(self, path: Path) -> tuple[StaticException, ...]:
        document = tomllib.loads(path.read_text(encoding="utf-8"))
        if document.get("version") != 1 or not isinstance(document.get("exceptions", []), list):
            raise ValueError("static exception file must use version 1 and an exceptions array")
        output = []
        seen = set()
        for item in document.get("exceptions", []):
            fields = {"tool", "rule", "path", "reason", "owner", "expires"}
            if not isinstance(item, dict) or set(item) != fields:
                raise ValueError("static exceptions need tool, rule, path, reason, owner, and expires")
            if not all(isinstance(item[name], str) and item[name].strip() for name in fields):
                raise ValueError("static exception fields must be non-empty strings")
            exception_path = Path(item["path"])
            if exception_path.is_absolute() or ".." in exception_path.parts:
                raise ValueError("static exception paths must be repository-relative")
            expires = date.fromisoformat(item["expires"])
            if expires > self.today + timedelta(days=90):
                raise ValueError("static exception expires more than 90 days after its creation date")
            identity = (item["tool"], item["rule"], item["path"])
            if identity in seen:
                raise ValueError("duplicate static exception for {}".format("/".join(identity)))
            seen.add(identity)
            output.append(StaticException(*[item[name] for name in ("tool", "rule", "path", "reason", "owner")], expires))
        return tuple(output)


class StaticSecurityRunner:
    def __init__(
        self,
        root: Path = ROOT,
        today: date | None = None,
        report_only: bool = False,
        images: bool = False,
    ) -> None:
        self.root = root
        self.today = today or date.today()
        self.report_only = report_only
        self.images = images
        self.report_dir = root / "target/security"
        self.findings: list[dict[str, Any]] = []
        self.failures: list[dict[str, Any]] = []
        self.tools: dict[str, dict[str, str]] = {}
        self.statuses: dict[str, str] = {}
        self.timings: list[dict[str, Any]] = []

    def run(self, pre_push_ranges: tuple[tuple[str, str], ...] | None = None) -> int:
        self.report_dir.mkdir(parents=True, exist_ok=True)
        result = 1
        try:
            self._check_lockfiles()
            self._check_pins()
            exceptions = StaticExceptionStore(self.today).load(self.root / "security/static-exceptions.toml")
            expired = [item for item in exceptions if item.expires < self.today]
            for item in expired:
                self.failures.append(self._finding("exception-guard", "expired-exception", item.path, 1))
            if pre_push_ranges is None:
                self._run_gitleaks(exceptions, ())
                self._run_actionlint(exceptions)
                self._run_zizmor(exceptions)
                if self.images:
                    self._run_trivy_images()
            else:
                self._scan_pushed_commits(exceptions, pre_push_ranges)
            result = int(bool(self.failures))
        except Exception as error:  # The report is still written on tool and configuration failures.
            self.failures.append(self._finding("security-static", type(error).__name__, "security", 1))
            result = 1
        finally:
            self._write_reports(result)
        return result

    def _check_lockfiles(self) -> None:
        registry = LockfileRegistry.load(self.root / "security/lockfiles.toml")
        errors = registry.validate_tracked(self.root)
        self.statuses["lockfile-registry"] = "passed" if not errors else "failed"
        for index, _message in enumerate(errors, start=1):
            self.failures.append(self._finding("lockfile-registry", "registry-drift", "security/lockfiles.toml", index))

    def _check_pins(self) -> None:
        findings = inspect_action_files(self.root)
        self.statuses["action-pin-guard"] = "passed" if not findings else "failed"
        self.findings.extend(findings)
        self.failures.extend(findings)

    def _run_gitleaks(
        self, exceptions: tuple[StaticException, ...], ranges: tuple[tuple[str, str], ...]
    ) -> None:
        executable = shutil.which("gitleaks")
        if executable is None:
            self.statuses["gitleaks"] = "missing"
            self.failures.append(self._finding("gitleaks", "tool-unavailable", "security", 1))
            return
        version = self._version(executable, ("version",))
        if version != EXPECTED_VERSIONS["gitleaks"]:
            self.statuses["gitleaks"] = "version-mismatch"
            self.failures.append(self._finding("gitleaks", "tool-version", "security", 1))
            return
        self.tools["gitleaks"] = {"version": version}
        with tempfile.TemporaryDirectory(prefix="flektor-security-tree-") as temporary:
            snapshot = Path(temporary) / "tree"
            snapshot.mkdir()
            self._materialize_tracked_tree(snapshot)
            with tempfile.TemporaryDirectory(prefix="flektor-gitleaks-report-") as report_temp:
                raw_report = Path(report_temp) / "gitleaks.json"
                command = [
                    executable,
                    "dir",
                    "--redact=100",
                    "--report-format=json",
                    "--report-path={}".format(raw_report),
                    str(snapshot),
                ]
                process = subprocess.run(command, capture_output=True, text=True, check=False)
                if process.returncode not in (0, 1):
                    self.statuses["gitleaks-tree"] = "failed"
                    self.failures.append(self._finding("gitleaks", "scan-failed", "security", 1))
                else:
                    findings = self._read_gitleaks(raw_report, snapshot)
                    self._apply_baseline_and_exceptions(findings, exceptions)
                    self.statuses["gitleaks-tree"] = "passed" if not findings else "findings"
        range_status = self._scan_ranges(executable, ranges, exceptions)
        self.statuses["gitleaks-commits"] = range_status
        if range_status == "unavailable":
            self.failures.append(self._finding("gitleaks", "upstream-range-unavailable", "security", 1))

    def _materialize_tracked_tree(self, snapshot: Path) -> None:
        result = subprocess.run(
            ["git", "-C", str(self.root), "ls-files", "-z"], capture_output=True, check=False
        )
        if result.returncode != 0:
            raise RuntimeError("git ls-files failed")
        for raw_path in result.stdout.split(b"\0"):
            if not raw_path:
                continue
            relative = raw_path.decode("utf-8")
            source = self.root / relative
            if not source.exists() and not source.is_symlink():
                continue
            destination = snapshot / relative
            destination.parent.mkdir(parents=True, exist_ok=True)
            if source.is_symlink():
                destination.write_text(os.readlink(source), encoding="utf-8")
            else:
                try:
                    os.link(source, destination)
                except OSError:
                    shutil.copyfile(source, destination)

    def _scan_ranges(
        self,
        executable: str,
        ranges: tuple[tuple[str, str], ...],
        exceptions: tuple[StaticException, ...],
    ) -> str:
        if not ranges:
            upstream = subprocess.run(
                ["git", "-C", str(self.root), "rev-parse", "--abbrev-ref", "--symbolic-full-name", "@{upstream}"],
                capture_output=True,
                text=True,
                check=False,
            )
            if upstream.returncode != 0:
                return "unavailable"
            base = subprocess.run(
                ["git", "-C", str(self.root), "merge-base", upstream.stdout.strip(), "HEAD"],
                capture_output=True,
                text=True,
                check=False,
            )
            if base.returncode != 0:
                return "unavailable"
            ranges = ((base.stdout.strip(), "HEAD"),)
        for base, head in ranges:
            if not head or head == "0" * 40:
                continue
            if base == "0" * 40:
                base = "4b825dc642cb6eb9a060e54bf8d69288fbee4904"
            with tempfile.TemporaryDirectory(prefix="flektor-gitleaks-history-") as report_temp:
                raw_report = Path(report_temp) / "gitleaks.json"
                process = subprocess.run(
                    [
                        executable,
                        "git",
                        "--redact=100",
                        "--report-format=json",
                        "--report-path={}".format(raw_report),
                        "--log-opts={}..{}".format(base, head),
                        str(self.root),
                    ],
                    cwd=self.root,
                    capture_output=True,
                    text=True,
                    check=False,
                )
                if process.returncode not in (0, 1):
                    self.failures.append(self._finding("gitleaks", "history-scan-failed", "security", 1))
                    return "failed"
                findings = self._read_gitleaks(raw_report, self.root)
                self._apply_baseline_and_exceptions(findings, exceptions)
        return "passed"

    def _scan_pushed_commits(
        self, exceptions: tuple[StaticException, ...], ranges: tuple[tuple[str, str], ...]
    ) -> None:
        executable = shutil.which("gitleaks")
        if executable is None:
            self.statuses["gitleaks"] = "missing"
            self.failures.append(self._finding("gitleaks", "tool-unavailable", "security", 1))
            return
        version = self._version(executable, ("version",))
        if version != EXPECTED_VERSIONS["gitleaks"]:
            self.statuses["gitleaks"] = "version-mismatch"
            self.failures.append(self._finding("gitleaks", "tool-version", "security", 1))
            return
        self.tools["gitleaks"] = {"version": version}
        if ranges:
            self.statuses["gitleaks-commits"] = self._scan_ranges(executable, ranges, exceptions)
        else:
            self.statuses["gitleaks-commits"] = "no-commits-to-scan"
        self._check_pins()

    def _read_gitleaks(self, report: Path, root: Path) -> list[dict[str, Any]]:
        if not report.is_file():
            self.failures.append(self._finding("gitleaks", "report-missing", "security", 1))
            return []
        try:
            raw = json.loads(report.read_text(encoding="utf-8"))
        except (json.JSONDecodeError, OSError):
            self.failures.append(self._finding("gitleaks", "invalid-report", "security", 1))
            return []
        output = []
        for item in raw if isinstance(raw, list) else []:
            if not isinstance(item, dict):
                continue
            path = str(item.get("File", ""))
            try:
                path = Path(path).relative_to(root).as_posix()
            except ValueError:
                path = Path(path).name
            rule = str(item.get("RuleID", "unknown"))
            line = int(item.get("StartLine", 1) or 1)
            fingerprint_value = fingerprint("gitleaks", rule, path, line)
            output.append(
                {
                    "tool": "gitleaks",
                    "rule": rule,
                    "path": path,
                    "line": line,
                    "fingerprint": fingerprint_value,
                }
            )
        return output

    def _apply_baseline_and_exceptions(
        self, findings: list[dict[str, Any]], exceptions: tuple[StaticException, ...]
    ) -> None:
        baseline_path = self.root / "security/static-baseline.json"
        baseline = json.loads(baseline_path.read_text(encoding="utf-8"))
        if set(baseline) != {"schemaVersion", "findings"} or baseline.get("schemaVersion") != 1:
            raise ValueError("static baseline must use schemaVersion 1 and findings only")
        if not isinstance(baseline["findings"], list):
            raise ValueError("static baseline findings must be an array")
        allowed_fields = {"tool", "rule", "path", "line", "fingerprint"}
        for item in baseline["findings"]:
            if not isinstance(item, dict) or set(item) != allowed_fields:
                raise ValueError("static baseline entries may contain metadata only")
            if not all(isinstance(item[field], str) and item[field] for field in allowed_fields - {"line"}):
                raise ValueError("static baseline metadata fields must be non-empty strings")
            if not isinstance(item["line"], int) or item["line"] < 1:
                raise ValueError("static baseline line must be a positive integer")
        known = {
            str(item["fingerprint"])
            for item in baseline.get("findings", [])
            if isinstance(item, dict) and "fingerprint" in item
        }
        active = [item for item in exceptions if item.expires >= self.today]
        for finding in findings:
            self.findings.append(finding)
            allowed = any(
                item.tool == finding["tool"]
                and item.rule == finding["rule"]
                and item.path == finding["path"]
                for item in active
            )
            if finding["fingerprint"] not in known and not allowed and not self.report_only:
                self.failures.append(finding)

    def _run_actionlint(self, exceptions: tuple[StaticException, ...]) -> None:
        self._run_workflow_tool("actionlint", ("--version",), ("-oneline",), exceptions)

    def _run_zizmor(self, exceptions: tuple[StaticException, ...]) -> None:
        self._run_workflow_tool(
            "zizmor", ("--version",), ("--offline", "--format=json"), exceptions
        )

    def _run_workflow_tool(
        self,
        tool: str,
        version_args: tuple[str, ...],
        scan_args: tuple[str, ...],
        exceptions: tuple[StaticException, ...],
    ) -> None:
        executable = shutil.which(tool)
        if executable is None:
            self.statuses[tool] = "missing"
            self.failures.append(self._finding(tool, "tool-unavailable", "security", 1))
            return
        version = self._version(executable, version_args)
        if version != EXPECTED_VERSIONS[tool]:
            self.statuses[tool] = "version-mismatch"
            self.failures.append(self._finding(tool, "tool-version", "security", 1))
            return
        self.tools[tool] = {"version": version}
        targets = [
            str(path.relative_to(self.root))
            for directory in (self.root / ".github/workflows",)
            if directory.exists()
            for path in sorted(directory.rglob("*"))
            if path.is_file() and path.suffix.lower() in {".yml", ".yaml"}
        ]
        command = [executable, *scan_args, *targets]
        process = subprocess.run(command, cwd=self.root, capture_output=True, text=True, check=False)
        if tool == "actionlint":
            findings = []
            for raw_line in process.stdout.splitlines() + process.stderr.splitlines():
                match = ACTIONLINT_DIAGNOSTIC.match(raw_line)
                if not match:
                    continue
                path = Path(match.group(1))
                try:
                    relative = path.relative_to(self.root).as_posix()
                except ValueError:
                    relative = path.as_posix()
                findings.append(self._finding(tool, "actionlint-diagnostic", relative, int(match.group(2))))
        else:
            try:
                findings = self._parse_zizmor(process.stdout)
            except ValueError:
                findings = []
                self.failures.append(self._finding(tool, "invalid-report", "security", 1))
        self.findings.extend(findings)
        if tool == "actionlint":
            if process.returncode not in (0, 1):
                self.failures.append(self._finding(tool, "scan-failed", "security", 1))
            self.failures.extend(findings)
            if process.returncode != 0 and not findings:
                self.failures.append(self._finding(tool, "unparsed-diagnostics", "security", 1))
        else:
            if process.returncode not in (0, 11, 12, 13, 14):
                self.failures.append(self._finding(tool, "scan-failed", "security", 1))
            if process.returncode != 0 and not findings:
                self.failures.append(self._finding(tool, "unparsed-diagnostics", "security", 1))
            policy = tomllib.loads((self.root / "security/static-policy.toml").read_text(encoding="utf-8"))
            block_after = date.fromisoformat(policy["zizmor_blocking_after"])
            threshold_active = (self.today - block_after).days >= 0
            if threshold_active:
                baseline = json.loads((self.root / "security/static-baseline.json").read_text(encoding="utf-8"))
                if set(baseline) != {"schemaVersion", "findings"} or baseline.get("schemaVersion") != 1:
                    raise ValueError("static baseline must use schemaVersion 1 and findings only")
                if not isinstance(baseline["findings"], list):
                    raise ValueError("static baseline findings must be an array")
                known = {str(item.get("fingerprint")) for item in baseline.get("findings", []) if isinstance(item, dict)}
                active = [item for item in exceptions if item.expires >= self.today]
                self.failures.extend(
                    finding
                    for finding in findings
                    if finding.get("severity_rank", 0) >= 3
                    and finding["fingerprint"] not in known
                    and not any(
                        item.tool == tool and item.rule == finding["rule"] and item.path == finding["path"]
                        for item in active
                    )
                )
        self.statuses[tool] = "passed" if not findings else "findings"

    def _parse_zizmor(self, raw: str) -> list[dict[str, Any]]:
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError as error:
            raise ValueError("zizmor report is not valid JSON") from error
        if not isinstance(payload, list):
            raise ValueError("zizmor report is not a findings array")
        findings = []
        ranks = {"low": 1, "medium": 2, "high": 3, "critical": 4}
        for item in payload:
            if not isinstance(item, dict) or not isinstance(item.get("ident"), str):
                raise ValueError("zizmor finding is missing its audit identifier")
            determinations = item.get("determinations")
            locations = item.get("locations")
            if not isinstance(determinations, dict) or not isinstance(locations, list) or not locations:
                raise ValueError("zizmor finding is missing determinations or locations")
            severity_value = determinations.get("severity")
            if not isinstance(severity_value, str):
                raise ValueError("zizmor finding is missing its severity")
            severity = severity_value.lower()
            primary = [
                location
                for location in locations
                if isinstance(location, dict)
                and isinstance(location.get("symbolic"), dict)
                and location["symbolic"].get("kind") == "Primary"
            ]
            selected_locations = primary or locations[:1]
            for location in selected_locations:
                if not isinstance(location, dict):
                    raise ValueError("zizmor finding location is malformed")
                symbolic = location.get("symbolic")
                key = symbolic.get("key") if isinstance(symbolic, dict) else None
                local = key.get("Local") if isinstance(key, dict) else None
                raw_path = local.get("verbatim_path") if isinstance(local, dict) else None
                if not isinstance(raw_path, str) or not raw_path:
                    raise ValueError("zizmor finding does not identify a local workflow path")
                path = Path(raw_path.removeprefix("./"))
                if path.is_absolute() or ".." in path.parts:
                    raise ValueError("zizmor finding path is not repository-relative")
                concrete = location.get("concrete")
                concrete_location = concrete.get("location") if isinstance(concrete, dict) else None
                start_point = concrete_location.get("start_point") if isinstance(concrete_location, dict) else None
                row = start_point.get("row") if isinstance(start_point, dict) else None
                if not isinstance(row, int) or row < 0:
                    raise ValueError("zizmor finding location is missing its source row")
                finding = self._finding("zizmor", item["ident"], path.as_posix(), row + 1)
                finding["severity"] = severity
                finding["severity_rank"] = ranks.get(severity, 0)
                findings.append(finding)
        return findings

    @staticmethod
    def _is_maintained_dockerfile(path: str) -> bool:
        candidate = Path(path)
        return (
            candidate.name == "Dockerfile" or candidate.name.startswith("Dockerfile.")
        ) and not candidate.name.endswith(".dockerignore") and not {
            "vendor",
            "rdkafka",
        }.issubset(candidate.parts)

    def _tracked_dockerfiles(self) -> list[str]:
        result = subprocess.run(
            ["git", "-C", str(self.root), "ls-files", "-z"],
            capture_output=True,
            check=False,
        )
        if result.returncode != 0:
            raise RuntimeError("git ls-files failed while inventorying Dockerfiles")
        paths = (raw.decode("utf-8") for raw in result.stdout.split(b"\0") if raw)
        return sorted(path for path in paths if self._is_maintained_dockerfile(path))

    @staticmethod
    def _image_category(reference: str) -> str | None:
        repository = reference.rsplit("/", 1)[-1].rsplit(":", 1)[0].lower()
        if repository.startswith("flektor-conformance"):
            return "conformance"
        if repository.startswith(("flektor-perf", "flektor-sdk05-perf", "flektor-benchmark")):
            return "benchmark"
        return None

    @staticmethod
    def _trivy_database_unavailable(output: str) -> bool:
        normalized = output.lower()
        return any(
            phrase in normalized
            for phrase in (
                "database not found",
                "failed to download vulnerability db",
                "failed to download db",
                "failed to download database",
                "unable to download vulnerability database",
                "failed to download checks bundle",
                "failed to download the checks bundle",
                "checks bundle is not found",
                "checks bundle not found",
                "checks bundle does not exist",
            )
        )

    def _run_trivy_images(self) -> None:
        executable = shutil.which("trivy")
        if executable is None:
            self.statuses["trivy"] = "missing"
            self.failures.append(self._finding("trivy", "tool-unavailable", "security", 1))
            return
        version = self._version(executable, ("--version",))
        if version != EXPECTED_VERSIONS["trivy"]:
            self.statuses["trivy"] = "version-mismatch"
            self.failures.append(self._finding("trivy", "tool-version", "security", 1))
            return
        self.tools["trivy"] = {"version": version}

        dockerfiles = self._tracked_dockerfiles()
        self.statuses["trivy-dockerfiles"] = "available" if dockerfiles else "unavailable"
        if not dockerfiles:
            self.failures.append(self._finding("trivy", "no-maintained-dockerfiles", "security", 1))
        for dockerfile in dockerfiles:
            self._run_trivy_scan(executable, "config", dockerfile, dockerfile)

        docker = shutil.which("docker")
        if docker is None:
            self.statuses["trivy-images"] = "unavailable"
            self.failures.append(self._finding("trivy", "docker-unavailable", "security", 1))
            return
        result = subprocess.run(
            [docker, "image", "ls", "--format", "{{.Repository}}:{{.Tag}}"],
            cwd=self.root,
            capture_output=True,
            text=True,
            check=False,
        )
        if result.returncode != 0:
            self.statuses["trivy-images"] = "unavailable"
            self.failures.append(self._finding("trivy", "docker-image-list-unavailable", "security", 1))
            return

        image_references = sorted(
            {
                line.strip()
                for line in result.stdout.splitlines()
                if line.strip() and self._image_category(line.strip()) is not None
            }
        )
        categories = {category for reference in image_references if (category := self._image_category(reference))}
        for category in ("conformance", "benchmark"):
            category_references = [
                reference
                for reference in image_references
                if self._image_category(reference) == category
            ]
            self.statuses["trivy-{}-images".format(category)] = "available" if category_references else "unavailable"
            if not category_references:
                self.failures.append(
                    self._finding("trivy", "no-local-{}-image".format(category), "images", 1)
                )
            for reference in category_references:
                self._run_trivy_scan(executable, "image", reference, "images/{}".format(reference))
        image_statuses = [
            status
            for key, status in self.statuses.items()
            if key.startswith("trivy:image:images/")
        ]
        if len(categories) != 2:
            self.statuses["trivy-images"] = "unavailable"
        elif any(status in {"failed", "timed-out"} for status in image_statuses):
            self.statuses["trivy-images"] = "failed"
        elif any(status == "unavailable" for status in image_statuses):
            self.statuses["trivy-images"] = "unavailable"
        elif any(status == "findings" for status in image_statuses):
            self.statuses["trivy-images"] = "findings"
        else:
            self.statuses["trivy-images"] = "passed"

    def _run_trivy_scan(self, executable: str, mode: str, target: str, report_path: str) -> None:
        status_key = "trivy:{}:{}".format(mode, report_path)
        with tempfile.TemporaryDirectory(prefix="flektor-trivy-report-") as report_temp:
            raw_report = Path(report_temp) / "trivy.json"
            command = [
                executable,
                mode,
                "--format",
                "json",
                "--output",
                str(raw_report),
                "--timeout",
                "10m",
            ]
            if mode != "config":
                command.extend(("--scanners", "vuln,misconfig,secret", "--image-src", "docker"))
            command.append(target)
            started = time.monotonic()
            try:
                result = subprocess.run(
                    command,
                    cwd=self.root,
                    capture_output=True,
                    text=True,
                    check=False,
                    timeout=TRIVY_TIMEOUT_SECONDS,
                )
            except subprocess.TimeoutExpired:
                elapsed = time.monotonic() - started
                self.timings.append({"target": report_path, "seconds": round(elapsed, 3)})
                self.statuses[status_key] = "timed-out"
                self.failures.append(self._finding("trivy", "scan-timeout", report_path, 1))
                return
            elapsed = time.monotonic() - started
            self.timings.append({"target": report_path, "seconds": round(elapsed, 3)})
            if result.returncode != 0:
                error_kind = (
                    "database-unavailable"
                    if self._trivy_database_unavailable((result.stdout or "") + "\n" + (result.stderr or ""))
                    else "scan-failed"
                )
                self.statuses[status_key] = "unavailable" if error_kind == "database-unavailable" else "failed"
                self.failures.append(self._finding("trivy", error_kind, report_path, 1))
                return
            try:
                findings = self._read_trivy(raw_report, report_path)
            except (OSError, json.JSONDecodeError, ValueError):
                self.statuses[status_key] = "failed"
                self.failures.append(self._finding("trivy", "invalid-report", report_path, 1))
                return
            self.findings.extend(findings)
            self.statuses[status_key] = "findings" if findings else "passed"

    def _read_trivy(self, report: Path, source_path: str) -> list[dict[str, Any]]:
        payload = json.loads(report.read_text(encoding="utf-8"))
        if not isinstance(payload, dict):
            raise ValueError("Trivy report is not a results object")
        results = payload.get("Results") or []
        if not isinstance(results, list):
            raise ValueError("Trivy report is not a results object")
        findings: list[dict[str, Any]] = []
        image_scan = source_path.startswith("images/")
        for result in results:
            if not isinstance(result, dict):
                raise ValueError("Trivy result is malformed")
            groups = (
                ("Vulnerabilities", "vulnerability"),
                ("Misconfigurations", "misconfiguration"),
                ("Secrets", "secret"),
            )
            for field, kind in groups:
                entries = result.get(field) or []
                if not isinstance(entries, list):
                    raise ValueError("Trivy findings are malformed")
                for item in entries:
                    if not isinstance(item, dict):
                        raise ValueError("Trivy finding is malformed")
                    rule = item.get("VulnerabilityID") if kind == "vulnerability" else item.get("ID")
                    if kind == "secret":
                        rule = item.get("RuleID")
                    if not isinstance(rule, str) or not rule:
                        rule = "unknown-{}".format(kind)
                    if kind == "vulnerability":
                        package = item.get("PkgName")
                        if isinstance(package, str) and package:
                            rule = "{}:{}".format(rule, package)
                    line = 1
                    if kind == "secret":
                        line = item.get("StartLine", 1)
                    elif kind == "misconfiguration":
                        cause = item.get("CauseMetadata")
                        if isinstance(cause, dict):
                            line = cause.get("StartLine", 1)
                    if not isinstance(line, int) or line < 1:
                        line = 1
                    path = "images/{}".format(source_path.removeprefix("images/")) if image_scan else source_path
                    finding = self._finding("trivy", rule, path, line)
                    severity = item.get("Severity")
                    finding["severity"] = severity.lower() if isinstance(severity, str) else "unknown"
                    findings.append(finding)
        return findings

    def _version(self, executable: str, arguments: tuple[str, ...]) -> str:
        result = subprocess.run([executable, *arguments], cwd=self.root, capture_output=True, text=True, check=False)
        if result.returncode != 0:
            return "unavailable"
        match = VERSION.search(result.stdout + "\n" + result.stderr)
        return match.group(0) if match else "unknown"

    @staticmethod
    def _finding(tool: str, rule: str, path: str, line: int) -> dict[str, Any]:
        return {
            "tool": tool,
            "rule": rule,
            "path": path,
            "line": line,
            "fingerprint": fingerprint(tool, rule, path, line),
        }

    def _write_reports(self, exit_code: int) -> None:
        report = {
            "schemaVersion": 1,
            "generatedOn": self.today.isoformat(),
            "status": "failed" if exit_code else "passed",
            "tools": self.tools,
            "checks": self.statuses,
            "timings": self.timings,
            "findings": self.findings,
            "failures": self.failures,
        }
        output = self.report_dir / "security-static.json"
        output.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        print("{}: {} (report: {})".format("FAIL" if exit_code else "PASS", report["status"], output))


def parse_pre_push_ranges(lines: list[str]) -> tuple[tuple[str, str], ...]:
    ranges = []
    for line in lines:
        fields = line.split()
        if len(fields) != 4:
            continue
        _local_ref, local_sha, _remote_ref, remote_sha = fields
        if local_sha == "0" * 40:
            continue
        ranges.append((remote_sha, local_sha))
    return tuple(ranges)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--pre-push", action="store_true", help="scan only pushed commits and the action-pin guard")
    parser.add_argument("--report-only", action="store_true", help="report secret findings without blocking on them")
    parser.add_argument(
        "--images",
        action="store_true",
        help="also run pinned Trivy config and local image scans (requires Docker and local images)",
    )
    arguments = parser.parse_args(argv)
    if arguments.pre_push and arguments.images:
        parser.error("--images cannot be combined with --pre-push")
    ranges = parse_pre_push_ranges(sys.stdin.read().splitlines()) if arguments.pre_push else ()
    return StaticSecurityRunner(report_only=arguments.report_only, images=arguments.images).run(
        ranges if arguments.pre_push else None
    )


if __name__ == "__main__":
    raise SystemExit(main())
