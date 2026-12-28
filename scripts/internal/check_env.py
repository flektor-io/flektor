#!/usr/bin/env python3
"""Check local tools against the repository's development requirements."""

from __future__ import annotations

import argparse
import json
import re
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
REQUIREMENTS_PATH = Path("scripts/internal/env-requirements.json")


@dataclass(frozen=True)
class ToolRequirement:
    name: str
    commands: tuple[tuple[str, ...], ...]
    mode: str
    expected: str
    comparison: str
    version_pattern: str | None
    suites: tuple[str, ...]
    installation: dict[str, str]

    @classmethod
    def from_data(cls, data: dict[str, object]) -> ToolRequirement:
        commands = tuple(tuple(command) for command in data["commands"])
        return cls(
            name=str(data["name"]),
            commands=commands,
            mode=str(data["mode"]),
            expected=str(data["expected"]),
            comparison=str(data.get("comparison", "exact")),
            version_pattern=(
                str(data["versionPattern"]) if data.get("versionPattern") is not None else None
            ),
            suites=tuple(str(suite) for suite in data["suites"]),
            installation={
                str(platform): str(instruction)
                for platform, instruction in data["installation"].items()
            },
        )


@dataclass(frozen=True)
class ProbeResult:
    requirement: ToolRequirement
    ready: bool
    found: str
    reason: str | None = None


class EnvironmentCheck:
    def __init__(
        self,
        root: Path = REPOSITORY_ROOT,
        requirements_path: Path = REQUIREMENTS_PATH,
        search_path: str | None = None,
    ) -> None:
        self.root = root
        self.requirements_path = root / requirements_path
        self.search_path = search_path

    def tools(self) -> tuple[ToolRequirement, ...]:
        document = json.loads(self.requirements_path.read_text(encoding="utf-8"))
        if document.get("formatVersion") != 1 or not isinstance(document.get("tools"), list):
            raise ValueError("environment requirements must use formatVersion 1 and a tools list")
        return tuple(ToolRequirement.from_data(data) for data in document["tools"])

    def suites(self) -> tuple[str, ...]:
        return tuple(sorted({suite for tool in self.tools() for suite in tool.suites}))

    def probe(self, requirement: ToolRequirement) -> ProbeResult:
        failures = []
        for command in requirement.commands:
            executable = shutil.which(command[0], path=self.search_path)
            if executable is None:
                failures.append(f"{command[0]} is not installed")
                continue
            try:
                result = subprocess.run(
                    [executable, *command[1:]],
                    cwd=self.root,
                    capture_output=True,
                    text=True,
                    timeout=15,
                    check=False,
                )
            except (OSError, subprocess.TimeoutExpired) as error:
                failures.append(str(error))
                continue
            output = "\n".join((result.stdout, result.stderr)).strip()
            if result.returncode != 0:
                failures.append(output or f"{command[0]} exited with {result.returncode}")
                continue
            ready, found, reason = self._evaluate(requirement, executable, output)
            if ready:
                return ProbeResult(requirement, True, found)
            failures.append(reason or found)
        if failures:
            return ProbeResult(requirement, False, "not ready", "; ".join(failures))
        return ProbeResult(requirement, False, "not found", "; ".join(failures))

    def results(self) -> tuple[ProbeResult, ...]:
        return tuple(self.probe(requirement) for requirement in self.tools())

    def report(self, results: tuple[ProbeResult, ...], suite: str | None = None) -> str:
        lines = [f"Environment requirements ({suite or 'all tools'}):"]
        for result in results:
            state = "PASS" if result.ready else "MISSING"
            expectation = self._expectation(result.requirement)
            detail = f"found {result.found}" if result.ready else result.reason or result.found
            lines.append(f"[{state}] {result.requirement.name}: {detail}; expected {expectation}")
            if not result.ready:
                lines.append(f"  Install: {self._installation(result.requirement)}")
        blocked = sorted(
            {
                blocked_suite
                for result in results
                if not result.ready
                for blocked_suite in result.requirement.suites
            }
        )
        lines.append("Blocked suites: " + (", ".join(blocked) if blocked else "none"))
        return "\n".join(lines)

    @staticmethod
    def exit_code(results: tuple[ProbeResult, ...], suite: str | None = None) -> int:
        return int(
            any(
                not result.ready and (suite is None or suite in result.requirement.suites)
                for result in results
            )
        )

    def _evaluate(
        self, requirement: ToolRequirement, executable: str, output: str
    ) -> tuple[bool, str, str | None]:
        if requirement.mode == "presence":
            return True, output.splitlines()[0] if output else "available", None
        if requirement.mode == "contains":
            ready = requirement.expected in output
            matching_line = next(
                (line for line in output.splitlines() if requirement.expected in line),
                output.splitlines()[0] if output else "not installed",
            )
            return ready, matching_line, None
        if requirement.mode == "c11":
            first_line = output.splitlines()[0] if output else executable
            error = self._compile_c11(executable)
            return error is None, first_line, error
        if requirement.mode != "version" or requirement.version_pattern is None:
            return False, "invalid requirement", f"unsupported check mode {requirement.mode}"
        match = re.search(requirement.version_pattern, output)
        if match is None:
            return False, output.splitlines()[0] if output else "unknown", "version was not recognized"
        found = match.groupdict().get("version") or match.group(1)
        return self._compare(requirement, found), found, None

    @staticmethod
    def _compare(requirement: ToolRequirement, found: str) -> bool:
        if requirement.comparison == "contains":
            return requirement.expected in found
        found_version = tuple(int(part) for part in re.findall(r"\d+", found)[:3])
        expected_version = tuple(int(part) for part in re.findall(r"\d+", requirement.expected)[:3])
        if not found_version or not expected_version:
            return False
        width = max(len(found_version), len(expected_version), 3)
        found_version += (0,) * (width - len(found_version))
        expected_version += (0,) * (width - len(expected_version))
        if requirement.comparison == "major":
            return found_version[0] == expected_version[0]
        if requirement.comparison == "minimum":
            return found_version >= expected_version
        if requirement.comparison == "exact":
            return found_version == expected_version
        return False

    @staticmethod
    def _compile_c11(executable: str) -> str | None:
        with tempfile.TemporaryDirectory(prefix="flektor-c11-") as temporary:
            source = Path(temporary) / "probe.c"
            output = Path(temporary) / "probe"
            source.write_text(
                "#include <stdint.h>\nint main(void) { uint32_t value = 1; return value != 1; }\n",
                encoding="utf-8",
            )
            try:
                result = subprocess.run(
                    [executable, "-std=c11", "-Werror", str(source), "-o", str(output)],
                    capture_output=True,
                    text=True,
                    timeout=15,
                    check=False,
                )
            except (OSError, subprocess.TimeoutExpired) as error:
                return str(error)
        return None if result.returncode == 0 else result.stderr.strip() or "C11 compilation failed"

    @staticmethod
    def _expectation(requirement: ToolRequirement) -> str:
        if requirement.mode == "version":
            if requirement.comparison == "minimum":
                return f">= {requirement.expected}"
            return f"{requirement.comparison} {requirement.expected}"
        return requirement.expected

    @staticmethod
    def _installation(requirement: ToolRequirement) -> str:
        if sys.platform == "darwin":
            platform = "macos"
        elif sys.platform.startswith("win"):
            platform = "windows"
        else:
            platform = "linux"
        return requirement.installation.get(platform, "See docs/development/README.md")


def main() -> int:
    checker = EnvironmentCheck()
    parser = argparse.ArgumentParser(description=__doc__)
    try:
        suites = checker.suites()
        parser.add_argument("--for", dest="suite", choices=suites)
        args = parser.parse_args()
        results = checker.results()
    except (OSError, json.JSONDecodeError, KeyError, TypeError, ValueError) as error:
        print(f"could not check the development environment: {error}", file=sys.stderr)
        return 2
    print(checker.report(results, suite=args.suite))
    return checker.exit_code(results, suite=args.suite)


if __name__ == "__main__":
    raise SystemExit(main())
