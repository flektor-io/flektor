#!/usr/bin/env python3

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Sequence, Tuple


MANIFEST_NAME = "contracts/1.0.0/conformance-matrix.json"
SCENARIO_PATTERN = re.compile(
    r"scenario_test!\s*\(\s*(?P<function>[A-Za-z0-9_]+)\s*,\s*\"(?P<id>[^\"]+)\"\s*\)",
    re.DOTALL,
)
SCENARIO_ID_PATTERN = re.compile(r"scn-[0-9]+-[a-z0-9-]+")
TEST_FUNCTION_PATTERN = re.compile(r"test_scn_[A-Za-z0-9_]+")
SOURCE_LOCATION_PATTERN = re.compile(r"(?P<path>[A-Za-z0-9_./-]+\.(?:rs|ts|json)):(?P<line>[0-9]+)")


class ConformanceError(Exception):
    pass


def load_manifest(path: Path) -> Dict[str, Any]:
    try:
        manifest = json.loads(path.read_text())
    except (OSError, json.JSONDecodeError) as error:
        raise ConformanceError(f"cannot read conformance manifest {path}: {error}") from error
    if not isinstance(manifest, dict):
        raise ConformanceError("conformance manifest must be an object")
    if manifest.get("schemaVersion") != 1:
        raise ConformanceError("conformance manifest schemaVersion must be 1")
    if not isinstance(manifest.get("fixtureGlob"), str):
        raise ConformanceError("conformance manifest fixtureGlob is required")
    extension_fixture_globs = manifest.get("extensionFixtureGlobs", [])
    if not isinstance(extension_fixture_globs, list) or not all(
        isinstance(item, str) and item for item in extension_fixture_globs
    ):
        raise ConformanceError("conformance manifest extensionFixtureGlobs must be an array of paths")
    if not isinstance(manifest.get("scenarioSource"), str):
        raise ConformanceError("conformance manifest scenarioSource is required")
    lanes = manifest.get("lanes")
    if not isinstance(lanes, list) or not lanes:
        raise ConformanceError("conformance manifest lanes must be a non-empty array")
    names = set()
    for lane in lanes:
        validate_lane_shape(lane, names)
    required = manifest.get("requiredFixtures")
    if not isinstance(required, list) or not all(isinstance(item, str) for item in required):
        raise ConformanceError("conformance manifest requiredFixtures must be an array of paths")
    return manifest


def validate_lane_shape(lane: Any, names: set) -> None:
    if not isinstance(lane, dict):
        raise ConformanceError("each conformance lane must be an object")
    name = lane.get("name")
    if not isinstance(name, str) or not name:
        raise ConformanceError("each conformance lane needs a name")
    if name in names:
        raise ConformanceError(f"duplicate conformance lane: {name}")
    names.add(name)
    command = lane.get("command")
    if not isinstance(command, list) or not command or not all(isinstance(item, str) for item in command):
        raise ConformanceError(f"lane {name} command must be a non-empty string array")
    if not isinstance(lane.get("expectedExitCode"), int):
        raise ConformanceError(f"lane {name} expectedExitCode must be an integer")
    timeout = lane.get("timeoutSeconds", 300)
    if not isinstance(timeout, int) or timeout <= 0:
        raise ConformanceError(f"lane {name} timeoutSeconds must be a positive integer")
    artifact = lane.get("artifact")
    if not isinstance(artifact, str) or not artifact.startswith("target/conformance/"):
        raise ConformanceError(f"lane {name} artifact must be under target/conformance/")


def scenario_references(root: Path, source: str) -> Dict[str, Tuple[str, int]]:
    path = root / source
    try:
        content = path.read_text()
    except OSError as error:
        raise ConformanceError(f"scenario source is missing: {source}") from error
    references = {}
    for match in SCENARIO_PATTERN.finditer(content):
        line = content.count("\n", 0, match.start()) + 1
        scenario_id = match.group("id")
        if scenario_id in references:
            raise ConformanceError(f"duplicate scenario id in {source}: {scenario_id}")
        references[scenario_id] = (match.group("function"), line)
    if not references:
        raise ConformanceError(f"scenario source has no scenario_test! entries: {source}")
    return references


def fixture_files(root: Path, pattern: str) -> List[Path]:
    files = sorted(path for path in root.glob(pattern) if path.is_file())
    if not files:
        raise ConformanceError(f"fixture glob matched no files: {pattern}")
    for path in files:
        try:
            json.loads(path.read_text())
        except (OSError, json.JSONDecodeError) as error:
            raise ConformanceError(f"fixture is not valid JSON: {path.relative_to(root)}: {error}") from error
    return files


def validate_manifest(manifest: Dict[str, Any], root: Path) -> Dict[str, Any]:
    fixture_patterns = [manifest["fixtureGlob"], *manifest.get("extensionFixtureGlobs", [])]
    fixtures = sorted(
        {path for pattern in fixture_patterns for path in fixture_files(root, pattern)}
    )
    fixture_paths = {path.relative_to(root).as_posix() for path in fixtures}
    for required in manifest["requiredFixtures"]:
        if not (root / required).is_file():
            raise ConformanceError(f"referenced fixture is missing: {required}")
    references = scenario_references(root, manifest["scenarioSource"])
    for lane in manifest["lanes"]:
        name = lane["name"]
        if "fixtureGlob" in lane:
            lane_files = fixture_files(root, lane["fixtureGlob"])
            unknown = [path.relative_to(root).as_posix() for path in lane_files if path.relative_to(root).as_posix() not in fixture_paths]
            if unknown:
                raise ConformanceError(f"lane {name} references fixtures outside the matrix: {', '.join(unknown)}")
        if "fixtures" in lane:
            if not isinstance(lane["fixtures"], list) or not all(isinstance(item, str) for item in lane["fixtures"]):
                raise ConformanceError(f"lane {name} fixtures must be an array of paths")
            for fixture in lane["fixtures"]:
                if fixture not in fixture_paths:
                    raise ConformanceError(f"lane {name} references missing fixture: {fixture}")
        if "scenarioSource" in lane and lane["scenarioSource"] != manifest["scenarioSource"]:
            raise ConformanceError(f"lane {name} scenarioSource differs from the matrix source")
        if "scenarioIds" in lane:
            scenario_ids = lane["scenarioIds"]
            if not isinstance(scenario_ids, list) or not all(isinstance(item, str) for item in scenario_ids):
                raise ConformanceError(f"lane {name} scenarioIds must be an array of strings")
            if len(scenario_ids) != len(set(scenario_ids)):
                raise ConformanceError(f"lane {name} contains duplicate scenario ids")
            missing = sorted(set(references) - set(scenario_ids))
            unknown = sorted(set(scenario_ids) - set(references))
            if missing:
                raise ConformanceError(f"lane {name} is missing scenario ids: {', '.join(missing)}")
            if unknown:
                raise ConformanceError(f"lane {name} references unknown scenario ids: {', '.join(unknown)}")
    return {"fixtures": fixture_paths, "scenarios": references}


def select_lanes(manifest: Dict[str, Any], requested: Optional[Sequence[str]]) -> List[Dict[str, Any]]:
    lanes = manifest["lanes"]
    if not requested:
        return lanes
    known = {lane["name"] for lane in lanes}
    unknown = sorted(set(requested) - known)
    if unknown:
        raise ConformanceError(f"unknown conformance lane: {', '.join(unknown)}")
    return [lane for lane in lanes if lane["name"] in requested]


def scenario_location(root: Path, source: str, scenario_id: str) -> str:
    references = scenario_references(root, source)
    function, line = references[scenario_id]
    return f"{source}:{line} ({function})"


def failure_attribution(
    root: Path,
    lane: Dict[str, Any],
    text: str,
    fixtures: Sequence[str],
    scenarios: Dict[str, Tuple[str, int]],
    scenario_source: str,
) -> List[Dict[str, str]]:
    entries: List[Dict[str, str]] = []
    seen = set()
    for match in SOURCE_LOCATION_PATTERN.finditer(text):
        source = f"{match.group('path')}:{match.group('line')}"
        key = (source, "")
        if key not in seen:
            entries.append({"source": source})
            seen.add(key)
    functions = {function: scenario_id for scenario_id, (function, _) in scenarios.items()}
    matched_scenarios = set(SCENARIO_ID_PATTERN.findall(text))
    matched_scenarios.update(
        scenario_id for function, scenario_id in functions.items() if function in text
    )
    for scenario_id in sorted(matched_scenarios):
        if scenario_id not in scenarios:
            continue
        source = scenario_location(root, scenario_source, scenario_id)
        key = (source, scenario_id)
        if key not in seen:
            entries.append({"scenario": scenario_id, "source": source})
            seen.add(key)
    for fixture in fixtures:
        name = Path(fixture).name
        if name in text:
            key = (fixture, name)
            if key not in seen:
                entries.append({"fixture": fixture, "source": fixture})
                seen.add(key)
    if not entries:
        lines = [line.strip() for line in text.splitlines() if line.strip()]
        message = next(
            (
                line
                for line in lines
                if re.search(r"error|failed|failure|mismatch|invalid|panic", line, re.IGNORECASE)
            ),
            lines[-1] if lines else "lane command failed without output",
        )
        entries.append({"message": message})
    return entries


def execute_lane(
    root: Path,
    lane: Dict[str, Any],
    fixtures: Sequence[str],
    scenarios: Dict[str, Tuple[str, int]],
    scenario_source: str,
    runner: Callable[..., Any] = subprocess.run,
) -> Dict[str, Any]:
    started = time.monotonic()
    try:
        process = runner(
            lane["command"],
            cwd=root,
            capture_output=True,
            text=True,
            env=os.environ.copy(),
            timeout=lane.get("timeoutSeconds", 300),
        )
        exit_code = process.returncode
        stdout = process.stdout or ""
        stderr = process.stderr or ""
    except subprocess.TimeoutExpired as error:
        exit_code = 124
        stdout = decode_process_output(error.stdout)
        stderr = decode_process_output(error.stderr)
        stderr = f"{stderr}\n" if stderr else ""
        stderr += f"lane timed out after {lane.get('timeoutSeconds', 300)} seconds"
    except OSError as error:
        exit_code = 127
        stdout = ""
        stderr = f"lane command could not start ({lane['command'][0]}): {error}"
    output = (stdout + ("\n" if stdout and stderr else "") + stderr).strip()
    expected = lane["expectedExitCode"]
    passed = exit_code == expected
    result: Dict[str, Any] = {
        "name": lane["name"],
        "status": "passed" if passed else "failed",
        "exitCode": exit_code,
        "expectedExitCode": expected,
        "command": lane["command"],
        "durationMs": round((time.monotonic() - started) * 1000),
        "output": output[-20000:],
        "attribution": []
        if passed
        else failure_attribution(root, lane, output, fixtures, scenarios, scenario_source),
    }
    artifact = root / lane["artifact"]
    artifact.parent.mkdir(parents=True, exist_ok=True)
    artifact.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
    return result


def decode_process_output(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return value if isinstance(value, str) else ""


def report_text(result: Dict[str, Any]) -> str:
    lines = ["Conformance matrix"]
    for lane in result.get("lanes", []):
        lines.append(f"[{lane['status'].upper()}] {lane['name']}")
        for attribution in lane.get("attribution", []):
            details = ", ".join(f"{key}={value}" for key, value in attribution.items())
            lines.append(f"  {details}")
    if "preflight" in result:
        lines.append(f"[FAILED] manifest: {result['preflight']['error']}")
    lines.append(
        f"{len(result.get('lanes', [])) - len(result.get('failedLanes', []))}/"
        f"{len(result.get('lanes', []))} lanes passed"
    )
    return "\n".join(lines)


def run(root: Path, requested: Optional[Sequence[str]], as_json: bool) -> int:
    manifest_path = root / MANIFEST_NAME
    try:
        manifest = load_manifest(manifest_path)
        metadata = validate_manifest(manifest, root)
        lanes = select_lanes(manifest, requested)
    except ConformanceError as error:
        result = {
            "schemaVersion": 1,
            "status": "failed",
            "failedLanes": ["manifest"],
            "lanes": [],
            "preflight": {"error": str(error)},
        }
        artifact = root / "target/conformance/manifest.json"
        artifact.parent.mkdir(parents=True, exist_ok=True)
        artifact.write_text(json.dumps(result, indent=2, sort_keys=True) + "\n")
        print(json.dumps(result, indent=2, sort_keys=True) if as_json else report_text(result))
        return 1

    fixtures = sorted(metadata["fixtures"])
    scenarios = metadata["scenarios"]
    results = [
        execute_lane(root, lane, fixtures, scenarios, manifest["scenarioSource"])
        for lane in lanes
    ]
    failed = [lane["name"] for lane in results if lane["status"] == "failed"]
    result = {
        "schemaVersion": 1,
        "status": "passed" if not failed else "failed",
        "selectedLanes": [lane["name"] for lane in lanes],
        "failedLanes": failed,
        "lanes": results,
    }
    if as_json:
        print(json.dumps(result, indent=2, sort_keys=True))
    else:
        print(report_text(result))
    return len(failed)


def main() -> int:
    parser = argparse.ArgumentParser(description="Run the Node-Rust conformance matrix")
    parser.add_argument("--lane", action="append", dest="lanes")
    parser.add_argument("--json", action="store_true", dest="as_json")
    args = parser.parse_args()
    return run(Path(__file__).resolve().parents[2], args.lanes, args.as_json)


if __name__ == "__main__":
    sys.exit(main())
