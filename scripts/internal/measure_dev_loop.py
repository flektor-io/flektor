#!/usr/bin/env python3
"""Measure Flektor's development loop in a disposable, isolated worktree."""

from __future__ import annotations

import argparse
import csv
import ctypes
import json
import os
import platform
import re
import shlex
import shutil
import statistics
import subprocess
import sys
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Callable, Sequence

from scratch_registry import finish as finish_scratch, register as register_scratch


ROOT = Path(__file__).resolve().parents[2]
EDIT_CATALOG = ROOT / "scripts" / "config" / "dev-loop-edits.json"
SCENARIO_IDS = tuple(f"D{number:02d}" for number in range(1, 18))
TEST_RESULT_RE = re.compile(
    r"test result:\s+\w+\.\s+(\d+) passed;\s+(\d+) failed;\s+(\d+) ignored"
)
RUNNING_TESTS_RE = re.compile(r"running\s+(\d+) tests?\b")
UNIT_RE = re.compile(r"\b(Fresh|Compiling|Checking)\s+([^\s]+)")
FINISHED_RE = re.compile(r"Finished .*? in ([0-9]+(?:\.[0-9]+)?)s")


@dataclass(frozen=True)
class CommandSpec:
    label: str
    argv: tuple[str, ...]
    target_group: str
    edit: tuple[str, str | None] | None = None
    warmup: bool = False


@dataclass
class RunResult:
    label: str
    argv: list[str]
    seconds: float
    exit_code: int
    log_path: str
    stderr_path: str
    output: str
    fresh_units: int = 0
    dirty_units: int = 0
    passed: int = 0
    failed: int = 0
    ignored: int = 0
    tests_run: int | None = None
    cargo_finished_seconds: float | None = None
    note: str = ""


@dataclass
class ScenarioResult:
    scenario_id: str
    runs: list[RunResult] = field(default_factory=list)
    status: str = "passed"
    note: str = ""


COMMANDS: dict[str, tuple[CommandSpec, ...]] = {
    "D01": (CommandSpec("owner check, cold", ("cargo", "check", "-p", "flektor-runtime", "--lib", "--timings", "--locked"), "workspace"),),
    "D02": (CommandSpec("owner check, no change", ("cargo", "check", "-p", "flektor-runtime", "--lib", "--timings", "--locked"), "workspace"),),
    "D03": (CommandSpec("owner check, private body edit", ("cargo", "check", "-p", "flektor-runtime", "--lib", "--timings", "--locked"), "workspace", ("edit-private-body", "runtime")),),
    "D04": (CommandSpec("owner check, comment-only edit", ("cargo", "check", "-p", "flektor-runtime", "--lib", "--timings", "--locked"), "workspace", ("edit-comment", None)),),
    "D05": (CommandSpec("contract edit, owner and consumers", ("cargo", "check", "-p", "flektor-contracts", "-p", "flektor-core", "-p", "flektor-runtime", "-p", "flektor-host", "--lib", "--locked"), "workspace", ("edit-public-signature", None)),),
    "D06": (CommandSpec("Contracts check, domain source edit", ("cargo", "check", "-p", "flektor-contracts", "--lib", "--locked"), "workspace", ("edit-private-body", "domain")),),
    "D07": (
        CommandSpec("leaf connector check", ("cargo", "check", "-p", "flektor-connector-docker-provider", "--lib", "--locked"), "workspace", warmup=True),
        CommandSpec("leaf connector tests", ("cargo", "test", "-p", "flektor-connector-docker-provider", "--lib", "--locked"), "workspace", warmup=True),
    ),
    "D08": (CommandSpec("SDK default check", ("cargo", "check", "-p", "flektor-sdk", "--locked"), "workspace"),),
    "D09": (CommandSpec("SDK without default features", ("cargo", "check", "-p", "flektor-sdk", "--no-default-features", "--locked"), "no-default"),),
    "D10": (CommandSpec("SDK public surface test build", ("cargo", "test", "-p", "flektor-sdk", "--test", "public_surface", "--no-run", "--timings", "--locked"), "workspace"),),
    "D11": (CommandSpec("SDK public surface tests", ("cargo", "test", "-p", "flektor-sdk", "--test", "public_surface", "--locked"), "workspace"),),
    "D12": (CommandSpec("Contracts library tests", ("cargo", "test", "-p", "flektor-contracts", "--lib", "--locked"), "workspace", warmup=True),),
    "D14": (CommandSpec("scoped validation", ("./scripts/check.sh", "affected", "flektor-contracts"), "validation", warmup=True),),
    "D15": (CommandSpec("full validation", ("./scripts/check.sh",), "validation"),),
}


def command_text(argv: Sequence[str]) -> str:
    return shlex.join(list(argv))


def run_process(
    argv: Sequence[str],
    *,
    cwd: Path,
    env: dict[str, str] | None = None,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
    input_text: str | None = None,
) -> subprocess.CompletedProcess[str]:
    return runner(
        list(argv),
        cwd=str(cwd),
        env=env,
        input=input_text,
        capture_output=True,
        text=True,
        check=False,
    )


def git_output(*args: str, cwd: Path = ROOT) -> str:
    result = subprocess.run(
        ["git", *args], cwd=str(cwd), capture_output=True, text=True, check=False
    )
    if result.returncode:
        raise RuntimeError(result.stderr.strip() or f"git {' '.join(args)} failed")
    return result.stdout.strip()


def worktree_is_clean(path: Path) -> bool:
    for args in (("diff", "--quiet"), ("diff", "--cached", "--quiet")):
        result = subprocess.run(["git", *args], cwd=str(path), capture_output=True, check=False)
        if result.returncode != 0:
            return False
    return not git_output("ls-files", "--others", "--exclude-standard", cwd=path)


def require_clean_worktree(path: Path, *, has_edit: bool) -> None:
    if not has_edit and not worktree_is_clean(path):
        raise RuntimeError(f"refusing to run in a dirty worktree without an edit: {path}")


def load_catalog(path: Path = EDIT_CATALOG) -> dict[str, object]:
    document = json.loads(path.read_text(encoding="utf-8"))
    if document.get("schema_version") != 1 or not isinstance(document.get("edits"), dict):
        raise ValueError(f"unsupported edit catalog: {path}")
    return document["edits"]


def get_patch(edits: dict[str, object], name: str, variant: str | None = None) -> str:
    try:
        entry = edits[name]
    except KeyError as error:
        raise ValueError(f"edit catalog has no {name!r} entry") from error
    if isinstance(entry, str):
        patch = entry
    elif isinstance(entry, dict):
        variants = entry.get("variants", {})
        if not isinstance(variants, dict):
            raise ValueError(f"invalid variants for edit {name!r}")
        key = variant or "default"
        patch = variants.get(key)
    else:
        patch = None
    if not isinstance(patch, str) or not patch:
        suffix = f" variant {variant!r}" if variant else ""
        raise ValueError(f"edit catalog has no patch for {name!r}{suffix}")
    return patch


def apply_edit(worktree: Path, patch: str, *, runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run) -> None:
    result = run_git_patch(worktree, ["git", "apply", "--whitespace=nowarn"], patch, runner=runner)
    if result.returncode:
        detail = process_text(result.stderr or result.stdout).strip()
        raise RuntimeError(f"git apply failed: {detail}")


def revert_edit(worktree: Path, patch: str, *, runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run) -> None:
    result = run_git_patch(worktree, ["git", "apply", "-R", "--whitespace=nowarn"], patch, runner=runner)
    if result.returncode:
        detail = process_text(result.stderr or result.stdout).strip()
        raise RuntimeError(f"git apply -R failed: {detail}")


def process_text(value: str | bytes | None) -> str:
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return value or ""


def run_git_patch(
    worktree: Path,
    argv: Sequence[str],
    patch: str,
    *,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> subprocess.CompletedProcess[str]:
    return runner(
        list(argv),
        cwd=str(worktree),
        input=patch.encode("utf-8"),
        capture_output=True,
        check=False,
    )


def validate_patches(worktree: Path, edits: dict[str, object]) -> None:
    for name, entry in edits.items():
        variants = entry.get("variants", {}) if isinstance(entry, dict) else {"default": entry}
        if not isinstance(variants, dict):
            raise ValueError(f"invalid variants for edit {name!r}")
        for variant, patch in variants.items():
            if not isinstance(patch, str):
                raise ValueError(f"invalid patch for edit {name!r} variant {variant!r}")
            check = run_git_patch(worktree, ["git", "apply", "--check", "--whitespace=nowarn"], patch)
            if check.returncode:
                detail = process_text(check.stderr or check.stdout).strip()
                raise RuntimeError(f"edit {name!r} variant {variant!r} does not apply: {detail}")
            apply_edit(worktree, patch)
            reverse_check = run_git_patch(worktree, ["git", "apply", "-R", "--check", "--whitespace=nowarn"], patch)
            if reverse_check.returncode:
                revert_edit(worktree, patch)
                raise RuntimeError(f"edit {name!r} variant {variant!r} cannot be reverted cleanly")
            revert_edit(worktree, patch)
            if not worktree_is_clean(worktree):
                raise RuntimeError(f"edit {name!r} variant {variant!r} did not restore a clean tree")


def median_range(values: Sequence[float]) -> tuple[float | None, float | None, float | None]:
    if not values:
        return None, None, None
    return statistics.median(values), min(values), max(values)


def parse_cargo_output(output: str) -> dict[str, int | float | None]:
    units = [match.group(1) for match in UNIT_RE.finditer(output)]
    results = [(int(passed), int(failed), int(ignored)) for passed, failed, ignored in TEST_RESULT_RE.findall(output)]
    if results:
        passed = sum(item[0] for item in results)
        failed = sum(item[1] for item in results)
        ignored = sum(item[2] for item in results)
        tests_run: int | None = passed + failed
    else:
        running = [int(value) for value in RUNNING_TESTS_RE.findall(output)]
        passed = failed = ignored = 0
        tests_run = sum(running) if running else None
    finished = FINISHED_RE.findall(output)
    return {
        "fresh_units": units.count("Fresh"),
        "dirty_units": units.count("Compiling") + units.count("Checking"),
        "passed": passed,
        "failed": failed,
        "ignored": ignored,
        "tests_run": tests_run,
        "cargo_finished_seconds": float(finished[-1]) if finished else None,
    }


def detect_zero_tests(output: str) -> bool:
    parsed = parse_cargo_output(output)
    if parsed["tests_run"] is not None:
        return parsed["tests_run"] == 0
    return any(count == 0 for count in (int(value) for value in RUNNING_TESTS_RE.findall(output)))


def list_build_processes() -> list[str]:
    names = {"cargo.exe", "rustc.exe"} if os.name == "nt" else {"cargo", "rustc"}
    if os.name == "nt":
        names_found: list[str] = []
        for name in sorted(names):
            result = subprocess.run(
                ["tasklist", "/FO", "CSV", "/NH", "/FI", f"IMAGENAME eq {name}"],
                capture_output=True,
                check=False,
            )
            if result.returncode:
                continue
            # A localized "no tasks" notice uses the console code page, which need not be UTF-8.
            for row in csv.reader(result.stdout.decode("ascii", errors="replace").splitlines()):
                if row and row[0].casefold() == name:
                    names_found.append(row[0])
        return sorted(set(names_found))
    result = subprocess.run(["ps", "-axo", "comm="], capture_output=True, text=True, check=False)
    if result.returncode:
        return []
    return sorted({Path(item.strip()).name for item in result.stdout.splitlines() if Path(item.strip()).name in names})


def ensure_not_busy(allow_busy: bool, detected: Sequence[str] | None = None) -> tuple[list[str], bool]:
    busy = list(detected) if detected is not None else list_build_processes()
    if busy and not allow_busy:
        raise RuntimeError(f"another cargo/rustc build is active ({', '.join(busy)}); pass --allow-busy to override")
    return busy, bool(busy and allow_busy)


def windows_memory_bytes() -> int | None:
    if os.name != "nt":
        try:
            for line in Path("/proc/meminfo").read_text(encoding="ascii").splitlines():
                if line.startswith("MemTotal:"):
                    return int(line.split()[1]) * 1024
        except (OSError, ValueError):
            return None
        return None

    class MemoryStatusEx(ctypes.Structure):
        _fields_ = [
            ("dwLength", ctypes.c_ulong),
            ("dwMemoryLoad", ctypes.c_ulong),
            ("ullTotalPhys", ctypes.c_ulonglong),
            ("ullAvailPhys", ctypes.c_ulonglong),
            ("ullTotalPageFile", ctypes.c_ulonglong),
            ("ullAvailPageFile", ctypes.c_ulonglong),
            ("ullTotalVirtual", ctypes.c_ulonglong),
            ("ullAvailVirtual", ctypes.c_ulonglong),
            ("ullAvailExtendedVirtual", ctypes.c_ulonglong),
        ]

    status = MemoryStatusEx()
    status.dwLength = ctypes.sizeof(status)
    if ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(status)):
        return int(status.ullTotalPhys)
    return None


def windows_cpu_model() -> str | None:
    if os.name != "nt":
        return platform.processor() or platform.machine() or None
    try:
        import winreg

        key_path = r"HARDWARE\DESCRIPTION\System\CentralProcessor\0"
        with winreg.OpenKey(winreg.HKEY_LOCAL_MACHINE, key_path) as key:
            return str(winreg.QueryValueEx(key, "ProcessorNameString")[0]).strip()
    except (ImportError, OSError):
        return platform.processor() or None


def storage_type(scratch: Path) -> str:
    if os.name == "nt":
        drive = scratch.drive.rstrip(":")
        script = "Get-PhysicalDisk | Select-Object -First 1 -ExpandProperty MediaType"
        try:
            result = subprocess.run(
                ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", script],
                capture_output=True,
                text=True,
                timeout=8,
                check=False,
            )
            value = result.stdout.strip()
            if result.returncode == 0 and value:
                return f"{value} (physical disk query; volume {drive or 'unknown'})"
        except (OSError, subprocess.TimeoutExpired):
            pass
        return "unknown (physical disk type unavailable)"
    return "unknown (not discoverable with standard library)"


def rust_environment(cwd: Path) -> dict[str, str]:
    result = subprocess.run(["rustc", "-vV"], cwd=str(cwd), capture_output=True, text=True, check=False)
    if result.returncode:
        raise RuntimeError(f"rustc -vV failed: {result.stderr.strip()}")
    lines = dict(line.split(": ", 1) for line in result.stdout.splitlines() if ": " in line)
    cargo = subprocess.run(["cargo", "-V"], cwd=str(cwd), capture_output=True, text=True, check=False)
    return {
        "rustc": next((line for line in result.stdout.splitlines() if line.startswith("rustc ")), "unknown"),
        "cargo": cargo.stdout.strip() if cargo.returncode == 0 else "unavailable",
        "host": lines.get("host", "unknown"),
    }


def git_bash() -> str | None:
    if os.name != "nt":
        return None
    return shutil.which("bash") or shutil.which("bash.exe")


def native_argv(argv: Sequence[str]) -> list[str]:
    command = list(argv)
    if os.name == "nt" and command and command[0].startswith("./scripts/"):
        bash = git_bash()
        if not bash:
            raise RuntimeError("Git Bash is required to run scripts/check.sh on Windows")
        return [bash, *command]
    return command


def timings_environment_path(path: Path) -> str:
    if os.name == "nt":
        cygpath = shutil.which("cygpath")
        if cygpath:
            result = subprocess.run([cygpath, "-u", str(path)], capture_output=True, text=True, check=False)
            if result.returncode == 0:
                return result.stdout.strip()
        drive = path.drive.rstrip(":").lower()
        tail = path.as_posix().split(":", 1)[-1].lstrip("/")
        return f"/{drive}/{tail}" if drive else path.as_posix()
    return str(path)


def write_logs(log_dir: Path, scenario_id: str, label: str, run_number: int, stdout: str, stderr: str) -> tuple[Path, Path]:
    slug = re.sub(r"[^a-z0-9]+", "-", label.casefold()).strip("-")
    base = f"{scenario_id}-{slug}-run-{run_number}"
    out_path = log_dir / f"{base}.stdout.log"
    err_path = log_dir / f"{base}.stderr.log"
    out_path.write_text(stdout, encoding="utf-8", errors="replace")
    err_path.write_text(stderr, encoding="utf-8", errors="replace")
    return out_path, err_path


def execute_once(
    argv: Sequence[str],
    *,
    cwd: Path,
    env: dict[str, str],
    log_dir: Path,
    scenario_id: str,
    label: str,
    run_number: int,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> RunResult:
    command = native_argv(argv)
    started = time.perf_counter()
    completed = run_process(command, cwd=cwd, env=env, runner=runner)
    elapsed = time.perf_counter() - started
    output = f"{completed.stdout or ''}\n{completed.stderr or ''}"
    out_path, err_path = write_logs(log_dir, scenario_id, label, run_number, completed.stdout or "", completed.stderr or "")
    parsed = parse_cargo_output(output)
    return RunResult(
        label=label,
        argv=list(argv),
        seconds=elapsed,
        exit_code=completed.returncode,
        log_path=str(out_path),
        stderr_path=str(err_path),
        output=output,
        fresh_units=int(parsed["fresh_units"]),
        dirty_units=int(parsed["dirty_units"]),
        passed=int(parsed["passed"]),
        failed=int(parsed["failed"]),
        ignored=int(parsed["ignored"]),
        tests_run=parsed["tests_run"] if isinstance(parsed["tests_run"], int) else None,
        cargo_finished_seconds=parsed["cargo_finished_seconds"] if isinstance(parsed["cargo_finished_seconds"], float) else None,
    )


def target_dir(scratch: Path, group: str) -> Path:
    return scratch / f"target-dev-loop-{group}"


def prepare_target(scratch: Path, group: str, *, cold: bool, prepared: set[str]) -> Path:
    path = target_dir(scratch, group)
    if group in prepared:
        return path
    if path.exists():
        if cold:
            raise RuntimeError(f"cold target already exists; use a new scratch directory: {path}")
        if not path.is_dir():
            raise RuntimeError(f"target path is not a directory: {path}")
    else:
        path.mkdir(parents=True)
    prepared.add(group)
    return path


def get_scenario_commands(scenario_id: str, scratch: Path) -> tuple[CommandSpec, ...]:
    if scenario_id == "D16":
        return ()
    if scenario_id not in COMMANDS:
        raise ValueError(f"unknown scenario {scenario_id}")
    return COMMANDS[scenario_id]


def run_spec(
    spec: CommandSpec,
    *,
    scenario_id: str,
    run_number: int,
    worktree: Path,
    scratch: Path,
    edits: dict[str, object],
    prepared: set[str],
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
    timed: bool = True,
) -> RunResult:
    target = prepare_target(scratch, spec.target_group, cold=scenario_id == "D01", prepared=prepared)
    env = os.environ.copy()
    env["CARGO_TARGET_DIR"] = str(target)
    timing_file = scratch / f"timings-{scenario_id}-{run_number}.json"
    if scenario_id in {"D14", "D15"}:
        timing_file = worktree / "target" / f"timings-{scenario_id}.json"
        env["FLEKTOR_TIMINGS_FILE"] = f"target/timings-{scenario_id}.json"
    else:
        env["FLEKTOR_TIMINGS_FILE"] = timings_environment_path(timing_file)
    try:
        timing_file.unlink(missing_ok=True)
    except OSError:
        pass

    patch: str | None = None
    if spec.edit:
        require_clean_worktree(worktree, has_edit=False)
        patch = get_patch(edits, spec.edit[0], spec.edit[1])
        apply_edit(worktree, patch, runner=runner)
        require_clean_worktree(worktree, has_edit=True)
    else:
        require_clean_worktree(worktree, has_edit=False)

    command = list(spec.argv)
    try:
        result = execute_once(
            command,
            cwd=worktree,
            env=env,
            log_dir=scratch / "logs",
            scenario_id=scenario_id,
            label=spec.label if timed else f"{spec.label} warmup",
            run_number=run_number,
            runner=runner,
        )
    finally:
        if patch is not None:
            revert_edit(worktree, patch, runner=runner)
            require_clean_worktree(worktree, has_edit=False)
    if not timed:
        result.note = "untimed warmup"
    return result


def read_timing_steps(path: Path) -> list[str]:
    if not path.exists():
        return []
    steps: list[str] = []
    for line_number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
        try:
            record = json.loads(line)
        except json.JSONDecodeError:
            steps.append(f"malformed timing line {line_number}")
            continue
        steps.append(f"{record.get('step', 'unknown')}: {record.get('status', 'unknown')} ({record.get('seconds', '?')} s)")
    return steps


def check_scenario_invariants(scenario_id: str, result: ScenarioResult) -> None:
    if any(run.exit_code != 0 for run in result.runs):
        result.status = "failed"
        codes = sorted({run.exit_code for run in result.runs if run.exit_code})
        result.note = f"measured command failed with exit code(s) {', '.join(map(str, codes))}"
    if scenario_id == "D11" or scenario_id == "D12":
        measured = [run.tests_run for run in result.runs if run.tests_run is not None]
        if result.status == "passed" and not measured:
            result.status = "failed"
            result.note = "zero tests: cargo output had no test result"
        elif result.status == "passed" and any(count == 0 for count in measured):
            result.status = "failed"
            result.note = "zero tests: expected a non-zero test count"


def format_seconds(value: float | None) -> str:
    return "—" if value is None else f"{value:.3f} s"


def render_session(
    *,
    commit: str,
    worktree_clean: bool,
    environment: dict[str, str],
    machine: dict[str, str],
    note: str,
    busy: list[str],
    busy_overridden: bool,
    results: list[ScenarioResult],
    timing_notes: dict[str, list[str]],
) -> str:
    lines = [
        f"# Measurement: DEV-00 development loop ({datetime.now(timezone.utc).date().isoformat()})",
        "",
        f"- Commit: `{commit}` (dirty: `{str(not worktree_clean).lower()}`)",
        f"- Toolchain: {environment['rustc']}; Cargo {environment['cargo']}; target `{environment['host']}`",
        f"- Machine: {machine['cpu']}; {machine['logical_cpus']} logical CPUs; {machine['ram_gib']} GiB RAM; {machine['os']}",
        f"- Storage: {machine['storage']}",
        "- Peak RSS: not sampled; Python's standard library does not expose process-tree peak working set on Windows.",
        f"- Power, antivirus, and indexing note: {note or 'not provided by operator'}",
        f"- `CARGO_BUILD_JOBS`: `{os.environ.get('CARGO_BUILD_JOBS', 'unset')}`; `RUSTFLAGS`: `{os.environ.get('RUSTFLAGS', 'unset')}`",
        f"- Busy-build check: {', '.join(busy) if busy else 'no cargo/rustc process detected'}{'; overridden with --allow-busy' if busy_overridden else ''}",
        "- Cache state: the Cargo registry and OS page cache were left warm; D01 starts with an empty dedicated target directory.",
        "- Isolation: disposable detached worktree and dedicated Cargo target directories under the supplied scratch directory.",
        "",
        "| Scenario | Runs | p50 | min-max | units dirty/fresh | tests run | notes |",
        "| --- | ---: | ---: | ---: | ---: | ---: | --- |",
    ]
    for result in results:
        if result.scenario_id == "D16":
            lines.append("| D16 CI critical path | — | pending | — | — | — | Existing GitHub `rust-quality` run timings are not available from this Windows invocation. |")
            continue
        grouped: dict[str, list[RunResult]] = {}
        for run in result.runs:
            grouped.setdefault(run.label.removesuffix(" warmup"), []).append(run)
        if not grouped:
            lines.append(f"| {result.scenario_id} | 0 | — | — | — | — | {result.status}: {result.note} |")
            continue
        for label, runs in grouped.items():
            measured = [run for run in runs if run.note != "untimed warmup"]
            seconds = [run.seconds for run in measured if run.exit_code == 0]
            p50, minimum, maximum = median_range(seconds)
            dirty = sum(run.dirty_units for run in measured)
            fresh = sum(run.fresh_units for run in measured)
            tests = [run.tests_run for run in measured if run.tests_run is not None]
            test_total = "—" if not tests else ", ".join(map(str, tests))
            notes = result.note or f"{result.status}; {label}"
            if measured and any(run.exit_code for run in measured):
                notes = f"failed (exit {', '.join(str(run.exit_code) for run in measured if run.exit_code)})"
            displayed_p50 = format_seconds(p50)
            displayed_range = f"{format_seconds(minimum)}–{format_seconds(maximum)}" if seconds else "—"
            if not seconds and any(run.exit_code for run in runs):
                displayed_p50 = "failed"
            if result.scenario_id in timing_notes and timing_notes[result.scenario_id]:
                notes += "; steps: " + ", ".join(timing_notes[result.scenario_id])
            lines.append(
                f"| {result.scenario_id} {label} | {len(measured)} | {displayed_p50} | {displayed_range} | {dirty}/{fresh} | {test_total} | {notes} |"
            )
    lines.extend(["", "## Raw per-run seconds", ""])
    for result in results:
        lines.extend([f"<details><summary>{result.scenario_id}: {result.status}</summary>", "", "```text"])
        if result.scenario_id == "D16":
            lines.append("pending: collect timings from an existing GitHub-hosted ubuntu-24.04 rust-quality run via the Actions API; no push was made")
        for run in result.runs:
            lines.append(
                f"{run.label}: {run.seconds:.6f}s, exit={run.exit_code}, command={command_text(run.argv)}, stdout={run.log_path}, stderr={run.stderr_path}"
            )
            if run.note:
                lines.append(f"  note: {run.note}")
        if result.note:
            lines.append(f"scenario note: {result.note}")
        lines.extend(["```", "", "</details>", ""])
    return "\n".join(lines)


def write_session(output: Path, content: str) -> None:
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(content, encoding="utf-8", newline="\n")


def gather_machine(scratch: Path) -> dict[str, str]:
    total_ram = windows_memory_bytes()
    return {
        "cpu": windows_cpu_model() or "unknown CPU",
        "logical_cpus": str(os.cpu_count() or "unknown"),
        "ram_gib": f"{total_ram / (1024**3):.2f}" if total_ram else "unknown",
        "os": platform.platform(),
        "storage": storage_type(scratch),
    }


def prepare_worktree(scratch: Path, commit: str) -> Path:
    worktree = scratch / "dev-loop"
    if worktree.exists():
        raise RuntimeError(f"worktree path already exists; use a new scratch directory: {worktree}")
    worktree.parent.mkdir(parents=True, exist_ok=True)
    result = subprocess.run(
        ["git", "-c", "core.autocrlf=false", "worktree", "add", "--detach", str(worktree), commit],
        cwd=str(ROOT),
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode:
        raise RuntimeError(f"git worktree add failed: {(result.stderr or result.stdout).strip()}")
    return worktree


def _run_measurements_impl(
    args: argparse.Namespace,
    *,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> int:
    scratch = args.scratch.resolve()
    if scratch == ROOT or ROOT in scratch.parents and scratch == ROOT / ".git":
        raise RuntimeError("choose a dedicated scratch directory outside the repository metadata")
    scratch.mkdir(parents=True, exist_ok=True)
    (scratch / "logs").mkdir(exist_ok=True)
    busy, busy_overridden = ensure_not_busy(args.allow_busy)
    commit = args.commit or git_output("rev-parse", "HEAD")
    if subprocess.run(["git", "cat-file", "-e", f"{commit}^{{commit}}"], cwd=str(ROOT), capture_output=True, check=False).returncode:
        raise RuntimeError(f"commit does not exist: {commit}")
    environment = rust_environment(ROOT)
    machine = gather_machine(scratch)
    edits = load_catalog()
    worktree = prepare_worktree(scratch, commit)
    results: list[ScenarioResult] = []
    timing_notes: dict[str, list[str]] = {}
    prepared: set[str] = set()
    try:
        validate_patches(worktree, edits)
        if not worktree_is_clean(worktree):
            raise RuntimeError("new measurement worktree is not clean")
        for scenario_id in args.scenario:
            result = ScenarioResult(scenario_id)
            results.append(result)
            if scenario_id == "D16":
                result.status = "pending"
                result.note = "CI-only scenario; no push is performed by this tool"
                continue
            specs = get_scenario_commands(scenario_id, scratch)
            if not specs:
                continue
            all_specs_succeeded = True
            for spec in specs:
                iterations = args.runs if scenario_id in {"D02", "D03", "D04", "D05", "D06", "D12"} or scenario_id == "D07" else 1
                target = prepare_target(scratch, spec.target_group, cold=scenario_id == "D01", prepared=prepared)
                if spec.warmup:
                    print(f"{scenario_id}: warmup — {spec.label}", flush=True)
                    warmup = run_spec(
                        spec,
                        scenario_id=scenario_id,
                        run_number=0,
                        worktree=worktree,
                        scratch=scratch,
                        edits=edits,
                        prepared=prepared,
                        runner=runner,
                        timed=False,
                    )
                    warmup.note = "untimed warmup"
                    result.runs.append(warmup)
                    if scenario_id in {"D14", "D15"}:
                        timing_notes[scenario_id] = read_timing_steps(
                            worktree / "target" / f"timings-{scenario_id}.json"
                        )
                    if warmup.exit_code:
                        all_specs_succeeded = False
                        result.note = f"warmup failed with exit code {warmup.exit_code}"
                        break
                for run_number in range(1, iterations + 1):
                    print(f"{scenario_id}: run {run_number}/{iterations} — {spec.label}", flush=True)
                    run = run_spec(
                        spec,
                        scenario_id=scenario_id,
                        run_number=run_number,
                        worktree=worktree,
                        scratch=scratch,
                        edits=edits,
                        prepared=prepared,
                        runner=runner,
                    )
                    result.runs.append(run)
                    print(f"{scenario_id}: exit {run.exit_code} in {run.seconds:.3f}s", flush=True)
                    if run.exit_code:
                        all_specs_succeeded = False
                        result.note = f"{spec.label} failed with exit code {run.exit_code}"
                        break
                if scenario_id in {"D14", "D15"}:
                    timings_path = worktree / "target" / f"timings-{scenario_id}.json"
                    timing_notes[scenario_id] = read_timing_steps(timings_path)
                if not all_specs_succeeded:
                    break
            check_scenario_invariants(scenario_id, result)
            if all_specs_succeeded and result.status == "passed":
                result.note = result.note or "all measured commands exited 0"
            write_session(
                args.output.resolve(),
                render_session(
                    commit=commit,
                    worktree_clean=worktree_is_clean(worktree),
                    environment=environment,
                    machine=machine,
                    note=args.note,
                    busy=busy,
                    busy_overridden=busy_overridden,
                    results=results,
                    timing_notes=timing_notes,
                ),
            )
        if not worktree_is_clean(worktree):
            raise RuntimeError("measurement ended with a dirty worktree")
        output = args.output.resolve()
        write_session(
            output,
            render_session(
                commit=commit,
                worktree_clean=worktree_is_clean(worktree),
                environment=environment,
                machine=machine,
                note=args.note,
                busy=busy,
                busy_overridden=busy_overridden,
                results=results,
                timing_notes=timing_notes,
            ),
        )
    finally:
        subprocess.run(["git", "worktree", "remove", "--force", str(worktree)], cwd=str(ROOT), capture_output=True, text=True, check=False)
    failed = [result for result in results if result.status == "failed"]
    print(f"Wrote {args.output.resolve()}")
    for result in results:
        print(f"{result.scenario_id}: {result.status}{': ' + result.note if result.note else ''}")
    return 1 if failed else 0


def run_measurements(
    args: argparse.Namespace,
    *,
    runner: Callable[..., subprocess.CompletedProcess[str]] = subprocess.run,
) -> int:
    scratch = args.scratch.resolve()
    scratch.mkdir(parents=True, exist_ok=True)
    register_scratch(
        scratch,
        owner="DEV-00",
        purpose="development loop measurement worktree, logs, and Cargo targets",
        checkout=ROOT,
    )
    success = False
    try:
        result = _run_measurements_impl(args, runner=runner)
        success = result == 0
        return result
    finally:
        finish_scratch(scratch, ok=success)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Measure Flektor's dev loop on a disposable, clean worktree. Uses standard-library Python only.",
        epilog=(
            "The tool never removes an existing target, registry cache, worktree, or scratch directory. "
            "Use a new scratch directory for D01 so its dedicated CARGO_TARGET_DIR is empty. "
            "The Cargo registry and OS page cache remain warm. Pass --note to record laptop power, "
            "antivirus, or indexing conditions. Another cargo/rustc process blocks the run unless "
            "--allow-busy is supplied. CI-only D16 is recorded as pending; the tool never pushes."
        ),
    )
    parser.add_argument("--scenario", action="append", choices=SCENARIO_IDS, required=True, help="scenario to run; repeat for multiple scenarios (D16 is CI-only)")
    parser.add_argument("--scratch", type=Path, required=True, help="new dedicated directory for the worktree, logs, and per-group Cargo targets")
    parser.add_argument("--runs", type=int, default=5, help="repetitions for warm/edit scenarios (default: 5)")
    parser.add_argument("--commit", help="commit to measure (defaults to current HEAD)")
    parser.add_argument("--note", default="", help="operator note for power mode, antivirus, indexing, or background load")
    parser.add_argument("--allow-busy", action="store_true", help="run despite detected cargo/rustc processes and record the override")
    parser.add_argument("--output", type=Path, required=True, help="final Markdown session file")
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    if args.runs < 1:
        parser.error("--runs must be at least 1")
    try:
        return run_measurements(args)
    except (OSError, RuntimeError, ValueError, json.JSONDecodeError) as error:
        print(f"measure_dev_loop: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
