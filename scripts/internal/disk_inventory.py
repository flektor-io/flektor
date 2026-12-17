#!/usr/bin/env python3
"""Read-only inventory of Cargo and Flektor build output directories."""

from __future__ import annotations

import argparse
import json
import math
import os
import shutil
import stat
import subprocess
import sys
import tempfile
import time
import tomllib
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterable

from scratch_registry import RegistryError, apply_cleanup, preview_cleanup


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SNAPSHOT_RELATIVE_PATH = Path("target") / ".flektor-disk-snapshot.json"
REPARSE_POINT_ATTRIBUTE = 0x0400
GIB = 1024**3
NESTED_OUTPUT_WARNINGS = (
    "Cargo package checks keep package archives under <repo>/target/package, regardless of "
    "CARGO_TARGET_DIR.",
    "Native Host packaging writes <repo>/target/native-host-build; artifact_sizes.py, "
    "check_coverage_threshold.py, and check_facade_corpus.py use fixed <repo>/target outputs.",
    "The quickstart verifier defaults its working directory outside the repository; pass an "
    "explicit workdir when its output location matters.",
)


@dataclass
class EntryStats:
    logical_bytes: int = 0
    allocated_bytes: int = 0
    file_count: int = 0
    reparse_points: int = 0
    oldest_mtime: float | None = None
    newest_mtime: float | None = None

    def record_time(self, mtime: float) -> None:
        self.oldest_mtime = mtime if self.oldest_mtime is None else min(self.oldest_mtime, mtime)
        self.newest_mtime = mtime if self.newest_mtime is None else max(self.newest_mtime, mtime)


@dataclass(frozen=True)
class RootSpec:
    path: Path
    label: str
    source: str


@dataclass
class RootResult:
    path: str
    label: str
    source: str
    exists: bool
    logical_bytes: int = 0
    allocated_bytes: int | None = None
    file_count: int = 0
    reparse_points: int = 0
    oldest_mtime: str | None = None
    newest_mtime: str | None = None
    free_bytes: int | None = None
    free_error: str | None = None
    children: list[dict[str, Any]] = field(default_factory=list)
    profile_subtotals: list[dict[str, Any]] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    partial: bool = False
    unscanned: list[str] = field(default_factory=list)


@dataclass
class ProjectStats:
    logical_bytes: int = 0
    allocated_bytes: int = 0
    file_count: int = 0
    seen_files: set[tuple[Any, ...] | str] = field(default_factory=set)


def _identity(path: Path, metadata: os.stat_result) -> tuple[Any, ...] | str:
    device = getattr(metadata, "st_dev", None)
    inode = getattr(metadata, "st_ino", None)
    if device is not None and inode not in (None, 0):
        return (device, inode)
    return os.path.normcase(str(path.resolve(strict=False)))


def _is_reparse_point(metadata: os.stat_result) -> bool:
    if os.name == "nt":
        return bool(getattr(metadata, "st_file_attributes", 0) & REPARSE_POINT_ATTRIBUTE)
    return stat.S_ISLNK(metadata.st_mode)


def _is_link(path: Path, metadata: os.stat_result) -> bool:
    if os.name == "nt":
        return _is_reparse_point(metadata)
    return path.is_symlink()


def _timestamp(value: float | None) -> str | None:
    if value is None:
        return None
    return datetime.fromtimestamp(value, timezone.utc).isoformat(timespec="seconds")


def _path_prefixes(relative: Path) -> Iterable[Path]:
    parts = relative.parts
    for index in range(1, len(parts) + 1):
        yield Path(*parts[:index])


def _record_metadata(stats: EntryStats, metadata: os.stat_result) -> None:
    stats.record_time(metadata.st_mtime)


def scan_tree(
    root: Path,
    *,
    deadline: float,
    project: ProjectStats,
    clock: Any = time.monotonic,
) -> tuple[EntryStats, dict[Path, EntryStats], dict[Path, bool], list[str], bool, list[str]]:
    """Scan one root without following symbolic links or Windows reparse points."""
    totals = EntryStats()
    paths: dict[Path, EntryStats] = {}
    path_is_dir: dict[Path, bool] = {}
    errors: list[str] = []
    partial = False
    unscanned: list[str] = []
    local_files: set[tuple[Any, ...] | str] = set()

    try:
        root_metadata = root.stat(follow_symlinks=False)
    except FileNotFoundError:
        return totals, paths, path_is_dir, errors, partial, unscanned
    except OSError as error:
        errors.append(f"{root}: {error}")
        return totals, paths, path_is_dir, errors, partial, unscanned

    if _is_link(root, root_metadata):
        totals.reparse_points = 1
        totals.record_time(root_metadata.st_mtime)
        return totals, paths, path_is_dir, errors, partial, unscanned
    if not root.is_dir():
        errors.append(f"{root}: inventory root is not a directory")
        return totals, paths, path_is_dir, errors, partial, unscanned

    totals.record_time(root_metadata.st_mtime)
    pending: list[tuple[Path, Path]] = [(root, Path())]
    while pending:
        if clock() >= deadline:
            partial = True
            unscanned.extend(str(directory) for directory, _ in pending)
            break
        directory, relative_directory = pending.pop()
        try:
            entries = os.scandir(directory)
        except OSError as error:
            errors.append(f"{directory}: {error}")
            continue

        with entries:
            try:
                for entry in entries:
                    if clock() >= deadline:
                        partial = True
                        unscanned.append(str(directory))
                        break
                    path = Path(entry.path)
                    relative = relative_directory / entry.name
                    try:
                        metadata = entry.stat(follow_symlinks=False)
                        reparse = _is_link(path, metadata)
                        is_directory = not reparse and entry.is_dir(follow_symlinks=False)
                    except OSError as error:
                        errors.append(f"{path}: {error}")
                        continue

                    prefixes = list(_path_prefixes(relative))
                    for prefix in prefixes:
                        path_stats = paths.setdefault(prefix, EntryStats())
                        path_is_dir[prefix] = is_directory if prefix == relative else True
                        _record_metadata(path_stats, metadata)
                        _record_metadata(totals, metadata)

                    if reparse:
                        for prefix in prefixes:
                            paths[prefix].reparse_points += 1
                        totals.reparse_points += 1
                        continue

                    if is_directory:
                        pending.append((path, relative))
                        continue

                    file_identity = _identity(path, metadata)
                    if file_identity in local_files:
                        continue
                    local_files.add(file_identity)
                    totals.logical_bytes += metadata.st_size
                    totals.file_count += 1
                    blocks = getattr(metadata, "st_blocks", None)
                    if blocks is not None:
                        totals.allocated_bytes += blocks * 512
                    for prefix in prefixes:
                        path_stats = paths[prefix]
                        path_stats.logical_bytes += metadata.st_size
                        path_stats.file_count += 1
                        if blocks is not None:
                            path_stats.allocated_bytes += blocks * 512

                    if file_identity not in project.seen_files:
                        project.seen_files.add(file_identity)
                        project.logical_bytes += metadata.st_size
                        project.file_count += 1
                        blocks = getattr(metadata, "st_blocks", None)
                        if blocks is not None:
                            project.allocated_bytes += blocks * 512
            except OSError as error:
                errors.append(f"{directory}: {error}")
                continue

    return totals, paths, path_is_dir, errors, partial, unscanned


def _load_json(path: Path, default: Any) -> Any:
    try:
        with path.open("r", encoding="utf-8") as source:
            return json.load(source)
    except FileNotFoundError:
        return default


def _load_config(path: Path, expected_format: int = 1) -> dict[str, Any]:
    value = _load_json(path, {})
    if not isinstance(value, dict) or value.get("formatVersion") != expected_format:
        raise ValueError(f"{path}: expected formatVersion {expected_format}")
    return value


def _configured_target_dir(config_path: Path, worktree: Path) -> Path | None:
    try:
        with config_path.open("rb") as source:
            config = tomllib.load(source)
    except FileNotFoundError:
        return None
    except (OSError, tomllib.TOMLDecodeError) as error:
        raise ValueError(f"{config_path}: {error}") from error
    target_dir = config.get("build", {}).get("target-dir")
    if not isinstance(target_dir, str) or not target_dir:
        return None
    expanded = Path(os.path.expandvars(os.path.expanduser(target_dir)))
    if not expanded.is_absolute():
        expanded = worktree / expanded
    return expanded.resolve(strict=False)


def _worktree_paths(
    repository_root: Path, *, timeout: float
) -> tuple[list[Path], list[str]]:
    try:
        result = subprocess.run(
            ["git", "-C", str(repository_root), "worktree", "list", "--porcelain"],
            capture_output=True,
            text=True,
            check=False,
            timeout=timeout,
        )
    except subprocess.TimeoutExpired:
        return [], [f"git worktree list exceeded its {timeout:g}s timeout"]
    except OSError as error:
        return [], [f"git worktree list: {error}"]
    if result.returncode != 0:
        return [], [f"git worktree list failed: {result.stderr.strip() or result.returncode}"]
    worktrees = [
        Path(line.removeprefix("worktree ")).resolve(strict=False)
        for line in result.stdout.splitlines()
        if line.startswith("worktree ")
    ]
    return worktrees, []


def _is_within(path: Path, root: Path) -> bool:
    try:
        path.resolve(strict=False).relative_to(root.resolve(strict=False))
        return True
    except ValueError:
        return False


def collect_roots(
    repository_root: Path,
    environment: dict[str, str],
    *,
    git_timeout: float = 5.0,
) -> tuple[list[RootSpec], list[str], Path]:
    repository_root = repository_root.resolve(strict=False)
    roots: list[RootSpec] = [
        RootSpec(repository_root / "target", "repository target", "repository")
    ]
    warnings: list[str] = []
    cargo_target = environment.get("CARGO_TARGET_DIR")
    if cargo_target:
        target_path = Path(os.path.expandvars(os.path.expanduser(cargo_target)))
        if not target_path.is_absolute():
            target_path = repository_root / target_path
        target_path = target_path.resolve(strict=False)
        roots.append(RootSpec(target_path, "CARGO_TARGET_DIR", "environment"))
        if not _is_within(target_path, repository_root):
            warnings.append(f"CARGO_TARGET_DIR is outside the repository: {target_path}")

    worktrees, errors = _worktree_paths(repository_root, timeout=git_timeout)
    warnings.extend(errors)
    for worktree in worktrees:
        config_path = worktree / ".cargo" / "config.toml"
        try:
            configured_target = _configured_target_dir(config_path, worktree)
        except ValueError as error:
            warnings.append(str(error))
            configured_target = None
        if configured_target is not None:
            roots.append(
                RootSpec(
                    configured_target,
                    f"worktree target ({worktree})",
                    "worktree-config",
                )
            )
            if not _is_within(configured_target, repository_root):
                warnings.append(
                    f"worktree CARGO_TARGET_DIR is outside the repository: {configured_target}"
                )
        else:
            target_path = worktree / "target"
            if target_path.exists():
                roots.append(RootSpec(target_path, f"worktree target ({worktree})", "worktree"))

    deduplicated: dict[str, RootSpec] = {}
    for spec in roots:
        key = os.path.normcase(str(spec.path.resolve(strict=False)))
        existing = deduplicated.get(key)
        if existing is None:
            deduplicated[key] = spec
        else:
            deduplicated[key] = RootSpec(
                existing.path,
                f"{existing.label}; {spec.label}",
                f"{existing.source}+{spec.source}",
            )

    cargo_home_value = environment.get("CARGO_HOME")
    cargo_home = (
        Path(os.path.expandvars(os.path.expanduser(cargo_home_value)))
        if cargo_home_value
        else Path.home() / ".cargo"
    )
    if not cargo_home.is_absolute():
        cargo_home = repository_root / cargo_home
    return list(deduplicated.values()), warnings, cargo_home.resolve(strict=False)


def _load_registered_paths(target_root: Path) -> list[Path]:
    try:
        registry = _load_json(target_root / ".flektor-scratch.json", {})
    except (OSError, json.JSONDecodeError):
        return []
    entries = registry.get("entries", []) if isinstance(registry, dict) else []
    return [
        Path(entry["path"]).resolve(strict=False)
        for entry in entries
        if isinstance(entry, dict) and isinstance(entry.get("path"), str)
    ]


def _is_registered(path: Path, registered: list[Path]) -> bool:
    resolved = path.resolve(strict=False)
    for registered_path in registered:
        if resolved == registered_path or _is_within(resolved, registered_path):
            return True
    return False


def _contains_registered(path: Path, registered: list[Path]) -> bool:
    resolved = path.resolve(strict=False)
    return any(_is_within(registered_path, resolved) for registered_path in registered)


def classify_child(
    relative: Path,
    *,
    is_directory: bool,
    path_is_dir: dict[Path, bool],
    class_config: dict[str, Any],
    registered_paths: list[Path],
    root_path: Path,
) -> str:
    child_path = root_path / relative
    if _is_registered(child_path, registered_paths):
        return "scratch-registered"
    name = relative.as_posix().casefold()
    classes = class_config.get("classes", [])
    for entry in classes:
        if not isinstance(entry, dict) or entry.get("name") in {
            "cargo-profile",
            "scratch-registered",
            "unknown",
        }:
            continue
        paths = entry.get("paths", [])
        if any(isinstance(item, str) and item.casefold() == name for item in paths):
            return str(entry["name"])

    profiles = {str(item).casefold() for item in class_config.get("profiles", [])}
    if relative.name.casefold() in profiles:
        return "cargo-profile"
    if is_directory and _contains_registered(child_path, registered_paths):
        return "scratch-registered"
    if is_directory and any(
        path.parent == relative
        and path.name.casefold() in profiles
        and path_is_dir.get(path, False)
        for path in path_is_dir
    ):
        return "cargo-profile"
    return "unknown"


def _stats_dict(stats: EntryStats) -> dict[str, Any]:
    return {
        "logical_bytes": stats.logical_bytes,
        "allocated_bytes": _allocated_bytes(stats.allocated_bytes),
        "file_count": stats.file_count,
        "reparse_points": stats.reparse_points,
        "oldest_mtime": _timestamp(stats.oldest_mtime),
        "newest_mtime": _timestamp(stats.newest_mtime),
    }


def _allocated_bytes(value: int) -> int | None:
    return value if hasattr(os.stat_result, "st_blocks") else None


def _volume_path(path: Path) -> Path:
    candidate = path
    while not candidate.exists() and candidate != candidate.parent:
        candidate = candidate.parent
    try:
        metadata = candidate.stat(follow_symlinks=False)
        if _is_link(candidate, metadata):
            candidate = candidate.parent
    except OSError:
        pass
    return candidate


def _profile_details(
    child: Path,
    paths: dict[Path, EntryStats],
    path_is_dir: dict[Path, bool],
    profiles: set[str],
) -> list[dict[str, Any]]:
    profile_roots: list[Path] = []
    if child.name.casefold() in profiles:
        profile_roots.append(child)
    elif path_is_dir.get(child, False):
        profile_roots.extend(
            path
            for path in paths
            if path.parent == child
            and path.name.casefold() in profiles
            and path_is_dir.get(path, False)
        )
    details: list[dict[str, Any]] = []
    for profile_root in sorted(profile_roots, key=lambda item: item.as_posix()):
        subtotals: dict[str, int] = {}
        for name in ("incremental", "deps", "build", ".fingerprint"):
            stats = paths.get(profile_root / name, EntryStats())
            subtotals[name] = stats.logical_bytes
        details.append(
            {
                "path": profile_root.as_posix(),
                "logicalBytes": paths.get(profile_root, EntryStats()).logical_bytes,
                "subtotals": subtotals,
            }
        )
    return details


def profile_subtotals_for_child(
    child: Path,
    paths: dict[Path, EntryStats],
    path_is_dir: dict[Path, bool],
    profiles: set[str],
) -> list[dict[str, Any]]:
    return _profile_details(child, paths, path_is_dir, profiles)


def _disk_free(path: Path) -> tuple[int | None, str | None]:
    try:
        return shutil.disk_usage(_volume_path(path)).free, None
    except OSError as error:
        return None, str(error)


def scan_inventory(
    repository_root: Path = REPOSITORY_ROOT,
    *,
    environment: dict[str, str] | None = None,
    time_budget: float = 20.0,
    clock: Any = time.monotonic,
) -> dict[str, Any]:
    environment = dict(os.environ if environment is None else environment)
    repository_root = repository_root.resolve(strict=False)
    deadline = clock() + max(0.0, time_budget)
    class_config = _load_config(
        repository_root / "scripts" / "config" / "disk-classes.json"
    )
    roots, warnings, cargo_home = collect_roots(
        repository_root, environment, git_timeout=max(0.1, time_budget)
    )
    project = ProjectStats()
    results: list[RootResult] = []
    for spec in roots:
        exists = spec.path.exists()
        totals, paths, path_is_dir, errors, partial, unscanned = scan_tree(
            spec.path,
            deadline=deadline,
            project=project,
            clock=clock,
        )
        free_bytes, free_error = _disk_free(spec.path)
        registered_paths = _load_registered_paths(spec.path)
        root_result = RootResult(
            path=str(spec.path),
            label=spec.label,
            source=spec.source,
            exists=exists,
            logical_bytes=totals.logical_bytes,
            allocated_bytes=_allocated_bytes(totals.allocated_bytes),
            file_count=totals.file_count,
            reparse_points=totals.reparse_points,
            oldest_mtime=_timestamp(totals.oldest_mtime),
            newest_mtime=_timestamp(totals.newest_mtime),
            free_bytes=free_bytes,
            free_error=free_error,
            errors=errors,
            partial=partial,
            unscanned=unscanned,
        )
        profiles = {str(item).casefold() for item in class_config.get("profiles", [])}
        immediate_children = sorted(
            (path for path in paths if len(path.parts) == 1),
            key=lambda item: item.name.casefold(),
        )
        for child in immediate_children:
            stats = paths[child]
            child_class = classify_child(
                child,
                is_directory=path_is_dir.get(child, False),
                path_is_dir=path_is_dir,
                class_config=class_config,
                registered_paths=registered_paths,
                root_path=spec.path,
            )
            child_record = {
                "path": child.as_posix(),
                "class": child_class,
                **_stats_dict(stats),
            }
            root_result.children.append(child_record)
            root_result.profile_subtotals.extend(
                profile_subtotals_for_child(child, paths, path_is_dir, profiles)
            )
        results.append(root_result)

    return {
        "formatVersion": 1,
        "capturedAt": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "repository": str(repository_root),
        "cargoHome": str(cargo_home),
        "platform": platform_name(),
        "project": {
            "logicalBytes": project.logical_bytes,
            "allocatedBytes": _allocated_bytes(project.allocated_bytes),
            "fileCount": project.file_count,
        },
        "roots": [asdict(result) for result in results],
        "warnings": warnings,
        "partial": any(result.partial for result in results),
        "errors": [error for result in results for error in result.errors],
        "nestedOutputWarnings": list(NESTED_OUTPUT_WARNINGS),
    }


def platform_name() -> str:
    if os.name == "nt":
        return "windows"
    if sys.platform == "darwin":
        return "macos"
    return "linux"


def _snapshot_path(repository_root: Path) -> Path:
    return repository_root / SNAPSHOT_RELATIVE_PATH


def _read_snapshot(path: Path) -> dict[str, Any] | None:
    try:
        value = _load_json(path, None)
    except (OSError, json.JSONDecodeError):
        return None
    return value if isinstance(value, dict) and value.get("formatVersion") == 1 else None


def _snapshot_is_fresh(snapshot: dict[str, Any] | None, *, now: datetime) -> bool:
    if snapshot is None or not isinstance(snapshot.get("capturedAt"), str):
        return False
    try:
        captured = datetime.fromisoformat(snapshot["capturedAt"])
    except ValueError:
        return False
    if captured.tzinfo is None:
        captured = captured.replace(tzinfo=timezone.utc)
    return (now - captured).total_seconds() < 3600


def _atomic_write_json(path: Path, value: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            "w",
            encoding="utf-8",
            dir=path.parent,
            prefix=f"{path.name}.",
            suffix=".tmp",
            delete=False,
        ) as temporary:
            temporary_path = Path(temporary.name)
            json.dump(value, temporary, indent=2, sort_keys=True)
            temporary.write("\n")
            temporary.flush()
            os.fsync(temporary.fileno())
        os.replace(temporary_path, path)
    finally:
        if temporary_path is not None:
            try:
                temporary_path.unlink(missing_ok=True)
            except OSError:
                pass


def _budget_values(
    config: dict[str, Any], environment: dict[str, str]
) -> tuple[float | None, float | None]:
    def selected(key: str, variable: str) -> float | None:
        raw: Any = environment.get(variable, config.get(key))
        if raw is None or raw == "":
            return None
        try:
            result = float(raw)
        except (TypeError, ValueError) as error:
            raise ValueError(f"{variable} must be a non-negative number") from error
        if result < 0 or not math.isfinite(result):
            raise ValueError(f"{variable} must be a non-negative number")
        return result

    return (
        selected("projectBudgetGiB", "FLEKTOR_DISK_BUDGET_GIB"),
        selected("minFreeGiB", "FLEKTOR_DISK_MIN_FREE_GIB"),
    )


def budget_messages(
    snapshot: dict[str, Any],
    config: dict[str, Any],
    environment: dict[str, str],
    *,
    enforce: bool,
) -> tuple[list[str], bool]:
    budget_gib, minimum_free_gib = _budget_values(config, environment)
    project_bytes = int(snapshot.get("project", {}).get("logicalBytes", 0))
    messages: list[str] = []
    breached = False
    if budget_gib is not None:
        ratio = project_bytes / (budget_gib * GIB) if budget_gib else 1.0
        ratio_label = "over budget" if budget_gib == 0 and project_bytes else f"{ratio:.0%}"
        for threshold in config.get("alerts", [0.70, 0.85, 1.00]):
            if project_bytes >= math.ceil(float(threshold) * budget_gib * GIB):
                severity = "error" if float(threshold) >= 1.0 else "warning"
                messages.append(
                    f"{severity}: project target usage is {ratio_label} of the "
                    f"{budget_gib:g} GiB budget "
                    f"({project_bytes} logical bytes)."
                )
                if float(threshold) >= 1.0:
                    breached = True
    if minimum_free_gib is not None:
        free_values = [
            int(root.get("free_bytes", root.get("freeBytes")))
            for root in snapshot.get("roots", [])
            if isinstance(root, dict)
            and isinstance(root.get("free_bytes", root.get("freeBytes")), int)
        ]
        if free_values:
            least_free = min(free_values)
            if least_free <= minimum_free_gib * GIB:
                messages.append(
                    f"error: a target volume has {least_free / GIB:.2f} GiB free, at or below the "
                    f"{minimum_free_gib:g} GiB reserve."
                )
                breached = True
    if breached and not enforce:
        messages.append("Enforcement is disabled; no build is blocked.")
    return messages, breached and enforce


def budget_status(messages: list[str], configured: bool) -> str:
    if any(message.startswith("error:") for message in messages):
        return "limit exceeded"
    if messages:
        return "warning threshold reached"
    return "within configured limits" if configured else "not configured"


def _attach_growth(snapshot: dict[str, Any], previous: dict[str, Any] | None) -> None:
    if previous is None:
        snapshot["growthSincePrevious"] = None
        return
    before = int(previous.get("project", {}).get("logicalBytes", 0))
    after = int(snapshot.get("project", {}).get("logicalBytes", 0))
    snapshot["growthSincePrevious"] = {
        "logicalBytes": after - before,
        "previousCapturedAt": previous.get("capturedAt"),
    }


def _mtime_text(value: str | None) -> str:
    return value or "—"


def format_report(
    snapshot: dict[str, Any], *, cargo_home: Path, current_budget_status: str
) -> str:
    lines = [
        f"Disk inventory ({snapshot.get('platform')}) captured {snapshot.get('capturedAt')}",
        f"Repository: {snapshot.get('repository')}",
        f"CARGO_HOME (reported, not included in project total): {cargo_home}",
        f"Project logical bytes: {snapshot.get('project', {}).get('logicalBytes', 0):,}",
        f"Budget status: {current_budget_status}.",
    ]
    allocated = snapshot.get("project", {}).get("allocatedBytes")
    lines.append(
        f"Project allocated bytes: {allocated:,}"
        if isinstance(allocated, int)
        else "Allocated bytes: unavailable on Windows; logical bytes only."
    )
    growth = snapshot.get("growthSincePrevious")
    if isinstance(growth, dict):
        lines.append(
            f"Growth since {growth.get('previousCapturedAt')}: "
            f"{growth.get('logicalBytes', 0):+,} logical bytes"
        )
    if snapshot.get("partial"):
        lines.append("Scan status: partial; unscanned directories are listed below.")
    for root in snapshot.get("roots", []):
        lines.extend(
            [
                "",
                f"Root: {root.get('label')} — {root.get('path')}",
                f"  logical bytes: {root.get('logical_bytes', 0):,}; "
                f"files: {root.get('file_count', 0)}; "
                f"reparse points skipped: {root.get('reparse_points', 0)}",
                f"  oldest: {_mtime_text(root.get('oldest_mtime'))}; "
                f"newest: {_mtime_text(root.get('newest_mtime'))}",
            ]
        )
        if root.get("free_bytes") is not None:
            lines.append(f"  volume free: {root['free_bytes'] / GIB:.2f} GiB")
        elif root.get("free_error"):
            lines.append(f"  volume free: unavailable ({root['free_error']})")
        lines.append("  child | class | logical bytes | files | oldest | newest")
        for child in root.get("children", []):
            lines.append(
                "  {path} | {class} | {logical:,} | {files} | {oldest} | {newest}".format(
                    path=child["path"],
                    **{"class": child["class"]},
                    logical=child["logical_bytes"],
                    files=child["file_count"],
                    oldest=_mtime_text(child.get("oldest_mtime")),
                    newest=_mtime_text(child.get("newest_mtime")),
                )
            )
        for profile in root.get("profile_subtotals", []):
            subtotals = ", ".join(
                f"{name}={value:,}" for name, value in profile["subtotals"].items()
            )
            lines.append(
                f"    profile {profile['path']}: {profile['logicalBytes']:,} bytes ({subtotals})"
            )
        for error in root.get("errors", []):
            lines.append(f"  scan error: {error}")
        for path in root.get("unscanned", []):
            lines.append(f"  unscanned: {path}")
    for warning in snapshot.get("warnings", []):
        lines.append(f"warning: {warning}")
    if snapshot.get("errors"):
        lines.extend(f"error collected: {error}" for error in snapshot["errors"])
    lines.append("Known nested outputs:")
    lines.extend(f"- {warning}" for warning in snapshot.get("nestedOutputWarnings", []))
    return "\n".join(lines)


def _guard_snapshot(
    repository_root: Path, previous: dict[str, Any] | None
) -> dict[str, Any] | None:
    if previous is None:
        return None
    refreshed_roots: list[dict[str, Any]] = []
    for root in previous.get("roots", []):
        path = Path(root.get("path", ""))
        free_bytes, free_error = _disk_free(path)
        updated = dict(root)
        updated["free_bytes"] = free_bytes
        updated["free_error"] = free_error
        refreshed_roots.append(updated)
    result = dict(previous)
    result["roots"] = refreshed_roots
    return result


def run(args: argparse.Namespace) -> int:
    repository_root = (
        Path(args.repository).resolve(strict=False) if args.repository else REPOSITORY_ROOT
    )
    snapshot_path = _snapshot_path(repository_root)
    previous = _read_snapshot(snapshot_path)
    budget_config = _load_config(repository_root / "scripts" / "config" / "disk-budget.json")
    if getattr(args, "clean_preview", False):
        preview = preview_cleanup(repository_root)
        if args.json:
            print(json.dumps(preview, indent=2, sort_keys=True))
        else:
            candidates = preview["candidates"]
            reclaimed = sum(item["estimatedReclaimedBytes"] for item in candidates)
            print(f"Scratch cleanup preview: {len(candidates)} candidate(s), {reclaimed} estimated bytes reclaimed")
            for item in candidates:
                print(
                    f"candidate: {item['path']} | owner={item['owner']} | kind={item['kind']} "
                    f"| bytes={item['bytes']} | estimated reclaimed={item['estimatedReclaimedBytes']}"
                )
                print(f"  purpose: {item['purpose']}")
                print(f"  rebuild consequence: {preview['rebuildConsequence']}")
            for item in preview["needsHumanDecision"]:
                print(f"needs a human decision: {item['path']} ({item['reason']})")
            print("Preview only; no paths were changed.")
        return 0
    if getattr(args, "clean_apply", False):
        if not getattr(args, "yes", False):
            raise RegistryError("--clean-apply requires --yes")
        applied = apply_cleanup(repository_root)
        if args.json:
            print(json.dumps(applied, indent=2, sort_keys=True))
        else:
            for item in applied["results"]:
                print(f"{item['result']}: {item['path']} ({item['bytes']} bytes)")
            if not applied["results"]:
                print("No previewed scratch paths were deleted.")
        return 1 if any(not item["result"].startswith("deleted") for item in applied["results"]) else 0
    if getattr(args, "yes", False):
        raise RegistryError("--yes is valid only with --clean-apply")
    if args.guard:
        snapshot = _guard_snapshot(repository_root, previous)
        if snapshot is None:
            roots, warnings, cargo_home = collect_roots(repository_root, dict(os.environ))
            free_roots = []
            for spec in roots:
                free_bytes, free_error = _disk_free(spec.path)
                free_roots.append({
                    "path": str(spec.path),
                    "label": spec.label,
                    "free_bytes": free_bytes,
                    "free_error": free_error,
                })
            snapshot = {
                "capturedAt": None,
                "repository": str(repository_root),
                "cargoHome": str(cargo_home),
                "project": {"logicalBytes": 0},
                "roots": free_roots,
                "warnings": warnings,
            }
        messages, blocked = budget_messages(
            snapshot,
            budget_config,
            dict(os.environ),
            enforce=args.enforce or os.environ.get("FLEKTOR_DISK_ENFORCE") == "1",
        )
        budget_gib, minimum_free_gib = _budget_values(budget_config, dict(os.environ))
        current_budget_status = budget_status(
            messages, budget_gib is not None or minimum_free_gib is not None
        )
        if args.json:
            print(json.dumps({
                "guard": True,
                "cachedSnapshot": previous is not None,
                "capturedAt": snapshot.get("capturedAt"),
                "budgetMessages": messages,
                "budgetStatus": current_budget_status,
                "blocked": blocked,
            }, indent=2, sort_keys=True))
        else:
            for message in messages:
                print(message)
        if blocked:
            if not args.json:
                print(
                    "Run `./scripts/check.sh disk --refresh` to inspect target directories "
                    "before continuing."
                )
            return 3
        return 0

    now = datetime.now(timezone.utc)
    if not args.refresh and _snapshot_is_fresh(previous, now=now):
        snapshot = previous
        _, _, cargo_home = collect_roots(repository_root, dict(os.environ))
        snapshot = _guard_snapshot(repository_root, snapshot) or snapshot
    else:
        snapshot = scan_inventory(repository_root, time_budget=args.time_budget)
        _attach_growth(snapshot, previous)
        _, _, cargo_home = collect_roots(repository_root, dict(os.environ))
        if not snapshot.get("partial") and not snapshot.get("errors"):
            try:
                _atomic_write_json(snapshot_path, snapshot)
            except OSError as error:
                snapshot.setdefault("errors", []).append(
                    f"could not write snapshot {snapshot_path}: {error}"
                )

    messages, blocked = budget_messages(
        snapshot,
        budget_config,
        dict(os.environ),
        enforce=args.enforce or os.environ.get("FLEKTOR_DISK_ENFORCE") == "1",
    )
    budget_gib, minimum_free_gib = _budget_values(budget_config, dict(os.environ))
    current_budget_status = budget_status(
        messages, budget_gib is not None or minimum_free_gib is not None
    )
    if args.json:
        snapshot["budgetMessages"] = messages
        snapshot["budgetStatus"] = current_budget_status
        snapshot["blocked"] = blocked
        print(json.dumps(snapshot, indent=2, sort_keys=True))
    else:
        print(format_report(
            snapshot, cargo_home=cargo_home, current_budget_status=current_budget_status
        ))
        for message in messages:
            print(message)
    if blocked:
        return 3
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repository", help=argparse.SUPPRESS)
    parser.add_argument("--json", action="store_true", help="print machine-readable JSON")
    parser.add_argument(
        "--refresh", action="store_true", help="rescan even when the cached snapshot is recent"
    )
    parser.add_argument(
        "--time-budget",
        type=float,
        default=20.0,
        help="maximum scan duration in seconds (default: 20)",
    )
    parser.add_argument(
        "--enforce",
        action="store_true",
        help="return status 3 when a configured budget is breached",
    )
    parser.add_argument(
        "--guard",
        action="store_true",
        help="read the cached snapshot and current free space without scanning",
    )
    cleanup = parser.add_mutually_exclusive_group()
    cleanup.add_argument(
        "--clean-preview",
        action="store_true",
        help="list registered scratch cleanup candidates without changing any path",
    )
    cleanup.add_argument(
        "--clean-apply",
        action="store_true",
        help="delete only unchanged paths from the latest cleanup preview",
    )
    parser.add_argument(
        "--yes",
        action="store_true",
        help="confirm deletion with --clean-apply",
    )
    return parser


def main() -> int:
    try:
        return run(build_parser().parse_args())
    except (OSError, ValueError, json.JSONDecodeError) as error:
        print(f"disk inventory error: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
