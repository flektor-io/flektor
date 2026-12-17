#!/usr/bin/env python3
"""Register disposable experiment output and provide preview-first cleanup."""

from __future__ import annotations

import argparse
import contextlib
import csv
import datetime as dt
import hashlib
import io
import json
import os
import re
import shutil
import stat
import subprocess
import sys
import tempfile
from pathlib import Path
from typing import Any, Iterator


ROOT = Path(__file__).resolve().parents[2]
FORMAT_VERSION = 1
STATUSES = {"running", "finished", "failed"}
KINDS = {"scratch", "report"}
DEFAULT_FINISHED_DAYS = 7
DEFAULT_REPORT_DAYS = 30
PREVIEW_MAX_AGE = dt.timedelta(hours=24)


class RegistryError(ValueError):
    """Raised when registry state or a cleanup request is unsafe."""


def absolute_path(path: str | os.PathLike[str]) -> Path:
    """Return a normalized absolute path without resolving symbolic links."""
    return Path(os.path.abspath(os.fspath(path)))


def registry_path(repository_root: Path = ROOT) -> Path:
    return absolute_path(repository_root / "target" / ".flektor-scratch.json")


def preview_path(repository_root: Path = ROOT) -> Path:
    return absolute_path(repository_root / "target" / ".flektor-clean-preview.json")


def _now() -> str:
    return dt.datetime.now(dt.timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def _parse_timestamp(value: Any) -> dt.datetime | None:
    if not isinstance(value, str):
        return None
    try:
        parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return parsed.astimezone(dt.timezone.utc)


@contextlib.contextmanager
def _locked(path: Path) -> Iterator[None]:
    """Lock one registry across processes on Windows, macOS, and Linux."""
    path.parent.mkdir(parents=True, exist_ok=True)
    lock_path = path.with_name(".flektor-scratch.lock")
    with lock_path.open("a+b") as stream:
        if os.name == "nt":
            import msvcrt

            stream.seek(0)
            if stream.read(1) == b"":
                stream.seek(0)
                stream.write(b"0")
                stream.flush()
            stream.seek(0)
            msvcrt.locking(stream.fileno(), msvcrt.LK_LOCK, 1)
            try:
                yield
            finally:
                stream.seek(0)
                msvcrt.locking(stream.fileno(), msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            fcntl.flock(stream.fileno(), fcntl.LOCK_EX)
            try:
                yield
            finally:
                fcntl.flock(stream.fileno(), fcntl.LOCK_UN)


def _validate_registry(value: Any, path: Path) -> dict[str, Any]:
    if not isinstance(value, dict) or value.get("formatVersion") != FORMAT_VERSION:
        raise RegistryError(f"unsupported scratch registry format: {path}")
    entries = value.get("entries")
    if not isinstance(entries, list):
        raise RegistryError(f"scratch registry entries must be a list: {path}")
    seen: set[str] = set()
    for index, entry in enumerate(entries):
        if not isinstance(entry, dict):
            raise RegistryError(f"invalid scratch registry entry {index}: {path}")
        required = {"path", "owner", "purpose", "checkout", "created_at", "last_success_at", "retain", "status"}
        if not required.issubset(entry):
            raise RegistryError(f"scratch registry entry {index} is missing required fields: {path}")
        candidate = entry["path"]
        checkout = entry["checkout"]
        if not isinstance(candidate, str) or not os.path.isabs(candidate):
            raise RegistryError(f"scratch registry entry {index} path must be absolute: {path}")
        if not isinstance(checkout, str) or not os.path.isabs(checkout):
            raise RegistryError(f"scratch registry entry {index} checkout must be absolute: {path}")
        if candidate in seen:
            raise RegistryError(f"duplicate scratch registry path {candidate}: {path}")
        seen.add(candidate)
        if not isinstance(entry["owner"], str) or not entry["owner"].strip():
            raise RegistryError(f"scratch registry entry {index} needs an owner: {path}")
        if not isinstance(entry["purpose"], str) or not entry["purpose"].strip():
            raise RegistryError(f"scratch registry entry {index} needs a purpose: {path}")
        if not isinstance(entry["retain"], bool) or entry["status"] not in STATUSES:
            raise RegistryError(f"invalid scratch registry state in entry {index}: {path}")
        if entry.get("kind", "scratch") not in KINDS:
            raise RegistryError(f"invalid scratch registry kind in entry {index}: {path}")
        if _parse_timestamp(entry["created_at"]) is None:
            raise RegistryError(f"invalid created_at in scratch registry entry {index}: {path}")
        last_success = entry["last_success_at"]
        if last_success is not None and _parse_timestamp(last_success) is None:
            raise RegistryError(f"invalid last_success_at in scratch registry entry {index}: {path}")
        pid = entry.get("pid")
        if pid is not None and (not isinstance(pid, int) or pid <= 0):
            raise RegistryError(f"invalid pid in scratch registry entry {index}: {path}")
    return value


def _read_registry(path: Path) -> dict[str, Any]:
    try:
        if _is_reparse(path.lstat()):
            raise RegistryError(f"scratch registry must not be a symbolic link or reparse point: {path}")
    except FileNotFoundError:
        pass
    if not path.exists():
        return {"formatVersion": FORMAT_VERSION, "entries": []}
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise RegistryError(f"could not read scratch registry {path}: {error}") from error
    return _validate_registry(value, path)


def _atomic_write(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        if _is_reparse(path.lstat()):
            raise RegistryError(f"refusing to replace a symbolic link or reparse point: {path}")
    except FileNotFoundError:
        pass
    descriptor, temporary = tempfile.mkstemp(prefix=f".{path.name}.", suffix=".tmp", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as stream:
            json.dump(value, stream, indent=2, sort_keys=True)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    except BaseException:
        with contextlib.suppress(OSError):
            os.unlink(temporary)
        raise


def register(
    path: str | os.PathLike[str],
    *,
    owner: str,
    purpose: str,
    checkout: str | os.PathLike[str] = ROOT,
    kind: str = "scratch",
    retain: bool = False,
    repository_root: Path = ROOT,
) -> dict[str, Any]:
    """Mark a new disposable path as running before a tool writes to it."""
    candidate = absolute_path(path)
    checkout_path = absolute_path(checkout)
    if not owner.strip() or not purpose.strip():
        raise RegistryError("owner and purpose must be non-empty")
    if kind not in KINDS:
        raise RegistryError(f"kind must be one of: {', '.join(sorted(KINDS))}")
    if candidate == Path(candidate.anchor) or candidate == checkout_path:
        raise RegistryError("refusing to register a filesystem root or the checkout itself")
    registry = registry_path(repository_root)
    if _is_protected(candidate, absolute_path(repository_root)):
        raise RegistryError(f"refusing to register protected build output or registry metadata: {candidate}")
    if candidate.is_symlink():
        raise RegistryError(f"refusing to register a symbolic link: {candidate}")
    with _locked(registry):
        value = _read_registry(registry)
        entries = value["entries"]
        old = next((entry for entry in entries if entry["path"] == str(candidate)), None)
        if old is not None:
            if old["owner"] != owner or old["checkout"] != str(checkout_path) or old.get("kind", "scratch") != kind:
                raise RegistryError(f"path is already registered to another owner: {candidate}")
            if old["status"] == "running" and _pid_is_live(old.get("pid")):
                raise RegistryError(f"scratch path is already in use: {candidate}")
            old.update({"purpose": purpose, "status": "running", "pid": os.getpid()})
            old["retain"] = bool(old["retain"] or retain)
            entry = old
        else:
            if candidate.exists():
                metadata = candidate.lstat()
                if not stat.S_ISDIR(metadata.st_mode) or any(candidate.iterdir()):
                    raise RegistryError(f"refusing to take ownership of existing unregistered output: {candidate}")
            entry = {
                "path": str(candidate),
                "owner": owner,
                "purpose": purpose,
                "checkout": str(checkout_path),
                "created_at": _now(),
                "last_success_at": None,
                "retain": retain,
                "status": "running",
                "pid": os.getpid(),
                "kind": kind,
            }
            entries.append(entry)
        _atomic_write(registry, value)
        return dict(entry)


def finish(
    path: str | os.PathLike[str],
    *,
    ok: bool,
    repository_root: Path = ROOT,
) -> dict[str, Any]:
    """Mark a registered run complete and record its last successful use."""
    candidate = str(absolute_path(path))
    registry = registry_path(repository_root)
    with _locked(registry):
        value = _read_registry(registry)
        entry = next((item for item in value["entries"] if item["path"] == candidate), None)
        if entry is None:
            raise RegistryError(f"scratch path is not registered: {candidate}")
        entry["status"] = "finished" if ok else "failed"
        entry.pop("pid", None)
        if ok:
            entry["last_success_at"] = _now()
        _atomic_write(registry, value)
        return dict(entry)


def set_retain(
    path: str | os.PathLike[str],
    *,
    retain: bool,
    repository_root: Path = ROOT,
) -> None:
    candidate = str(absolute_path(path))
    registry = registry_path(repository_root)
    with _locked(registry):
        value = _read_registry(registry)
        entry = next((item for item in value["entries"] if item["path"] == candidate), None)
        if entry is None:
            raise RegistryError(f"scratch path is not registered: {candidate}")
        entry["retain"] = retain
        _atomic_write(registry, value)


def _pid_is_live(pid: int | None) -> bool:
    if pid is None:
        return False
    try:
        os.kill(pid, 0)
    except OSError as error:
        return error.errno == 1
    return True


def _is_reparse(metadata: os.stat_result) -> bool:
    attributes = getattr(metadata, "st_file_attributes", 0)
    return stat.S_ISLNK(metadata.st_mode) or bool(attributes & getattr(stat, "FILE_ATTRIBUTE_REPARSE_POINT", 0x400))


def _within(path: Path, root: Path) -> bool:
    try:
        path.relative_to(root)
        return path != root
    except ValueError:
        return False


def _overlaps(path: Path, other: Path) -> bool:
    return path == other or _within(path, other) or _within(other, path)


def _protected_paths(repository_root: Path) -> list[Path]:
    target = absolute_path(repository_root / "target")
    return [
        target / "debug",
        target / ".flektor-scratch.json",
        target / ".flektor-scratch.lock",
        target / ".flektor-clean-preview.json",
        target / ".flektor-scratch.log",
        target / ".flektor-disk-snapshot.json",
    ]


def _is_protected(path: Path, repository_root: Path) -> bool:
    return any(_overlaps(path, protected) for protected in _protected_paths(repository_root))


def _has_link_below_root(path: Path, root: Path) -> bool:
    """Check the designated root and candidate-relative components, not OS aliases above it."""
    path = absolute_path(path)
    root = absolute_path(root)
    try:
        relative = path.relative_to(root)
    except ValueError:
        return True
    current = root
    for part in ("", *relative.parts):
        if part:
            current /= part
        try:
            metadata = current.lstat()
        except FileNotFoundError:
            return True
        except OSError:
            return True
        if _is_reparse(metadata):
            return True
    return False


def _tree_snapshot(path: Path) -> tuple[int, str]:
    """Return unique logical bytes and a metadata fingerprint without following links."""
    digest = hashlib.sha256()
    identities: set[tuple[int, int] | tuple[str, str]] = set()
    total = 0
    pending = [path]
    while pending:
        current = pending.pop()
        try:
            metadata = current.lstat()
        except OSError as error:
            raise RegistryError(f"cannot inspect scratch path {current}: {error}") from error
        if _is_reparse(metadata):
            raise RegistryError(f"path contains a symbolic link or reparse point: {current}")
        relative = "." if current == path else current.relative_to(path).as_posix()
        digest.update(relative.encode("utf-8", errors="surrogateescape"))
        digest.update(f"\0{metadata.st_mode}\0{metadata.st_size}\0{metadata.st_mtime_ns}\0{metadata.st_ctime_ns}".encode())
        if stat.S_ISDIR(metadata.st_mode):
            try:
                children = sorted(current.iterdir(), key=lambda item: item.name, reverse=True)
            except OSError as error:
                raise RegistryError(f"cannot enumerate scratch path {current}: {error}") from error
            pending.extend(children)
        elif stat.S_ISREG(metadata.st_mode):
            identity: tuple[int, int] | tuple[str, str]
            if metadata.st_ino:
                identity = (metadata.st_dev, metadata.st_ino)
            else:
                identity = (str(current), "")
            if identity not in identities:
                identities.add(identity)
                total += metadata.st_size
        else:
            raise RegistryError(f"unsupported file type in scratch path: {current}")
    return total, digest.hexdigest()


def _candidate_roots(repository_root: Path, environment: dict[str, str]) -> list[Path]:
    roots = [absolute_path(repository_root / "target" / "scratch")]
    configured = environment.get("FLEKTOR_SCRATCH_ROOT")
    if configured:
        configured_path = Path(configured)
        if not configured_path.is_absolute():
            raise RegistryError("FLEKTOR_SCRATCH_ROOT must be absolute")
        roots.append(absolute_path(configured_path))
    return list(dict.fromkeys(roots))


def _retention_days(repository_root: Path) -> tuple[int, int]:
    path = repository_root / "scripts" / "config" / "disk-budget.json"
    try:
        config = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise RegistryError(f"could not read disk budget configuration {path}: {error}") from error
    if not isinstance(config, dict) or config.get("formatVersion") != 1:
        raise RegistryError(f"unsupported disk budget configuration: {path}")
    finished = config.get("scratchFinishedRetentionDays", DEFAULT_FINISHED_DAYS)
    reports = config.get("scratchReportRetentionDays", DEFAULT_REPORT_DAYS)
    for key, value in (("scratchFinishedRetentionDays", finished), ("scratchReportRetentionDays", reports)):
        if not isinstance(value, int) or isinstance(value, bool) or value < 0:
            raise RegistryError(f"{key} must be a non-negative integer in {path}")
    return finished, reports


def _process_cwd_and_target(pid: int) -> tuple[Path | None, Path | None] | None:
    """Return process cwd/target, or None when the platform cannot inspect it."""
    if os.name == "nt":
        return None
    proc = Path("/proc") / str(pid)
    if proc.is_dir():
        try:
            cwd = absolute_path(os.readlink(proc / "cwd"))
            environment = (proc / "environ").read_bytes().split(b"\0")
        except (OSError, PermissionError):
            return None
        target_value = next((item.split(b"=", 1)[1] for item in environment if item.startswith(b"CARGO_TARGET_DIR=")), None)
        target_path = Path(os.fsdecode(target_value)) if target_value else None
        target = (
            absolute_path(target_path if target_path.is_absolute() else cwd / target_path)
            if target_path
            else None
        )
        return cwd, target
    if sys.platform == "darwin":
        try:
            cwd_result = subprocess.run(
                ["lsof", "-a", "-p", str(pid), "-d", "cwd", "-Fn"],
                capture_output=True,
                text=True,
                check=False,
                timeout=2,
            )
            env_result = subprocess.run(
                ["ps", "eww", "-p", str(pid), "-o", "command="],
                capture_output=True,
                text=True,
                check=False,
                timeout=2,
            )
        except (OSError, subprocess.TimeoutExpired):
            return None
        if cwd_result.returncode or env_result.returncode:
            return None
        cwd_value = next((line[1:] for line in cwd_result.stdout.splitlines() if line.startswith("n/")), None)
        tokens = env_result.stdout.split()
        target_value = None
        for index, item in enumerate(tokens):
            if item.startswith("CARGO_TARGET_DIR="):
                if index + 1 >= len(tokens) or not re.match(r"^[A-Za-z_][A-Za-z0-9_]*=", tokens[index + 1]):
                    return None
                target_value = item.split("=", 1)[1].strip("\"'")
                break
        if cwd_value is None:
            return None
        cwd = absolute_path(cwd_value)
        target_path = Path(target_value) if target_value else None
        target = (
            absolute_path(target_path if target_path.is_absolute() else cwd / target_path)
            if target_path
            else None
        )
        return cwd, target
    return None


def _process_uses_path(path: Path) -> tuple[bool, str | None]:
    """Detect cargo/rustc use; uncertainty blocks cleanup."""
    if os.name == "nt":
        return _windows_process_uses_path(path)
    try:
        result = subprocess.run(
            ["ps", "-axo", "pid=,comm="],
            capture_output=True,
            text=True,
            check=False,
            timeout=3,
        )
    except (OSError, subprocess.TimeoutExpired):
        return True, "could not inspect running processes"
    if result.returncode:
        return True, "could not inspect running processes"
    canonical_candidate = absolute_path(path).resolve(strict=False)
    for line in result.stdout.splitlines():
        fields = line.strip().split(None, 1)
        if len(fields) != 2 or not fields[0].isdigit():
            continue
        pid = int(fields[0])
        name = Path(fields[1]).name.lower()
        if name not in {"cargo", "cargo.exe", "rustc", "rustc.exe"}:
            continue
        inspected = _process_cwd_and_target(pid)
        if inspected is None:
            return True, f"cannot inspect active {name} process {pid}"
        cwd, target = inspected
        for active_path in (cwd, target):
            if active_path is None:
                continue
            canonical_active = absolute_path(active_path).resolve(strict=False)
            if canonical_active == canonical_candidate or _within(canonical_active, canonical_candidate):
                return True, f"active {name} process {pid} uses {active_path}"
    return False, None


def _windows_process_uses_path(path: Path) -> tuple[bool, str | None]:
    """Windows process details are not portable; any active build blocks cleanup."""
    try:
        result = subprocess.run(
            ["tasklist.exe", "/FO", "CSV", "/NH"],
            capture_output=True,
            text=True,
            check=False,
            timeout=3,
        )
    except (OSError, subprocess.TimeoutExpired):
        return True, f"could not inspect running processes for {path}"
    if result.returncode:
        return True, f"could not inspect running processes for {path}"
    try:
        process_names = {row[0].casefold() for row in csv.reader(io.StringIO(result.stdout)) if row}
    except csv.Error:
        return True, f"could not parse running process list for {path}"
    if process_names.intersection({"cargo.exe", "rustc.exe"}):
        return True, "an active cargo/rustc process prevents cleanup on Windows"
    return False, None


def _entry_fingerprint(entry: dict[str, Any]) -> str:
    encoded = json.dumps(entry, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(encoded).hexdigest()


def _direct_unregistered(roots: list[Path], entries: list[dict[str, Any]]) -> list[Path]:
    registered = [absolute_path(entry["path"]) for entry in entries]
    unknown: list[Path] = []
    for root in roots:
        if _has_link_below_root(root, root):
            continue
        try:
            children = root.iterdir()
            for child in children:
                path = absolute_path(child)
                if not any(path == known or _within(path, known) or _within(known, path) for known in registered):
                    unknown.append(path)
        except (OSError, NotADirectoryError):
            continue
    return unknown


def _candidate_status(
    entry: dict[str, Any],
    *,
    repository_root: Path,
    roots: list[Path],
    entries: list[dict[str, Any]],
    now: dt.datetime,
    finished_days: int,
    report_days: int,
    process_check: Any,
) -> tuple[dict[str, Any] | None, str | None]:
    path = absolute_path(entry["path"])
    if entry["retain"]:
        return None, "retained evidence"
    if entry["status"] == "running":
        return None, "registered as running"
    if entry.get("pid") is not None and _pid_is_live(entry["pid"]):
        return None, f"live registry process {entry['pid']}"
    if entry["status"] not in {"finished", "failed"}:
        return None, "unknown registry state"
    last_success = _parse_timestamp(entry.get("last_success_at"))
    if last_success is None:
        return None, "no successful use recorded"
    retention = report_days if entry.get("kind", "scratch") == "report" else finished_days
    if now - last_success < dt.timedelta(days=retention):
        return None, f"last successful use is newer than the {retention}-day retention period"
    allowed_root = next((root for root in roots if _within(path, root)), None)
    if allowed_root is None:
        canonical_path = path.resolve(strict=False)
        allowed_root = next(
            (root for root in roots if _within(canonical_path, root.resolve(strict=False))),
            None,
        )
    if allowed_root is None:
        return None, "outside a designated scratch root"
    if _is_protected(path, repository_root):
        return None, "protected build output or registry metadata"
    if not path.exists():
        return None, "registered path no longer exists"
    if _has_link_below_root(path, allowed_root):
        return None, "path has a missing, symbolic-link, or reparse-point component"
    try:
        if not _within(path.resolve(strict=True), allowed_root.resolve(strict=True)):
            return None, "resolved path is outside a designated scratch root"
    except OSError:
        return None, "registered path cannot be resolved safely"
    for other in entries:
        if other is entry or other["status"] != "running":
            continue
        if _pid_is_live(other.get("pid")) and (
            absolute_path(other["path"]) == path or _within(absolute_path(other["path"]), path)
        ):
            return None, f"contains active registered path {other['path']}"
    busy, reason = process_check(path)
    if busy:
        return None, reason or "cargo/rustc process may be using this path"
    try:
        size, tree_digest = _tree_snapshot(path)
    except RegistryError as error:
        return None, str(error)
    return {
        "path": str(path),
        "owner": entry["owner"],
        "purpose": entry["purpose"],
        "kind": entry.get("kind", "scratch"),
        "bytes": size,
        "estimatedReclaimedBytes": size,
        "entryFingerprint": _entry_fingerprint(entry),
        "treeFingerprint": tree_digest,
    }, None


def _d01_consequence(repository_root: Path) -> str:
    matches: list[tuple[dt.date, float]] = []
    measurements = repository_root / "docs" / "analysis" / "measurements"
    if measurements.is_dir():
        for path in measurements.glob("*dev*.md"):
            try:
                source = path.read_text(encoding="utf-8")
            except OSError:
                continue
            date_prefix = path.name[:10]
            try:
                recorded = dt.date.fromisoformat(date_prefix)
            except ValueError:
                continue
            for line in source.splitlines():
                if "D01" not in line or "cold" not in line.lower():
                    continue
                values = re.findall(r"\|\s*(\d+(?:\.\d+)?)\s*s\s*\|", line)
                if values:
                    matches.append((recorded, float(values[0])))
                    break
    if matches:
        recorded, seconds = max(matches)
        return f"cold Cargo rebuild; last recorded D01 was {seconds:.3f} s on {recorded.isoformat()}"
    return "cold Cargo rebuild; no D01 duration is recorded"


def preview_cleanup(
    repository_root: Path = ROOT,
    *,
    environment: dict[str, str] | None = None,
    now: dt.datetime | None = None,
    process_check: Any = _process_uses_path,
) -> dict[str, Any]:
    repository_root = absolute_path(repository_root)
    environment = dict(os.environ if environment is None else environment)
    instant = (now or dt.datetime.now(dt.timezone.utc)).astimezone(dt.timezone.utc)
    roots = _candidate_roots(repository_root, environment)
    registry = registry_path(repository_root)
    finished_days, report_days = _retention_days(repository_root)
    with _locked(registry):
        value = _read_registry(registry)
        entries = value["entries"]
        candidates: list[dict[str, Any]] = []
        decisions: list[dict[str, str]] = []
        for entry in entries:
            candidate, reason = _candidate_status(
                entry,
                repository_root=repository_root,
                roots=roots,
                entries=entries,
                now=instant,
                finished_days=finished_days,
                report_days=report_days,
                process_check=process_check,
            )
            if candidate:
                candidates.append(candidate)
            else:
                decisions.append({"path": entry["path"], "reason": reason or "needs a human decision"})
        for path in _direct_unregistered(roots, entries):
            decisions.append({"path": str(path), "reason": "unregistered path; needs a human decision"})
        preview = {
            "formatVersion": FORMAT_VERSION,
            "createdAt": instant.replace(microsecond=0).isoformat().replace("+00:00", "Z"),
            "repository": str(repository_root),
            "roots": [str(root) for root in roots],
            "rebuildConsequence": _d01_consequence(repository_root),
            "candidates": candidates,
            "needsHumanDecision": decisions,
        }
        _atomic_write(preview_path(repository_root), preview)
    return preview


def _append_log(path: Path, item: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8", newline="\n") as stream:
        stream.write(json.dumps(item, sort_keys=True) + "\n")
        stream.flush()
        os.fsync(stream.fileno())


def apply_cleanup(
    repository_root: Path = ROOT,
    *,
    environment: dict[str, str] | None = None,
    now: dt.datetime | None = None,
    process_check: Any = _process_uses_path,
) -> dict[str, Any]:
    repository_root = absolute_path(repository_root)
    environment = dict(os.environ if environment is None else environment)
    instant = (now or dt.datetime.now(dt.timezone.utc)).astimezone(dt.timezone.utc)
    registry = registry_path(repository_root)
    manifest_path = preview_path(repository_root)
    if not manifest_path.is_file():
        raise RegistryError("no cleanup preview exists; run --clean-preview first")
    try:
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise RegistryError(f"could not read cleanup preview {manifest_path}: {error}") from error
    if not isinstance(manifest, dict) or manifest.get("formatVersion") != FORMAT_VERSION:
        raise RegistryError("cleanup preview has an unsupported format")
    selected_paths = manifest.get("candidates")
    if not isinstance(selected_paths, list):
        raise RegistryError("cleanup preview candidates must be a list")
    for selected in selected_paths:
        if (
            not isinstance(selected, dict)
            or not isinstance(selected.get("path"), str)
            or not os.path.isabs(selected["path"])
            or not isinstance(selected.get("bytes"), int)
            or isinstance(selected.get("bytes"), bool)
            or selected["bytes"] < 0
            or not isinstance(selected.get("entryFingerprint"), str)
            or not isinstance(selected.get("treeFingerprint"), str)
        ):
            raise RegistryError("cleanup preview contains an invalid candidate")
    created = _parse_timestamp(manifest.get("createdAt"))
    if created is None or instant - created > PREVIEW_MAX_AGE:
        raise RegistryError("cleanup preview is missing a valid timestamp or is more than 24 hours old")
    if manifest.get("repository") != str(repository_root):
        raise RegistryError("cleanup preview belongs to a different repository")
    roots = _candidate_roots(repository_root, environment)
    if manifest.get("roots") != [str(root) for root in roots]:
        raise RegistryError("designated scratch roots changed after preview; create a new preview")
    finished_days, report_days = _retention_days(repository_root)
    results: list[dict[str, Any]] = []

    def record_result(path: Path, byte_count: int, result: str) -> None:
        record = {"time": _now(), "path": str(path), "bytes": byte_count, "result": result}
        _append_log(repository_root / "target" / ".flektor-scratch.log", record)
        results.append(record)

    with _locked(registry):
        value = _read_registry(registry)
        entries = value["entries"]
        for selected in selected_paths:
            path = absolute_path(selected["path"])
            entry = next((item for item in entries if item["path"] == str(path)), None)
            if entry is None or _entry_fingerprint(entry) != selected.get("entryFingerprint"):
                record_result(path, selected["bytes"], "rejected: registry entry changed")
                continue
            candidate, reason = _candidate_status(
                entry,
                repository_root=repository_root,
                roots=roots,
                entries=entries,
                now=instant,
                finished_days=finished_days,
                report_days=report_days,
                process_check=process_check,
            )
            if candidate is None:
                record_result(path, selected["bytes"], f"rejected: {reason}")
                continue
            if candidate["treeFingerprint"] != selected.get("treeFingerprint"):
                record_result(path, selected["bytes"], "rejected: contents changed after preview")
                continue
            try:
                allowed_root = next((root for root in roots if _within(path, root)), None)
                if allowed_root is None:
                    canonical_path = path.resolve(strict=False)
                    allowed_root = next(
                        (root for root in roots if _within(canonical_path, root.resolve(strict=False))),
                        None,
                    )
                if allowed_root is None or _has_link_below_root(path, allowed_root):
                    raise RegistryError("path gained a link or reparse-point component")
                busy, busy_reason = process_check(path)
                if busy:
                    raise RegistryError(busy_reason or "cargo/rustc process may be using this path")
                size, digest = _tree_snapshot(path)
                if digest != selected.get("treeFingerprint"):
                    raise RegistryError("contents changed immediately before deletion")
                metadata = path.lstat()
                if stat.S_ISDIR(metadata.st_mode):
                    shutil.rmtree(path)
                else:
                    path.unlink()
                if path.exists() or path.is_symlink():
                    raise RegistryError("path still exists after deletion")
                value["entries"].remove(entry)
                result = "deleted"
                byte_count = size
            except (OSError, RegistryError) as error:
                result = f"rejected: {error}"
                byte_count = selected.get("bytes", 0)
            record_result(path, byte_count, result)
        _atomic_write(registry, value)
        manifest["applyResults"] = results
        manifest["appliedAt"] = _now()
        _atomic_write(manifest_path, manifest)
    return {"candidates": manifest.get("candidates", []), "results": results}


def _cli(repository_root: Path = ROOT) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repository", type=Path, default=repository_root, help=argparse.SUPPRESS)
    subparsers = parser.add_subparsers(dest="command", required=True)
    register_parser = subparsers.add_parser("register", help="register an experiment path before writing")
    register_parser.add_argument("path", type=Path)
    register_parser.add_argument("--owner", required=True)
    register_parser.add_argument("--purpose", required=True)
    register_parser.add_argument("--kind", choices=sorted(KINDS), default="scratch")
    register_parser.add_argument("--retain", action="store_true")
    register_parser.add_argument("--checkout", type=Path, default=ROOT)
    finish_parser = subparsers.add_parser("finish", help="finish a registered experiment path")
    finish_parser.add_argument("path", type=Path)
    status = finish_parser.add_mutually_exclusive_group(required=True)
    status.add_argument("--success", action="store_true")
    status.add_argument("--failure", action="store_true")
    retain_parser = subparsers.add_parser("retain", help="retain a registered path as evidence")
    retain_parser.add_argument("path", type=Path)
    retain_parser.add_argument("--yes", action="store_true", required=True)
    release_parser = subparsers.add_parser("release", help="allow a retained path to follow cleanup policy")
    release_parser.add_argument("path", type=Path)
    release_parser.add_argument("--yes", action="store_true", required=True)
    args = parser.parse_args()
    try:
        if args.command == "register":
            register(
                args.path,
                owner=args.owner,
                purpose=args.purpose,
                checkout=args.checkout,
                kind=args.kind,
                retain=args.retain,
                repository_root=args.repository,
            )
        elif args.command == "finish":
            finish(args.path, ok=args.success, repository_root=args.repository)
        elif args.command == "retain":
            set_retain(args.path, retain=True, repository_root=args.repository)
        elif args.command == "release":
            set_retain(args.path, retain=False, repository_root=args.repository)
        return 0
    except (OSError, RegistryError, json.JSONDecodeError) as error:
        print(f"scratch registry error: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(_cli())
