#!/usr/bin/env python3
"""Print a read-only identity for the current source tree and Rust environment."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import stat
import subprocess
import sys
from pathlib import Path
from typing import Sequence


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
CHUNK_SIZE = 1024 * 1024


class EvidenceError(RuntimeError):
    """An input needed to identify the source tree could not be read."""


def run_git(repository: Path, arguments: Sequence[str]) -> bytes:
    try:
        result = subprocess.run(
            ["git", "-C", str(repository), *arguments],
            capture_output=True,
            check=False,
            timeout=30,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        raise EvidenceError(f"git {' '.join(arguments)} failed: {error}") from error
    if result.returncode != 0:
        message = result.stderr.decode("utf-8", errors="replace").strip()
        raise EvidenceError(message or f"git {' '.join(arguments)} exited {result.returncode}")
    return result.stdout


def file_content_digest(path: Path) -> bytes:
    try:
        metadata = path.lstat()
    except OSError as error:
        raise EvidenceError(f"cannot inspect untracked path {path}: {error}") from error
    if stat.S_ISLNK(metadata.st_mode):
        try:
            content = os.fsencode(os.readlink(path))
        except OSError as error:
            raise EvidenceError(f"cannot read untracked symlink {path}: {error}") from error
        return hashlib.sha256(content).hexdigest().encode("ascii")
    if not stat.S_ISREG(metadata.st_mode):
        raise EvidenceError(f"untracked path is not a regular file: {path}")

    digest = hashlib.sha256()
    try:
        with path.open("rb") as source:
            while chunk := source.read(CHUNK_SIZE):
                digest.update(chunk)
    except OSError as error:
        raise EvidenceError(f"cannot hash untracked file {path}: {error}") from error
    return digest.hexdigest().encode("ascii")


def rust_environment(repository: Path) -> tuple[str, str]:
    try:
        result = subprocess.run(
            ["rustc", "-Vv"],
            cwd=repository,
            capture_output=True,
            text=True,
            check=False,
            timeout=15,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        return f"unavailable ({error})", "unavailable"
    if result.returncode != 0:
        message = result.stderr.strip() or f"rustc exited {result.returncode}"
        return f"unavailable ({message})", "unavailable"

    lines = result.stdout.splitlines()
    toolchain = lines[0] if lines else "unavailable"
    host = next(
        (line.partition(":")[2].strip() for line in lines if line.startswith("host:")),
        "unavailable",
    )
    return toolchain, host


def evidence_identity(repository: Path = REPOSITORY_ROOT) -> dict[str, object]:
    repository = repository.resolve(strict=True)
    head = run_git(repository, ["rev-parse", "HEAD"]).decode("ascii").strip()
    if len(head) != 40 or any(character not in "0123456789abcdefABCDEF" for character in head):
        raise EvidenceError("git rev-parse HEAD did not return a 40-character object id")

    diff = run_git(repository, ["diff", "HEAD", "--binary", "--no-ext-diff"])
    changed_paths = run_git(
        repository,
        ["diff", "HEAD", "--name-only", "--no-ext-diff", "-z"],
    ).split(b"\0")
    changed = len({path for path in changed_paths if path})

    untracked_paths = sorted(
        path for path in run_git(
            repository, ["ls-files", "--others", "--exclude-standard", "-z"]
        ).split(b"\0")
        if path
    )
    tree_digest = hashlib.sha256()
    tree_digest.update(head.encode("ascii"))
    tree_digest.update(b"\0")
    tree_digest.update(diff)
    for relative_path in untracked_paths:
        path = repository / Path(os.fsdecode(relative_path))
        tree_digest.update(b"\0")
        tree_digest.update(relative_path)
        tree_digest.update(b"\0")
        tree_digest.update(file_content_digest(path))

    toolchain, host = rust_environment(repository)
    return {
        "formatVersion": 1,
        "head": head,
        "dirty": bool(changed or untracked_paths),
        "tree_digest": f"sha256:{tree_digest.hexdigest()}",
        "toolchain": toolchain,
        "host": host,
        "untracked": len(untracked_paths),
        "changed": changed,
    }


def preflight(repository: Path = REPOSITORY_ROOT) -> dict[str, object]:
    """Report output locations and disk headroom without modifying the checkout."""
    repository = repository.resolve(strict=True)
    identity = evidence_identity(repository)
    branch = run_git(repository, ["branch", "--show-current"]).decode("utf-8").strip() or None
    raw_worktrees = run_git(repository, ["worktree", "list", "--porcelain", "-z"])
    worktrees = [os.fsdecode(field[len(b"worktree "):]) for field in raw_worktrees.split(b"\0")
                 if field.startswith(b"worktree ")]
    warnings = [
        "Rust documentation snippets use the checkout target even when CARGO_TARGET_DIR differs.",
        "Other processes, Cargo configuration and generated outputs require separate inspection.",
    ]
    target = None
    try:
        result = subprocess.run(
            ["cargo", "metadata", "--no-deps", "--locked", "--offline", "--format-version", "1"],
            cwd=repository, capture_output=True, text=True, check=False, timeout=30,
        )
        if result.returncode == 0:
            value = json.loads(result.stdout).get("target_directory")
            if isinstance(value, str) and Path(value).is_absolute():
                target = Path(value).resolve(strict=False)
    except (OSError, subprocess.TimeoutExpired, ValueError, AttributeError):
        pass
    if target is None:
        warnings.append("Cargo target could not be resolved; do not assume build isolation.")

    def free_bytes(path: Path) -> int | None:
        while not path.exists() and path != path.parent:
            path = path.parent
        try:
            return shutil.disk_usage(path).free
        except OSError:
            return None

    timing = os.environ.get("FLEKTOR_TIMINGS_FILE", "target/timings.json")
    timing_path = (repository / timing).resolve(strict=False) if timing else None
    if timing_path == (repository / "target/timings.json").resolve(strict=False):
        warnings.append("Default timing output is shared by concurrent runs in this checkout.")
    return {
        "identity": identity,
        "root": str(repository),
        "branch": branch,
        "cargoTarget": str(target) if target is not None else None,
        "rustDocsTarget": str((repository / "target").resolve(strict=False)),
        "timingsFile": str(timing_path) if timing_path is not None else None,
        "repositoryFreeBytes": free_bytes(repository),
        "targetFreeBytes": free_bytes(target) if target is not None else None,
        "worktrees": worktrees,
        "warnings": warnings,
    }


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--repository", help=argparse.SUPPRESS)
    parser.add_argument("--preflight", action="store_true", help="report build paths and disk headroom")
    return parser


def main() -> int:
    arguments = build_parser().parse_args()
    repository = Path(arguments.repository) if arguments.repository else REPOSITORY_ROOT
    try:
        identity = preflight(repository) if arguments.preflight else evidence_identity(repository)
    except (EvidenceError, OSError, UnicodeError) as error:
        print(f"evidence identity error: {error}", file=sys.stderr)
        return 1
    print(json.dumps(identity, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
