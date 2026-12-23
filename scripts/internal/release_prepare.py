#!/usr/bin/env python3
"""Report whether this checkout and this computer are ready to start a release.

The command runs read-only checks. It creates no tag, uploads nothing, and reads no credential.
"""

from __future__ import annotations

import argparse
import json
import re
import shutil
import subprocess
import sys
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Callable

ROOT = Path(__file__).resolve().parents[2]
MINIMUM_FREE_GIB = 20
TOOLS = ("git", "openssl", "docker", "gh", "node", "npm", "protoc", "zstd")
Run = Callable[[list[str]], "subprocess.CompletedProcess[str]"]


@dataclass(frozen=True)
class Check:
    name: str
    passed: bool
    detail: str
    seconds: float = 0.0


def gates(tag: str) -> dict[str, list[str]]:
    """Return the read-only checks of the manual runbook that need no build output."""
    scripts = {
        "version": ["release_version.py", "--check", "--tag", tag, "--first-release"],
        "scope": ["check_first_release_scope.py"],
        "Rust API baseline": ["compatibility_baseline.py", "--for-release-tag", tag],
        "protobuf baseline": ["compatibility_baseline.py", "--surface", "protobuf", "--for-release-tag", tag],
        "changelog": ["changelog.py", "--check", "--tag", tag],
        "signing trust bundle": ["publish_plugin_packages.py", "--check", "--for-release"],
    }
    return {name: [sys.executable, f"scripts/internal/{script}", *rest] for name, (script, *rest) in scripts.items()}


def run_in(root: Path) -> Run:
    def run(command: list[str]) -> subprocess.CompletedProcess[str]:
        # A Windows shim such as npm.cmd needs its resolved path.
        program = shutil.which(command[0]) or command[0]
        try:
            return subprocess.run(
                [program, *command[1:]], cwd=root, check=False, capture_output=True, text=True, errors="replace"
            )
        except OSError as error:
            return subprocess.CompletedProcess(command, 127, "", type(error).__name__)

    return run


def pinned_versions(root: Path) -> dict[str, str]:
    channel = re.search(r'^channel\s*=\s*"([^"]+)"', (root / "rust-toolchain.toml").read_text(encoding="utf-8"), re.M)
    package = json.loads((root / "sdk/typescript/package.json").read_text(encoding="utf-8"))
    return {"rustc": channel.group(1) if channel else "", "bun": package["packageManager"].removeprefix("bun@")}


def inspect(root: Path, tag: str, run: Run, find: Callable[[str], str | None], free_bytes: int) -> list[Check]:
    checks = []
    status = run(["git", "status", "--porcelain"])
    clean = status.returncode == 0 and not status.stdout.strip()
    checks.append(Check("clean source", clean, "" if clean else "commit or remove the changes first"))
    free = free_bytes / 2**30
    checks.append(Check("free disk space", free >= MINIMUM_FREE_GIB, f"{free:.0f} GiB, needs {MINIMUM_FREE_GIB}"))
    for tool, expected in pinned_versions(root).items():
        found = re.search(r"\d+\.\d+\.\d+", run([tool, "--version"]).stdout)
        actual = found.group(0) if found else "not found"
        checks.append(Check(tool, actual == expected, f"{actual}, needs {expected}"))
    checks.extend(Check(tool, find(tool) is not None, "" if find(tool) else "not found") for tool in TOOLS)
    for name, command in gates(tag).items():
        start = time.monotonic()
        result = run(command)
        lines = [line.strip() for line in (result.stderr or result.stdout).splitlines() if line.strip()]
        detail = "" if result.returncode == 0 else (lines[-1] if lines else f"exit status {result.returncode}")
        checks.append(Check(name, result.returncode == 0, detail, round(time.monotonic() - start, 1)))
    return checks


def targets(root: Path) -> list[str]:
    support = json.loads((root / "sdk/metadata/inventory/native-host-support.json").read_text(encoding="utf-8"))
    return [target["triple"] for target in support["targets"] if target.get("release", True)]


def render(checks: list[Check], triples: list[str], tag: str) -> str:
    lines = [f"{'ok' if check.passed else 'FAILED':<8}{check.name}{': ' + check.detail if check.detail else ''}" for check in checks]
    failed = sum(not check.passed for check in checks)
    lines.append(f"{len(triples)} targets to build: {', '.join(triples)}")
    lines.append(
        f"{failed} of {len(checks)} checks failed; correct them and run this command again"
        if failed
        else f"ready; next run ./scripts/check.sh, then create {tag} as section 1 of the manual runbook says"
    )
    return "\n".join(lines)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tag", required=True)
    parser.add_argument("--json", action="store_true", help="print a machine-readable summary")
    arguments = parser.parse_args()
    checks = inspect(ROOT, arguments.tag, run_in(ROOT), shutil.which, shutil.disk_usage(ROOT).free)
    ready = all(check.passed for check in checks)
    if arguments.json:
        summary = {"tag": arguments.tag, "ready": ready, "targets": targets(ROOT), "checks": [asdict(c) for c in checks]}
        print(json.dumps(summary, indent=2))
    else:
        print(render(checks, targets(ROOT), arguments.tag))
    return 0 if ready else 1


if __name__ == "__main__":
    raise SystemExit(main())
