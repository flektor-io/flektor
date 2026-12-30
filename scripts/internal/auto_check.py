#!/usr/bin/env python3
"""Select the local checks of a branch, run them and record what they proved."""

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
from dataclasses import dataclass
from pathlib import Path
from typing import Iterable, Optional, Sequence

from ci_affected import CargoGraph, SourceShareDiscoveryError, normalize_path
from evidence_id import EvidenceError, evidence_identity
from plan_change import ChangePlanner, ChangeRule, PlanError, load_change_classes, worktree_paths


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
RECEIPT = Path("target/evidence/auto.json")
DEFAULT_BASE = "refs/remotes/origin/main"
GLOBAL_DOCUMENT_PREFIXES = ("scripts/", ".github/", "contracts/")
DEPENDENCY_FILES = {"Cargo.toml", "Cargo.lock", "package.json", "bun.lock", "deny.toml"}
CLASS_SUITES = {
    "contract": ("contracts", "proto-breaking", "generated"),
    "global-manifest": ("dependencies", "msrv"),
}
SUITE_ORDER = (
    "docs", "stable", "affected", "scripts", "api", "semver", "sdk-features", "published-sdk",
    "contracts", "proto-breaking", "conformance", "generated", "dependencies", "msrv",
    "security-static",
)
TEST_SUITES = {"stable", "affected", "scripts", "conformance", "msrv"}
TEST_COUNTS = (
    re.compile(r"^test result: \w+\. (\d+) passed; (\d+) failed"),
    re.compile(r"^Ran (\d+) tests? in "),
    re.compile(r"^\s*(\d+) (?:pass|fail)$"),
)


class Blocked(RuntimeError):
    """The scope of the change cannot be established."""


@dataclass(frozen=True)
class Command:
    argv: tuple[str, ...]
    directory: str = "."
    runs_tests: bool = False

    @property
    def label(self) -> str:
        text = " ".join(self.argv)
        return text if self.directory == "." else f"cd {self.directory} && {text}"


def suite(name: str, *arguments: str) -> Command:
    return Command(("./scripts/check.sh", name, *arguments), runs_tests=name in TEST_SUITES)


@dataclass(frozen=True)
class Selection:
    commands: tuple[Command, ...]
    records: tuple[dict, ...]
    reason: str


def is_document(path: str) -> bool:
    return path.endswith(".md") and not path.startswith(GLOBAL_DOCUMENT_PREFIXES)


def select(
    paths: Iterable[str], graph: Optional[CargoGraph], rules: tuple[ChangeRule, ...]
) -> Selection:
    """Take the union of the checks of every changed path. Uncertain scope selects the full suite."""
    paths = tuple(sorted({normalize_path(path) for path in paths}))
    if not paths:
        return Selection((), (), "no changes")
    plan = ChangePlanner(graph, rules).build(paths, revision={}, selection_mode="paths")
    records = tuple(plan["paths"])
    documents = any(is_document(path) for path in paths)
    code = tuple(path for path in paths if not is_document(path))
    if not code:
        return Selection((suite("docs"),), records, "documentation only")

    suites = set()
    commands = []
    typescript = [path for path in code if path.startswith("sdk/typescript/")]
    full = plan["full_suite"]
    packages = plan["packages"]
    reason = plan["reason"] or "affected packages and their reverse dependencies"
    if full:
        suites.add("stable")
    elif packages:
        commands.append(suite("affected", *(("--docs",) if documents else ()), *packages))
    if documents and not full and not packages:
        suites.add("docs")

    for tier in ("tier2_change", "tier3_integration_ci"):
        for entry in plan["tiers"][tier]:
            match = re.fullmatch(r"\./scripts/check\.sh ([a-z-]+)", entry)
            if match and match.group(1) != "docs":
                suites.add(match.group(1))
    for record in records:
        path = record["path"]
        if is_document(path):
            continue
        suites.update(CLASS_SUITES.get(record["class"], ()))
        if path.startswith(("scripts/", ".github/")):
            suites.add("scripts")
        if path.startswith(".github/"):
            suites.add("security-static")
        if Path(path).name in DEPENDENCY_FILES:
            suites.add("dependencies")

    commands += [suite(name, "--policy-only") if name == "scripts" and not full else suite(name)
                 for name in suites]
    commands.sort(key=lambda command: SUITE_ORDER.index(command.argv[1]))
    if typescript:
        commands.append(Command(("bun", "install", "--frozen-lockfile"), "sdk/typescript"))
        commands.append(Command(("bun", "run", "check"), "sdk/typescript", runs_tests=True))
    return Selection(tuple(commands), records, reason)


def git(root: Path, *arguments: str, env: Optional[dict] = None) -> str:
    result = subprocess.run(
        ["git", "-C", str(root), *arguments], capture_output=True, text=True, env=env, check=False)
    if result.returncode != 0:
        raise Blocked(f"git {arguments[0]} failed: {result.stderr.strip()}")
    return result.stdout.strip("\n")


def merge_base(root: Path, base: str) -> str:
    try:
        return git(root, "merge-base", base, "HEAD")
    except Blocked as error:
        raise Blocked(f"the base {base} is unavailable. Fetch it or pass --base") from error


def changed_paths(root: Path, base_sha: str) -> tuple[str, ...]:
    committed = git(root, "diff", "--name-only", "--no-renames", "-z", base_sha, "HEAD").split("\0")
    return tuple(sorted({path for path in committed if path} | set(worktree_paths(root))))


def content_tree(root: Path) -> str:
    """Identify the files as they are, so a commit of exactly them keeps the same identity."""
    with tempfile.TemporaryDirectory() as directory:
        env = dict(os.environ, GIT_INDEX_FILE=str(Path(directory) / "index"))
        git(root, "read-tree", "HEAD", env=env)
        git(root, "add", "-A", env=env)
        return git(root, "write-tree", env=env)


def run_command(root: Path, command: Command) -> tuple[str, int]:
    argv = list(command.argv)
    if argv[0] == "./scripts/check.sh":
        argv.insert(0, os.environ.get("FLEKTOR_CONTRIBUTE_BASH", "bash"))
    tests = 0
    try:
        process = subprocess.Popen(
            argv, cwd=root / command.directory, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, errors="replace")
    except OSError as error:
        print(f"could not start {command.label}: {error}", file=sys.stderr)
        return "blocked", 0
    with process:
        for line in process.stdout:
            sys.stdout.write(line)
            for pattern in TEST_COUNTS:
                if match := pattern.match(line):
                    tests += sum(int(value) for value in match.groups())
    if process.returncode != 0:
        return "failed", tests
    if command.runs_tests and tests == 0:
        return "passed, but no tests ran", 0
    return "passed", tests


def validation_environment() -> str:
    """Identify a local validation environment without recording environment values."""
    volatile = {"_", "SHLVL", "FLEKTOR_TIMINGS_FILE"}
    environment = sorted((key, value) for key, value in os.environ.items() if key not in volatile)
    tools = []
    for name in ("bash", "python3", "cargo", "rustc", "rustup", "bun", "node", "protoc", "docker",
                 "buf", "cargo-public-api", "cargo-semver-checks", "cargo-deny", "actionlint",
                 "gitleaks", "zizmor"):
        if executable := shutil.which(name):
            path = Path(executable).resolve()
            stat = path.stat()
            tools.append((name, str(path), stat.st_size, stat.st_mtime_ns))
    payload = json.dumps([environment, tools], ensure_ascii=True)
    return hashlib.sha256(payload.encode("ascii")).hexdigest()


def stale_reason(root: Path, receipt: dict, base: str) -> Optional[str]:
    if content_tree(root) != receipt["content_tree"]:
        return "the files changed after the checks ran"
    if merge_base(root, base) != receipt["base"]:
        return "the merge base changed after the checks ran"
    head = git(root, "rev-parse", "HEAD")
    if head != receipt["head"] and git(root, "rev-list", "--parents", "-n", "1", "HEAD").split()[1:] != [
        receipt["head"]
    ]:
        return "the revision changed after the checks ran"
    return None


def summary(receipt: dict) -> str:
    lines = [
        "## Validation evidence",
        "",
        f"- Head: `{receipt['head']}`",
        f"- Base: `{receipt['base']}`",
        f"- Tree digest: `{receipt['tree_digest']}`",
        f"- Selection: {receipt['reason']}",
    ]
    if receipt.get("stale"):
        lines.append(f"- **Stale, not evidence**: {receipt['stale']}")
    lines += ["", "| Path | Owner | Compiled into |", "| --- | --- | --- |"]
    lines += [
        f"| `{record['path']}` | {record['owner'] or '-'} | "
        f"{', '.join(record['compiling_owners']) or '-'} |"
        for record in receipt["paths"]
    ]
    lines += ["", "| Command | Outcome | Tests |", "| --- | --- | --- |"]
    lines += [
        f"| `{item['command']}` | {item['outcome']} | {item['tests'] if item['runs_tests'] else '-'} |"
        for item in receipt["commands"]
    ]
    lines += ["", "CI for the pushed SHA is pending. A pending, skipped or stale check is not a pass."]
    return "\n".join(lines) + "\n"


def publish(text: str) -> None:
    print(text)
    target = os.environ.get("GITHUB_STEP_SUMMARY")
    if target:
        with open(target, "a", encoding="utf-8") as output:
            output.write(text)


def load_graph(root: Path) -> Optional[CargoGraph]:
    try:
        return CargoGraph.from_workspace(root)
    except (SourceShareDiscoveryError, OSError, RuntimeError, ValueError) as error:
        print(f"Cargo graph unavailable: {error}", file=sys.stderr)
        return None


def run(root: Path, base: str, plan_only: bool, graph: Optional[CargoGraph] = None,
        *, reuse: bool = False) -> int:
    base_sha = merge_base(root, base)
    paths = changed_paths(root, base_sha)
    if graph is None and any(not is_document(path) for path in paths):
        graph = load_graph(root)
    selection = select(paths, graph, load_change_classes(REPOSITORY_ROOT))
    if not selection.commands:
        print("No changes to check.")
        return 0
    identity = evidence_identity(root)
    receipt = {
        "formatVersion": 2,
        "base": base_sha,
        "head": identity["head"],
        "tree_digest": identity["tree_digest"],
        "content_tree": content_tree(root),
        "reason": selection.reason,
        "paths": list(selection.records),
        "commands": [
            {"command": command.label, "outcome": "pending", "tests": 0,
             "runs_tests": command.runs_tests}
            for command in selection.commands
        ],
    }
    if plan_only:
        publish(summary(receipt))
        return 0
    path = root / RECEIPT
    receipt["environment"] = validation_environment()
    receipt["toolchain"] = identity["toolchain"]
    if reuse and path.is_file():
        try:
            previous = json.loads(path.read_text(encoding="utf-8"))
            same_inputs = all(previous[key] == receipt[key] for key in
                              ("formatVersion", "base", "head", "content_tree", "environment", "toolchain"))
            matching_commands = [
                (item["command"], item["runs_tests"]) for item in previous["commands"]
            ] == [(item["command"], item["runs_tests"]) for item in receipt["commands"]]
            passed = all(item["outcome"] == "passed" and
                         (not item["runs_tests"] or item["tests"] > 0)
                         for item in previous["commands"])
            if same_inputs and matching_commands and passed and not previous["stale"]:
                print("Reusing successful validation of this tree and environment.")
                publish(summary(previous))
                return 0
        except (OSError, ValueError, KeyError, TypeError):
            pass
    path.unlink(missing_ok=True)
    for command, item in zip(selection.commands, receipt["commands"]):
        print(f"==> {command.label}", flush=True)
        item["outcome"], item["tests"] = run_command(root, command)
    receipt["stale"] = stale_reason(root, receipt, base)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(receipt, indent=2) + "\n", encoding="utf-8")
    publish(summary(receipt))
    passed = all(item["outcome"].startswith("passed") for item in receipt["commands"])
    return 0 if passed and not receipt["stale"] else 1


def show(root: Path, base: str) -> int:
    try:
        receipt = json.loads((root / RECEIPT).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        print("No receipt. Run ./scripts/check.sh auto.", file=sys.stderr)
        return 1
    receipt["stale"] = receipt.get("stale") or stale_reason(root, receipt, base)
    publish(summary(receipt))
    return 1 if receipt["stale"] else 0


def main(arguments: Optional[Sequence[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="check.sh auto", description=__doc__)
    parser.add_argument("--base", default=DEFAULT_BASE, help="branch or commit to compare with")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--plan", action="store_true", help="show the selection without running it")
    mode.add_argument("--reuse", action="store_true", help="reuse matching successful local validation")
    mode.add_argument("--show", action="store_true", help="show the last receipt and if it is stale")
    parser.add_argument("--root", type=Path, default=REPOSITORY_ROOT, help=argparse.SUPPRESS)
    args = parser.parse_args(arguments)
    try:
        if args.show:
            return show(args.root, args.base)
        return run(args.root, args.base, args.plan, reuse=args.reuse)
    except (Blocked, PlanError, EvidenceError) as error:
        print(f"blocked: {error}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
