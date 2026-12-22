#!/usr/bin/env python3
"""Explain the validation plan for the current worktree or a selected path set."""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from contextlib import redirect_stderr
from dataclasses import dataclass
from io import StringIO
from pathlib import Path
from string import Formatter
from typing import Any, Callable, Iterable

from ci_affected import AffectedSelection, CargoGraph, ROOT, SourceShareDiscoveryError
from ci_affected import normalize_path, read_changed_paths
from evidence_id import evidence_identity


CLASS_CONFIG = Path("scripts/config/change-classes.json")


class PlanError(RuntimeError):
    """Raised when the selected paths cannot be read safely."""


@dataclass(frozen=True)
class ChangeRule:
    name: str
    prefixes: tuple[str, ...]
    full_suite: bool
    sensitive: tuple[str, ...]
    commands: dict[str, tuple[str, ...]]
    conditional_commands: tuple[dict[str, Any], ...]
    shadowed_by: tuple[dict[str, str], ...]


DEFAULT_RULE = ChangeRule(
    name="implementation",
    prefixes=("",),
    full_suite=False,
    sensitive=(),
    commands={"tier1": (), "tier2": (), "tier3": ()},
    conditional_commands=(),
    shadowed_by=(),
)


def load_change_classes(repository: Path = ROOT) -> tuple[ChangeRule, ...]:
    path = repository / CLASS_CONFIG
    try:
        document = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as error:
        raise PlanError(f"cannot read change classes: {error}") from error
    if not isinstance(document, dict) or document.get("formatVersion") != 1:
        raise PlanError("change classes must use formatVersion 1")
    raw_rules = document.get("rules")
    if not isinstance(raw_rules, list) or not raw_rules:
        raise PlanError("change classes must contain an ordered rules list")

    rules: list[ChangeRule] = []
    for raw in raw_rules:
        if not isinstance(raw, dict):
            raise PlanError("each change class rule must be an object")
        name = raw.get("class")
        prefixes = raw.get("prefixes")
        if not isinstance(name, str) or not name or not isinstance(prefixes, list):
            raise PlanError("each change class needs a name and prefixes list")
        if not prefixes:
            raise PlanError(f"change class {name} must have at least one prefix")
        if any(not isinstance(prefix, str) for prefix in prefixes):
            raise PlanError(f"change class {name} has a non-string prefix")
        if any(
            "\\" in prefix
            or prefix.startswith("/")
            or "//" in prefix
            or ".." in prefix.split("/")
            for prefix in prefixes
        ):
            raise PlanError(f"change class {name} prefixes must be repository-relative POSIX paths")
        if "fullSuite" in raw and not isinstance(raw["fullSuite"], bool):
            raise PlanError(f"change class {name} fullSuite must be a boolean")
        raw_commands = raw.get("commands", {})
        if not isinstance(raw_commands, dict):
            raise PlanError(f"change class {name} commands must be an object")
        if any(tier not in {"tier1", "tier2", "tier3"} for tier in raw_commands):
            raise PlanError(f"change class {name} has an unsupported command tier")
        commands: dict[str, tuple[str, ...]] = {}
        for tier in ("tier1", "tier2", "tier3"):
            values = raw_commands.get(tier, [])
            if not isinstance(values, list) or any(not isinstance(value, str) for value in values):
                raise PlanError(f"change class {name} {tier} commands must be strings")
            for value in values:
                try:
                    fields = {field for _, field, _, _ in Formatter().parse(value) if field}
                except ValueError as error:
                    raise PlanError(f"change class {name} has an invalid command template: {error}") from error
                if not fields <= {"owner", "test_owner", "packages", "connector", "provider", "typescript_package"}:
                    raise PlanError(f"change class {name} command has an unknown template field")
            commands[tier] = tuple(values)
        conditional = raw.get("conditionalCommands", [])
        shadowed = raw.get("shadowedBy", [])
        sensitive = raw.get("sensitive", [])
        if not isinstance(conditional, list) or any(not isinstance(item, dict) for item in conditional):
            raise PlanError(f"change class {name} conditionalCommands must be objects")
        if not isinstance(shadowed, list) or any(not isinstance(item, dict) for item in shadowed):
            raise PlanError(f"change class {name} shadowedBy must be objects")
        if not isinstance(sensitive, list) or any(not isinstance(item, str) for item in sensitive):
            raise PlanError(f"change class {name} sensitive values must be strings")
        for item in conditional:
            if (
                item.get("tier") not in {"tier2", "tier3"}
                or not isinstance(item.get("command"), str)
                or not item["command"]
                or any(
                    not isinstance(item.get(key, []), list)
                    or any(not isinstance(value, str) for value in item.get(key, []))
                    for key in ("whenPackages", "pathNames")
                )
                or ("requirement" in item and not isinstance(item["requirement"], str))
            ):
                raise PlanError(f"change class {name} has an invalid conditional command")
        for item in shadowed:
            if any(not isinstance(item.get(key), str) or not item[key].strip() for key in ("class", "prefix", "reason")):
                raise PlanError(f"change class {name} has an invalid shadowing explanation")
        rules.append(
            ChangeRule(
                name=name,
                prefixes=tuple(prefixes),
                full_suite=raw.get("fullSuite") is True,
                sensitive=tuple(sensitive),
                commands=commands,
                conditional_commands=tuple(conditional),
                shadowed_by=tuple(
                    {
                        str(key): str(value)
                        for key, value in item.items()
                        if isinstance(key, str) and isinstance(value, str)
                    }
                    for item in shadowed
                ),
            )
        )
    if rules[-1].name != "implementation" or rules[-1].prefixes != ("",):
        raise PlanError("the final change class must be the empty-prefix implementation default")
    if len({rule.name for rule in rules}) != len(rules):
        raise PlanError("change class names must be unique")
    return tuple(rules)


def _matches_prefix(path: str, prefix: str) -> bool:
    if prefix == "":
        return True
    if prefix == "*.md":
        return "/" not in path and path.endswith(".md")
    if prefix.endswith("/"):
        return path.startswith(prefix)
    return path == prefix


def matching_rule(path: str, rules: tuple[ChangeRule, ...]) -> ChangeRule:
    normalized = normalize_path(path)
    return next(
        rule for rule in rules if any(_matches_prefix(normalized, prefix) for prefix in rule.prefixes)
    )


def parse_porcelain_v1(output: bytes) -> tuple[str, ...]:
    """Return both sides of renamed/copied entries from `git status -z` output."""
    fields = output.split(b"\0")
    paths: list[str] = []
    index = 0
    while index < len(fields) and fields[index]:
        entry = fields[index]
        if len(entry) < 4 or entry[2:3] != b" ":
            raise PlanError("git status returned malformed porcelain v1 data")
        status = entry[:2]
        path = entry[3:]
        paths.append(normalize_path(os.fsdecode(path)))
        index += 1
        if b"R" in status or b"C" in status:
            if index >= len(fields) or not fields[index]:
                raise PlanError("git status omitted the origin path for a rename or copy")
            paths.append(normalize_path(os.fsdecode(fields[index])))
            index += 1
    return tuple(sorted(set(path for path in paths if path)))


def git_status_output(repository: Path) -> bytes:
    try:
        result = subprocess.run(
            ["git", "-C", str(repository), "status", "--porcelain=v1", "-z", "--untracked-files=all"],
            capture_output=True,
            check=False,
            timeout=30,
        )
    except (OSError, subprocess.TimeoutExpired) as error:
        raise PlanError(f"git status failed: {error}") from error
    if result.returncode != 0:
        message = result.stderr.decode("utf-8", errors="replace").strip()
        raise PlanError(message or f"git status exited {result.returncode}")
    return result.stdout


def worktree_paths(
    repository: Path = ROOT,
    status_provider: Callable[[Path], bytes] = git_status_output,
) -> tuple[str, ...]:
    return parse_porcelain_v1(status_provider(repository))


def _path_reason(
    path: str,
    owner: str | None,
    compiling_owners: tuple[str, ...],
    rule: ChangeRule,
) -> str:
    included = tuple(name for name in compiling_owners if name != owner)
    if included:
        return (
            f"{path} is owned by {owner} and compiled into {', '.join(included)} through #[path]; "
            f"run focused tests with {', '.join(included)}."
        )
    if owner is not None:
        return f"{path} maps to {owner}; use its first-feedback and focused-test commands."
    if rule.name == "docs":
        return "Documentation changes use the language and link checks."
    if rule.name == "typescript":
        return "TypeScript changes use the touched package's typecheck and test scripts."
    if rule.full_suite:
        return f"The {rule.name} class requires the full repository suite."
    return f"The {rule.name} class applies its listed validation lanes."


def _typescript_package(path: str) -> str:
    parts = path.split("/")
    if len(parts) >= 4 and parts[:3] == ["sdk", "typescript", "packages"]:
        return f"sdk/typescript/packages/{parts[3]}"
    return "sdk/typescript"


def _connector_names(path: str, graph: CargoGraph) -> tuple[str, str]:
    parts = path.split("/")
    if len(parts) < 2:
        return "", ""
    base = f"flektor-connector-{parts[1]}"
    provider = f"{base}-provider"
    if base in graph.ids_by_name and provider in graph.ids_by_name:
        return base, provider
    return base, ""


def _render_class_command(
    command: str,
    *,
    path: str,
    owner: str | None,
    test_owner: str | None,
    packages: tuple[str, ...],
    graph: CargoGraph,
) -> str:
    connector, provider = _connector_names(path, graph)
    values = {
        "owner": owner or "",
        "test_owner": test_owner or owner or "",
        "packages": " ".join(packages),
        "connector": connector,
        "provider": provider,
        "typescript_package": _typescript_package(path),
    }
    try:
        fields = {field for _, field, _, _ in Formatter().parse(command) if field}
        missing = sorted(field for field in fields if not values.get(field))
        if missing:
            raise PlanError(f"cannot render command for {path}: missing {', '.join(missing)}")
        return command.format_map(values)
    except (KeyError, ValueError) as error:
        raise PlanError(f"invalid command template {command!r}: {error}") from error


class ChangePlanner:
    def __init__(
        self,
        graph: CargoGraph | None,
        rules: tuple[ChangeRule, ...],
    ) -> None:
        self.graph = graph
        self.rules = rules

    def build(
        self,
        paths: Iterable[str],
        *,
        revision: dict[str, object],
        selection_mode: str = "worktree",
        selection_base: str | None = None,
        selection_head: str | None = None,
        input_error: str | None = None,
    ) -> dict[str, Any]:
        normalized = tuple(sorted({normalize_path(path) for path in paths if normalize_path(path)}))
        revision_record = dict(revision)
        revision_record["selection"] = {
            "mode": selection_mode,
            "base": selection_base,
            "head": selection_head,
        }
        if not normalized and not input_error:
            return {
                "formatVersion": 1,
                "revision": revision_record,
                "paths": [],
                "packages": [],
                "tiers": {"tier1_edit": [], "tier2_change": [], "tier3_integration_ci": [], "tier4_full_release": []},
                "warnings": [],
                "full_suite": False,
                "reason": "no changes",
            }

        records: list[dict[str, Any]] = []
        path_rules: list[tuple[str, ChangeRule, str | None, tuple[str, ...]]] = []
        for path in normalized:
            rule = matching_rule(path, self.rules or (DEFAULT_RULE,))
            owner_id = None if self.graph is None else self.graph.package_for_path(path)
            owner = None if owner_id is None else self.graph.names_by_id[owner_id]
            compiler_names: tuple[str, ...] = ()
            if self.graph is not None:
                compiler_ids = {owner_id} if owner_id is not None else set()
                compiler_ids.update(
                    share.includer_id
                    for share in self.graph.source_shares
                    if share.contains(path)
                )
                compiler_names = self.graph.package_names(compiler_ids)
            reason = _path_reason(path, owner, compiler_names, rule)
            records.append(
                {
                    "path": path,
                    "owner": owner,
                    "compiling_owners": list(compiler_names),
                    "class": rule.name,
                    "sensitive": list(rule.sensitive),
                    "reason": reason,
                }
            )
            path_rules.append((path, rule, owner, compiler_names))

        selection = None
        if self.graph is not None and not input_error:
            selection = AffectedSelection.from_paths(normalized, self.graph)
        else:
            full_reason = input_error or "Cargo graph unavailable; selecting the full suite"
            packages = (
                self.graph.package_names(self.graph.names_by_id)
                if self.graph is not None and input_error
                else ()
            )
        if selection is not None:
            packages = selection.packages
            full_reason = selection.reason

        forced_rules = [(path, rule) for path, rule, _, _ in path_rules if rule.full_suite]
        if input_error:
            full_reason = input_error
        elif forced_rules and not (selection is not None and selection.full_suite):
            path, rule = forced_rules[0]
            full_reason = f"{rule.name} class requires the full suite: {path}"
        full_suite = (
            self.graph is None
            or bool(input_error)
            or bool(selection and selection.full_suite)
            or bool(forced_rules)
        )
        if forced_rules and self.graph is not None:
            packages = self.graph.package_names(self.graph.names_by_id)

        warnings = ["This plan is advisory and never executes validation commands."]
        if full_suite:
            warnings.append(f"FULL SUITE REQUIRED: {full_reason or 'the selection failed closed'}.")
        if input_error:
            warnings.append(input_error)

        tier1: list[str] = []
        tier2: list[str] = []
        tier3 = [
            "CI: rust-quality for the exact head SHA of a pull request to main",
            "CI: contracts, security, sdk-quality, commit-lint and dco when their path filters match",
        ]
        tier4 = [
            "./scripts/check.sh",
            "./scripts/check.sh api",
            "./scripts/check.sh semver",
            "./scripts/check.sh contracts",
            "./scripts/check.sh dependencies",
            "./scripts/check.sh msrv",
            "./scripts/check.sh generated",
            "./scripts/check.sh proto-breaking",
        ]

        test_owners = sorted(
            {
                name
                for record in records
                for name in record["compiling_owners"]
            }
        )
        for name in sorted({name for record in records for name in record["compiling_owners"]}):
            if self.graph is not None and self.graph.has_library(name):
                tier1.append(f"./scripts/check.sh fast {name}")
            else:
                tier1.append(f"cargo check -p {name} --locked")
        if test_owners:
            tier2.extend(
                f"cargo test -p {name} {'--lib ' if self.graph and self.graph.has_library(name) else ''}--locked <filter>"
                for name in test_owners
            )
        if not full_suite and packages:
            suffix = " --docs" if selection is not None and selection.docs_changed else ""
            tier2.append(f"./scripts/check.sh affected{suffix} {' '.join(packages)}")
        if not full_suite and selection is not None and selection.docs_changed:
            tier2.append("./scripts/check.sh docs")

        seen_conditional: set[tuple[str, str]] = set()
        for path, rule, owner, compiler_names in path_rules:
            test_owner = next(iter(compiler_names), owner)
            for tier in ("tier1", "tier2", "tier3"):
                for command in rule.commands.get(tier, ()):
                    if self.graph is None and "{" in command:
                        warnings.append(f"Cannot resolve command template without Cargo metadata: {command}")
                        continue
                    try:
                        rendered = _render_class_command(
                            command,
                            path=path,
                            owner=owner,
                            test_owner=test_owner,
                            packages=packages,
                            graph=self.graph,
                        ) if self.graph is not None else command
                    except PlanError as error:
                        warnings.append(str(error))
                        continue
                    target = {"tier1": tier1, "tier2": tier2, "tier3": tier3}[tier]
                    target.append(rendered)
            for conditional in rule.conditional_commands:
                tier = conditional.get("tier")
                if tier not in {"tier2", "tier3"}:
                    continue
                when_packages = conditional.get("whenPackages", [])
                path_names = conditional.get("pathNames", [])
                package_matches = isinstance(when_packages, list) and bool(set(packages) & set(when_packages))
                path_matches = isinstance(path_names, list) and Path(path).name in path_names
                if not (package_matches or path_matches):
                    continue
                command = str(conditional.get("command", ""))
                if self.graph is None and "{" in command:
                    warnings.append(f"Cannot resolve command template without Cargo metadata: {command}")
                    continue
                try:
                    rendered = _render_class_command(
                        command,
                        path=path,
                        owner=owner,
                        test_owner=test_owner,
                        packages=packages,
                        graph=self.graph,
                    ) if self.graph is not None else command
                except PlanError as error:
                    warnings.append(str(error))
                    continue
                key = (tier, rendered)
                if key not in seen_conditional:
                    seen_conditional.add(key)
                    (tier2 if tier == "tier2" else tier3).append(rendered)
                requirement = conditional.get("requirement")
                if isinstance(requirement, str):
                    warnings.append(requirement)
            if rule.name == "typescript":
                for command in rule.commands.get("tier2", ()):
                    if "bun run test" in command:
                        warnings.append(
                            "A zero-test TypeScript command is not coverage; confirm the touched package ran tests."
                        )

        def ordered_unique(values: Iterable[str]) -> list[str]:
            return list(dict.fromkeys(values))

        tiers = {
            "tier1_edit": ordered_unique(tier1),
            "tier2_change": [] if full_suite else ordered_unique(tier2),
            "tier3_integration_ci": ordered_unique(tier3),
            "tier4_full_release": ordered_unique(tier4),
        }
        reason = full_reason if full_suite else None
        return {
            "formatVersion": 1,
            "revision": revision_record,
            "paths": records,
            "packages": list(packages),
            "tiers": tiers,
            "warnings": ordered_unique(warnings),
            "full_suite": full_suite,
            "reason": reason,
        }


def render_text(plan: dict[str, Any]) -> str:
    if plan["reason"] == "no changes":
        return "no changes"
    revision = plan["revision"]
    lines = [
        f"Revision: {revision.get('head')}",
        f"  dirty: {revision.get('dirty')}",
        f"  tree_digest: {revision.get('tree_digest')}",
        f"  toolchain: {revision.get('toolchain')}",
        f"  host: {revision.get('host')}",
        f"  changed: {revision.get('changed')}  untracked: {revision.get('untracked')}",
    ]
    selection = revision.get("selection", {})
    if selection.get("mode") == "range":
        lines.append(f"Selection range: {selection.get('base')}..{selection.get('head')}")
    elif selection.get("mode") == "paths":
        lines.append("Selection mode: explicit paths")
    else:
        lines.append("Selection mode: worktree")
    lines.append(f"Changed paths ({len(plan['paths'])}):")
    for item in plan["paths"]:
        owner = item["owner"] or "(none)"
        compiling = ", ".join(item["compiling_owners"]) or "(none)"
        sensitive = ", ".join(item["sensitive"])
        risk = f"; sensitive: {sensitive}" if sensitive else ""
        lines.append(
            f"  {item['path']} -> owner {owner} [compiling: {compiling}] "
            f"{item['class']}{risk} ({item['reason']})"
        )
    if plan["full_suite"]:
        full_paths = ", ".join(item["path"] for item in plan["paths"])
        affected = full_paths or "(path selection unavailable)"
        lines.append(f"Unmapped or global: {affected} -> FULL SUITE REQUIRED ({plan['reason']})")
    lines.append(f"Packages ({len(plan['packages'])}): {', '.join(plan['packages']) or '(none)'}")
    labels = (
        ("tier1_edit", "Tier 1 (edit)"),
        ("tier2_change", "Tier 2 (change)"),
        ("tier3_integration_ci", "Tier 3 (integration, CI)"),
        ("tier4_full_release", "Tier 4 (full/release)"),
    )
    for key, label in labels:
        lines.append(f"{label}:")
        commands = plan["tiers"][key]
        lines.extend(f"  {command}" for command in commands) if commands else lines.append("  (none)")
    lines.append("Warnings:")
    lines.extend(f"  - {warning}" for warning in plan["warnings"])
    return "\n".join(lines)


def _read_revision(repository: Path) -> dict[str, object]:
    identity = evidence_identity(repository)
    return identity


def _selection_paths(arguments: argparse.Namespace, repository: Path) -> tuple[tuple[str, ...], str, str | None, str | None, str | None]:
    if arguments.paths is not None:
        return tuple(arguments.paths), "paths", None, None, None
    if arguments.base or arguments.head:
        if not arguments.base or not arguments.head:
            raise PlanError("--base and --head must be supplied together")
        if set(arguments.base) == {"0"}:
            return (
                (),
                "range",
                arguments.base,
                arguments.head,
                "base revision is unavailable; selecting the full suite",
            )
        captured = StringIO()
        with redirect_stderr(captured):
            paths = read_changed_paths(arguments.base, arguments.head)
        if captured.getvalue():
            return paths, "range", arguments.base, arguments.head, captured.getvalue().strip()
        return paths, "range", arguments.base, arguments.head, None
    return worktree_paths(repository), "worktree", None, None, None


def integration_snapshot(repository: Path, base: str, head: str) -> dict[str, Any]:
    """Pin both sides of a fast-forward review without touching any worktree."""
    def git(*args: str) -> str:
        return subprocess.check_output(
            ["git", *args], cwd=repository, text=True, encoding="utf-8", timeout=60
        ).rstrip("\n")

    def resolve(ref: str) -> str:
        return git("rev-parse", "--verify", "--end-of-options", ref + "^{commit}")

    start, end = resolve(base), resolve(head)
    common = git("merge-base", start, end)
    paths = git("diff", "--name-only", "--no-renames", "-z", common, end).split("\0")
    record = {
        "base": start,
        "head": end,
        "mergeBase": common,
        "headTree": git("rev-parse", end + "^{tree}"),
        "commits": int(git("rev-list", "--count", common + ".." + end)),
        "paths": [path for path in paths if path],
        "fastForward": common == start,
    }
    if (start, end) != (resolve(base), resolve(head)):
        raise PlanError("integration refs moved during review")
    return record


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base", help="base Git revision; requires --head")
    parser.add_argument("--head", help="head Git revision; requires --base")
    parser.add_argument("--integration", action="store_true", help="print a pinned PR range as JSON")
    parser.add_argument("--expect-base", help="previously reviewed full base SHA")
    parser.add_argument("--expect-head", help="previously reviewed full head SHA")
    parser.add_argument("--worktree", action="store_true", help="plan current worktree changes")
    parser.add_argument("--json", action="store_true", help="print machine-readable JSON")
    parser.add_argument("--paths", nargs="*", help="plan this explicit list of repository-relative paths")
    parser.add_argument("--repository", help=argparse.SUPPRESS)
    return parser


def main() -> int:
    parser = build_parser()
    arguments = parser.parse_args()
    if arguments.base or arguments.head:
        if not arguments.base or not arguments.head:
            parser.error("--base and --head must be supplied together")
        if arguments.worktree or arguments.paths is not None:
            parser.error("--base/--head cannot be combined with --worktree or --paths")
    elif arguments.worktree and arguments.paths is not None:
        parser.error("--worktree cannot be combined with --paths")

    repository = Path(arguments.repository).resolve() if arguments.repository else ROOT
    if arguments.integration:
        if not arguments.base or bool(arguments.expect_base) != bool(arguments.expect_head):
            parser.error("integration requires --base and --head and accepts both expected SHAs together")
        try:
            snapshot = integration_snapshot(repository, arguments.base, arguments.head)
        except (OSError, subprocess.SubprocessError, PlanError, ValueError) as error:
            print(f"integration pending: {error}", file=sys.stderr)
            return 2
        print(json.dumps(snapshot, indent=2))
        if not snapshot["fastForward"] or (arguments.expect_base and (
            arguments.expect_base != snapshot["base"] or arguments.expect_head != snapshot["head"]
        )):
            print("integration pending: divergent or stale range, refresh review", file=sys.stderr)
            return 1
        return 0
    if arguments.expect_base or arguments.expect_head:
        parser.error("expected SHAs require --integration")
    try:
        paths, mode, base, head, input_error = _selection_paths(arguments, repository)
    except (PlanError, OSError, subprocess.SubprocessError, ValueError) as error:
        if arguments.base and arguments.head:
            mode, base, head = "range", arguments.base, arguments.head
        elif arguments.paths is not None:
            mode, base, head = "paths", None, None
        else:
            mode, base, head = "worktree", None, None
        paths = ()
        input_error = f"path selection failed; selecting the full suite: {error}"

    try:
        revision = _read_revision(repository)
    except (OSError, subprocess.SubprocessError, ValueError, RuntimeError) as error:
        print(f"change plan error: {error}", file=sys.stderr)
        return 2

    try:
        rules = load_change_classes(repository)
    except PlanError as error:
        rules = (DEFAULT_RULE,)
        input_error = f"change-class configuration unavailable; selecting the full suite: {error}"

    graph: CargoGraph | None = None
    graph_error: str | None = None
    if paths or input_error:
        try:
            graph = CargoGraph.from_workspace(repository)
        except SourceShareDiscoveryError as error:
            graph_error = f"source-sharing discovery failed; selecting the full suite: {error}"
        except (OSError, RuntimeError, ValueError, json.JSONDecodeError) as error:
            graph_error = f"Cargo graph unavailable; selecting the full suite: {error}"

    planner = ChangePlanner(graph, rules)
    plan = planner.build(
        paths,
        revision=revision,
        selection_mode=mode,
        selection_base=base,
        selection_head=head,
        input_error=input_error or graph_error,
    )
    print(json.dumps(plan, indent=2, sort_keys=True) if arguments.json else render_text(plan))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
