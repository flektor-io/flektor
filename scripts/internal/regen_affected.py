#!/usr/bin/env python3
"""Regenerate and validate generated surfaces selected by the current Git diff."""

from __future__ import annotations

import argparse
import subprocess
import sys
from dataclasses import dataclass
from pathlib import Path

from generated_scopes import REPOSITORY_ROOT, ScopeSelectionError, ScopeSelector


@dataclass(frozen=True)
class CommandStep:
    name: str
    arguments: tuple[str, ...]


class RegenPlan:
    def __init__(self, root: Path, scopes: tuple[str, ...]) -> None:
        self.root = root
        self.scopes = scopes

    def steps(self) -> tuple[CommandStep, ...]:
        scope_list = ",".join(self.scopes)
        steps = [
            CommandStep(
                "regenerate selected files",
                ("./scripts/sync_generated.sh", "--write", "--only", scope_list),
            ),
            CommandStep(
                "verify generated files",
                (
                    "./scripts/check.sh",
                    "generated",
                    "--check",
                    "--only",
                    scope_list,
                ),
            ),
        ]
        if any(scope in self.scopes for scope in ("authoring", "contracts", "dts")):
            steps.append(CommandStep("verify contracts", ("./scripts/check.sh", "contracts")))
        if "host-options-types" in self.scopes:
            steps.append(CommandStep("verify HostOptions SDK parity", ("./scripts/check.sh", "sdk-features")))
        if "api" in self.scopes:
            steps.append(CommandStep("verify public API", ("./scripts/check.sh", "api")))
        if "cli" in self.scopes:
            steps.append(CommandStep("verify CLI documentation", ("./scripts/check.sh", "cli-docs")))
        return tuple(steps)


class CommandRunner:
    def __init__(self, root: Path) -> None:
        self.root = root

    def run(self, steps: tuple[CommandStep, ...], dry_run: bool = False) -> None:
        for step in steps:
            print(f"==> {step.name}: {' '.join(step.arguments)}")
            if not dry_run:
                subprocess.run(step.arguments, cwd=self.root, check=True)


class RegenAffected:
    def __init__(self, root: Path = REPOSITORY_ROOT) -> None:
        self.root = root

    def run(self, dry_run: bool = False) -> tuple[str, ...]:
        scopes = ScopeSelector(self.root).from_git()
        plan = RegenPlan(self.root, scopes)
        CommandRunner(self.root).run(plan.steps(), dry_run=dry_run)
        if not dry_run:
            print(
                f"Regenerated scopes: {', '.join(scopes)}. Review the generated diff before "
                "committing; this command does not create commits."
            )
        return scopes


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true", help="print the plan without running it")
    parser.add_argument("--root", type=Path, default=REPOSITORY_ROOT)
    args = parser.parse_args()
    try:
        RegenAffected(args.root).run(dry_run=args.dry_run)
    except (OSError, subprocess.CalledProcessError, ScopeSelectionError) as error:
        print(f"regeneration failed: {error}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
