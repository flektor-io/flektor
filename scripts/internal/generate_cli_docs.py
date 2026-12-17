#!/usr/bin/env python3

from __future__ import annotations

import argparse
import os
import subprocess
from functools import cache
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
OUTPUTS = (
    ROOT / "docs" / "reference" / "cli.md",
    ROOT / "apps" / "cli" / "README.md",
)
COMMANDS = [
    (),
    ("dev",),
    ("context",),
    ("context", "current"),
    ("context", "list"),
    ("context", "use"),
    ("context", "set"),
    ("workflow",),
    ("workflow", "validate"),
    ("workflow", "register"),
    ("workflow", "digest"),
    ("workflow", "explain"),
    ("workflow", "diff"),
    ("workflow", "tag"),
    ("workflow", "disable"),
    ("workflow", "enable"),
    ("workflow", "versions"),
    ("snapshot",),
    ("snapshot", "export"),
    ("snapshot", "verify"),
    ("snapshot", "import"),
    ("plugin",),
    ("plugin", "list"),
    ("plugin", "inspect"),
    ("plugin", "install"),
    ("plugin", "run"),
    ("components",),
    ("components", "prepare"),
    ("components", "verify"),
    ("execution",),
    ("execution", "start"),
    ("execution", "list"),
    ("execution", "query"),
    ("execution", "count"),
    ("execution", "get"),
    ("execution", "timeline"),
    ("execution", "journal"),
    ("execution", "watch"),
    ("execution", "pause"),
    ("execution", "resume"),
    ("execution", "cancel"),
    ("execution", "terminate"),
    ("execution", "retry"),
    ("execution", "migrate"),
    ("execution", "migrate", "plan"),
    ("execution", "migrate", "apply"),
    ("execution", "migrate", "receipt"),
    ("execution", "repin"),
    ("execution", "batch"),
    ("execution", "batch", "preview"),
    ("execution", "batch", "apply"),
    ("execution", "batch", "status"),
    ("execution", "batch", "pause"),
    ("execution", "batch", "resume"),
    ("execution", "batch", "cancel"),
    ("execution", "control"),
    ("execution", "breakpoint"),
    ("execution", "breakpoint", "resume"),
    ("execution", "reset"),
    ("execution", "restart-as-new"),
    ("execution", "signal"),
    ("execution", "publish-event"),
    ("execution", "receipt"),
    ("execution", "pending"),
    ("execution", "pending", "status"),
    ("execution", "pending", "hold"),
    ("execution", "pending", "release"),
    ("execution", "node-test"),
    ("execution", "export-replay"),
    ("host",),
    ("host", "status"),
    ("host", "pause"),
    ("host", "resume"),
    ("host", "drain"),
    ("host", "usage"),
    ("host", "receipt"),
    ("host", "organization"),
    ("host", "organization", "offboard"),
    ("host", "organization", "offboard", "preview"),
    ("host", "organization", "offboard", "apply"),
    ("host", "organization", "offboard", "receipt"),
    ("host", "quota"),
    ("host", "quota", "set"),
    ("host", "token"),
    ("host", "token", "set-accepted"),
    ("host", "token", "revoke-session"),
    ("host", "egress"),
    ("host", "egress", "apply"),
    ("host", "config"),
    ("host", "config", "apply"),
    ("host", "config", "status"),
    ("host", "config", "rollback"),
    ("host", "ingress"),
    ("host", "ingress", "reprocess-quarantined"),
    ("host", "deployment"),
    ("host", "deployment", "list"),
    ("host", "deployment", "get"),
    ("host", "deployment", "set-state"),
    ("host", "deployment", "set-rollout"),
    ("worker",),
    ("worker", "list"),
    ("queue",),
    ("queue", "status"),
    ("storage",),
    ("storage", "migrate"),
    ("storage", "migrate", "postgres"),
    ("storage", "status"),
    ("storage", "status", "postgres"),
    ("schedule",),
    ("schedule", "create"),
    ("schedule", "get"),
    ("schedule", "receipt"),
    ("schedule", "list"),
    ("schedule", "update"),
    ("schedule", "pause"),
    ("schedule", "resume"),
    ("schedule", "delete"),
    ("schedule", "trigger"),
    ("schedule", "backfill"),
    ("info",),
    ("run",),
    ("list",),
    ("list", "executions"),
    ("get",),
    ("get", "info"),
    ("get", "execution"),
    ("get", "timeline"),
    ("get", "receipt"),
    ("control",),
    ("register",),
]


@cache
def binary() -> list[str]:
    configured = os.environ.get("FLEKTORCTL_BIN")
    if configured:
        return [configured]
    subprocess.run(
        ["cargo", "build", "--locked", "--quiet", "-p", "flektor-app-cli"],
        cwd=ROOT,
        check=True,
    )
    target_root = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target"))
    executable = "flektorctl.exe" if os.name == "nt" else "flektorctl"
    return [str(target_root / "debug" / executable)]


def help_text(command: tuple[str, ...]) -> str:
    result = subprocess.run(
        [*binary(), *command, "--help"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    return "\n".join(line.rstrip() for line in result.stdout.splitlines()).rstrip()


def document() -> str:
    help_by_command = {command: help_text(command) for command in COMMANDS}
    root_options = help_by_command[()].split("Options:\n", 1)[1].splitlines()
    common_options = {
        " ".join(line.split())
        for line in root_options
        if line.lstrip().startswith("-")
    }
    for command, output in help_by_command.items():
        if command:
            common_options.intersection_update(" ".join(line.split()) for line in output.splitlines())

    sections = [
        "# flektorctl",
        "",
        "This file is generated from the Clap command model. Run `./scripts/sync_generated.sh --write --only cli` after changing the CLI.",
        "",
        "Identical options shared by every command are listed once under `flektorctl` below. Each",
        "command lists its additional or differing options; use `--help` for the complete output.",
        "",
    ]
    for command in COMMANDS:
        title = "flektorctl" if not command else f"flektorctl {' '.join(command)}"
        output = help_by_command[command]
        if command:
            lines = [
                line for line in output.splitlines()
                if " ".join(line.split()) not in common_options
            ]
            if lines and lines[-1] == "Options:":
                lines.pop()
            output = "\n".join(lines).rstrip()
        sections.extend([f"## `{title}`", "", "```text", output, "```", ""])
    sections.extend(
        [
            "## Machine-readable output",
            "",
            "`--output json` returns a versioned object with `schemaVersion`, `command`, and `data`. Stream commands emit one versioned JSON object per line. `--output jsonpath=...` selects from the command data object.",
            "",
            "## Exit codes",
            "",
            "| Code | Meaning |",
            "|---:|---|",
            "| 0 | Command completed successfully. |",
            "| 1 | Usage, argument, or local input error. |",
            "| 2 | Authentication or authorization failed. |",
            "| 3 | The requested resource was not found. |",
            "| 4 | Conflict or stale expected revision. |",
            "| 5 | A mutation result is uncertain. Query its receipt before repeating it. |",
            "| 6 | The Host is unavailable or the failure is retryable. |",
            "| 7 | Internal Host or CLI error. |",
            "",
        ]
    )
    return "\n".join(sections)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    generated = document()
    if args.check:
        stale = [output for output in OUTPUTS if output.read_text() != generated]
        if stale:
            paths = ", ".join(
                _display_path(output) for output in stale
            )
            raise SystemExit(
                f"{paths} is stale; run ./scripts/sync_generated.sh --write --only cli"
            )
    else:
        for output in OUTPUTS:
            output.write_text(generated)
    return 0


def _display_path(path: Path) -> str:
    try:
        return path.relative_to(ROOT).as_posix()
    except ValueError:
        return path.as_posix()


if __name__ == "__main__":
    raise SystemExit(main())
