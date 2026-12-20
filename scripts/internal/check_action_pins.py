#!/usr/bin/env python3
"""Check that third-party GitHub Actions use immutable commit references."""

from __future__ import annotations

import hashlib
import re
from pathlib import Path



ROOT = Path(__file__).resolve().parents[2]
USES = re.compile(r"^\s*(?:-\s*)?uses\s*:\s*(['\"]?)([^\s'\"#]+)", re.MULTILINE)
FULL_SHA = re.compile(r"[0-9a-f]{40}\Z")


def fingerprint(path: str, line: int, action: str) -> str:
    value = "{}\0{}\0{}".format(path, line, action.split("@", 1)[0])
    return hashlib.sha256(value.encode("utf-8")).hexdigest()


def inspect_action_files(root: Path = ROOT) -> list[dict[str, object]]:
    findings = []
    action_root = root / ".github"
    files = sorted(
        path
        for directory in (action_root / "workflows", action_root / "actions")
        if directory.exists()
        for path in directory.rglob("*")
        if path.is_file() and path.suffix.lower() in {".yml", ".yaml"}
    )
    for path in files:
        relative = path.relative_to(root).as_posix()
        text = path.read_text(encoding="utf-8")
        for match in USES.finditer(text):
            action = match.group(2)
            if action.startswith(("./", "docker://")) or "/" not in action:
                continue
            _, separator, reference = action.partition("@")
            if separator and FULL_SHA.fullmatch(reference):
                continue
            line = text.count("\n", 0, match.start()) + 1
            findings.append(
                {
                    "tool": "action-pin-guard",
                    "rule": "third-party-action-full-sha",
                    "path": relative,
                    "line": line,
                    "fingerprint": fingerprint(relative, line, action),
                }
            )
        if ".github/actions/" in relative and path.name in {"action.yml", "action.yaml"}:
            has_composite_runtime = re.search(r"^\s{2}using\s*:\s*composite\s*$", text, re.MULTILINE)
            has_steps = re.search(r"^\s{2}steps\s*:\s*$", text, re.MULTILINE)
            has_step_item = re.search(r"^\s{4,}-\s*(?:name|uses|run)\s*:", text, re.MULTILINE)
            if not (text.startswith("name:") and has_composite_runtime and has_steps and has_step_item):
                line = next(
                    (index for index, value in enumerate(text.splitlines(), 1) if value.startswith("runs:")),
                    1,
                )
                findings.append(
                    {
                        "tool": "action-pin-guard",
                        "rule": "composite-action-shape",
                        "path": relative,
                        "line": line,
                        "fingerprint": fingerprint(relative, line, "composite-action-shape"),
                    }
                )
    return findings


def main() -> int:
    findings = inspect_action_files()
    if findings:
        for finding in findings:
            print(
                "FAIL: {} at {}:{}".format(
                    finding["rule"], finding["path"], finding["line"]
                )
            )
        return 1
    print("PASS: all third-party actions use full commit SHAs.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
