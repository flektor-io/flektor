"""Keep one Python version across the workflows and the repository tools."""

from __future__ import annotations

import json
import re
import unittest
from pathlib import Path
from typing import Any, Iterator

import yaml


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
SHARED_ACTION = "./.github/actions/setup-python"
SHARED_ACTION_FILE = REPOSITORY_ROOT / ".github/actions/setup-python/action.yml"
PYTHON_COMMAND = re.compile(r"\bpython3?\b|scripts/check\.sh")


def _jobs() -> Iterator[tuple[str, list[dict[str, Any]]]]:
    for path in sorted((REPOSITORY_ROOT / ".github/workflows").glob("*.yml")):
        workflow = yaml.safe_load(path.read_text(encoding="utf-8"))
        for name, job in workflow["jobs"].items():
            yield f"{path.name}:{name}", job.get("steps", [])


def _setup_versions(steps: list[dict[str, Any]]) -> list[str]:
    return [
        step["with"]["python-version"]
        for step in steps
        if step.get("uses", "").startswith("actions/setup-python@")
    ]


class PythonVersionTests(unittest.TestCase):
    def test_every_job_that_runs_python_sets_it_up(self) -> None:
        missing = [
            name
            for name, steps in _jobs()
            if any("actions/checkout@" in step.get("uses", "") for step in steps)
            and any(PYTHON_COMMAND.search(step.get("run", "")) for step in steps)
            and not _setup_versions(steps)
            and not any(step.get("uses") == SHARED_ACTION for step in steps)
        ]

        self.assertEqual(missing, [])

    def test_pip_runs_outside_the_repository(self) -> None:
        action = yaml.safe_load(SHARED_ACTION_FILE.read_text(encoding="utf-8"))
        steps = [("setup-python", step) for step in action["runs"]["steps"]]
        steps += [(name, step) for name, job_steps in _jobs() for step in job_steps]

        inside = [
            name
            for name, step in steps
            if "pip install" in step.get("run", "") and step.get("working-directory") != "${{ runner.temp }}"
        ]

        self.assertEqual(inside, [])

    def test_workflows_and_tools_name_one_version(self) -> None:
        action = yaml.safe_load(SHARED_ACTION_FILE.read_text(encoding="utf-8"))
        requirements = json.loads(
            (REPOSITORY_ROOT / "scripts/internal/env-requirements.json").read_text(encoding="utf-8")
        )

        shared = _setup_versions(action["runs"]["steps"])
        direct = {version for _, steps in _jobs() for version in _setup_versions(steps)}
        minimum = next(tool["expected"] for tool in requirements["tools"] if tool["name"] == "Python")

        self.assertEqual(len(shared), 1)
        self.assertEqual(direct, set(shared))
        self.assertEqual(shared[0].rsplit(".", 1)[0], minimum.rsplit(".", 1)[0])


if __name__ == "__main__":
    unittest.main()
