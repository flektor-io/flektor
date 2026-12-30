from __future__ import annotations

import json
import re
import unittest
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
PACKAGE_BUILD = re.compile(r"bun (?:run )?--cwd packages/(sdk|kernel) (?:run )?build\b")


def scripts() -> dict[str, str]:
    """Return every command block that builds the SDK or kernel package from a clean checkout."""
    found = {}
    for path in sorted((ROOT / ".github/workflows").glob("*.yml")):
        for name, job in yaml.safe_load(path.read_text(encoding="utf-8"))["jobs"].items():
            for step in job.get("steps", []):
                if PACKAGE_BUILD.search(step.get("run", "")):
                    found[f"{path.name}:{name}:{step['name']}"] = step["run"]
    runbook = ROOT / "docs/releasing/0.1.0-manual-runbook.md"
    for block in re.findall(r"```sh\n(.*?)```", runbook.read_text(encoding="utf-8"), re.DOTALL):
        if PACKAGE_BUILD.search(block):
            found[runbook.name] = block
    return found


class TypeScriptBuildOrderTests(unittest.TestCase):
    def test_a_clean_checkout_generates_its_sources_before_the_first_build(self) -> None:
        blocks = scripts()
        self.assertGreaterEqual(len(blocks), 5)
        for place, commands in blocks.items():
            with self.subTest(place=place):
                before = commands[: PACKAGE_BUILD.search(commands).start()]
                self.assertRegex(before, r"(?m)^\s*bun run generate$")
                if place.startswith("sdk-quality.yml:sdk-consumer-smokes:"):
                    workflow = yaml.safe_load(
                        (ROOT / ".github/workflows/sdk-quality.yml").read_text(encoding="utf-8")
                    )
                    job = workflow["jobs"]["sdk-consumer-smokes"]
                    self.assertIn("typescript-wasm", job["needs"])
                    steps = job["steps"]
                    download = next(step for step in steps if
                                    step.get("with", {}).get("name") == "sdk-typescript-wasm")
                    build = next(step for step in steps if step.get("run") == commands)
                    self.assertLess(steps.index(download), steps.index(build))
                else:
                    self.assertRegex(before, r"(?m)^\s*bun run generate:wasm$")
                    if "packages/kernel" in commands:
                        self.assertRegex(before, r"(?m)^\s*bun run generate:wasm-kernel$")

    def test_the_build_cache_never_restores_generated_sources(self) -> None:
        """Turbo deletes and rewrites changed outputs while other packages are type-checked."""
        tasks = json.loads((ROOT / "sdk/typescript/turbo.json").read_text(encoding="utf-8"))["tasks"]
        for name, task in tasks.items():
            with self.subTest(task=name):
                self.assertFalse([path for path in task.get("outputs", []) if "generated" in path])

    def test_the_api_reference_tool_is_a_locked_dependency(self) -> None:
        sdk = ROOT / "sdk/typescript"
        builder = (ROOT / "scripts/internal/build_api_reference.py").read_text(encoding="utf-8")
        tool = re.search(r'"--no-install",\s*"([^"]+)"', builder)[1]
        version = json.loads((sdk / "package.json").read_text(encoding="utf-8"))["devDependencies"][tool]
        self.assertIn(f'"{tool}": ["{tool}@{version}"', (sdk / "bun.lock").read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()
