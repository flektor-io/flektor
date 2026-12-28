import re
import unittest
from pathlib import Path

import yaml


ROOT = Path(__file__).resolve().parents[2]


class CargoToolInventoryTests(unittest.TestCase):
    def test_every_workflow_uses_exact_cached_cargo_tools(self):
        # Arrange
        workflows = sorted((ROOT / ".github/workflows").glob("*.yml"))
        installs = []
        direct_installs = []

        # Act
        for path in workflows:
            content = path.read_text(encoding="utf-8")
            if re.search(r"cargo(?: \+[^ ]+)? install\s+", content):
                direct_installs.append(path.name)
            workflow = yaml.safe_load(content)
            for job in workflow.get("jobs", {}).values():
                for step in job.get("steps", []):
                    if step.get("uses") == "./.github/actions/cargo-tool":
                        inputs = step.get("with", {})
                        installs.append((inputs.get("tool"), inputs.get("version"), inputs.get("toolchain")))

        # Assert
        self.assertTrue(installs)
        self.assertEqual(direct_installs, [])
        self.assertTrue(all(tool and version and toolchain for tool, version, toolchain in installs))
        versions = {(tool, version) for tool, version, _ in installs}
        self.assertEqual(len(versions), len({tool for tool, _ in versions}))

    def test_shared_action_keys_cache_by_runner_tool_version_and_toolchain(self):
        # Arrange
        action = yaml.safe_load((ROOT / ".github/actions/cargo-tool/action.yml").read_text(encoding="utf-8"))
        steps = action["runs"]["steps"]

        # Act
        cache_step = next(step for step in steps if step.get("uses", "").startswith("actions/cache@"))
        install_step = next(step for step in steps if "cargo "+"\"+$CARGO_TOOLCHAIN\"" in step.get("run", ""))
        cache_key = cache_step["with"]["key"]

        # Assert
        self.assertIn("runner.os", cache_key)
        self.assertIn("runner.arch", cache_key)
        self.assertIn("inputs.tool", cache_key)
        self.assertIn("inputs.version", cache_key)
        self.assertIn("inputs.toolchain", cache_key)
        self.assertIn("--locked", install_step["run"])
        self.assertIn("--features", install_step["run"])
        self.assertIn("install --list | grep", install_step["run"])


if __name__ == "__main__":
    unittest.main()
