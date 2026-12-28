from __future__ import annotations

import unittest
from pathlib import Path

import yaml


ROOT = Path(__file__).resolve().parents[2]


class ContractWorkflowPathTests(unittest.TestCase):
    def test_contract_gates_watch_current_source_owners(self) -> None:
        workflow = yaml.safe_load(
            (ROOT / ".github/workflows/contracts.yml").read_text(encoding="utf-8")
        )
        triggers = workflow.get("on", workflow.get(True))
        expected = {
            "contracts/**",
            "engine/host-api/**",
            "engine/core/src/application/**",
            "hosting/code-contracts/**",
            "hosting/proto/**",
            "plugins/api/**",
            "sdk/rust/**",
            "sdk/typescript/**",
            "sdk/wasm-authoring/**",
            "api/**",
        }

        paths = set(triggers["pull_request"]["paths"])
        self.assertEqual(expected - paths, set())
        missing = [path for path in paths if not any(ROOT.glob(path))]
        self.assertEqual(missing, [])

    def test_conformance_lanes_reuse_the_native_host_from_the_build_step(self) -> None:
        # Arrange
        workflow = yaml.safe_load(
            (ROOT / ".github/workflows/contracts.yml").read_text(encoding="utf-8")
        )
        steps = [step for job in workflow["jobs"].values() for step in job["steps"]]

        # Act
        names = [step.get("name") for step in steps]
        lanes = names.index("Run conformance matrix")

        # Assert
        self.assertLess(names.index("Build the TypeScript packages that the lanes import"), lanes)
        self.assertEqual(
            steps[lanes]["env"]["FLEKTOR_SKIP_NATIVE_BUILD"],
            "${{ matrix.group == 'typescript' && '1' || '0' }}",
        )


if __name__ == "__main__":
    unittest.main()
