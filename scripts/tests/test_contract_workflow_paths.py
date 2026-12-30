from __future__ import annotations

import json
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

    def test_typescript_conformance_reuses_the_native_host_of_the_bridge_job(self) -> None:
        # Arrange
        workflow = yaml.safe_load(
            (ROOT / ".github/workflows/sdk-quality.yml").read_text(encoding="utf-8")
        )
        job = workflow["jobs"]["conformance-typescript"]

        # Act
        names = [step.get("name") for step in job["steps"]]
        lanes = names.index("Run conformance matrix")

        # Assert
        self.assertIn("package-native-bridge", job["needs"])
        self.assertEqual(job["env"]["FLEKTOR_SKIP_NATIVE_BUILD"], "1")
        self.assertLess(
            names.index("Restore prepared native SDK assets"),
            names.index("Build the TypeScript packages that the lanes import"),
        )
        self.assertLess(names.index("Build the TypeScript packages that the lanes import"), lanes)

    def test_pull_requests_run_every_lane_that_no_other_job_covers(self) -> None:
        # Arrange
        covered_elsewhere = {"playground-scenarios", "typescript-quality"}
        manifest = json.loads(
            (ROOT / "contracts/1.0.0/conformance-matrix.json").read_text(encoding="utf-8")
        )
        declared = {lane["name"] for lane in manifest["lanes"]}

        # Act
        selected = set()
        for path, job in (
            ("contracts.yml", "conformance"),
            ("sdk-quality.yml", "conformance-typescript"),
        ):
            workflow = yaml.safe_load(
                (ROOT / ".github/workflows" / path).read_text(encoding="utf-8")
            )
            for step in workflow["jobs"][job]["steps"]:
                lanes = step.get("env", {}).get("CONFORMANCE_LANES", "")
                selected.update(word for word in lanes.split() if word != "--lane")

        # Assert
        self.assertEqual(selected, declared - covered_elsewhere)


if __name__ == "__main__":
    unittest.main()
