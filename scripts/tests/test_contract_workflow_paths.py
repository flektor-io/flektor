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


if __name__ == "__main__":
    unittest.main()
