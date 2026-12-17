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
        relevant = {"pull_request", "push"}
        expected = {
            "apps/**",
            "connectors/**",
            "engine/**",
            "extensions/**",
            "hosting/**",
            "infrastructure/**",
            "plugins/**",
            "sdk/**",
            "transport/**",
            "contracts/**",
            "scripts/**",
            "api/**",
        }

        for event in relevant:
            paths = set(triggers[event]["paths"])
            self.assertTrue(expected <= paths, f"{event} misses {expected - paths}")
            self.assertNotIn("src/**", paths)
            self.assertNotIn("tests/**", paths)
            self.assertNotIn("sdk/shared-core/**", paths)
            self.assertNotIn("sdk/generated-manifest.json", paths)


if __name__ == "__main__":
    unittest.main()
