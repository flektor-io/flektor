import json
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "contracts/1.0.0/fixtures/sdk-playground.json"
MANIFEST = ROOT / "contracts/1.0.0/conformance-matrix.json"
LANGUAGES = ("rust", "typescript")


class SdkPlaygroundTests(unittest.TestCase):
    def test_fixture_has_shared_terminal_scenarios(self):
        # Arrange
        fixture = json.loads(FIXTURE.read_text(encoding="utf-8"))

        # Act
        scenarios = {scenario["id"]: scenario for scenario in fixture["scenarios"]}

        # Assert
        self.assertEqual(
            set(scenarios),
            {
                "sdk-graph-authoring",
                "sdk-graph-invalid",
                "sdk-test-session-terminal",
                "sdk-remote-terminal",
            },
        )
        self.assertTrue(scenarios["sdk-graph-authoring"]["expect"]["valid"])
        self.assertFalse(scenarios["sdk-graph-invalid"]["expect"]["valid"])
        self.assertEqual(
            scenarios["sdk-test-session-terminal"]["expect"]["status"],
            "succeeded",
        )
        self.assertEqual(
            scenarios["sdk-remote-terminal"]["expect"]["status"],
            "succeeded",
        )

    def test_playground_lanes_are_isolated_and_use_shared_fixture(self):
        # Arrange
        manifest = json.loads(MANIFEST.read_text(encoding="utf-8"))
        lanes = {lane["name"]: lane for lane in manifest["lanes"]}

        # Act
        playground_lanes = {
            name: lanes[name]
            for name in (
                "sdk-rust-playground",
                "sdk-typescript-playground",
            )
        }

        # Assert
        self.assertEqual(len(playground_lanes), len(LANGUAGES))
        for language, lane in zip(LANGUAGES, playground_lanes.values()):
            self.assertEqual(lane["timeoutSeconds"], 600)
            self.assertEqual(
                lane["fixtures"],
                ["contracts/1.0.0/fixtures/sdk-playground.json"],
            )
            self.assertIn(language, lane["name"])
            self.assertEqual(lane["expectedExitCode"], 0)


if __name__ == "__main__":
    unittest.main()
