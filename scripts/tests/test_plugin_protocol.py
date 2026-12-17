from __future__ import annotations

import json
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
FIXTURE = ROOT / "contracts" / "1.0.0" / "fixtures" / "plugin-protocol.json"


class PluginProtocolFixtureTests(unittest.TestCase):
    def test_shared_plugin_protocol_fixture_covers_required_cases(self) -> None:
        # Arrange
        payload = json.loads(FIXTURE.read_text(encoding="utf-8"))

        # Act
        cases = payload["cases"]

        # Assert
        self.assertEqual(payload["protocol"], "flektor.plugin.v1")
        self.assertEqual(payload["operator"]["kind"], "EXAMPLE.ECHO")
        for name in (
            "handshake",
            "describe",
            "execute",
            "deadline",
            "cancellation",
            "capability",
            "artifact",
            "secret",
            "structuredError",
            "replay",
        ):
            self.assertIn(name, cases)
        self.assertEqual(cases["handshake"]["response"]["protocol"], "flektor.plugin.v1")
