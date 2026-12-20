from __future__ import annotations

import re
import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]


class ProtoBreakingPathTests(unittest.TestCase):
    def test_proto_breaking_targets_the_current_source_modules(self) -> None:
        script_path = REPOSITORY_ROOT / "scripts/internal/check_proto_breaking.sh"
        script = script_path.read_text(encoding="utf-8")
        self.assertIn('compatibility_baseline.py" --surface protobuf', script)
        match = re.search(r"^for module in (.+); do$", script, re.MULTILINE)

        self.assertIsNotNone(match)
        assert match is not None
        modules = tuple(match.group(1).split())
        self.assertEqual(
            modules,
            (
                "contracts/1.0.0/proto",
                "transport/proto",
                "hosting/proto/plugin",
            ),
        )
        for module in modules:
            self.assertTrue((REPOSITORY_ROOT / module).is_dir(), module)


if __name__ == "__main__":
    unittest.main()
