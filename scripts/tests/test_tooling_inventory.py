from __future__ import annotations

import unittest

from tooling_inventory import OUTPUT_PATH, entrypoints, render


class ToolingInventoryTests(unittest.TestCase):
    def test_every_entrypoint_has_a_generated_inventory_row(self) -> None:
        markdown = render()
        for path in entrypoints():
            relative = path.relative_to(OUTPUT_PATH.parents[2]).as_posix()
            self.assertIn(f"| `{relative}` |", markdown)

    def test_checked_in_inventory_matches_current_entrypoints(self) -> None:
        self.assertEqual(OUTPUT_PATH.read_text(encoding="utf-8"), render())


if __name__ == "__main__":
    unittest.main()
