from __future__ import annotations

import importlib.util
import json
import tempfile
import unittest
from pathlib import Path


SCRIPT = Path(__file__).resolve().parents[1] / "internal" / "sync_session_typescript_surface.py"
SPEC = importlib.util.spec_from_file_location("sync_session_typescript_surface", SCRIPT)
sync = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(sync)


class TypeScriptSessionSurfaceSyncTests(unittest.TestCase):
    def test_replaces_typescript_rows_and_preserves_the_supported_language_order(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            inventory_path = root / "inventory.json"
            output_path = root / "typescript-rows.json"
            old_rows = [
                ["rust", "type", "", "Flektor", "api.txt", "integration.rust", "rust.id"],
                ["typescript", "type", "", "Flektor", "old.ts", "old.route", "ts.id"],
                ["typescript", "type", "", "Stale", "session.ts", "integration", "stale.id"],
            ]
            new_rows = [
                ["typescript", "type", "", "Flektor", "session.ts", "integration", "ts.id"],
                ["typescript", "method", "Flektor", "close", "session.ts", "integration", "ts.close"],
            ]
            inventory = {"currentSurface": {"rows": old_rows}}
            inventory_path.write_text(json.dumps(inventory, indent=2) + "\n", encoding="utf-8")
            output_path.write_text(json.dumps(new_rows), encoding="utf-8")
            synchronizer = sync.TypeScriptSessionSurfaceSynchronizer(inventory_path)

            # Act
            total = synchronizer.synchronize(output_path)

            # Assert
            updated = json.loads(inventory_path.read_text(encoding="utf-8"))
            rows = updated["currentSurface"]["rows"]
            self.assertEqual(total, 3)
            self.assertEqual([row[0] for row in rows], ["rust", "typescript", "typescript"])
            self.assertEqual([row[3] for row in rows if row[0] == "typescript"], ["Flektor", "close"])

    def test_rejects_rows_from_another_language(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            inventory_path = root / "inventory.json"
            output_path = root / "typescript-rows.json"
            inventory_path.write_text(
                json.dumps({
                    "currentSurface": {"rows": []},
                }),
                encoding="utf-8",
            )
            output_path.write_text(
                json.dumps([["rust", "type", "", "Flektor", "api.txt", "route", "id"]]),
                encoding="utf-8",
            )
            synchronizer = sync.TypeScriptSessionSurfaceSynchronizer(inventory_path)

            # Act
            with self.assertRaisesRegex(sync.SessionSurfaceSyncError, "invalid surface row"):
                synchronizer.synchronize(output_path)

            # Assert
            self.assertEqual(
                json.loads(inventory_path.read_text(encoding="utf-8"))["currentSurface"]["rows"],
                [],
            )


if __name__ == "__main__":
    unittest.main()
