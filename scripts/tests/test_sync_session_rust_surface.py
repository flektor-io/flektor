import importlib.util
import hashlib
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "internal" / "sync_session_rust_surface.py"
SPEC = importlib.util.spec_from_file_location("sync_session_rust_surface", SCRIPT)
sync = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(sync)


class SessionSurfaceSync(unittest.TestCase):
    def test_snapshot_replaces_stale_rust_rows_and_preserves_typescript(self):
        # Arrange
        flektor_type = [
            "rust",
            "type",
            "",
            "Flektor",
            sync.API_RELATIVE_PATH,
            "integration.rust.Flektor",
            "surface.rust.Flektor",
        ]
        flektor_close = [
            "rust",
            "method",
            "Flektor",
            "close",
            sync.API_RELATIVE_PATH,
            "integration.rust.Flektor",
            "surface.rust.Flektor.close",
        ]
        stale = [
            "rust",
            "type",
            "",
            "pub use flektor_sdk::Retired",
            sync.API_RELATIVE_PATH,
            "integration.rust.Retired",
            "surface.rust.api.retired",
        ]
        typescript = [
            "typescript",
            "type",
            "Flektor",
            "run",
            "sdk/typescript/packages/sdk/src/session.ts",
            "session.local-run",
            "surface.typescript.Flektor.run",
        ]
        inventory = {"currentSurface": {"rows": [flektor_type, flektor_close, stale, typescript]}}
        api_lines = [
            "pub struct flektor_sdk::Flektor",
            "pub fn flektor_sdk::Flektor::close(self) -> core::result::Result<(), ()>",
            "pub use flektor_sdk::contracts",
        ]

        # Act
        removed = sync.synchronize_rows(inventory, api_lines)
        rows = inventory["currentSurface"]["rows"]

        # Assert
        self.assertEqual(removed, 1)
        self.assertIn(flektor_type, rows)
        self.assertIn(flektor_close, rows)
        self.assertIn(typescript, rows)
        self.assertFalse(any(row[3] == stale[3] for row in rows))
        contracts = next(row for row in rows if row[3] == "pub use flektor_sdk::contracts")
        digest = hashlib.sha256(contracts[3].encode()).hexdigest()[:16]
        self.assertEqual(contracts[5], "integration.rust.contracts")
        self.assertEqual(contracts[6], f"surface.rust.api.{digest}")
        self.assertEqual([row[0] for row in rows], ["rust", "rust", "rust", "rust", "rust", "typescript"])

    def test_non_exhaustive_public_api_rows_are_retained(self):
        # Arrange
        declarations = [
            "pub enum flektor_sdk::FlektorConnectionError",
            "pub enum flektor_sdk::FlektorError",
            "pub enum flektor_sdk::client::FlektorConnectionError",
            "pub enum flektor_sdk::client::FlektorError",
            "pub enum flektor_sdk::prelude::FlektorError",
            "pub struct flektor_sdk::Diagnostic",
            "pub struct flektor_sdk::DiagnosticOrigin",
            "pub struct flektor_sdk::HostOptions",
            "pub struct flektor_sdk::Report",
            "pub struct flektor_sdk::authoring::Diagnostic",
            "pub struct flektor_sdk::authoring::DiagnosticOrigin",
            "pub struct flektor_sdk::authoring::Report",
            "pub struct flektor_sdk::client::HostOptions",
            "pub struct flektor_sdk::prelude::Report",
        ]
        rows = [sync.rust_declaration_row(declaration) for declaration in declarations]
        inventory = {"currentSurface": {"rows": rows}}
        api_lines = [f"#[non_exhaustive] {declaration}" for declaration in declarations]

        # Act
        removed = sync.synchronize_rows(inventory, api_lines)

        # Assert
        self.assertEqual(removed, 0)
        self.assertEqual(inventory["currentSurface"]["rows"], rows)
        self.assertEqual(
            sync.api_surface(api_lines),
            {("api", declaration) for declaration in declarations},
        )

    def test_row_replacement_keeps_surrounding_inventory_format(self):
        # Arrange
        source = (
            '{\n  "currentSurface": {\n    "rows": [\n'
            '      [\n        "typescript",\n        "type",\n        "A",\n'
            '        "run",\n        "a.ts",\n        "run",\n        "test.a"\n      ]\n'
            "    ]\n  },\n  \"after\": true\n}\n"
        )
        replacement_row = ["typescript", "type", "A", "run", "a.ts", "run", "test.a"]

        # Act
        updated = sync.replace_current_surface_rows(source, [replacement_row])

        # Assert
        self.assertIn('"after": true', updated)
        self.assertEqual(updated, source)

    def test_moved_session_owners_use_their_module_source_paths(self):
        # Arrange
        execution = ["rust", "method", "ExecutionHandle", "result", "sdk/rust/src/client.rs", "executions.handle.result", "surface.rust.ExecutionHandle.result"]
        execution_type = ["rust", "type", "", "ExecutionHandle", "sdk/rust/src/client.rs", "executions.handle", "surface.rust.ExecutionHandle"]
        node_test = ["rust", "type", "", "NodeTestHandle", "sdk/rust/src/client.rs", "diagnostics.nodeTestHandle", "surface.rust.NodeTestHandle"]
        inventory = {"currentSurface": {"rows": [execution_type, execution, node_test]}}
        api_lines = [
            "pub struct flektor_sdk::ExecutionHandle",
            "pub fn flektor_sdk::ExecutionHandle::result(&self) -> ()",
            "pub struct flektor_sdk::NodeTestHandle",
        ]

        # Act
        sync.synchronize_rows(inventory, api_lines)

        # Assert
        rows = inventory["currentSurface"]["rows"]
        self.assertEqual(rows[0][4], "sdk/rust/src/client/handle.rs")
        self.assertEqual(rows[1][4], "sdk/rust/src/client/handle.rs")
        self.assertEqual(rows[2][4], "sdk/rust/src/client/node_test.rs")

    def test_nested_attributes_are_removed_before_public_declaration(self):
        # Arrange
        declaration = "pub struct flektor_sdk::HostOptions"

        # Act
        parsed = sync.public_declaration(
            '#[cfg_attr(feature = "unstable", non_exhaustive)] ' + declaration
        )

        # Assert
        self.assertEqual(parsed, declaration)


if __name__ == "__main__":
    raise SystemExit(unittest.main())
