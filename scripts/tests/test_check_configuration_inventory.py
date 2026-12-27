import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))

import check_configuration_inventory as check


def row(**overrides):
    values = {
        "id": "engine/domain/src/value.rs::constant:MAX_ITEMS:0",
        "path": "engine/domain/src/value.rs",
        "name": "MAX_ITEMS",
        "value": "16",
        "class": "A",
        "perfType": "T1",
        "level": "L0",
        "key": None,
        "reason": "Heuristic baseline; candidate for PRD-53 wave 2.",
        "status": "heuristic",
        "owner": None,
    }
    values.update(overrides)
    return values


class RustProductionScannerTests(unittest.TestCase):
    def test_named_test_modules_are_excluded_from_production_scan(self):
        # Arrange
        sources = {
            "engine/runtime/src/worker/slot/parallel_body.rs": "const CAPACITY: usize = 8;\n",
            "engine/runtime/src/worker/slot/parallel_body_tests.rs": (
                "const TEST_TIMEOUT: u64 = 5;\n"
            ),
        }

        # Act
        found = check.RustProductionScanner().scan_sources(sources)

        # Assert
        self.assertEqual(
            [(item.path, item.name) for item in found],
            [("engine/runtime/src/worker/slot/parallel_body.rs", "CAPACITY")],
        )

    def test_scanner_finds_constants_and_operational_literals_outside_test_code(self):
        # Arrange
        sources = {
            "engine/runtime/src/lib.rs": (
                "const MAX_ITEMS: usize = 16;\n"
                "static BUFFER: u32 = 64 * 2;\n"
                "let wait = Duration::from_secs(5);\n"
                "let gate = Semaphore::new(8);\n"
                "let (tx, rx) = mpsc::channel::<u8>(32);\n"
                "builder.max_connections(12);\n"
                "// const COMMENTED: usize = 99;\n"
                'let docs = "const HIDDEN: usize = 88;";\n'
                "#[cfg(test)] mod tests { const TEST_ONLY: usize = 77; }\n"
            ),
            "engine/runtime/tests/contract.rs": "const TEST_FILE: usize = 1;\n",
        }

        # Act
        found = check.RustProductionScanner().scan_sources(sources)

        # Assert
        self.assertEqual(
            [(item.name, item.value) for item in found],
            [
                ("MAX_ITEMS", "16"),
                ("BUFFER", "64 * 2"),
                ("Duration::from_secs", "5"),
                ("Semaphore::new", "8"),
                ("mpsc::channel", "32"),
                ("max_connections", "12"),
            ],
        )

    def test_character_literals_do_not_hide_the_cfg_test_boundary(self):
        # Arrange
        sources = {
            "hosting/ingress-http/src/adapter.rs": r'''
const BEFORE: usize = 16;
fn parse() {
    let quote = b'"';
    let closing = '}';
    let opening = b'{';
    let apostrophe = '\'';
    let slash = '\\';
    let unicode_escape = '\u{22}';
    let byte_escape = b'\x22';
    let unicode = '€';
    let deadline = Duration::from_secs(3);
}
#[cfg(test)]
mod tests {
    fn test_deadline() {
        let quote = '"';
        let deadline = Duration::from_secs(99);
    }
}
const AFTER: usize = 32;
'''
        }

        # Act
        found = check.RustProductionScanner().scan_sources(sources)

        # Assert
        self.assertEqual(
            [(item.name, item.value) for item in found],
            [("BEFORE", "16"), ("Duration::from_secs", "3"), ("AFTER", "32")],
        )
        self.assertEqual([item.line for item in found], [2, 12, 21])

    def test_feature_gated_test_modules_are_not_production_code(self):
        # Arrange
        sources = {
            "engine/domain/src/workflow/remote/durable.rs": r'''
const BEFORE: usize = 16;
#[cfg(all(test, feature = "remote-url"))]
mod tests {
    fn waits() { let deadline = Duration::from_secs(60); }
}
#[cfg(all(feature = "metrics", test))]
mod metric_tests {
    fn waits() { let deadline = Duration::from_secs(61); }
}
#[cfg(all(feature = "metrics", not(test)))]
const PRODUCTION_ONLY: usize = 8;
const AFTER: usize = 32;
'''
        }

        # Act
        found = check.RustProductionScanner().scan_sources(sources)

        # Assert
        self.assertEqual(
            [(item.name, item.value) for item in found],
            [("BEFORE", "16"), ("PRODUCTION_ONLY", "8"), ("AFTER", "32")],
        )

    def test_lifetimes_remain_code_when_character_literals_are_blanked(self):
        # Arrange
        sources = {
            "engine/runtime/src/lib.rs": r'''
fn parse<'a>(value: &'a str) -> &'a str {
    let quote = '"';
    let lifetime: &'static str = "constant text";
    let deadline = Duration::from_millis(7);
    value
}
#[cfg(test)]
fn test_deadline() { let deadline = Duration::from_millis(88); }
'''
        }

        # Act
        found = check.RustProductionScanner().scan_sources(sources)

        # Assert
        self.assertEqual(
            [(item.name, item.value, item.line) for item in found],
            [("Duration::from_millis", "7", 5)],
        )


class ConfigurationInventoryTests(unittest.TestCase):
    def setUp(self):
        self.scanned = [
            check.ScannedConstant(
                "engine/domain/src/value.rs::constant:MAX_ITEMS:0",
                "engine/domain/src/value.rs",
                "MAX_ITEMS",
                "16",
                1,
                "constant",
            )
        ]

    def inventory(self, rows):
        return check.ConfigurationInventory.from_document(
            {"schemaVersion": 1, "rows": rows}
        )

    def test_registry_metadata_in_a_section_does_not_hide_child_keys(self):
        # Arrange
        schema = {
            "properties": {
                "values": {
                    "properties": {
                        "executions": {
                            "type": "object",
                            "properties": {
                                "maxInFlight": {
                                    "type": "integer",
                                    "x-flektor-mutability": "startupOnly",
                                    "x-flektor-class": "B",
                                    "x-flektor-perf-type": "T1",
                                    "x-flektor-level": "startup",
                                }
                            },
                            "x-flektor-mutability": "startupOnly",
                            "x-flektor-class": "D",
                            "x-flektor-perf-type": "T1",
                            "x-flektor-level": "startup",
                        }
                    }
                }
            }
        }
        with tempfile.TemporaryDirectory() as directory:
            schema_path = Path(directory) / "runtime-config.schema.json"
            schema_path.write_text(json.dumps(schema), encoding="utf-8")

            # Act
            entries = check.runtime_registry_entries(schema_path)

        # Assert
        self.assertEqual(set(entries), {"executions", "executions.maxInFlight"})
        self.assertEqual(entries["executions.maxInFlight"]["class"], "B")

    def test_new_unclassified_constant_fails_the_gate(self):
        # Arrange
        inventory = self.inventory([])

        # Act
        errors = inventory.check(self.scanned)

        # Assert
        self.assertTrue(any("MAX_ITEMS" in error for error in errors))

    def test_new_row_must_be_reviewed_after_the_baseline_exists(self):
        # Arrange
        inventory = self.inventory([row()])
        previous = []

        # Act
        errors = inventory.check(self.scanned, previous_rows=previous)

        # Assert
        self.assertTrue(any("must be reviewed" in error for error in errors))

    def test_unkeyed_operational_row_must_have_a_meaningful_reason(self):
        # Arrange
        inventory = self.inventory([row(reason="Operational limit; review required.")])

        # Act
        errors = inventory.check(self.scanned)

        # Assert
        self.assertFalse(any("needs a concise behavior-based reason" in error for error in errors))

    def test_inventory_value_must_match_its_scanned_source(self):
        # Arrange
        inventory = self.inventory([row(value="32")])

        # Act
        errors = inventory.check(self.scanned)

        # Assert
        self.assertTrue(any("update the inventory" in error for error in errors))

    def test_heuristic_count_cannot_increase(self):
        # Arrange
        inventory = self.inventory([row(), row(id="other", name="OTHER")])
        previous = [check.InventoryRow.from_dict(row())]

        # Act
        errors = inventory.check(self.scanned, previous_rows=previous)

        # Assert
        self.assertTrue(any("heuristic rows increased" in error for error in errors))

    def test_every_registry_key_has_a_row_and_unknown_rows_fail(self):
        # Arrange
        inventory = self.inventory([row(key="worker.concurrency")])

        # Act
        errors = inventory.check(
            self.scanned,
            registry_keys={"worker.concurrency", "worker.ownerId"},
        )

        # Assert
        self.assertTrue(any("worker.ownerId" in error for error in errors))

    def test_registry_metadata_must_match_its_inventory_row(self):
        # Arrange
        inventory = self.inventory([row(key="worker.concurrency")])

        # Act
        errors = inventory.check(
            self.scanned,
            registry_keys={"worker.concurrency"},
            registry_metadata={
                "worker.concurrency": {"class": "B", "perfType": "T3", "level": "L1"}
            },
        )

        # Assert
        self.assertTrue(any("metadata for registry key" in error for error in errors))

    def test_l2_rows_require_an_existing_application_test(self):
        # Arrange
        key_row = row(
            id="runtime-config::worker.concurrency",
            path="engine/runtime/src/runtime_config_registry.rs",
            name="worker.concurrency",
            value="registry-entry",
            level="L2",
            key="worker.concurrency",
            reason="Application evidence: test:engine/runtime/src/tests.rs::applies_reload.",
            status="reviewed",
        )
        inventory = self.inventory([row(), key_row])

        # Act
        errors = inventory.check(
            self.scanned,
            registry_keys={"worker.concurrency"},
            evidence_sources={"engine/runtime/src/tests.rs": "fn another_test() {}"},
        )

        # Assert
        self.assertTrue(any("applies_reload" in error for error in errors))

    def test_l3_rows_are_rejected_until_the_policy_supports_them(self):
        # Arrange
        inventory = self.inventory([row(level="L3")])

        # Act
        errors = inventory.check(self.scanned)

        # Assert
        self.assertTrue(any("L3 rows are not supported" in error for error in errors))

    def test_no_row_is_l3_today(self):
        # Arrange
        root = Path(__file__).resolve().parents[2]
        inventory = check.ConfigurationInventory.load(
            root / "scripts/internal/configuration-inventory.json"
        )

        # Act
        levels = {item.level for item in inventory.rows()}

        # Assert
        self.assertNotIn("L3", levels)

    def test_digest_rows_require_a_referenced_digest_test(self):
        # Arrange
        inventory = self.inventory(
            [row(**{"class": "X", "reason": "Digest boundary; no test reference."})]
        )

        # Act
        errors = inventory.check(self.scanned)

        # Assert
        self.assertTrue(any("digest test reference" in error for error in errors))

    def test_changed_digest_value_requires_the_referenced_test_to_change(self):
        # Arrange
        digest_row = row(
            **{
                "class": "X",
                "reason": (
                    "Wire test: "
                    "test:engine/runtime/src/tests.rs::worker_stream_digest_rejects_invalid_value."
                ),
            }
        )
        inventory = self.inventory([digest_row])
        previous = [check.InventoryRow.from_dict({**digest_row, "value": "8"})]
        evidence = {
            "engine/runtime/src/tests.rs": "fn worker_stream_digest_rejects_invalid_value() {}"
        }

        # Act
        errors = inventory.check(
            self.scanned,
            previous_rows=previous,
            evidence_sources=evidence,
            changed_paths=set(),
        )

        # Assert
        self.assertTrue(any("requires an updated digest test" in error for error in errors))

    def test_changed_digest_value_passes_when_its_test_changes(self):
        # Arrange
        digest_row = row(
            **{
                "class": "X",
                "reason": (
                    "Wire test: "
                    "test:engine/runtime/src/tests.rs::worker_stream_digest_rejects_invalid_value."
                ),
            }
        )
        inventory = self.inventory([digest_row])
        previous = [check.InventoryRow.from_dict({**digest_row, "value": "8"})]
        evidence = {
            "engine/runtime/src/tests.rs": "fn worker_stream_digest_rejects_invalid_value() {}"
        }

        # Act
        errors = inventory.check(
            self.scanned,
            previous_rows=previous,
            evidence_sources=evidence,
            changed_paths={"engine/runtime/src/tests.rs"},
        )

        # Assert
        self.assertFalse(any("requires an updated digest test" in error for error in errors))

    def test_inventory_schema_rejects_unknown_fields(self):
        # Arrange
        invalid = row(unexpected="value")

        # Act
        with self.assertRaises(check.InventoryError):
            self.inventory([invalid])

    def test_l2_registry_rows_reference_a_verified_apply_test(self):
        # Arrange
        inventory = self.inventory(
            [
                row(),
                row(
                    id="runtime-config::worker.concurrency",
                    path="engine/runtime/src/runtime_config_registry.rs",
                    name="worker.concurrency",
                    value="registry-entry",
                    level="L2",
                    key="worker.concurrency",
                    reason="Apply evidence: test:engine/runtime/src/tests.rs::applies_reload.",
                    status="reviewed",
                ),
            ]
        )

        # Act
        errors = inventory.check(
            self.scanned,
            registry_keys={"worker.concurrency"},
            evidence_sources={"engine/runtime/src/tests.rs": "fn applies_reload() {}"},
        )

        # Assert
        self.assertEqual(errors, [])


if __name__ == "__main__":
    unittest.main()
