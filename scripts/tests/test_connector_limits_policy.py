import json
import re
import unittest
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
STATUS_PATH = REPOSITORY_ROOT / "contracts/1.0.0/connector-status.json"
INVENTORY_PATH = REPOSITORY_ROOT / "docs/features/18-connectors.md"
POLICY_SOURCES = {
    "flektor-cache": ("connectors/cache/src/config.rs", "CacheConfig"),
    "flektor-data-validation": (
        "connectors/data-validation/src/config.rs",
        "ValidateConfig",
    ),
    "flektor-dataframe": (
        "connectors/dataframe/src/config.rs",
        "DataFrameConfig",
    ),
    "flektor-data-plane": (
        "connectors/data-plane/src/lib.rs",
        "MAX_INLINE_SOURCE_BYTES",
    ),
    "flektor-decision-table": (
        "connectors/decision-table/src/definition.rs",
        "DECISION_TABLE_MAX_VALUE_BYTES",
    ),
    "flektor-http": (
        "connectors/http/provider/src/provider/mod.rs",
        "DEFAULT_RESPONSE_MAX_BYTES",
    ),
    "flektor-sql": ("connectors/sql/src/config.rs", "DatabaseLimits"),
    "flektor-python": (
        "connectors/python/provider/src/wasm.rs",
        "WasmLimits",
    ),
    "flektor-shell": ("connectors/shell/src/lib.rs", "MAX_OUTPUT_BYTES"),
    "flektor-docker": ("connectors/docker/src/lib.rs", "MAX_OUTPUT_BYTES"),
    "flektor-kubernetes": (
        "connectors/kubernetes/src/lib.rs",
        "MAX_LOG_BYTES",
    ),
    "flektor-ssh": ("connectors/ssh/src/lib.rs", "MAX_TIMEOUT_MS"),
    "flektor-s3": ("connectors/s3/src/connector.rs", "MAX_BYTES"),
    "flektor-reconcile": (
        "plugins/api/src/neutral/payload.rs",
        "INLINE_MAX_BYTES",
    ),
    "flektor-messaging": (
        "connectors/messaging/src/lib.rs",
        "ConsumeWindowConfig",
    ),
}


class ConnectorLimitsPolicyTests(unittest.TestCase):
    def test_limits_policy_table_covers_every_connector_package(self):
        # Arrange
        status = json.loads(STATUS_PATH.read_text(encoding="utf-8"))
        inventory = INVENTORY_PATH.read_text(encoding="utf-8")
        policy = inventory.split("## Limits policy", 1)[1].split("\n## ", 1)[0]
        rows = {}

        # Act
        for line in policy.splitlines():
            if not line.startswith("| `flektor-"):
                continue
            cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
            if len(cells) == 5:
                rows[cells[0].strip("`")] = cells
        package_ids = {connector["packageId"] for connector in status["connectors"]}

        # Assert
        self.assertEqual(set(rows), package_ids)
        self.assertEqual(set(rows), set(POLICY_SOURCES))
        for package_id, cells in rows.items():
            self.assertNotEqual(cells[1], "")
            self.assertNotEqual(cells[2], "")
            self.assertNotEqual(cells[3], "")
            self.assertIn("[", cells[4], package_id)

    def test_limits_policy_cites_existing_source_symbols_and_constants(self):
        # Arrange
        inventory = INVENTORY_PATH.read_text(encoding="utf-8")
        policy = inventory.split("## Limits policy", 1)[1].split("\n## ", 1)[0]
        rows = {}
        for line in policy.splitlines():
            if line.startswith("| `flektor-"):
                cells = [cell.strip() for cell in line.strip().strip("|").split("|")]
                if len(cells) == 5:
                    rows[cells[0].strip("`")] = cells

        # Act
        findings = []
        for package_id, (expected_source, symbol) in POLICY_SOURCES.items():
            source_cell = rows[package_id][4]
            targets = re.findall(r"\[[^]]+\]\(([^)]+)\)", source_cell)
            source_texts = []
            for target in targets:
                relative_path = target.split("#", 1)[0]
                source_path = (INVENTORY_PATH.parent / relative_path).resolve()
                if not source_path.is_file():
                    findings.append(f"{package_id}: missing source {target}")
                    continue
                source_texts.append(source_path.read_text(encoding="utf-8"))
            if not any(expected_source in target for target in targets):
                findings.append(f"{package_id}: source link {expected_source} is missing")
            if not any(symbol in source_text for source_text in source_texts):
                findings.append(f"{package_id}: source symbol {symbol} is missing")
            cited_constants = re.findall(r"`([A-Z][A-Z0-9_]+)`", source_cell)
            for constant in cited_constants:
                if not any(constant in source_text for source_text in source_texts):
                    findings.append(f"{package_id}: constant {constant} is missing")

        # Assert
        self.assertEqual(findings, [])


if __name__ == "__main__":
    unittest.main()
