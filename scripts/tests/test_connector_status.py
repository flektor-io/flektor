import copy
import json
import re
import unittest
from pathlib import Path


SCRIPT_ROOT = Path(__file__).resolve().parents[1]
REPOSITORY_ROOT = SCRIPT_ROOT.parent
STATUS_PATH = REPOSITORY_ROOT / "contracts/1.0.0/connector-status.json"
CATALOG_PATH = REPOSITORY_ROOT / "contracts/1.0.0/first-party-connector-catalog.json"
INVENTORY_PATH = REPOSITORY_ROOT / "docs/features/18-connectors.md"


class ConnectorStatusFile:
    VALID_STATUSES = {
        "operational",
        "partial",
        "capability-forwarding",
        "contract-only",
    }
    DATA_PROVIDER_PACKAGES = {
        "flektor-sql",
        "flektor-cache",
        "flektor-dataframe",
        "flektor-data-plane",
    }

    def __init__(self, document):
        self.document = document

    @classmethod
    def load(cls, path=STATUS_PATH):
        return cls(json.loads(path.read_text(encoding="utf-8")))

    def entries(self):
        return self.document["connectors"]

    def entry_by_id(self):
        return {entry["packageId"]: entry for entry in self.entries()}

    def validate(self, repository_root=REPOSITORY_ROOT):
        errors = []
        entries = self.entries()
        package_ids = [entry.get("packageId") for entry in entries]
        if len(entries) != 15 or len(set(package_ids)) != 15:
            errors.append("package-count-or-uniqueness")

        for entry in entries:
            package_id = entry.get("packageId", "")
            status = entry.get("status")
            if status not in self.VALID_STATUSES:
                errors.append(f"invalid-status:{package_id}")
            for relative_path in [entry.get("documentation", ""), *entry.get("evidence", [])]:
                if not relative_path or not (repository_root / relative_path).is_file():
                    errors.append(f"missing-evidence:{package_id}:{relative_path}")
            documentation = repository_root / entry.get("documentation", "")
            if documentation.is_file() and package_id not in documentation.read_text(encoding="utf-8"):
                errors.append(f"documentation-package-mismatch:{package_id}")
            service_tests = entry.get("serviceTests", [])
            for relative_path in service_tests:
                if not (repository_root / relative_path).is_file():
                    errors.append(f"missing-service-test:{package_id}:{relative_path}")
            if status == "operational" and not service_tests:
                errors.append(f"operational-without-service-tests:{package_id}")
            promotion_tests = [
                relative_path
                for relative_path in service_tests
                if relative_path.endswith("/tests/promotion.rs")
            ]
            has_provider_fault_kit = any(
                (repository_root / relative_path).is_file()
                and self._uses_provider_fault_kit(
                    self._read_evidence_source(repository_root, relative_path)
                )
                for relative_path in promotion_tests
            )
            has_deterministic_host_profile = any(
                (repository_root / relative_path).is_file()
                and self._uses_deterministic_host_profile(
                    self._read_evidence_source(repository_root, relative_path),
                    package_id,
                )
                for relative_path in service_tests
            )
            if status == "operational" and not (
                has_provider_fault_kit or has_deterministic_host_profile
            ):
                errors.append(f"operational-without-provider-fault-kit:{package_id}")
            if status == "partial":
                gaps = entry.get("gaps", [])
                if not gaps or any(
                    not gap.get("summary")
                    or not isinstance(gap.get("resolution"), str)
                    or not gap.get("resolution", "").strip()
                    for gap in gaps
                ):
                    errors.append(f"partial-without-closing-gap:{package_id}")
            if status == "capability-forwarding" and not entry.get("requiredCapability"):
                errors.append(f"forwarding-without-capability:{package_id}")
            if package_id in self.DATA_PROVIDER_PACKAGES:
                declared_operations = entry.get("declaredOperations", [])
                operation_statuses = entry.get("operations", {})
                if not declared_operations or len(declared_operations) != len(set(declared_operations)):
                    errors.append(f"data-provider-without-declared-operations:{package_id}")
                declared_kinds = {
                    operation.split("#", 1)[0] for operation in declared_operations
                }
                if set(operation_statuses) != declared_kinds:
                    errors.append(f"data-provider-operation-status-mismatch:{package_id}")
                if status == "operational":
                    for operation in declared_kinds:
                        if operation_statuses.get(operation) != "operational":
                            errors.append(
                                f"data-provider-operation-not-operational:{package_id}:{operation}"
                            )
                    promotion_sources = [
                        self._read_evidence_source(repository_root, relative_path)
                        for relative_path in promotion_tests
                        if (repository_root / relative_path).is_file()
                    ]
                    errors.extend(
                        self._operation_coverage_errors(
                            package_id, declared_operations, promotion_sources
                        )
                    )

        errors.extend(self._documentation_errors(repository_root))
        errors.extend(self._pilot_catalog_errors(repository_root))
        return errors

    @staticmethod
    def _operation_coverage_errors(package_id, declared_operations, promotion_sources):
        source = "\n".join(promotion_sources)
        return [
            f"data-provider-operation-without-promotion-evidence:{package_id}:{operation}"
            for operation in declared_operations
            if not ConnectorStatusFile._operation_is_covered(operation, source)
        ]

    @staticmethod
    def _operation_is_covered(operation, source):
        if "#" not in operation:
            return operation in source
        operation_kind, action = operation.split("#", 1)
        action_literal = re.compile(rf"['\"]{re.escape(action)}['\"]", re.IGNORECASE)
        return operation_kind in source and action_literal.search(source) is not None

    @staticmethod
    def _read_evidence_source(repository_root, relative_path):
        path = (repository_root / relative_path).resolve()
        visited = set()
        while path not in visited:
            visited.add(path)
            source = path.read_text(encoding="utf-8")
            shim = re.fullmatch(
                r'\s*(?://[^\n]*\n\s*)*include!\("([^\"]+)"\);\s*', source
            )
            if shim is None:
                return source
            path = (path.parent / shim.group(1)).resolve()
        return ""

    @staticmethod
    def _uses_provider_fault_kit(source):
        return re.search(
            r"^\s*use\s+(?:flektor_sdk::testing::providers|flektor_hosting::testing::providers|flektor_hosting_testkit)(?:::|\s*;)",
            source,
            re.MULTILINE,
        ) is not None

    @staticmethod
    def _uses_deterministic_host_profile(source, package_id):
        connector_name = "".join(
            component.title()
            for component in package_id.removeprefix("flektor-").split("-")
        ) + "Connector"
        has_host_composition = any(
            marker in source
            for marker in ("Flektor::create", "profile_host(", "profile_host_with_asset_registry(")
        )
        return has_host_composition and f"{connector_name}::package()" in source

    def _documentation_errors(self, repository_root):
        inventory = (repository_root / "docs/features/18-connectors.md").read_text(encoding="utf-8")

        catalog = json.loads(
            (repository_root / "contracts/1.0.0/first-party-connector-catalog.json").read_text(
                encoding="utf-8"
            )
        )
        catalog_ids = {entry["packageId"] for entry in catalog["connectors"]}

        generated_table = inventory.split("<!-- BEGIN GENERATED CONNECTOR STATUS -->", 1)[1]
        generated_table = generated_table.split("<!-- END GENERATED CONNECTOR STATUS -->", 1)[0]
        inventory_rows = {}
        for row in generated_table.splitlines():
            cells = [cell.strip() for cell in row.strip().strip("|").split("|")]
            if len(cells) != 5 or not cells[0].startswith("`flektor-"):
                continue
            package_id = cells[0].strip("`")
            match = re.search(r"\[(18-[^)]+\.md)\]\((18-[^)]+\.md)\)", cells[4])
            if match and match.group(1) == match.group(2):
                inventory_rows[package_id] = (cells[2], cells[3], match.group(1))

        errors = []
        for entry in self.entries():
            package_id = entry["packageId"]
            documentation = Path(entry["documentation"]).name
            provider_evidence = ", ".join(entry.get("providerEvidence", []))
            if inventory_rows.get(package_id) != (
                entry["status"], provider_evidence, documentation
            ):
                errors.append(f"inventory-status-mismatch:{package_id}")
        if not catalog_ids.issubset({entry["packageId"] for entry in self.entries()}):
            errors.append("catalog-package-missing-status")
        return errors

    def _pilot_catalog_errors(self, repository_root):
        catalog = json.loads(
            (repository_root / "contracts/1.0.0/first-party-connector-catalog.json").read_text(
                encoding="utf-8"
            )
        )
        status_package_ids = {entry["packageId"] for entry in self.entries()}
        return [
            f"pilot-package-missing:{package_id}"
            for package_id in (entry["packageId"] for entry in catalog["connectors"])
            if package_id not in status_package_ids
        ]

class ConnectorStatusTests(unittest.TestCase):
    def test_source_evidence_uses_the_current_connector_root(self):
        # Arrange
        status_file = ConnectorStatusFile.load()
        source_paths = [
            path
            for entry in status_file.entries()
            for field in ("evidence", "serviceTests")
            for path in entry.get(field, [])
        ]

        # Act
        legacy_paths = [path for path in source_paths if path.startswith("crates/connectors/")]

        # Assert
        self.assertEqual(legacy_paths, [])

    def test_status_file_covers_all_fifteen_packages_once(self):
        # Arrange
        status_file = ConnectorStatusFile.load()

        # Act
        errors = status_file.validate()

        # Assert
        self.assertFalse(errors, errors)
        self.assertEqual(len(status_file.entries()), 15)
        self.assertEqual(len(status_file.entry_by_id()), 15)

    def test_operational_status_requires_existing_service_tests(self):
        # Arrange
        document = copy.deepcopy(ConnectorStatusFile.load().document)
        connector = document["connectors"][0]
        connector["status"] = "operational"
        connector.pop("serviceTests", None)
        status_file = ConnectorStatusFile(document)

        # Act
        errors = status_file.validate()

        # Assert
        self.assertIn("operational-without-service-tests:flektor-http", errors)

    def test_operational_status_requires_provider_fault_kit_service_tests(self):
        # Arrange
        document = copy.deepcopy(ConnectorStatusFile.load().document)
        connector = document["connectors"][0]
        connector["status"] = "operational"
        connector["serviceTests"] = ["connectors/http/provider/src/provider/tests.rs"]
        status_file = ConnectorStatusFile(document)

        # Act
        errors = status_file.validate()

        # Assert
        self.assertIn("operational-without-provider-fault-kit:flektor-http", errors)

    def test_provider_promotion_suite_can_import_the_fault_kit_directly(self):
        # Arrange
        production_only_source = "use flektor_sdk::plugins::api::CapabilityInvoker;"
        sdk_consumer_source = "use flektor_sdk::testing::providers::FaultyHttpServer;"
        promotion_source = (
            REPOSITORY_ROOT / "connectors/http/provider/tests/promotion.rs"
        ).read_text(encoding="utf-8")

        # Act
        production_uses_kit = ConnectorStatusFile._uses_provider_fault_kit(
            production_only_source
        )
        sdk_consumer_uses_kit = ConnectorStatusFile._uses_provider_fault_kit(
            sdk_consumer_source
        )
        promotion_uses_kit = ConnectorStatusFile._uses_provider_fault_kit(promotion_source)

        # Assert
        self.assertFalse(production_uses_kit)
        self.assertTrue(sdk_consumer_uses_kit)
        self.assertTrue(promotion_uses_kit)

    def test_deterministic_host_profile_can_supply_operational_evidence(self):
        # Arrange
        promotion_source = (
            REPOSITORY_ROOT / "connectors/data-validation/tests/promotion.rs"
        ).read_text(encoding="utf-8")

        # Act
        has_deterministic_host_profile = (
            ConnectorStatusFile._uses_deterministic_host_profile(
                promotion_source, "flektor-data-validation"
            )
        )

        # Assert
        self.assertTrue(has_deterministic_host_profile)

    def test_deterministic_host_profile_evidence_matches_the_package(self):
        # Arrange
        promotion_source = (
            REPOSITORY_ROOT / "connectors/decision-table/tests/promotion.rs"
        ).read_text(encoding="utf-8")

        # Act
        decision_table_profile = ConnectorStatusFile._uses_deterministic_host_profile(
            promotion_source, "flektor-decision-table"
        )
        unrelated_profile = ConnectorStatusFile._uses_deterministic_host_profile(
            promotion_source, "flektor-data-validation"
        )

        # Assert
        self.assertTrue(decision_table_profile)
        self.assertFalse(unrelated_profile)

    def test_partial_status_requires_a_current_resolution(self):
        # Arrange
        document = copy.deepcopy(ConnectorStatusFile.load().document)
        connector = document["connectors"][0]
        connector["status"] = "partial"
        connector["gaps"] = [{"summary": "Missing backend"}]
        status_file = ConnectorStatusFile(document)

        # Act
        errors = status_file.validate()

        # Assert
        self.assertIn("partial-without-closing-gap:flektor-http", errors)

    def test_forwarding_status_requires_the_required_capability(self):
        # Arrange
        document = copy.deepcopy(ConnectorStatusFile.load().document)
        connector = document["connectors"][0]
        connector["status"] = "capability-forwarding"
        connector.pop("requiredCapability", None)
        status_file = ConnectorStatusFile(document)

        # Act
        errors = status_file.validate()

        # Assert
        self.assertIn(f"forwarding-without-capability:{connector['packageId']}", errors)

    def test_data_provider_promotion_requires_every_declared_operation(self):
        # Arrange
        declared_operations = [
            "FLEKTOR.SQL:QUERY",
            "FLEKTOR.SQL:EXECUTE",
            "FLEKTOR.SQL:BATCH",
        ]
        one_operation = ["use flektor_sdk::testing::providers::DataProviderHarness;\nFLEKTOR.SQL:QUERY"]
        all_operations = [
            "use flektor_sdk::testing::providers::DataProviderHarness;\n"
            + "\n".join(declared_operations)
        ]

        # Act
        missing = ConnectorStatusFile._operation_coverage_errors(
            "flektor-sql", declared_operations, one_operation
        )
        complete = ConnectorStatusFile._operation_coverage_errors(
            "flektor-sql", declared_operations, all_operations
        )

        # Assert
        self.assertEqual(
            missing,
            [
                "data-provider-operation-without-promotion-evidence:"
                "flektor-sql:FLEKTOR.SQL:EXECUTE",
                "data-provider-operation-without-promotion-evidence:"
                "flektor-sql:FLEKTOR.SQL:BATCH",
            ],
        )
        self.assertEqual(complete, [])

    def test_composite_provider_promotion_matches_operation_kind_and_action(self):
        # Arrange
        declared_operations = [
            "FLEKTOR.CACHE:OPERATION#get",
            "FLEKTOR.CACHE:OPERATION#CACHE",
            "FLEKTOR.CACHE:OPERATION#cache_aside",
        ]
        promotion_source = [
            'operation_kind: "FLEKTOR.CACHE:OPERATION"',
            'json!({"operation":"get"})',
            'json!({"operation":"cache"})',
        ]

        # Act
        errors = ConnectorStatusFile._operation_coverage_errors(
            "flektor-cache", declared_operations, promotion_source
        )

        # Assert
        self.assertEqual(
            errors,
            [
                "data-provider-operation-without-promotion-evidence:"
                "flektor-cache:FLEKTOR.CACHE:OPERATION#cache_aside"
            ],
        )

    def test_data_provider_status_declares_each_operation_and_only_promotes_verified_packages(self):
        # Arrange
        status_file = ConnectorStatusFile.load()
        data_providers = [
            entry
            for entry in status_file.entries()
            if entry["packageId"] in ConnectorStatusFile.DATA_PROVIDER_PACKAGES
        ]

        # Act
        errors = [
            error
            for entry in data_providers
            for error in (
                []
                if entry.get("declaredOperations")
                and {
                    operation.split("#", 1)[0]
                    for operation in entry["declaredOperations"]
                }
                == set(entry.get("operations", {}))
                else [f"invalid-data-provider-operation-declaration:{entry['packageId']}"]
            )
        ]

        # Assert
        self.assertEqual(len(data_providers), 4)
        by_package = {entry["packageId"]: entry for entry in data_providers}
        self.assertEqual(by_package["flektor-sql"]["status"], "operational")
        self.assertEqual(by_package["flektor-dataframe"]["status"], "operational")
        self.assertEqual(by_package["flektor-cache"]["status"], "operational")
        self.assertEqual(by_package["flektor-data-plane"]["status"], "operational")
        self.assertTrue(
            all(
                operation_status == "operational"
                for operation_status in by_package["flektor-data-plane"]["operations"].values()
            )
        )
        self.assertFalse(errors, errors)

    def test_documentation_status_column_matches_the_status_file(self):
        # Arrange
        status_file = ConnectorStatusFile.load()

        # Act
        errors = status_file._documentation_errors(REPOSITORY_ROOT)

        # Assert
        self.assertFalse(errors, errors)

    def test_pilot_catalog_connectors_are_present_in_the_status_file(self):
        # Arrange
        status_file = ConnectorStatusFile.load()

        # Act
        errors = status_file._pilot_catalog_errors(REPOSITORY_ROOT)

        # Assert
        self.assertFalse(errors, errors)

if __name__ == "__main__":
    unittest.main()
