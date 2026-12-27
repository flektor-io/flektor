from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
CAPABILITY_MATRIX = ROOT / "contracts/1.0.0/sdk-capability-matrix.json"
SECURITY_FEATURE = ROOT / "docs/features/23-security.md"
sys.path.insert(0, str(ROOT / "scripts/internal"))

from generate_admin_catalog import AdminCatalogGenerator
from generated_scopes import ScopeSelector


class AdminCatalogGenerationTests(unittest.TestCase):
    def test_catalog_defines_stable_permissions_and_operation_metadata(self) -> None:
        # Arrange
        catalog = AdminCatalogGenerator().catalog()

        # Act
        permissions = {entry["name"]: entry["stability"] for entry in catalog["adminPermissions"]}
        operations = catalog["hostAdminOperations"]

        # Assert
        self.assertEqual(
            {name for name, stability in permissions.items() if stability == "stable"},
            {
                "host.status.read",
                "host.admission.control",
                "host.drain",
                "registry.tag.move",
                "registry.versions.read",
                "deployment.read",
                "deployment.rollout",
            },
        )
        self.assertTrue(
            all(
                {"changeClass", "rollback", "auditPolicy", "nature", "stability"}
                <= operation.keys()
                for operation in operations
            )
        )
        self.assertEqual(len({operation["name"] for operation in operations}), len(operations))
        self.assertLessEqual({operation["permission"] for operation in operations}, set(permissions))
        self.assertEqual(
            [role["name"] for role in catalog["adminRoles"]],
            ["workflow_user", "tenant_operator", "migration_operator", "host_administrator"],
        )
        self.assertEqual(
            {role["name"]: role["permissions"] for role in catalog["adminRoles"]}["migration_operator"],
            [
                "execution.migrate.apply",
                "execution.migrate.plan",
                "execution.migrate.read",
                "execution.repin",
            ],
        )

    def test_every_admin_operation_is_present_in_the_active_sdks_with_declared_stability(self) -> None:
        # Arrange
        catalog = AdminCatalogGenerator().catalog()
        matrix = json.loads(CAPABILITY_MATRIX.read_text(encoding="utf-8"))
        operation_rows = {
            row["capability"]: row
            for row in matrix["rows"]
            if row["id"].startswith("host-admin-operation-")
        }
        languages = matrix["languages"]

        # Act
        expected = {operation["name"]: operation for operation in catalog["hostAdminOperations"]}

        # Assert
        self.assertEqual(
            languages,
            ["rust", "typescript"],
        )
        self.assertEqual(set(operation_rows), set(expected))
        for name, operation in expected.items():
            row = operation_rows[name]
            self.assertTrue(all(row[language] in {"required", "optional"} for language in languages))
        outputs = AdminCatalogGenerator().outputs(catalog)
        for path in outputs:
            output = path.read_text(encoding="utf-8")
            self.assertTrue(all(name in output for name in expected))
        documented = {}
        for line in SECURITY_FEATURE.read_text(encoding="utf-8").splitlines():
            if not line.startswith("| `host."):
                continue
            name, nature, stability = (part.strip() for part in line.strip("| ").split("|"))
            documented[name.strip("`")] = (nature, stability)
        self.assertEqual(
            documented,
            {
                name: (", ".join(operation["nature"]), operation["stability"])
                for name, operation in expected.items()
            },
        )

    def test_generated_catalogs_export_roles_and_role_permissions(self) -> None:
        # Arrange
        catalog = AdminCatalogGenerator().catalog()
        output_paths = AdminCatalogGenerator().outputs(catalog)

        # Act
        contents = [path.read_text(encoding="utf-8") for path in output_paths]

        # Assert
        for role in catalog["adminRoles"]:
            role_identifiers = {
                role["name"],
                AdminCatalogGenerator.rust_role_variant(role["name"]),
            }
            self.assertTrue(
                all(any(identifier in content for identifier in role_identifiers) for content in contents)
            )
            for permission in role["permissions"]:
                self.assertTrue(all(permission in content for content in contents))
        self.assertTrue(all("nature" in content.lower() for content in contents))
        self.assertEqual(len(output_paths), 2)

    def test_every_sdk_permission_type_comes_from_the_versioned_catalog(self) -> None:
        # Arrange
        catalog = AdminCatalogGenerator().catalog()
        output_paths = AdminCatalogGenerator().outputs(catalog)

        # Act
        contents = [path.read_text(encoding="utf-8") for path in output_paths]

        # Assert
        for permission in catalog["adminPermissions"]:
            self.assertTrue(all(permission["name"] in content for content in contents))
        self.assertTrue(
            any(content.startswith("/** Generated from contracts/1.0.0/operations.json.") for content in contents)
        )
        self.assertEqual(len(output_paths), 2)

    def test_invalid_operation_permission_is_rejected(self) -> None:
        # Arrange
        catalog = AdminCatalogGenerator().catalog()
        catalog["hostAdminOperations"][0]["permission"] = "unknown.permission"
        with tempfile.TemporaryDirectory() as temporary:
            source = Path(temporary) / "operations.json"
            source.write_text(json.dumps(catalog), encoding="utf-8")

            # Act
            with self.assertRaises(ValueError) as result:
                AdminCatalogGenerator(source).catalog()

            # Assert
            self.assertIn("unknown permission", str(result.exception))

    def test_role_permission_sets_are_fixed_by_the_contract(self) -> None:
        # Arrange
        catalog = AdminCatalogGenerator().catalog()
        catalog["adminRoles"][1]["permissions"].append("plugin.activate")
        with tempfile.TemporaryDirectory() as temporary:
            source = Path(temporary) / "operations.json"
            source.write_text(json.dumps(catalog), encoding="utf-8")

            # Act
            with self.assertRaises(ValueError) as result:
                AdminCatalogGenerator(source).catalog()

            # Assert
            self.assertIn("fixed role permission sets", str(result.exception))

    def test_operations_source_selects_contract_and_admin_catalog_checks(self) -> None:
        # Arrange
        changed_paths = ("contracts/1.0.0/operations.json",)

        # Act
        scopes = ScopeSelector.from_paths(changed_paths)

        # Assert
        self.assertEqual(scopes, ("admin-catalog", "contracts", "package-assets", "references"))


if __name__ == "__main__":
    unittest.main()
