import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))

import check_control_authorization as check


def row(operation, mechanism="D", authorization="yes: `workflow.read`"):
    return {
        "operation": operation,
        "mechanism": mechanism,
        "credential": "verified control identity",
        "scope": "identity-bound",
        "authorization": authorization,
        "effect": "read",
    }


class ControlAuthorizationInventoryTests(unittest.TestCase):
    def test_matching_source_inventory_and_test_lists_pass(self):
        # Arrange
        operations = ["info", "get_execution"]
        rows = [row(operation) for operation in operations]

        # Act
        errors = check.validate_inventory(
            operations,
            ["register_code_workflow_enabled"],
            operations,
            rows,
            [row("register_code_workflow_enabled")],
            {"workflow.read"},
        )

        # Assert
        self.assertEqual(errors, [])

    def test_added_source_operation_fails_with_its_name(self):
        # Arrange
        source_operations = ["info", "new_operation"]

        # Act
        errors = check.validate_inventory(
            source_operations,
            [],
            source_operations,
            [row("info")],
            [],
            {"workflow.read"},
        )

        # Assert
        self.assertTrue(any("new_operation" in error for error in errors))

    def test_removed_source_operation_fails_with_its_name(self):
        # Arrange
        source_operations = ["info"]

        # Act
        errors = check.validate_inventory(
            source_operations,
            [],
            source_operations,
            [row("info"), row("removed_operation")],
            [],
            {"workflow.read"},
        )

        # Assert
        self.assertTrue(any("removed_operation" in error for error in errors))

    def test_empty_mechanism_fails(self):
        # Arrange
        operations = ["info"]

        # Act
        errors = check.validate_inventory(
            operations,
            [],
            operations,
            [row("info", mechanism="")],
            [],
            {"workflow.read"},
        )

        # Assert
        self.assertTrue(any("empty authentication mechanism" in error for error in errors))

    def test_unknown_mechanism_fails(self):
        # Arrange
        operations = ["info"]

        # Act
        errors = check.validate_inventory(
            operations,
            [],
            operations,
            [row("info", mechanism="A")],
            [],
            set(),
        )

        # Assert
        self.assertTrue(any("unknown authentication mechanism: A" in error for error in errors))

    def test_scope_route_without_permission_fails(self):
        # Arrange
        operations = ["info"]

        # Act
        errors = check.validate_inventory(
            operations,
            [],
            operations,
            [row("info", authorization="no")],
            [],
            {"workflow.read"},
        )

        # Assert
        self.assertTrue(any("no common authorization permission" in error for error in errors))

    def test_scope_route_without_identity_binding_fails(self):
        # Arrange
        operations = ["info"]
        unbound = row("info")
        unbound["scope"] = "selector equality"

        # Act
        errors = check.validate_inventory(
            operations,
            [],
            operations,
            [unbound],
            [],
            {"workflow.read"},
        )

        # Assert
        self.assertTrue(any("does not bind authorization" in error for error in errors))


if __name__ == "__main__":
    unittest.main()
