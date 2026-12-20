import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))

import check_port_profile_inventory as check


class PortProfileInventoryTests(unittest.TestCase):
    def test_current_inventory_covers_runtime_and_external_ports(self):
        # Arrange
        inventory = check.PortProfileInventory.load()

        # Act
        rows = inventory.rows()

        # Assert
        self.assertGreater(len(rows), 40)
        self.assertTrue(any(row["trait"] == "ExecutionStore" for row in rows))
        self.assertTrue(all(row["owner"] and row["operations"] for row in rows))

    def test_postgres_capabilities_have_verified_conformance_evidence(self):
        # Arrange
        inventory = check.PortProfileInventory.load()
        traits = {row["trait"] for row in inventory.rows()}

        # Act
        evidence = inventory.provider_conformance(traits)

        # Assert
        self.assertIn("ExecutionStore", evidence)
        self.assertIn("StateStorePort", evidence)
        self.assertTrue(all(evidence.values()))

    def test_postgres_capability_without_evidence_fails_inventory_validation(self):
        # Arrange
        inventory = check.PortProfileInventory.load()
        inventory.document["providerConformance"] = [
            row
            for row in inventory.document["providerConformance"]
            if row["trait"] != "StateStorePort"
        ]

        # Act
        with self.assertRaisesRegex(check.InventoryError, "lack conformance evidence") as error:
            inventory.provider_conformance({row["trait"] for row in inventory.rows()})

        # Assert
        self.assertIn("StateStorePort", str(error.exception))

    def test_runtime_field_omission_fails_inventory_validation(self):
        # Arrange
        inventory = check.PortProfileInventory.load()
        inventory.document["runtimeFields"] = inventory.document["runtimeFields"][1:]

        # Act
        with self.assertRaisesRegex(check.InventoryError, "coverage mismatch") as error:
            inventory.rows()

        # Assert
        self.assertIn("coverage mismatch", str(error.exception))

    def test_graph_ports_remain_excluded_from_infrastructure_inventory(self):
        # Arrange
        inventory = check.PortProfileInventory.load()
        inventory.document["excludedTraits"].append("GraphNodePort")
        inventory.document["runtimeFields"].append({
            "field": "graph",
            "trait": "GraphNodePort",
            "family": "graph",
            "requiredBy": [],
            "optionalFor": [],
        })

        # Act
        with self.assertRaisesRegex(check.InventoryError, "coverage mismatch") as error:
            inventory.rows()

        # Assert
        self.assertIn("coverage mismatch", str(error.exception))

    def test_port_inventory_rejects_traits_without_a_source_owner(self):
        # Arrange
        inventory = check.PortProfileInventory.load()
        inventory.document["runtimeFields"][0]["trait"] = "MissingPortOwner"

        # Act
        with self.assertRaisesRegex(check.InventoryError, "does not have one unambiguous source owner") as error:
            inventory.rows()

        # Assert
        self.assertIn("MissingPortOwner", str(error.exception))

    def test_port_inventory_rejects_ports_without_a_profile_assignment(self):
        # Arrange
        inventory = check.PortProfileInventory.load()
        inventory.document["runtimeFields"][0]["requiredBy"] = []
        inventory.document["runtimeFields"][0]["optionalFor"] = []

        # Act
        with self.assertRaisesRegex(check.InventoryError, "has no profile assignment") as error:
            inventory.rows()

        # Assert
        self.assertIn("control", str(error.exception))

    def test_duplicate_authority_provider_for_a_profile_family_fails(self):
        # Arrange
        inventory = check.PortProfileInventory.load()
        inventory.document["profileAuthorities"].append({
            "profile": "durable-production",
            "family": "ExecutionAuthority",
            "provider": "postgresql",
        })

        # Act
        with self.assertRaisesRegex(check.InventoryError, "duplicate authority") as error:
            inventory.profile_authorities()

        # Assert
        self.assertIn("duplicate authority", str(error.exception))

    def test_port_owner_cannot_import_an_implementation_layer(self):
        # Arrange
        owner = Path("engine/ports/src/ports/test.rs")
        source = "use flektor_runtime::Engine;"

        # Act
        with self.assertRaisesRegex(check.InventoryError, "implementation layer") as error:
            check.PortProfileInventory.load().validate_owner_dependencies(owner, source)

        # Assert
        self.assertIn("implementation layer", str(error.exception))


if __name__ == "__main__":
    unittest.main()
