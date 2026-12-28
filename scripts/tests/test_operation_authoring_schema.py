#!/usr/bin/env python3

from __future__ import annotations

import copy
import json
import sys
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/internal"))

import generate_operation_catalog


class OperationAuthoringSchemaTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.catalog = json.loads(
            (ROOT / "contracts/1.0.0/operation-catalog.json").read_text(
                encoding="utf-8"
            )
        )
        cls.authoring_schema = json.loads(
            (ROOT / "contracts/1.0.0/schemas/authoring.schema.json").read_text(
                encoding="utf-8"
            )
        )

    def test_output_is_deterministic_and_covers_every_catalog_operation(self) -> None:
        first = generate_operation_catalog.build_authoring_operations_schema(
            self.catalog, self.authoring_schema
        )
        second = generate_operation_catalog.build_authoring_operations_schema(
            self.catalog, self.authoring_schema
        )

        self.assertEqual(first, second)
        branches = first["$defs"]["node"]["oneOf"]
        self.assertEqual(len(branches), len(self.catalog["operations"]))
        self.assertEqual(
            {branch["properties"]["operation"]["const"] for branch in branches},
            {operation["name"] for operation in self.catalog["operations"]},
        )

    def test_operation_local_definitions_are_namespaced(self) -> None:
        schema = generate_operation_catalog.build_authoring_operations_schema(
            self.catalog, self.authoring_schema
        )
        branch = next(
            branch
            for branch in schema["$defs"]["node"]["oneOf"]
            if branch["properties"]["operation"]["const"] == "FLEKTOR.DATA:FRAME"
        )
        input_reference = branch["properties"]["input"]["$ref"]
        namespace = input_reference.split("/")[-2]
        input_definitions = schema["$defs"]["authoringOperationInputs"][namespace][
            "$defs"
        ]
        self.assertIn("columnName", input_definitions)
        self.assertEqual(
            input_definitions["columnList"]["items"]["$ref"],
            f"#/$defs/authoringOperationInputs/{namespace}/$defs/columnName",
        )

    def test_missing_input_schema_gets_a_free_input_branch_and_count(self) -> None:
        catalog = copy.deepcopy(self.catalog)
        operation = catalog["operations"][0]
        operation["inputSchema"] = None

        schema = generate_operation_catalog.build_authoring_operations_schema(
            catalog, self.authoring_schema
        )
        branch = next(
            branch
            for branch in schema["$defs"]["node"]["oneOf"]
            if branch["properties"]["operation"]["const"] == operation["name"]
        )

        self.assertEqual(schema["x-flektor-missing-input-schema-count"], 1)
        self.assertTrue(branch["x-flektor-input-schema-missing"])
        self.assertEqual(branch["properties"]["input"], {})


if __name__ == "__main__":
    unittest.main()
