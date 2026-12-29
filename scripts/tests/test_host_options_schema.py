from __future__ import annotations

import json
import unittest
from typing import Any

from generate_host_options_schema import ROOT, SchemaGenerator


class SchemaSample:
    def __init__(self, schema: dict[str, Any]) -> None:
        self.schema = schema

    def value(self, node: dict[str, Any]) -> Any:
        if "$ref" in node:
            if not node["$ref"].startswith("#/"):
                return {"sample": "x" * 64}
            resolved: dict[str, Any] = self.schema
            for segment in node["$ref"].removeprefix("#/").split("/"):
                resolved = resolved[segment]
            return self.value(resolved)
        if "const" in node:
            return node["const"]
        if "enum" in node:
            return max(node["enum"], key=lambda value: len(json.dumps(value)))
        if "oneOf" in node:
            options = [self.value(option) for option in node["oneOf"]]
            return max(options, key=lambda value: len(json.dumps(value)))
        value_type = node.get("type")
        if isinstance(value_type, list):
            value_type = next((item for item in value_type if item != "null"), "null")
        if value_type == "object":
            properties = {
                name: self.value(property_schema)
                for name, property_schema in node.get("properties", {}).items()
            }
            additional = node.get("additionalProperties")
            if isinstance(additional, dict):
                properties["sample"] = self.value(additional)
            return properties
        if value_type == "array":
            items = node.get("items")
            return [] if items is None else [self.value(items)]
        if value_type == "integer":
            return node.get("maximum", node.get("minimum", 0))
        if value_type == "number":
            return node.get("maximum", node.get("minimum", 0))
        if value_type == "string":
            length = min(node.get("maxLength", 64), max(node.get("minLength", 1), 64))
            return "x" * length
        if value_type == "boolean":
            return True
        return None


class HostOptionsSchemaTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.generator = SchemaGenerator()

    def test_generated_schemas_match_the_rust_registry(self) -> None:
        # Act
        matches = self.generator.check()

        # Assert
        self.assertTrue(matches)

    def test_options_with_documented_scalar_maxima_fit_half_the_bridge_limit(self) -> None:
        # Arrange
        schema = self.generator.host_options_schema()

        # Act
        document = SchemaSample(schema).value(schema)
        encoded = json.dumps(document, separators=(",", ":")).encode("utf-8")
        limits = json.loads((ROOT / "contracts/1.0.0/limits.json").read_text())
        maximum = next(
            limit["value"]
            for limit in limits["limits"]
            if limit["id"] == "loopback.maxOptionsBytes"
        )

        # Assert
        self.assertLessEqual(len(encoded), maximum // 2)

    def test_host_options_schema_keeps_the_bridge_envelope_and_rejects_storage(self) -> None:
        # Arrange
        schema = self.generator.host_options_schema()

        # Act
        properties = schema["properties"]

        # Assert
        self.assertEqual(schema["x-flektor-schema-version"], 1)
        self.assertIn("hostConfig", properties)
        self.assertNotIn("storage", properties)
        self.assertIn("startupTimeoutMs", properties)

    def test_optional_registry_fields_expose_their_one_of_types(self) -> None:
        # Arrange
        node = {
            "oneOf": [
                {"type": "integer", "minimum": 1, "maximum": 8},
                {"type": "null"},
            ]
        }

        # Act
        types = self.generator.schema_types(node)

        # Assert
        self.assertEqual(types, {"integer", "null"})

    def test_optional_text_accepts_a_nullable_type_with_a_minimum_length(self) -> None:
        node = {"type": ["string", "null"], "minLength": 1}
        key = {"path": "observability.minimumLogLevel", "kind": {"type": "string", "minLength": 1}}
        self.generator.verify_shape(node, key)
        with self.assertRaises(ValueError):
            self.generator.verify_shape({**node, "minLength": 2}, key)


if __name__ == "__main__":
    unittest.main()
