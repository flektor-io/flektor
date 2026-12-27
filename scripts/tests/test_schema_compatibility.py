from __future__ import annotations

import copy
import sys
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/internal"))

import generate_contract_bundle


class SchemaCompatibilityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.bundle = generate_contract_bundle.validate_bundle(
            generate_contract_bundle.bundle_from_legacy_sources()
        )
        cls.baseline = generate_contract_bundle.compatibility_baseline(cls.bundle)

    def test_adds_required_property_is_rejected(self) -> None:
        previous = {"type": "object", "properties": {"name": {"type": "string"}}}
        current = {
            "type": "object",
            "properties": {"name": {"type": "string"}, "age": {"type": "integer"}},
            "required": ["age"],
        }

        with self.assertRaisesRegex(
            generate_contract_bundle.BundleError, "adds required property"
        ):
            generate_contract_bundle.validate_schema_compatibility(
                previous, current, "schema.json"
            )

    def test_removes_property_is_rejected(self) -> None:
        previous = {"type": "object", "properties": {"name": {"type": "string"}}}
        current = {"type": "object", "properties": {}}

        with self.assertRaisesRegex(generate_contract_bundle.BundleError, "property or definition removed"):
            generate_contract_bundle.validate_schema_compatibility(
                previous, current, "schema.json"
            )

    def test_retypes_property_is_rejected(self) -> None:
        previous = {"type": "object", "properties": {"name": {"type": "string"}}}
        current = {"type": "object", "properties": {"name": {"type": "integer"}}}

        with self.assertRaisesRegex(generate_contract_bundle.BundleError, "type narrowed or changed"):
            generate_contract_bundle.validate_schema_compatibility(
                previous, current, "schema.json"
            )

    def test_narrows_enum_is_rejected(self) -> None:
        previous = {"type": "string", "enum": ["json", "yaml"]}
        current = {"type": "string", "enum": ["json"]}

        with self.assertRaisesRegex(generate_contract_bundle.BundleError, "enum narrowed"):
            generate_contract_bundle.validate_schema_compatibility(
                previous, current, "schema.json"
            )

    def test_optional_additions_and_relaxed_constraints_are_compatible(self) -> None:
        previous = {
            "type": "object",
            "properties": {"name": {"type": "string", "enum": ["a", "b"], "maxLength": 8}},
            "required": ["name"],
            "additionalProperties": False,
        }
        current = {
            "type": "object",
            "properties": {
                "name": {
                    "type": ["string", "null"],
                    "enum": ["a", "b", "c"],
                    "maxLength": 12,
                },
                "comment": {"type": "string"},
            },
            "additionalProperties": True,
        }

        generate_contract_bundle.validate_schema_compatibility(
            previous, current, "schema.json"
        )

    def test_dataframe_decimal_extension_preserves_existing_csv_column_schemas(self) -> None:
        previous_types = ["string", "bool", "i64", "u64", "f64"]
        previous = {
            "additionalProperties": False,
            "properties": {
                "dataType": {"enum": previous_types, "type": "string"},
                "name": {"type": "string"},
            },
            "required": ["name", "dataType"],
            "type": "object",
        }
        current = copy.deepcopy(previous)
        current["properties"]["dataType"]["enum"].append("decimal")
        current["properties"]["precision"] = {
            "maximum": 38,
            "minimum": 1,
            "type": "integer",
        }
        current["properties"]["scale"] = {
            "maximum": 38,
            "minimum": 0,
            "type": "integer",
        }
        current["allOf"] = [
            {
                "if": {
                    "properties": {"dataType": {"const": "decimal"}},
                    "required": ["dataType"],
                },
                "then": {"required": ["precision", "scale"]},
            },
            {
                "if": {
                    "properties": {"dataType": {"enum": previous_types}},
                    "required": ["dataType"],
                },
                "then": {
                    "not": {
                        "anyOf": [
                            {"required": ["precision"]},
                            {"required": ["scale"]},
                        ]
                    }
                },
            },
        ]
        identity = "contracts/1.0.0/schemas/authoring-operations.schema.json"
        path = "$/$defs/authoringOperationInputs/operation002/$defs/csvOptions/properties/schema/items"

        generate_contract_bundle.validate_schema_compatibility(
            previous, current, identity, path
        )

        current["properties"]["name"]["maxLength"] = 128
        with self.assertRaisesRegex(
            generate_contract_bundle.BundleError, "compatibility is unproven"
        ):
            generate_contract_bundle.validate_schema_compatibility(
                previous, current, identity, path
            )

    def test_dataframe_asset_source_addition_preserves_existing_discriminators(self) -> None:
        previous = {
            "additionalProperties": False,
            "allOf": [
                {
                    "if": {
                        "properties": {"format": {"const": "csv"}},
                        "required": ["format"],
                    },
                    "then": {"required": ["csvOptions"]},
                },
                {
                    "if": {
                        "properties": {"format": {"const": "parquet"}},
                        "required": ["format"],
                    },
                    "then": {"not": {"required": ["csvOptions"]}},
                },
                {
                    "oneOf": [
                        {
                            "properties": {
                                "payload": {"properties": {"kind": {"const": "inline"}}},
                                "type": {"const": "inline"},
                            }
                        },
                        {
                            "properties": {
                                "payload": {"properties": {"kind": {"const": "artifact"}}},
                                "type": {"const": "artifact"},
                            }
                        },
                    ]
                },
            ],
            "properties": {
                "csvOptions": {"type": "object"},
                "format": {"enum": ["csv", "parquet"], "type": "string"},
                "payload": {"type": "object"},
                "type": {"enum": ["artifact", "inline"], "type": "string"},
            },
            "required": ["type", "format", "payload"],
            "type": "object",
        }
        current = copy.deepcopy(previous)
        current["properties"]["type"]["enum"] = ["artifact", "asset", "inline"]
        current["properties"]["asset"] = {"type": "object"}
        current["required"] = ["type"]
        current["allOf"][2] = {
            "oneOf": [
                {
                    "not": {"required": ["asset"]},
                    "properties": {
                        "payload": {"properties": {"kind": {"const": "inline"}}},
                        "type": {"const": "inline"},
                    },
                    "required": ["type", "format", "payload"],
                },
                {
                    "not": {"required": ["asset"]},
                    "properties": {
                        "payload": {"properties": {"kind": {"const": "artifact"}}},
                        "type": {"const": "artifact"},
                    },
                    "required": ["type", "format", "payload"],
                },
                {
                    "not": {
                        "anyOf": [
                            {"required": ["format"]},
                            {"required": ["payload"]},
                            {"required": ["csvOptions"]},
                        ]
                    },
                    "properties": {"type": {"const": "asset"}},
                    "required": ["type", "asset"],
                },
            ]
        }
        identity = "contracts/1.0.0/schemas/authoring-operations.schema.json"
        path = "$/$defs/authoringOperationInputs/FLEKTOR.DATA:FRAME/schema/properties/source"

        generate_contract_bundle.validate_schema_compatibility(
            previous, current, identity, path
        )

        current["properties"]["format"]["enum"].remove("parquet")
        with self.assertRaises(generate_contract_bundle.BundleError):
            generate_contract_bundle.validate_schema_compatibility(
                previous, current, identity, path
            )

    def test_additive_discriminated_operation_branch_is_compatible(self) -> None:
        previous = {
            "oneOf": [
                {
                    "properties": {"operation": {"const": "connector.old"}},
                    "required": ["operation"],
                }
            ]
        }
        current = {
            "oneOf": [
                {
                    "properties": {"operation": {"const": "connector.new"}},
                    "required": ["operation"],
                },
                {
                    "properties": {"operation": {"const": "connector.old"}},
                    "required": ["operation"],
                },
            ]
        }

        generate_contract_bundle.validate_schema_compatibility(
            previous, current, "schema.json"
        )

    def test_additive_authoring_operation_ignores_renumbered_schema_refs(self) -> None:
        def schema(entries: list[tuple[str, str, str]]) -> dict[str, object]:
            branches = []
            inputs = {}
            for namespace, operation, value_type in entries:
                branches.append(
                    {
                        "properties": {
                            "operation": {"const": operation},
                            "input": {
                                "$ref": f"#/$defs/authoringOperationInputs/{namespace}/schema"
                            },
                        },
                        "required": ["operation"],
                    }
                )
                inputs[namespace] = {
                    "$defs": {"value": {"type": value_type}},
                    "schema": {
                        "type": "object",
                        "properties": {
                            "value": {
                                "$ref": f"#/$defs/authoringOperationInputs/{namespace}/$defs/value"
                            }
                        },
                    },
                }
            return {
                "$defs": {
                    "node": {"oneOf": branches},
                    "authoringOperationInputs": inputs,
                }
            }

        previous = schema(
            [
                ("operation000", "connector.old_a", "string"),
                ("operation001", "connector.old_b", "integer"),
            ]
        )
        current = schema(
            [
                ("operation000", "connector.new", "boolean"),
                ("operation001", "connector.old_a", "string"),
                ("operation002", "connector.old_b", "integer"),
            ]
        )
        identity = "contracts/1.0.0/schemas/authoring-operations.schema.json"

        generate_contract_bundle.validate_schema_compatibility(
            generate_contract_bundle._normalize_authoring_operation_schema(previous),
            generate_contract_bundle._normalize_authoring_operation_schema(current),
            identity,
        )

    def test_undiscriminated_one_of_addition_is_rejected(self) -> None:
        previous = {"oneOf": [{"type": "string"}]}
        current = {"oneOf": [{"type": "string"}, {"type": "integer"}]}

        with self.assertRaisesRegex(
            generate_contract_bundle.BundleError, "oneOf (changed incompatibly|types changed)"
        ):
            generate_contract_bundle.validate_schema_compatibility(
                previous, current, "schema.json"
            )

    def test_messaging_publish_schema_records_existing_unknown_field_rejection(self) -> None:
        previous = {
            "required": ["resource", "destination", "payload"],
            "type": "object",
        }
        current = {
            "additionalProperties": False,
            "properties": {
                "resource": {"type": "string"},
                "destination": {"type": "string"},
                "payload": {"type": "object"},
                "headers": {"type": "object"},
            },
            "required": ["resource", "destination", "payload"],
            "type": "object",
        }
        identity = "contracts/1.0.0/schemas/authoring-operations.schema.json"
        path = "$/$defs/authoringOperationInputs/FLEKTOR.MESSAGING:PUBLISH/schema"

        generate_contract_bundle.validate_schema_compatibility(
            previous, current, identity, path
        )

    def test_an_open_terminal_output_keeps_only_the_previous_http_limits(self) -> None:
        # Arrange
        status = {"type": "integer", "minimum": 100, "maximum": 599}
        headers = {"type": "object", "additionalProperties": {"type": "string"}}
        previous = {
            "type": "object",
            "properties": {"kind": {"type": "string"}, "statusCode": status, "headers": headers},
            "required": ["kind"],
            "additionalProperties": False,
        }
        current = {
            "type": "object",
            "properties": {"kind": {}, "statusCode": {}, "headers": {}},
            "if": {"properties": {"kind": {"const": "http"}}, "required": ["kind"]},
            "then": {"properties": {"statusCode": status, "headers": headers}},
            "additionalProperties": True,
        }
        narrowed = copy.deepcopy(current)
        narrowed["then"]["properties"]["statusCode"]["minimum"] = 200
        identity = "contracts/1.0.0/schemas/authoring-operations.schema.json"
        path = "$/$defs/authoringOperationInputs/core.end/schema"

        # Act and assert
        generate_contract_bundle.validate_schema_compatibility(previous, current, identity, path)
        with self.assertRaisesRegex(generate_contract_bundle.BundleError, "unproven"):
            generate_contract_bundle.validate_schema_compatibility(previous, narrowed, identity, path)

    def test_adds_additional_properties_restriction_is_rejected(self) -> None:
        previous = {
            "type": "object",
            "properties": {"known": {"type": "string"}},
            "additionalProperties": True,
        }
        current = {
            "type": "object",
            "properties": {"known": {"type": "string"}},
            "additionalProperties": {"type": "string"},
        }

        with self.assertRaisesRegex(
            generate_contract_bundle.BundleError, "constraint narrowed"
        ):
            generate_contract_bundle.validate_schema_compatibility(
                previous, current, "schema.json"
            )

    def test_adds_items_restriction_is_rejected(self) -> None:
        previous = {"type": "array", "items": True}
        current = {"type": "array", "items": {"type": "string"}}

        with self.assertRaisesRegex(
            generate_contract_bundle.BundleError, "constraint narrowed"
        ):
            generate_contract_bundle.validate_schema_compatibility(
                previous, current, "schema.json"
            )

    def test_schema_baseline_enumerates_all_1_0_schema_files(self) -> None:
        snapshots = generate_contract_bundle.schema_compatibility_baseline()

        self.assertEqual(
            set(snapshots),
            {
                path.relative_to(ROOT).as_posix()
                for path in (ROOT / "contracts/1.0.0/schemas").glob("*.schema.json")
            },
        )
        self.assertIn("contracts/1.0.0/schemas/native-bridge-abi.schema.json", snapshots)

    def test_native_bridge_signature_change_is_rejected(self) -> None:
        bundle = copy.deepcopy(self.bundle)
        bundle["components"]["nativeBridgeAbi"]["symbols"][0]["signature"] = "uint32_t(uint64_t)"

        with self.assertRaisesRegex(
            generate_contract_bundle.BundleError,
            "native bridge ABI symbol signature changed",
        ):
            generate_contract_bundle.validate_compatibility(bundle, self.baseline)

    def test_native_bridge_symbol_addition_requires_minor_bump(self) -> None:
        bundle = copy.deepcopy(self.bundle)
        symbols = bundle["components"]["nativeBridgeAbi"]["symbols"]
        symbols.append(
            {
                "name": "flektor_loopback_host_compat_probe",
                "signature": "void(void)",
            }
        )
        symbols.sort(key=lambda symbol: symbol["name"])

        with self.assertRaisesRegex(
            generate_contract_bundle.BundleError,
            "symbol addition requires a minor version increase",
        ):
            generate_contract_bundle.validate_compatibility(bundle, self.baseline)

        bundle["components"]["nativeBridgeAbi"]["abiMinor"] += 1
        generate_contract_bundle.validate_compatibility(bundle, self.baseline)

    def test_native_bridge_buffer_layout_change_is_rejected(self) -> None:
        bundle = copy.deepcopy(self.bundle)
        bundle["components"]["nativeBridgeAbi"]["types"][0]["fields"][0]["type"] = "uint16_t *"

        with self.assertRaisesRegex(
            generate_contract_bundle.BundleError,
            "native bridge ABI type layout changed",
        ):
            generate_contract_bundle.validate_compatibility(bundle, self.baseline)

    def test_wasm_wit_status_is_frozen_as_unsupported(self) -> None:
        bundle = copy.deepcopy(self.bundle)
        bundle["nativeSources"]["wasmWit"]["status"] = "supported"

        with self.assertRaisesRegex(
            generate_contract_bundle.BundleError,
            "Wasm WIT compatibility status changed",
        ):
            generate_contract_bundle.validate_compatibility(bundle, self.baseline)

    def test_runtime_control_wire_package_name_is_frozen(self) -> None:
        messages = self.baseline["protobuf"][
            "crates/hosts/protocol/proto/flektor_runtime_control_v1.proto"
        ]

        self.assertIn("flektor.workflow.v1.JsonRequest", messages)
        self.assertIn("flektor.workflow.v1.JsonReply", messages)


if __name__ == "__main__":
    unittest.main()
