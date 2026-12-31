#!/usr/bin/env python3

from __future__ import annotations

import copy
import hashlib
import json
import re
import sys
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))

import generate_contract_bundle


class ContractBundleTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.bundle = generate_contract_bundle.validate_bundle(
            generate_contract_bundle.read_json(ROOT / "contracts/1.0.0/contract.json")
        )
        cls.baseline = json.loads(
            (ROOT / "contracts/1.0.0/contract-baseline.json").read_text(encoding="utf-8")
        )

    def test_bundle_file_digest_uses_portable_posix_paths(self) -> None:
        path = ROOT / "contracts/1.0.0/errors.json"
        data = path.read_bytes().replace(b"\r\n", b"\n")
        hasher = hashlib.sha256()
        hasher.update(b"contracts/1.0.0/errors.json")
        hasher.update(b"\0")
        hasher.update(len(data).to_bytes(8, "big"))
        hasher.update(data)

        self.assertEqual(
            generate_contract_bundle.bundle_file_digest([path]),
            f"sha256:{hasher.hexdigest()}",
        )

    def test_bundle_is_composed_from_canonical_component_sources(self) -> None:
        # Arrange / Act
        generated = generate_contract_bundle.validate_bundle(
            generate_contract_bundle.bundle_from_legacy_sources()
        )

        # Assert
        self.assertEqual(generated, self.bundle)

    def test_bundle_accepts_the_earlier_digests_that_stay_supported(self) -> None:
        # Arrange / Act
        compatible = self.bundle["compatibleWith"]
        expected = [
            "sha256:4920ce31cf1cd4b2b219c356b189dcd303a0702a782c8df1b702727d1d0d0d0b",
            "sha256:acf8d8bee9ce5df67650af10f56f340ef6220c6c3669be0e919511ef8fb6d1b4",
        ]

        # Assert
        self.assertEqual(compatible, expected)
        self.assertEqual(self.baseline["compatibleWith"], compatible)
        rendered = generate_contract_bundle.rendered_rust(self.bundle)
        self.assertIn("COMPATIBLE_CONTRACT_DIGESTS", rendered)
        lines = "".join(f"    {json.dumps(value)},\n" for value in expected)
        self.assertIn(
            f"pub const COMPATIBLE_CONTRACT_DIGESTS: &[&str] = &[\n{lines}];", rendered
        )

    def test_compatible_contract_digests_must_be_sha256_values(self) -> None:
        # Arrange
        invalid = copy.deepcopy(self.bundle)
        invalid["compatibleWith"] = ["sha256:invalid"]

        # Act / Assert
        with self.assertRaisesRegex(
            generate_contract_bundle.BundleError,
            "compatibleWith must contain SHA-256 contract digests",
        ):
            generate_contract_bundle.validate_bundle(invalid)

    def test_bundle_outputs_do_not_rewrite_canonical_component_sources(self) -> None:
        # Arrange / Act
        outputs = generate_contract_bundle.output_files(self.bundle)

        # Assert
        self.assertEqual(
            outputs[generate_contract_bundle.BUNDLE_PATH],
            json.dumps(self.bundle, indent=2, ensure_ascii=False) + "\n",
        )
        self.assertTrue(
            set(generate_contract_bundle.COMPONENT_PATHS.values()).isdisjoint(outputs)
        )

    def test_limits_typescript_has_one_generated_owner(self) -> None:
        outputs = generate_contract_bundle.output_files(self.bundle)

        self.assertIn(generate_contract_bundle.LIMITS_TYPESCRIPT_PATH, outputs)
        for path in generate_contract_bundle.OBSOLETE_LIMITS_TYPESCRIPT_PATHS:
            self.assertNotIn(path, outputs)

    def test_component_project_contract_includes_secret_config_rejection(self) -> None:
        # Arrange
        schema_path = "contracts/1.0.0/schemas/component-project.schema.json"
        fixture_path = "contracts/1.0.0/fixtures/component-project-secret-config.json"
        project_fixture_path = "contracts/1.0.0/fixtures/component-project-valid.json"
        schema = generate_contract_bundle.read_json(ROOT / schema_path)

        # Act
        infrastructure = self.bundle["layers"]["infrastructure"]
        project_config = schema["properties"]["packages"]["items"]["properties"]["config"]
        adapter_declaration = schema["$defs"]["adapterDeclaration"]

        # Assert
        self.assertIn(fixture_path, infrastructure)
        self.assertIn(project_fixture_path, infrastructure)
        self.assertEqual(project_config["$ref"], "#/$defs/nonSecretConfig")
        self.assertEqual(schema["properties"]["adapters"]["type"], "array")
        self.assertEqual(len(adapter_declaration["oneOf"]), 2)
        self.assertTrue((ROOT / fixture_path).is_file())
        self.assertTrue((ROOT / project_fixture_path).is_file())

    def test_component_project_and_lock_agree_on_managed_runtime_profiles(self) -> None:
        # Arrange
        project_schema = generate_contract_bundle.read_json(
            ROOT / "contracts/1.0.0/schemas/component-project.schema.json"
        )
        lock_schema = generate_contract_bundle.read_json(
            ROOT / "contracts/1.0.0/schemas/component-lock.schema.json"
        )

        # Act
        project_profile = project_schema["properties"]["runtime"]["properties"]["profile"]
        lock_profile = lock_schema["properties"]["runtime"]["properties"]["profile"]

        # Assert
        self.assertEqual(project_profile, {"enum": ["runtime", "service"]})
        self.assertEqual(lock_profile, project_profile)

    def test_component_project_schema_requires_profile_for_adapter_declarations(self) -> None:
        # Arrange
        schema = generate_contract_bundle.read_json(
            ROOT / "contracts/1.0.0/schemas/component-project.schema.json"
        )

        # Act
        profile_condition = schema["allOf"][0]

        # Assert
        self.assertEqual(profile_condition["if"]["properties"]["adapters"]["minItems"], 1)
        self.assertIn("hostProfile", profile_condition["then"]["required"])

    def test_duplicate_abi_primitive_is_rejected(self) -> None:
        bundle = copy.deepcopy(self.bundle)
        bundle["components"]["abi"]["primitives"].append(
            copy.deepcopy(bundle["components"]["abi"]["primitives"][0])
        )

        with self.assertRaisesRegex(generate_contract_bundle.BundleError, "duplicate ABI primitive id"):
            generate_contract_bundle.validate_bundle(bundle)

    def test_additive_optional_abi_field_is_compatible(self) -> None:
        bundle = copy.deepcopy(self.bundle)
        primitive = bundle["components"]["abi"]["primitives"][0]
        primitive["fields"].append(
            {
                "tag": max(field["tag"] for field in primitive["fields"]) + 1,
                "kind": "utf8",
                "required": False,
                "name": "optionalExtension",
            }
        )

        generate_contract_bundle.validate_bundle(bundle)
        generate_contract_bundle.validate_compatibility(bundle, self.baseline)

    def test_removed_abi_field_is_rejected(self) -> None:
        bundle = copy.deepcopy(self.bundle)
        bundle["components"]["abi"]["primitives"][0]["fields"].pop()

        with self.assertRaisesRegex(generate_contract_bundle.BundleError, "ABI field removed"):
            generate_contract_bundle.validate_compatibility(bundle, self.baseline)

    def test_retagged_abi_field_is_rejected(self) -> None:
        bundle = copy.deepcopy(self.bundle)
        bundle["components"]["abi"]["primitives"][0]["fields"][0]["tag"] += 100

        with self.assertRaisesRegex(generate_contract_bundle.BundleError, "ABI field removed"):
            generate_contract_bundle.validate_compatibility(bundle, self.baseline)

    def test_narrowed_operation_is_rejected(self) -> None:
        bundle = copy.deepcopy(self.bundle)
        bundle["components"]["operations"]["operations"][0]["limits"]["outputBytes"] -= 1

        with self.assertRaisesRegex(generate_contract_bundle.BundleError, "operation removed or narrowed"):
            generate_contract_bundle.validate_compatibility(bundle, self.baseline)

    def test_wrapped_authoring_schema_checks_nested_compatibility(self) -> None:
        previous = {
            "$defs": {
                "authoringOperationInputs": {
                    "operation019": {
                        "$defs": {},
                        "schema": {
                            "type": "object",
                            "properties": {"name": {"type": "string"}},
                        },
                    }
                }
            }
        }
        additive = {
            "$defs": {
                "authoringOperationInputs": {
                    "operation019": {
                        "$defs": {"extension": {"type": "string"}},
                        "schema": {
                            "type": "object",
                            "properties": {
                                "name": {"type": "string"},
                                "enabled": {"type": "boolean"},
                            },
                        },
                    }
                },
            }
        }
        narrowed = {
            "$defs": {
                "authoringOperationInputs": {
                    "operation019": {
                        "$defs": {},
                        "schema": {
                            "type": "object",
                            "properties": {"name": {"type": "integer"}},
                        },
                    }
                }
            }
        }

        generate_contract_bundle.validate_schema_compatibility(previous, additive, "fixture")
        with self.assertRaisesRegex(generate_contract_bundle.BundleError, "type narrowed or changed"):
            generate_contract_bundle.validate_schema_compatibility(previous, narrowed, "fixture")

    def test_nullable_object_branches_allow_only_compatible_changes(self) -> None:
        previous = {"oneOf": [
            {"type": "object", "additionalProperties": False, "properties": {"endpoint": {"type": "string"}}},
            {"type": "null"},
        ]}
        additive = copy.deepcopy(previous)
        additive["oneOf"][0]["properties"]["gzip"] = {"type": "boolean"}
        generate_contract_bundle.validate_schema_compatibility(previous, additive, "fixture")

        narrowed = copy.deepcopy(additive)
        narrowed["oneOf"][0]["required"] = ["gzip"]
        with self.assertRaisesRegex(generate_contract_bundle.BundleError, "required"):
            generate_contract_bundle.validate_schema_compatibility(previous, narrowed, "fixture")

        overlapping = {"oneOf": [{"type": "number"}, {"type": "integer"}]}
        with self.assertRaisesRegex(generate_contract_bundle.BundleError, "oneOf"):
            generate_contract_bundle.validate_schema_compatibility(
                overlapping, {"oneOf": [{"type": "number"}, {"type": "integer", "minimum": 1}]}, "fixture"
            )

    def test_reclassified_error_is_rejected(self) -> None:
        # Arrange
        bundle = copy.deepcopy(self.bundle)
        baseline_error = self.baseline["errors"][0]
        identity = (baseline_error.get("scope", "sdk"), baseline_error["code"])
        error = next(
            item
            for item in bundle["components"]["errors"]["errors"]
            if (item["scope"], item["code"]) == identity
        )
        error["category"] = "internal" if error["category"] != "internal" else "conflict"

        # Act / Assert
        with self.assertRaisesRegex(generate_contract_bundle.BundleError, "error removed or reclassified"):
            generate_contract_bundle.validate_compatibility(bundle, self.baseline)

    def test_changed_retry_semantics_are_rejected(self) -> None:
        bundle = copy.deepcopy(self.bundle)
        method = next(iter(bundle["components"]["retryCatalog"]["methods"]))
        bundle["components"]["retryCatalog"]["methods"][method]["idempotent"] = not bundle[
            "components"
        ]["retryCatalog"]["methods"][method]["idempotent"]

        with self.assertRaisesRegex(generate_contract_bundle.BundleError, "retry semantics changed"):
            generate_contract_bundle.validate_compatibility(bundle, self.baseline)

    def test_neutral_fixture_matches_bundle_contract(self) -> None:
        # Arrange
        fixture = generate_contract_bundle.read_json(
            ROOT / "contracts/1.0.0/fixtures/contract-bundle-neutral.json"
        )
        expected_errors = [
            {
                key: error[key]
                for key in ("scope", "code", "category", "retryable", "terminal", "pausable")
            }
            for error in self.bundle["components"]["errors"]["errors"]
        ]
        envelope = fixture["envelopes"][0]
        primitive = self.bundle["components"]["abi"]["primitives"][0]

        # Act
        canonical_samples = [
            (
                sample,
                generate_contract_bundle.canonical_bytes(sample["value"]).decode("utf-8"),
            )
            for sample in fixture["canonicalSamples"]
        ]

        # Assert
        self.assertEqual(
            fixture["contractDigest"], generate_contract_bundle.contract_bundle_digest(self.bundle)
        )
        self.assertEqual(
            fixture["errors"],
            expected_errors,
        )
        self.assertEqual(envelope["primitiveId"], primitive["id"])
        self.assertEqual(envelope["primitiveName"], primitive["name"])
        self.assertEqual(envelope["fields"], primitive["fields"])
        self.assertEqual(
            envelope["notifyFields"],
            self.bundle["components"]["abi"]["notifyFields"],
        )
        self.assertEqual(
            self.baseline["protobuf"],
            generate_contract_bundle.protobuf_field_numbers(),
        )
        for sample, canonical in canonical_samples:
            self.assertEqual(sample["canonicalUtf8"], canonical)
            self.assertEqual(sample["digest"], generate_contract_bundle.digest_text(canonical))

    def test_connector_evidence_relocation_preserves_contract_digest(self) -> None:
        # Arrange
        bundle = copy.deepcopy(self.bundle)
        original_digest = generate_contract_bundle.contract_bundle_digest(bundle)
        connectors = bundle["components"]["connectorStatus"]["connectors"]
        for connector in connectors:
            for field in ("evidence", "serviceTests"):
                if field not in connector:
                    continue
                connector[field] = [
                    path.replace("connectors/", "crates/connectors/", 1)
                    if path.startswith("connectors/")
                    else path
                    for path in connector.get(field, [])
                ]

        # Act
        relocated_digest = generate_contract_bundle.contract_bundle_digest(bundle)

        # Assert
        self.assertEqual(relocated_digest, original_digest)

    def test_error_registry_uses_scoped_identity_and_full_classification(self) -> None:
        # Arrange
        errors = self.bundle["components"]["errors"]["errors"]
        identities = [(error["scope"], error["code"]) for error in errors]

        # Act
        duplicate_identities = len(identities) != len(set(identities))
        scopes = {error["scope"] for error in errors}
        engine_codes = {error["code"] for error in errors if error["scope"] == "engine"}

        # Assert
        self.assertFalse(duplicate_identities)
        self.assertEqual(scopes, {"engine", "sdk"})
        self.assertEqual(len(engine_codes), 215)
        self.assertTrue(
            {
                "PLUGIN_SIDECAR_UNTRUSTED_UNSUPPORTED",
                "AUDIT_EVENT_INVALID",
                "AUDIT_EVENT_CONFLICT",
                "AUDIT_QUERY_INVALID",
                "AUDIT_CURSOR_INVALID",
                "AUDIT_STORAGE_UNAVAILABLE",
                "PROMISE_DURABILITY_UNAVAILABLE",
                "PROMISE_NOT_SETTLEABLE",
                "HOST_ADMISSION_PAUSED",
                "ADMIN_REVISION_CONFLICT",
                "ADMIN_COMMAND_CONFLICT",
                "ADMIN_RATE_LIMITED",
                "ADMIN_AUDIT_UNAVAILABLE",
                "ADMIN_UNAVAILABLE",
                "PINNED_DEPENDENCY_MISMATCH",
                "PINNED_DEPENDENCY_UNAVAILABLE",
                "WORKFLOW_CALL_DEPTH_EXCEEDED",
            }.issubset(engine_codes)
        )
        for error in errors:
            self.assertTrue(error["description"])
            self.assertTrue(error["recommendedAction"])

    def test_no_operator_initiated_worker_drain_exists_on_the_wire(self) -> None:
        # Arrange
        proto = (ROOT / "contracts/1.0.0/proto/flektor_admin_v1.proto").read_text(
            encoding="utf-8"
        )
        operations = json.loads(
            (ROOT / "contracts/1.0.0/operations.json").read_text(encoding="utf-8")
        )["hostAdminOperations"]

        # Act
        admin_rpcs = re.findall(r"^\s*rpc\s+([A-Za-z0-9_]+)\s*\(", proto, re.MULTILINE)
        worker_drain_operations = [
            operation["name"]
            for operation in operations
            if operation["name"] == "host.worker.drain"
        ]

        # Assert
        self.assertNotIn("DrainWorker", admin_rpcs)
        self.assertEqual(worker_drain_operations, [])

    def test_promise_control_operations_have_stable_retry_metadata(self) -> None:
        # Arrange
        operations = {
            operation["name"].rsplit(".", 1)[-1]: operation
            for operation in self.bundle["components"]["operations"]["controlOperations"]
        }
        retry_catalog = self.bundle["components"]["retryCatalog"]["methods"]

        # Act
        settle = operations["SettlePromise"]
        get = operations["GetPromise"]

        # Assert
        self.assertEqual(settle["keyFields"], ["idempotency_key"])
        self.assertTrue(settle["idempotent"])
        self.assertTrue(settle["receipt"])
        self.assertEqual(
            retry_catalog["flektor.control.v1.ControlService.SettlePromise"],
            {"idempotent": True, "receipt": True, "keyFields": ["idempotency_key"]},
        )
        self.assertEqual(get["keyFields"], [])
        self.assertFalse(get["receipt"])
        self.assertEqual(
            retry_catalog["flektor.control.v1.ControlService.GetPromise"],
            {"idempotent": True, "receipt": False},
        )

    def test_migration_apply_retry_uses_the_stable_command_id_receipt_key(self) -> None:
        # Arrange
        retry_catalog = self.bundle["components"]["retryCatalog"]["methods"]

        # Act
        plan = retry_catalog["flektor.control.v1.ControlService.PlanMigration"]
        apply = retry_catalog["flektor.control.v1.ControlService.ApplyMigration"]
        receipt = retry_catalog["flektor.control.v1.ControlService.GetMigrationReceipt"]

        # Assert
        self.assertEqual(plan, {"idempotent": True, "receipt": False})
        self.assertEqual(
            apply,
            {"idempotent": True, "receipt": True, "keyFields": ["command_id"]},
        )
        self.assertEqual(receipt, {"idempotent": True, "receipt": False})

    def test_archive_control_operations_are_registered_with_their_read_and_receipt_contracts(
        self,
    ) -> None:
        # Arrange
        reads = {
            operation["name"].rsplit(".", 1)[-1]: operation
            for operation in self.bundle["components"]["operations"]["controlReadOperations"]
        }
        writes = {
            operation["name"].rsplit(".", 1)[-1]: operation
            for operation in self.bundle["components"]["operations"]["controlOperations"]
        }

        # Act
        query = reads["QueryArchive"]
        detail = reads["GetArchivedExecution"]
        restore = writes["RestoreArchive"]

        # Assert
        self.assertEqual(query["dataSource"], "archive_store")
        self.assertEqual(detail["dataSource"], "archive_store")
        self.assertTrue(query["idempotent"])
        self.assertTrue(detail["idempotent"])
        self.assertTrue(restore["idempotent"])
        self.assertTrue(restore["receipt"])
        self.assertEqual(restore["keyFields"], ["command_id"])

    def test_audit_capability_digest_covers_redaction_and_idempotency_policy(self) -> None:
        # Arrange
        descriptor = next(
            item
            for item in self.bundle["components"]["capabilityDescriptors"]["capabilities"]
            if item["name"] == "flektor.audit.append.v1"
        )
        changed = copy.deepcopy(descriptor)
        changed["redaction"] = "allow_unchecked_payload"

        # Act
        actual = generate_contract_bundle.digest(
            {
                key: descriptor[key]
                for key in generate_contract_bundle.CAPABILITY_DESCRIPTOR_KEYS
            }
        )
        changed_digest = generate_contract_bundle.digest(
            {key: changed[key] for key in generate_contract_bundle.CAPABILITY_DESCRIPTOR_KEYS}
        )

        # Assert
        self.assertEqual(actual, descriptor["digest"])
        self.assertNotEqual(changed_digest, descriptor["digest"])

    def test_messaging_descriptors_cover_their_versioned_schemas(self) -> None:
        # Arrange
        descriptors = self.bundle["components"]["capabilityDescriptors"]["capabilities"]
        messaging_descriptors = [
            item
            for item in descriptors
            if item["name"]
            in {
                "flektor.messaging.publish.v1",
                "flektor.messaging.consume.v1",
                "flektor.messaging.ack.v1",
            }
        ]
        errors = self.bundle["components"]["errors"]["errors"]

        # Act
        error_codes = {
            error["code"] for error in errors if error["scope"] == "sdk"
        }

        # Assert
        self.assertEqual(len(messaging_descriptors), 3)
        for descriptor in messaging_descriptors:
            request_schema = ROOT / descriptor["requestSchema"]
            response_schema = ROOT / descriptor["responseSchema"]
            self.assertEqual(
                descriptor["requestSchemaDigest"],
                generate_contract_bundle.digest_text(
                    request_schema.read_text(encoding="utf-8")
                ),
            )
            self.assertEqual(
                descriptor["responseSchemaDigest"],
                generate_contract_bundle.digest_text(
                    response_schema.read_text(encoding="utf-8")
                ),
            )
            self.assertIn(descriptor["requestSchema"], self.bundle["layers"]["infrastructure"])
            self.assertIn(
                descriptor["responseSchema"], self.bundle["layers"]["infrastructure"]
            )
        self.assertIn("MESSAGING_OUTCOME_UNCERTAIN", error_codes)
        self.assertIn("MESSAGING_BACKPRESSURE", error_codes)

    def test_same_code_can_have_distinct_engine_and_sdk_owners(self) -> None:
        # Arrange
        errors = self.bundle["components"]["errors"]["errors"]

        # Act
        duplicate_code_scopes = {
            error["scope"]
            for error in errors
            if error["code"] == "INTERNAL"
        }

        # Assert
        self.assertEqual(duplicate_code_scopes, {"engine", "sdk"})

    def test_limits_json_matches_its_schema_and_has_unique_ids(self) -> None:
        # Arrange
        component = self.bundle["components"]["limits"]
        schema = generate_contract_bundle.read_json(
            ROOT / "contracts/1.0.0/schemas/limits.schema.json"
        )
        entries = component["limits"]

        # Act
        identifiers = [entry["id"] for entry in entries]

        # Assert
        self.assertEqual(component["version"], "1.0.0")
        self.assertEqual(component["schemaVersion"], 1)
        self.assertEqual(len(identifiers), len(set(identifiers)))
        self.assertIn("class", schema["properties"]["limits"]["items"]["required"])
        for entry in entries:
            self.assertIn(entry["class"], schema["properties"]["limits"]["items"]["properties"]["class"]["enum"])
            self.assertRegex(entry["id"], schema["properties"]["limits"]["items"]["properties"]["id"]["pattern"])

    def test_bundle_components_include_limits_and_digests_are_regenerated(self) -> None:
        # Arrange
        manifest = generate_contract_bundle.read_json(ROOT / "sdk/metadata/generated/generated-manifest.json")
        limits_path = generate_contract_bundle.COMPONENT_PATHS["limits"]
        schema_path = ROOT / "contracts/1.0.0/schemas/limits.schema.json"

        # Act
        limits_digest = generate_contract_bundle.digest_text(limits_path.read_text(encoding="utf-8"))
        schema_digest = generate_contract_bundle.digest_text(schema_path.read_text(encoding="utf-8"))

        # Assert
        self.assertIn("limits", self.bundle["components"])
        self.assertEqual(manifest["contractDigests"]["limits"], limits_digest)
        self.assertEqual(manifest["contractDigests"]["limitsSchema"], schema_digest)
        self.assertIn(
            "contracts/1.0.0/limits.json",
            self.bundle["layers"]["compatibility"],
        )

    def test_limits_schema_rejects_missing_or_unknown_class(self) -> None:
        # Arrange
        schema = generate_contract_bundle.read_json(
            ROOT / "contracts/1.0.0/schemas/limits.schema.json"
        )
        missing = copy.deepcopy(self.bundle)
        unknown = copy.deepcopy(self.bundle)
        del missing["components"]["limits"]["limits"][0]["class"]
        unknown["components"]["limits"]["limits"][0]["class"] = "operational"

        # Act
        enum = schema["properties"]["limits"]["items"]["properties"]["class"]["enum"]

        # Assert
        self.assertEqual(enum, ["contract", "safety-ceiling"])
        self.assertIn("class", schema["properties"]["limits"]["items"]["required"])
        self.assertFalse(schema["properties"]["limits"]["items"]["additionalProperties"])
        with self.assertRaisesRegex(generate_contract_bundle.BundleError, "limit class is invalid"):
            generate_contract_bundle.validate_bundle(missing)
        with self.assertRaisesRegex(generate_contract_bundle.BundleError, "limit class is invalid"):
            generate_contract_bundle.validate_bundle(unknown)

    def test_limits_renderer_normalizes_ids(self) -> None:
        # Arrange
        renderer = generate_contract_bundle.LimitsRenderer()
        cases = {
            "loopback.maxOptionsBytes": ("LOOPBACK_MAX_OPTIONS_BYTES", "LoopbackMaxOptionsBytes"),
            "bridge.status.ok": ("BRIDGE_STATUS_OK", "BridgeStatusOk"),
            "portBridge.maxBodyBytes": ("PORT_BRIDGE_MAX_BODY_BYTES", "PortBridgeMaxBodyBytes"),
            "bridge.abiMinor": ("BRIDGE_ABI_MINOR", "BridgeAbiMinor"),
        }

        # Act
        rendered = {
            limit_id: (
                renderer.constant_name(limit_id, "screaming_snake"),
                renderer.constant_name(limit_id, "pascal"),
            )
            for limit_id in cases
        }

        # Assert
        self.assertEqual(rendered, cases)

    def test_changing_a_limit_value_is_incompatible(self) -> None:
        # Arrange
        bundle = copy.deepcopy(self.bundle)
        baseline = generate_contract_bundle.compatibility_baseline(self.bundle)
        bundle["components"]["limits"]["limits"][0]["value"] += 1

        # Act
        with self.assertRaisesRegex(generate_contract_bundle.BundleError, "limit removed or changed") as caught:
            generate_contract_bundle.validate_compatibility(bundle, baseline)

        # Assert
        self.assertIn("limit removed or changed", str(caught.exception))

    def test_no_sdk_source_contains_the_duplicated_literals(self) -> None:
        # Arrange
        patterns = [
            re.compile(r"(?<![A-Za-z0-9_])(MAX_OPTIONS_BYTES|_MAX_OPTIONS_BYTES|maxOptionsBytes)\s*=\s*64\s*\*\s*1024"),
            re.compile(
                r"(?<![A-Za-z0-9_])(DEFAULT_STARTUP_TIMEOUT_MS|_DEFAULT_STARTUP_TIMEOUT_MS|defaultStartupTimeout)\s*=\s*(30_000|30\s*\*\s*time\.Second)"
            ),
            re.compile(
                r"(?<![A-Za-z0-9_])(MAX_STARTUP_TIMEOUT_MS|_MAX_STARTUP_TIMEOUT_MS|maxStartupTimeout)\s*=\s*(300_000|5\s*\*\s*time\.Minute)"
            ),
            re.compile(
                r"(?<![A-Za-z0-9_])(STOP_DEADLINE_MS|_STOP_DEADLINE_MS|stopDeadline)\s*=\s*(30_000|30\s*\*\s*time\.Second)"
            ),
            re.compile(r"(?<![A-Za-z0-9_])(MAX_BODY_BYTES|maxPortBridgeBodyBytes)\s*=\s*16\s*\*\s*1024\s*\*\s*1024"),
            re.compile(r"(?<![A-Za-z0-9_])(MIN_BLOB_CHUNK_BYTES|minBlobChunkBytes)\s*=\s*64\s*\*\s*1024"),
            re.compile(r"(?<![A-Za-z0-9_])(MAX_BLOB_CHUNK_BYTES|maxBlobChunkBytes)\s*=\s*(1024\s*\*\s*1024|1\s*\*\s*1024\s*\*\s*1024)"),
            re.compile(r"(?<![A-Za-z0-9_])DEFAULT_BLOB_CHUNK_BYTES\s*=\s*256\s*\*\s*1024"),
            re.compile(r"(?<![A-Za-z0-9_])(BRIDGE_STATUS_OK|_STATUS_OK)\s*=\s*0\b"),
            re.compile(r"(?<![A-Za-z0-9_])(NATIVE_BRIDGE_ABI_VERSION|_ABI_VERSION|abiVersion)\s*=\s*2\b"),
            re.compile(r"ABI_VERSION\s*=\s*2L"),
            re.compile(r"startup_timeout_ms\s*:\s*int\s*=\s*30_000"),
            re.compile(r"1\.\.300_000"),
            re.compile(r"LimitReader\([^\n]*16\s*\*\s*1024\s*\*\s*1024"),
        ]
        roots = [ROOT / "sdk/rust", ROOT / "sdk/typescript"]
        suffixes = {".rs", ".ts"}
        skipped = (
            "node_modules",
            "dist",
            "build",
            ".generated",
            "_generated",
            "generated",
            "__tests__",
            "tests",
            "test",
        )
        generated_names = {"limits.ts"}

        # Act
        hits = []
        for root in roots:
            for path in root.rglob("*"):
                if any(part in skipped or part.endswith(".test.ts") for part in path.parts):
                    continue
                if not path.is_file() or path.suffix not in suffixes:
                    continue
                if path.name.endswith("_test.go") or path.name.endswith("Test.kt") or path.name in generated_names:
                    continue
                text = path.read_text(encoding="utf-8", errors="ignore")
                for pattern in patterns:
                    if pattern.search(text):
                        hits.append(f"{path.relative_to(ROOT)}: {pattern.pattern}")

        # Assert
        self.assertEqual(hits, [])


if __name__ == "__main__":
    raise SystemExit(unittest.main())
