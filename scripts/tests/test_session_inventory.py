from __future__ import annotations

import copy
import hashlib
import unittest

from check_session_inventory import SessionInventory
from sync_session_rust_surface import api_surface, rust_declaration_row


class SessionInventoryTests(unittest.TestCase):
    def setUp(self) -> None:
        self.validator = SessionInventory()
        self.contract, self.inventory, self.scenarios, self.capabilities, self.manifest = (
            self.validator.load()
        )

    def validate(self, contract=None, inventory=None, scenarios=None, capabilities=None, manifest=None):
        return self.validator.validate(
            contract or self.contract,
            inventory or self.inventory,
            scenarios or self.scenarios,
            capabilities or self.capabilities,
            manifest or self.manifest,
        )

    def complete_rust_api_rows(self, inventory) -> None:
        api_path = self.validator.repository_root / "api/public-api/flektor-sdk/all-features.txt"
        api_lines = api_path.read_text(encoding="utf-8").splitlines()
        expected = {
            identity[1]
            for identity in api_surface(api_lines)
            if identity[0] == "api"
        }
        rows = inventory["currentSurface"]["rows"]
        present = {
            row[3]
            for row in rows
            if row[0] == "rust" and isinstance(row[3], str) and row[3].startswith("pub ")
        }
        rows.extend(
            rust_declaration_row(symbol)
            for symbol in sorted(expected - present)
        )

    def test_repository_session_contract_and_inventory_are_valid(self) -> None:
        self.assertEqual(self.validate(), [])

    def test_contract_declares_only_the_published_sdk_languages(self) -> None:
        contract = copy.deepcopy(self.contract)
        contract["languages"].append("python")
        errors = self.validate(contract=contract)
        self.assertTrue(any("Rust and TypeScript" in error for error in errors))

    def test_family_route_missing_for_a_language_is_rejected(self) -> None:
        contract = copy.deepcopy(self.contract)
        del contract["familyAccessors"]["typescript"]
        errors = self.validate(contract=contract)
        self.assertTrue(any("route is missing for language typescript" in error for error in errors))

    def test_core_operation_route_missing_for_a_language_is_rejected(self) -> None:
        contract = copy.deepcopy(self.contract)
        del contract["entrypointRoutes"]["typescript"]
        errors = self.validate(contract=contract)
        self.assertTrue(any("core.create" in error and "language typescript" in error for error in errors))

    def test_family_operation_unknown_to_capability_matrix_is_rejected(self) -> None:
        contract = copy.deepcopy(self.contract)
        contract["families"][0]["hostCapabilities"] = ["unknown-host-capability"]
        errors = self.validate(contract=contract)
        self.assertTrue(any("unknown Host capability" in error for error in errors))

    def test_family_capability_missing_from_typescript_is_rejected(self) -> None:
        capabilities = copy.deepcopy(self.capabilities)
        workflow = next(row for row in capabilities["rows"] if row["id"] == "graph-workflow-lifecycle")
        workflow["typescript"] = "not-applicable"
        errors = self.validate(capabilities=capabilities)
        self.assertTrue(any("unavailable in SDK languages: typescript" in error for error in errors))

    def test_required_common_behavior_scenario_cannot_be_omitted(self) -> None:
        scenarios = copy.deepcopy(self.scenarios)
        scenarios["scenarios"].pop()
        errors = self.validate(scenarios=scenarios)
        self.assertTrue(any("every required common behavior scenario" in error for error in errors))

    def test_generated_manifest_lists_session_sources(self) -> None:
        manifest = copy.deepcopy(self.manifest)
        manifest.pop("sessionSources")
        errors = self.validate(manifest=manifest)
        self.assertTrue(any("must list the session contract" in error for error in errors))

    def test_parity_matrix_requires_every_language_module_and_capability(self) -> None:
        inventory = copy.deepcopy(self.inventory)
        inventory["parity"].pop()
        errors = self.validate(inventory=inventory)
        self.assertTrue(any("Rust and TypeScript" in error for error in errors))

    def test_unavailable_parity_entry_requires_a_reason(self) -> None:
        inventory = copy.deepcopy(self.inventory)
        unavailable = next(row for row in inventory["parity"] if row["status"] == "unavailable")
        unavailable["reason"] = ""
        errors = self.validate(inventory=inventory)
        self.assertTrue(any("has no reason" in error for error in errors))

    def test_current_surface_requires_a_symbol_specific_consumer(self) -> None:
        inventory = copy.deepcopy(self.inventory)
        inventory["currentSurface"]["rows"][0][6] = "session.local-register-run"
        errors = self.validate(inventory=inventory)
        self.assertTrue(any("no symbol-specific consumer" in error for error in errors))

    def test_rfc020_12b_internal_worker_archive_does_not_replace_the_session_consumer(self) -> None:
        inventory = copy.deepcopy(self.inventory)
        rows = inventory["currentSurface"]["rows"]
        session_archive_index = next(
            index for index, row in enumerate(rows)
            if row[0] == "typescript" and row[1] == "property"
            and row[2] == "root.Flektor" and row[3] == "archive"
        )
        original_count = len(rows)

        # Keep the aggregate unchanged while exposing the symbol only on an internal type.
        rows[session_archive_index] = [
            "typescript",
            "property",
            "internal.Worker",
            "archive",
            "sdk/typescript/packages/sdk/src/runtime-api.ts",
            "integration.internal.Worker.archive",
            "surface.typescript.internal.Worker.archive",
        ]
        self.assertEqual(len(rows), original_count)

        errors = self.validate(inventory=inventory)

        self.assertTrue(
            any("installed session consumer is missing: TypeScript Flektor.archive" in error for error in errors)
        )

    def test_rfc020_12b_tracks_the_archive_wire_methods_by_operation_identity(self) -> None:
        contract = copy.deepcopy(self.contract)
        contract["controlWireMethods"].pop("archive.export")

        errors = self.validate(contract=contract)

        self.assertTrue(any("session route has no control wire method: archive.export" in error for error in errors))

    def test_non_exhaustive_rust_declaration_matches_its_api_baseline(self) -> None:
        inventory = copy.deepcopy(self.inventory)
        self.complete_rust_api_rows(inventory)
        symbol = "pub struct flektor_sdk::client::HostOptions"
        digest = hashlib.sha256(symbol.encode()).hexdigest()[:16]
        rows = inventory["currentSurface"]["rows"]
        rows[:] = [row for row in rows if row[3] != symbol]
        rows.append(
            [
                "rust",
                "type",
                "",
                symbol,
                "api/public-api/flektor-sdk/all-features.txt",
                "integration.rust.client",
                f"surface.rust.api.{digest}",
            ]
        )

        errors = self.validate(inventory=inventory)

        self.assertEqual(errors, [])

    def test_current_surface_rejects_a_missing_non_exhaustive_api_row(self) -> None:
        inventory = copy.deepcopy(self.inventory)
        self.complete_rust_api_rows(inventory)
        symbol = "pub struct flektor_sdk::client::HostOptions"
        rows = inventory["currentSurface"]["rows"]
        rows[:] = [row for row in rows if row[3] != symbol]

        errors = self.validate(inventory=inventory)

        self.assertTrue(
            any("current Rust surface is missing" in error for error in errors)
        )

    def test_generated_location_requires_a_declared_proto_source(self) -> None:
        inventory = copy.deepcopy(self.inventory)
        row = next(
            row for row in inventory["currentSurface"]["rows"]
            if "/.generated/proto/" in row[4]
        )
        row[4] = row[4].replace("_pb.ts", "_missing_pb.ts")

        errors = self.validate(inventory=inventory)

        self.assertTrue(any("source file is missing" in error for error in errors))

    def test_current_surface_rejects_duplicate_symbols_and_missing_owner_types(self) -> None:
        inventory = copy.deepcopy(self.inventory)
        method = next(
            row for row in inventory["currentSurface"]["rows"]
            if row[0] == "rust" and row[1] == "method" and not row[3].startswith("pub ")
        )
        inventory["currentSurface"]["rows"].append(copy.deepcopy(method))
        inventory["currentSurface"]["rows"] = [
            row for row in inventory["currentSurface"]["rows"]
            if not (row[0] == method[0] and row[1] == "type" and row[3] == method[2])
        ]
        errors = self.validate(inventory=inventory)
        self.assertTrue(any("symbol is duplicated" in error for error in errors))
        self.assertTrue(any("no public owner type" in error for error in errors))

    def test_current_rust_declaration_must_match_the_verified_api_baseline(self) -> None:
        inventory = copy.deepcopy(self.inventory)
        declaration = next(
            row for row in inventory["currentSurface"]["rows"]
            if row[0] == "rust" and row[3].startswith("pub fn ")
        )
        declaration[1] = "type"
        declaration[3] += " invented"
        errors = self.validate(inventory=inventory)
        self.assertTrue(any("invalid metadata" in error for error in errors))
        self.assertTrue(any("absent from its public API baseline" in error for error in errors))


if __name__ == "__main__":
    raise SystemExit(unittest.main())
