#!/usr/bin/env python3

"""Validate the shared SDK session contract, inventory, and behavior scenarios."""

from __future__ import annotations

import hashlib
import json
import re
import sys
from pathlib import Path
from typing import Any

from sync_session_rust_surface import public_declaration


ROOT = Path(__file__).resolve().parents[2]
LANGUAGES = ("rust", "typescript")
SESSION_SOURCES = (
    "sdk/metadata/inventory/session-contract.json",
    "sdk/metadata/inventory/session-inventory.json",
    "sdk/metadata/conformance/session-scenarios.json",
)
# The TypeScript build writes these modules from the proto sources its generator declares.
PROTO_GENERATOR = "sdk/typescript/scripts/generate-contracts.ts"
GENERATED_PROTO_MARKER = "/.generated/proto/"
GENERATED_PROTO_SUFFIX = "_pb.ts"
PROTO_SOURCE_ENTRY = re.compile(r"'([^']+\.proto)':\s*'([^']+\.proto)'")


class SessionInventory:
    """Load and validate the common SDK session contract and its source inventory."""

    def __init__(self, repository_root: Path = ROOT) -> None:
        self.repository_root = repository_root

    def load_json(self, path: str) -> Any:
        return json.loads((self.repository_root / path).read_text(encoding="utf-8"))

    def load(self) -> tuple[dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any], dict[str, Any]]:
        contract = self.load_json("sdk/metadata/inventory/session-contract.json")
        inventory = self.load_json("sdk/metadata/inventory/session-inventory.json")
        scenarios = self.load_json("sdk/metadata/conformance/session-scenarios.json")
        capability_matrix = self.load_json("contracts/1.0.0/sdk-capability-matrix.json")
        generated_manifest = self.load_json("sdk/metadata/generated/generated-manifest.json")
        return contract, inventory, scenarios, capability_matrix, generated_manifest

    def validate(
        self,
        contract: dict[str, Any],
        inventory: dict[str, Any],
        scenarios: dict[str, Any],
        capability_matrix: dict[str, Any],
        generated_manifest: dict[str, Any],
    ) -> list[str]:
        errors: list[str] = []
        contract_languages = contract.get("languages")
        if contract_languages != list(LANGUAGES):
            errors.append("contract languages must list Rust and TypeScript in canonical order")

        if not any(family.get("operations") for family in contract.get("families", []) if isinstance(family, dict)):
            errors.append("contract must declare core and family operations")
        self.validate_route_templates(contract, errors)
        self.validate_host_capabilities(contract, capability_matrix, errors)
        self.validate_scenarios(contract, scenarios, errors)
        self.validate_parity(inventory, errors)
        self.validate_current_surface(inventory, errors)
        self.validate_generated_sources(generated_manifest, errors)
        return errors

    def validate_route_templates(self, contract: dict[str, Any], errors: list[str]) -> None:
        accessors = contract.get("familyAccessors")
        entrypoints = contract.get("entrypointRoutes")
        core = contract.get("core", {})
        core_operations = core.get("operations", []) if isinstance(core, dict) else []
        families = contract.get("families", [])
        route_tokens = {
            "rust": ("{family}", "{snake_case_method}", "{operation}"),
            "typescript": ("{family}", "{camelCaseMethod}", "{operation}"),
        }
        for language in LANGUAGES:
            family_route = accessors.get(language) if isinstance(accessors, dict) else None
            entrypoint_route = entrypoints.get(language) if isinstance(entrypoints, dict) else None
            family_token, method_token, operation_token = route_tokens[language]
            if not isinstance(entrypoint_route, str) or operation_token not in entrypoint_route:
                for operation in core_operations:
                    errors.append(
                        f"contract operation route is missing for language {language}: core.{operation}"
                    )
            if not isinstance(family_route, dict):
                family_route = {}
            accessor = family_route.get("accessor")
            method = family_route.get("operation")
            if not isinstance(accessor, str) or family_token not in accessor:
                for family in families if isinstance(families, list) else []:
                    if isinstance(family, dict):
                        for operation in family.get("operations", []):
                            errors.append(
                                f"contract operation route is missing for language {language}: "
                                f"{family.get('id')}.{operation}"
                            )
                continue
            if not isinstance(method, str) or method_token not in method:
                for family in families if isinstance(families, list) else []:
                    if isinstance(family, dict):
                        for operation in family.get("operations", []):
                            errors.append(
                                f"contract operation route is missing for language {language}: "
                                f"{family.get('id')}.{operation}"
                            )

    def validate_host_capabilities(
        self,
        contract: dict[str, Any],
        capability_matrix: dict[str, Any],
        errors: list[str],
    ) -> None:
        rows = capability_matrix.get("rows")
        capability_rows = {
            row["id"]: row
            for row in rows
            if isinstance(row, dict) and isinstance(row.get("id"), str)
        } if isinstance(rows, list) else {}
        families = contract.get("families", [])
        if not isinstance(families, list):
            errors.append("contract families must be an array")
            return
        family_ids: set[str] = set()
        for family in families:
            if not isinstance(family, dict):
                errors.append("contract family must be an object")
                continue
            family_id = family.get("id")
            operations = family.get("operations")
            capabilities = family.get("hostCapabilities")
            if not isinstance(family_id, str) or not family_id or family_id in family_ids:
                errors.append(f"contract family identifier is invalid or duplicated: {family_id!r}")
            else:
                family_ids.add(family_id)
            if not isinstance(operations, list) or not operations:
                errors.append(f"contract family {family_id!r} must declare operations")
            if not isinstance(capabilities, list) or not capabilities:
                errors.append(f"contract family {family_id!r} must declare Host capabilities")
                continue
            for capability in capabilities:
                row = capability_rows.get(capability)
                if row is None:
                    errors.append(f"family operation references unknown Host capability: {capability!r}")
                    continue
                unavailable = [
                    language
                    for language in LANGUAGES
                    if row.get(language) in {"Rust-only", "not-applicable", "planned"}
                ]
                if unavailable:
                    errors.append(
                        f"family capability {capability!r} is unavailable in SDK languages: "
                        f"{', '.join(unavailable)}"
                    )

    def validate_scenarios(
        self,
        contract: dict[str, Any],
        scenarios: dict[str, Any],
        errors: list[str],
    ) -> set[str]:
        required = contract.get("requiredScenarioIds")
        rows = scenarios.get("scenarios")
        if not isinstance(required, list) or not all(isinstance(item, str) for item in required):
            errors.append("contract requiredScenarioIds must be an array of identifiers")
            required = []
        if not isinstance(rows, list):
            errors.append("session scenarios must be an array")
            return set()
        found: set[str] = set()
        family_ids = {
            family.get("id")
            for family in contract.get("families", [])
            if isinstance(family, dict) and isinstance(family.get("id"), str)
        }
        for scenario in rows:
            if not isinstance(scenario, dict):
                errors.append("session scenario must be an object")
                continue
            scenario_id = scenario.get("id")
            if not isinstance(scenario_id, str) or not scenario_id or scenario_id in found:
                errors.append(f"session scenario identifier is invalid or duplicated: {scenario_id!r}")
                continue
            found.add(scenario_id)
            families = scenario.get("families")
            if not isinstance(families, list) or any(family not in family_ids for family in families):
                errors.append(f"session scenario {scenario_id!r} references an unknown family")
        if set(required) != found:
            errors.append("session scenarios must declare every required common behavior scenario exactly once")
        return found

    def validate_generated_sources(self, manifest: dict[str, Any], errors: list[str]) -> None:
        sources = manifest.get("sessionSources")
        if sources != list(SESSION_SOURCES):
            errors.append("generated manifest must list the session contract, inventory, and scenario sources")
            return
        for source in sources:
            if not (self.repository_root / source).is_file():
                errors.append(f"generated manifest lists a missing session source: {source}")

    def has_surface_source(self, location: str) -> bool:
        """Accept a generated module, absent from a clean checkout, when its proto exists."""
        _, marker, module = location.partition(GENERATED_PROTO_MARKER)
        if not marker or not module.endswith(GENERATED_PROTO_SUFFIX):
            return (self.repository_root / location).is_file()
        generator = (self.repository_root / PROTO_GENERATOR).read_text(encoding="utf-8")
        sources = dict(PROTO_SOURCE_ENTRY.findall(generator))
        source = sources.get(module.removesuffix(GENERATED_PROTO_SUFFIX) + ".proto")
        return source is not None and (self.repository_root / source).is_file()

    def validate_current_surface(self, inventory: dict[str, Any], errors: list[str]) -> None:
        surface = inventory.get("currentSurface")
        columns = [
            "language", "kind", "owner", "symbol", "currentLocation", "targetRoute", "consumerTestId",
        ]
        if not isinstance(surface, dict) or surface.get("columns") != columns:
            errors.append("current surface must declare its canonical row schema")
            return
        tests = surface.get("consumerTests")
        if not isinstance(tests, dict) or set(tests) != set(LANGUAGES):
            errors.append("current surface consumer tests must cover Rust and TypeScript")
            tests = {}
        for language, test in tests.items():
            if not isinstance(test, dict):
                errors.append(f"current surface consumer is invalid: {language}")
                continue
            path, name = test.get("file"), test.get("test")
            if not isinstance(path, str) or not (self.repository_root / path).is_file():
                errors.append(f"current surface consumer file is missing: {language}")
            elif not isinstance(name, str) or not name or name not in (self.repository_root / path).read_text():
                errors.append(f"current surface consumer test is missing: {language}")
        rows = surface.get("rows")
        if not isinstance(rows, list) or not rows:
            errors.append("current surface rows must be a nonempty array")
            return
        symbols: set[tuple[str, str, str, str]] = set()
        types: set[tuple[str, str]] = set()
        languages: set[str] = set()
        consumers: set[str] = set()
        rust_api_path = "api/public-api/flektor-sdk/all-features.txt"
        rust_api_lines = {
            declaration
            for line in (self.repository_root / rust_api_path).read_text().splitlines()
            if (declaration := public_declaration(line)) is not None
        }
        tracked_rust_declarations = {
            row[3]
            for row in rows
            if isinstance(row, list)
            and len(row) > 3
            and row[0] == "rust"
            and isinstance(row[3], str)
            and row[3].startswith("pub ")
        }
        missing_rust_declarations = rust_api_lines - tracked_rust_declarations
        if missing_rust_declarations:
            errors.append(
                "current Rust surface is missing "
                f"{len(missing_rust_declarations)} public API declarations"
            )
        for row in rows:
            if not isinstance(row, list) or len(row) != len(columns) or not all(isinstance(value, str) for value in row):
                errors.append("current surface row does not match its declared columns")
                continue
            language, kind, owner, symbol, location, target, consumer = row
            key = (language, kind, owner, symbol)
            if language not in LANGUAGES or kind not in {"type", "method", "function"} or not symbol:
                errors.append(f"current surface symbol is invalid: {key}")
            if key in symbols:
                errors.append(f"current surface symbol is duplicated: {key}")
            symbols.add(key)
            languages.add(language)
            if kind == "type":
                if owner:
                    errors.append(f"current surface type has a method owner: {key}")
                types.add((language, symbol))
            if not self.has_surface_source(location):
                errors.append(f"current surface source file is missing: {key}")
            if not target:
                errors.append(f"current surface destination is missing: {key}")
            rust_declaration = language == "rust" and symbol.startswith("pub ")
            if rust_declaration:
                function = symbol.startswith(("pub fn ", "pub async fn ", "pub const fn "))
                public_type = symbol.startswith(("pub struct ", "pub enum ", "pub trait ", "pub type ", "pub use "))
                if not (function or public_type) or owner or kind != ("method" if function else "type"):
                    errors.append(f"current Rust declaration has invalid metadata: {symbol}")
                if location != rust_api_path or symbol not in rust_api_lines:
                    errors.append(f"current Rust declaration is absent from its public API baseline: {symbol}")
            expected_consumer = (
                "surface.rust.api." + hashlib.sha256(symbol.encode()).hexdigest()[:16]
                if rust_declaration
                else f"surface.{language}.{owner + '.' if owner else ''}{symbol}"
            )
            if consumer != expected_consumer:
                errors.append(f"current surface has no symbol-specific consumer test: {key}")
            if consumer in consumers:
                errors.append(f"current surface consumer identity is duplicated: {consumer}")
            consumers.add(consumer)
        for language, kind, owner, symbol in symbols:
            if kind == "method" and not (language == "rust" and symbol.startswith("pub ")) and (language, owner) not in types:
                errors.append(f"current surface method has no public owner type: {language}.{owner}.{symbol}")
        if languages != set(LANGUAGES):
            errors.append("current surface rows must cover Rust and TypeScript")

    def validate_parity(self, inventory: dict[str, Any], errors: list[str]) -> None:
        rows = inventory.get("parity")
        if not isinstance(rows, list):
            errors.append("inventory parity matrix must be an array")
            return
        expected = {
            (language, module, capability)
            for language in LANGUAGES
            for module in ("Graph", "Code")
            for capability in ("child-workflow", "continue-as-new")
        }
        found: set[tuple[str, str, str]] = set()
        for row in rows:
            if not isinstance(row, dict):
                errors.append("inventory parity row must be an object")
                continue
            key = (row.get("language"), row.get("module"), row.get("capability"))
            if key not in expected or key in found:
                errors.append(f"inventory parity row is unknown or duplicated: {key!r}")
                continue
            found.add(key)
            if row.get("status") not in {"available", "unavailable"}:
                errors.append(f"inventory parity row has an invalid status: {key!r}")
            for field in ("source", "test"):
                path = row.get(field)
                if not isinstance(path, str) or not (self.repository_root / path).is_file():
                    errors.append(f"inventory parity row {key!r} points to a missing {field}")
            evidence_field = "evidence" if row.get("status") == "available" else "reason"
            evidence = row.get(evidence_field)
            if not isinstance(evidence, str) or not evidence.strip():
                errors.append(f"inventory parity row {key!r} has no {evidence_field}")
        if found != expected:
            errors.append("inventory parity matrix must cover Rust and TypeScript for every module and capability")

    def report(self, errors: list[str], inventory: dict[str, Any]) -> str:
        if errors:
            return "\n".join(f"session inventory error: {error}" for error in errors)
        current = inventory.get("currentSurface", {}).get("rows", [])
        return f"Session contract valid: {len(current)} current Rust and TypeScript declarations."


def main() -> int:
    validator = SessionInventory()
    try:
        contract, inventory, scenarios, capability_matrix, generated_manifest = validator.load()
        errors = validator.validate(contract, inventory, scenarios, capability_matrix, generated_manifest)
    except (OSError, ValueError, json.JSONDecodeError) as error:
        print(f"session inventory error: {error}", file=sys.stderr)
        return 1
    report = validator.report(errors, inventory)
    print(report, file=sys.stderr if errors else sys.stdout)
    return 1 if errors else 0


if __name__ == "__main__":
    raise SystemExit(main())
