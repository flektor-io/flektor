from __future__ import annotations

import json
import re
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/internal"))

from generate_host_options_types import HostOptionsTypeGenerator, LANGUAGES, SCHEMA, SECTIONS
from generated_scopes import ScopeSelector
from regen_affected import RegenPlan


class HostOptionsTypeGenerationTests(unittest.TestCase):
    @staticmethod
    def host_options_section_surfaces() -> dict[str, set[str]]:
        rust = (ROOT / "sdk/rust/src/host/config.rs").read_text(encoding="utf-8")
        rust = rust.split("pub struct HostConfigEnvelope {", 1)[1].split("\n}", 1)[0]
        rust_sections = {
            re.sub(r"_(\w)", lambda match: match.group(1).upper(), name)
            for name in re.findall(r"^    (\w+):", rust, re.MULTILINE)
        }

        source = ROOT / "sdk/typescript/packages/sdk/src"
        typescript_sections: set[str] = set()
        # HostOptions is an intersection of the adapter sections and its own fields.
        for name, declaration in (
            ("adapter-sections.ts", "export type HostAdapterSections = {"),
            ("runtime-api.ts", "export type HostOptions = HostAdapterSections & {"),
        ):
            body = (source / name).read_text(encoding="utf-8")
            body = body.split(declaration, 1)[1].split("\n};", 1)[0]
            typescript_sections |= set(
                re.findall(r"^\s+readonly\s+(\w+)\??:", body, re.MULTILINE)
            )
        return {
            "rust": rust_sections & set(SECTIONS),
            "typescript": typescript_sections & set(SECTIONS),
        }

    def test_inventory_matches_schema_and_active_sdk_surfaces(self) -> None:
        schema = json.loads(SCHEMA.read_text(encoding="utf-8"))
        generator = HostOptionsTypeGenerator(schema)
        inventory = generator.inventory()
        outputs = {path.name: content for path, content in generator.outputs().items()}
        expected_fields = {
            path.rsplit(".", 1)[-1].removesuffix("[]")
            for section, paths in inventory["keys"].items()
            for path in paths
            # An array section lists its own item path, which names no field.
            if path.removesuffix("[]") != section
        }
        actual_fields = set(
            re.findall(
                r"^\s*readonly\s+([A-Za-z_$][\w$]*)\??:",
                outputs["host-options-types.generated.ts"],
                re.MULTILINE,
            )
        ) - {"path", "minimum", "maximum", "integer"}
        # The inventory lists no keys below the entries of a map such as the metric views.
        actual_fields -= {"buckets", "keepLabels", "required"}
        # The HTTP ingress routes have a field that shares its name with the range constraints.
        expected_fields.discard("path")

        self.assertEqual(inventory["sections"], list(SECTIONS))
        self.assertEqual(LANGUAGES, ("typescript",))
        self.assertEqual(inventory["languages"], {"typescript": inventory["keys"]})
        for language, sections in self.host_options_section_surfaces().items():
            # The TypeScript HostOptions type does not offer the audit section yet.
            missing = {"audit"} if language == "typescript" else set()
            self.assertEqual(set(SECTIONS) - sections, missing, language)
        all_keys = {path for section in inventory["keys"].values() for path in section}
        self.assertTrue(set(inventory["registryKeys"]).issubset(all_keys))
        self.assertEqual(actual_fields, expected_fields)

    def test_generator_emits_closed_security_types_and_range_constraints(self) -> None:
        schema = json.loads(SCHEMA.read_text(encoding="utf-8"))
        outputs = HostOptionsTypeGenerator(schema).outputs()
        rendered = {path.name: content for path, content in outputs.items()}
        typescript = rendered["host-options-types.generated.ts"]

        self.assertIn("export interface HostSecurityOptions {", typescript)
        self.assertIn("HOST_OPTIONS_RANGE_CONSTRAINTS", typescript)
        self.assertIn('path: "worker.concurrency"', typescript)
        self.assertIn(
            'export type AdminRole = "workflow_user" | "tenant_operator" | "migration_operator" | "host_administrator";',
            typescript,
        )
        self.assertFalse(any("python" in name or "go" in name or "kotlin" in name for name in rendered))

    def test_changed_host_options_schema_selects_type_and_contract_scopes(self) -> None:
        scopes = ScopeSelector.from_paths(
            ("contracts/1.0.0/schemas/host-options.schema.json",)
        )
        self.assertEqual(scopes, ("contracts", "host-options-types", "references", "schemas"))

    def test_changed_renderer_selects_host_options_type_scope(self) -> None:
        scopes = ScopeSelector.from_paths(
            ("scripts/internal/host_options_type_renderers.py",)
        )
        self.assertEqual(scopes, ("host-options-types",))

    def test_host_options_type_scope_runs_sdk_feature_check(self) -> None:
        steps = RegenPlan(ROOT, ("host-options-types",)).steps()
        self.assertIn(
            ("./scripts/check.sh", "sdk-features"),
            [step.arguments for step in steps],
        )


if __name__ == "__main__":
    unittest.main()
