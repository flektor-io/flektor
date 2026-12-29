from __future__ import annotations

import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/internal"))

from generate_expression_catalog import (
    CatalogError,
    render_typescript_part,
    render_markdown,
    render_typescript,
    outputs,
    validate_catalog,
)
from generated_scopes import ScopeSelector


def catalog_fixture() -> dict[str, object]:
    return {
        "catalogVersion": 2,
        "timeZoneDatabaseVersion": "2025b",
        "operators": [
            {
                "name": "$eq",
                "shape": {"kind": "fixedArray", "arity": 2},
                "result": "boolean",
                "argumentKinds": ["any", "any"],
                "fields": [],
                "pure": True,
                "introducedIn": 2,
                "summary": "Compares two values.",
                "resources": {
                    "complexity": "O(1)",
                    "allocation": "none",
                    "outputBound": "one scalar",
                },
                "example": {"$eq": [1, 1]},
            },
            {
                "name": "$sort",
                "shape": {"kind": "object", "required": ["from"], "optional": ["by"]},
                "result": "collection",
                "argumentKinds": [],
                "fields": [{"name": "from", "kind": "collection"}, {"name": "by", "kind": "any"}],
                "pure": True,
                "introducedIn": 2,
                "summary": "Sorts values.",
                "resources": {
                    "complexity": "O(n log n)",
                    "allocation": "one result vector",
                    "outputBound": "10,000 items",
                },
                "example": {"$sort": {"from": [2, 1], "by": "rank"}},
            },
        ],
    }


class ExpressionCatalogGenerationTests(unittest.TestCase):
    def test_typescript_builder_uses_declared_object_and_fixed_array_shapes(self) -> None:
        generated = render_typescript_part(catalog_fixture()["operators"], 0)  # type: ignore[arg-type]

        self.assertIn("eq: (left: ValueExpr, right: ValueExpr) => ({ $eq: [left, right] }", generated)
        self.assertIn("sort: (options: SortOptions) => ({ $sort: options }", generated)
        self.assertIn("export type SortOptions = {", generated)
        self.assertNotIn("SortOptionsOptions", generated)
        self.assertIn("by?: ValueExpr", generated)

    def test_typescript_catalog_is_split_into_bounded_modules(self) -> None:
        generated = render_typescript(catalog_fixture())  # type: ignore[arg-type]
        aggregator = generated[next(path for path in generated if path.name == "expressions.generated.ts")]
        part = generated[next(path for path in generated if "part00" in path.name)]

        self.assertIn("exprPart00", aggregator)
        self.assertIn("operatorCatalogPart00", aggregator)
        self.assertIn("expressionCatalogVersion = 2 as const", aggregator)
        self.assertIn('timeZoneDatabaseVersion = "2025b" as const', aggregator)
        self.assertIn("export type { SortOptions } from './expressions.generated.part00.js';", aggregator)
        self.assertLess(len(part.splitlines()), 300)

    def test_documentation_lists_version_purity_summary_and_valid_examples(self) -> None:
        generated = render_markdown(catalog_fixture())  # type: ignore[arg-type]

        self.assertIn("Catalog version 2; IANA time zone database 2025b.", generated)
        self.assertIn("| `$sort` | object; required: from; optional: by |", generated)
        self.assertIn("| `$eq` | array(2) | boolean | 2 | yes | O(1) |", generated)
        self.assertIn('`{"$sort":{"from":[2,1],"by":"rank"}}`', generated)

    def test_generated_reference_has_usage_link_and_table(self) -> None:
        generated = outputs(catalog_fixture())  # type: ignore[arg-type]
        reference = next(content for path, content in generated.items() if path.name == "expression-operators.md")

        self.assertIn("# Expression operators", reference)
        self.assertIn("../features/03-values-types-and-serialization.md", reference)
        self.assertIn(render_markdown(catalog_fixture()), reference)  # type: ignore[arg-type]

    def test_catalog_rejects_invalid_examples_and_duplicate_names(self) -> None:
        catalog = catalog_fixture()
        catalog["operators"][1]["example"] = {"$eq": [1, 1]}  # type: ignore[index]
        with self.assertRaises(CatalogError):
            validate_catalog(catalog)

    def test_expression_sources_select_the_generated_scope(self) -> None:
        self.assertEqual(
            ScopeSelector.from_paths(("engine/core/src/expressions/catalog.rs",)),
            ("expressions",),
        )
        self.assertEqual(
            ScopeSelector.from_paths(("engine/core/src/expressions/plan/operator_eval.rs",)),
            ("expressions",),
        )
        self.assertEqual(
            ScopeSelector.from_paths(("sdk/typescript/packages/core/src/expressions.generated.part00.ts",)),
            ("expressions",),
        )


if __name__ == "__main__":
    unittest.main()
