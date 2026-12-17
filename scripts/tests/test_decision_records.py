import importlib.util
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch


MODULE_PATH = Path(__file__).resolve().parents[1] / "internal/generate_decision_records.py"
SPEC = importlib.util.spec_from_file_location("generate_decision_records", MODULE_PATH)
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


class DecisionRecordsTest(unittest.TestCase):
    def test_legacy_anchors_match_heading_and_explicit_anchor_rules(self):
        source = """<a id=\"old-link\"></a>
# Mixed `Code` & More
## Repeated title
## Repeated title
"""

        self.assertEqual(
            MODULE.legacy_anchors(source),
            ["old-link", "mixed-code-more", "repeated-title", "repeated-title-1"],
        )

    def test_closed_rfc_policy_omits_performance_and_build_speed_work(self):
        for name in (
            "RFC-PERF-20-example.md",
            "RFC-DEV-00-dev-loop-measurement.md",
            "RFC-DEV-04-build-and-test-speed-experiments.md",
            "RFC-DEV-05-disk-governance.md",
            "RFC-CONC-02-future-size-and-default-stacks.md",
        ):
            self.assertFalse(
                MODULE._eligible(Path(name), "Complete (2026-12-01)."),
                name,
            )

        self.assertFalse(
            MODULE._eligible(Path("RFC-CONC-01-example.md"), "Implemented; WP6 remains gated."),
        )
        self.assertFalse(
            MODULE._eligible(Path("RFC-OPS-00-example.md"), "Implementation complete; acceptance pending."),
        )
        self.assertFalse(
            MODULE._eligible(
                Path("RFC-OPS-00-example.md"),
                "Implementation complete. Do not treat this RFC's acceptance validation as complete until the walkthrough is recorded.",
            ),
        )
        self.assertTrue(
            MODULE._eligible(
                Path("RFC-DEV-01-example.md"),
                "Complete. Focused acceptance passes; repository-wide validation remains pending for CI.",
            ),
        )
        self.assertTrue(
            MODULE._eligible(Path("RFC-ARCH-00-example.md"), "Complete (2026-12-01)."),
        )

    def test_pointer_keeps_all_recorded_anchors_and_links_to_the_record(self):
        record = {
            "id": "API-00",
            "title": "An evolvable public surface",
            "status": "Implemented 2026-12-03.",
            "legacyAnchors": ["summary", "implementation-record", "old-reference"],
            "source": "docs/RFC/RFC-API-00-evolvable-public-surface.md",
        }

        pointer = MODULE.render_pointer(record)

        self.assertIn("../architecture/decisions/API-00-evolvable-public-surface.md", pointer)
        for anchor in record["legacyAnchors"]:
            self.assertIn(f'<a id="{anchor}"></a>', pointer)

    def test_stale_generated_records_are_identified_for_removal(self):
        with tempfile.TemporaryDirectory() as directory:
            decision_root = Path(directory)
            index_path = decision_root / "README.md"
            expected = decision_root / "API-00-example.md"
            stale = decision_root / "OPS-00-example.md"
            index_path.touch()
            expected.touch()
            stale.touch()

            with patch.object(MODULE, "DECISION_ROOT", decision_root), patch.object(
                MODULE, "INDEX_PATH", index_path
            ):
                self.assertEqual(
                    MODULE.stale_record_paths(
                        [{"source": "docs/RFC/RFC-API-00-example.md"}]
                    ),
                    [stale],
                )

    def test_record_extracts_short_context_decision_and_compatibility(self):
        path = MODULE.ROOT / "docs/RFC/RFC-TEST-99-example.md"
        source = """# RFC TEST-99: Example decision

**Status:** Rejected 2026-12-01. No implementation was started.

## Summary

The proposal would add a second authoring path with overlapping behavior.

## Decided design

The owner rejected the second authoring path and retained the existing SDK surface.

## Validation

The review checked the current authoring contract and public API baseline.

## Compatibility

No API or serialized contract changed.
"""
        with patch.object(MODULE, "_commit_for", return_value="a" * 40):
            record = MODULE.extract_record(path, source)

        self.assertEqual(record["id"], "TEST-99")
        self.assertEqual(record["outcome"], "Rejected")
        self.assertIn("second authoring path", record["context"])
        self.assertIn("retained the existing SDK surface", record["decision"])
        self.assertIn("No API or serialized contract changed", record["consequences"])


if __name__ == "__main__":
    unittest.main()
