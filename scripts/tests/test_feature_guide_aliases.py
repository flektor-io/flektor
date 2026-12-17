import importlib.util
import unittest
from pathlib import Path


MODULE_PATH = Path(__file__).resolve().parents[1] / "internal/generate_feature_guide_aliases.py"
SPEC = importlib.util.spec_from_file_location("generate_feature_guide_aliases", MODULE_PATH)
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


class FeatureGuideAliasesTest(unittest.TestCase):
    def test_alias_preserves_explicit_and_generated_heading_anchors(self):
        source = """<a id=\"legacy-title\"></a>
# Feature title
## Setup
## Setup
"""

        alias = MODULE.render_alias("old-guide.md", "new-guide.md", source)

        self.assertIn("[new-guide.md](new-guide.md)", alias)
        self.assertIn('<a id="legacy-title"></a>', alias)
        self.assertIn('<a id="feature-title"></a>', alias)
        self.assertIn('<a id="setup-1"></a>', alias)

    def test_compatibility_table_replaces_only_the_marked_region(self):
        source = f"before\n{MODULE.START}\nstale\n{MODULE.END}\nafter\n"
        replacement = MODULE.render_table({"old.md": "new.md"})

        result = MODULE.replace_table(source, replacement)

        self.assertIn("before\n", result)
        self.assertIn("[`old.md`](old.md)", result)
        self.assertTrue(result.endswith("\nafter\n"))
        self.assertNotIn("stale", result)


if __name__ == "__main__":
    unittest.main()
