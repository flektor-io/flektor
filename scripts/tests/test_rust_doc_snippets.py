from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

from verify_rust_doc_snippets import _make_bin, collect_snippets, extract_snippets


ROOT = Path(__file__).resolve().parents[2]


class RustDocumentationSnippetTests(unittest.TestCase):
    def test_documentation_scopes_contain_rust_examples(self) -> None:
        snippets = collect_snippets(ROOT)
        self.assertGreaterEqual(len(snippets), 10)
        self.assertTrue(any("README.crate.md" in str(snippet.path) for snippet in snippets))

    def test_ignored_example_requires_a_reason(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "guide.md"
            path.write_text("```rust,ignore\nlet _ = 1;\n```\n", encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "snippet-ignore reason"):
                extract_snippets(path)

    def test_bin_wrapper_keeps_imports_at_crate_scope(self) -> None:
        source = _make_bin("use std::time::Duration;\n\nlet _ = Duration::ZERO;\n")
        self.assertTrue(source.startswith("use std::time::Duration;"))
        self.assertIn("fn main() {", source)


if __name__ == "__main__":
    unittest.main()
