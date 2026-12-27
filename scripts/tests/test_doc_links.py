import re
import subprocess
import tempfile
import unittest
from pathlib import Path

from check_doc_links import DEFAULT_ROOTS, DocLinkChecker


ROOT = Path(__file__).resolve().parents[2]


class DocLinkCheckerTests(unittest.TestCase):
    def test_stale_inline_paths_are_reported_without_false_positives(self):
        # Arrange
        document = """`engine/src/lib.rs:12` `engine/src/{lib,model}.rs` `engine/src/lib.rs::name`
`engine/src/old.rs`
`engine/src/{lib,gone}.rs`
`engine/src/Lib.rs`
`engine/<name>/lib.rs` `engine/src/*.rs` `bash engine/src/old.rs` `https://host/engine/a.rs`
`other/src/old.rs` `target/report.json` `engine/src/` `engine/src/...rs`
`engine/src/old.rs` <!-- inline-path: removed in 2026 -->
```sh
`engine/src/old.rs`
```
"""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "engine/src").mkdir(parents=True)
            (root / "engine/examples").mkdir()
            for name in ("src/lib.rs", "src/model.rs", "examples/demo.rs"):
                (root / "engine" / name).write_text("", encoding="utf-8")
            (root / "examples").mkdir()
            (root / "target").mkdir()
            (root / "docs/architecture").mkdir(parents=True)
            (root / "docs/architecture/hidden-bridges.md").write_text("`engine/src/old.rs`\n", encoding="utf-8")
            (root / "guide.md").write_text(document, encoding="utf-8")
            (root / "engine/README.md").write_text("`examples/demo.rs`\n", encoding="utf-8")

            # Act
            stale = DocLinkChecker(root).stale_inline_paths([root])

        # Assert
        self.assertEqual(
            [(item.reference.line, item.reference.target) for item in stale],
            [(2, "engine/src/old.rs"), (3, "engine/src/gone.rs"), (4, "engine/src/Lib.rs")],
        )

    def test_broken_relative_link_is_reported_with_file_and_line(self):
        # Arrange
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "guide.md"
            source.write_text("# Guide\n[broken](missing.md)\n", encoding="utf-8")
            checker = DocLinkChecker(root)

            # Act
            broken = checker.check(checker.collect([source]))

        # Assert
        self.assertEqual(len(broken), 1)
        self.assertEqual(broken[0].reference.line, 2)
        self.assertIn("guide.md:2", str(broken[0]))

    def test_broken_anchor_is_reported(self):
        # Arrange
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "guide.md"
            destination = root / "target.md"
            source.write_text("[target](target.md#missing-section)\n", encoding="utf-8")
            destination.write_text("# Existing section\n", encoding="utf-8")
            checker = DocLinkChecker(root)

            # Act
            broken = checker.check(checker.collect([source]))

        # Assert
        self.assertEqual(len(broken), 1)
        self.assertIn("heading anchor", broken[0].reason)

    def test_valid_link_and_duplicate_heading_anchor_pass(self):
        # Arrange
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "guide.md"
            destination = root / "target.md"
            source.write_text("[target](target.md#api-1)\n", encoding="utf-8")
            destination.write_text("## API\n\n## API\n", encoding="utf-8")
            checker = DocLinkChecker(root)

            # Act
            broken = checker.check(checker.collect([source]))

        # Assert
        self.assertEqual(broken, [])

    def test_same_page_anchor_is_validated(self):
        # Arrange
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "guide.md"
            source.write_text("[section](#details)\n\n## Details\n", encoding="utf-8")
            checker = DocLinkChecker(root)

            # Act
            broken = checker.check(checker.collect([source]))

        # Assert
        self.assertEqual(broken, [])

    def test_external_urls_and_links_inside_code_fences_are_ignored(self):
        # Arrange
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "guide.md"
            source.write_text(
                "[external](https://example.com)\n```md\n[code](missing.md)\n```\n",
                encoding="utf-8",
            )
            checker = DocLinkChecker(root)

            # Act
            references = checker.collect([source])
            broken = checker.check(references)

        # Assert
        self.assertEqual(len(references), 1)
        self.assertEqual(broken, [])

    def test_reference_definition_is_checked(self):
        # Arrange
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "guide.md"
            destination = root / "target.md"
            source.write_text("[API][api]\n\n[api]: target.md#details\n", encoding="utf-8")
            destination.write_text("## Details\n", encoding="utf-8")
            checker = DocLinkChecker(root)

            # Act
            broken = checker.check(checker.collect([source]))

        # Assert
        self.assertEqual(broken, [])

    def test_broken_reference_link_is_reported_once_at_its_use(self):
        # Arrange
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "guide.md"
            source.write_text("[API][api]\n\n[api]: missing.md\n", encoding="utf-8")
            checker = DocLinkChecker(root)

            # Act
            broken = checker.check(checker.collect([source]))

        # Assert
        self.assertEqual(len(broken), 1)
        self.assertEqual(broken[0].reference.line, 1)

    def test_features_index_groups_current_guides(self):
        # Arrange
        index = (ROOT / "docs/features/README.md").read_text(encoding="utf-8")

        # Act
        links = set(re.findall(r"\]\((18-[^)]+\.md)\)", index))

        # Assert
        self.assertIn("18-connectors.md", links)
        self.assertIn("English", index)
        self.assertIn("commit messages", index)

    def test_no_markdown_references_nonexistent_flektor_crates_in_code_fences_marked_rust(self):
        # Arrange
        checker = DocLinkChecker(ROOT)
        roots = [Path(path) for path in DEFAULT_ROOTS]
        invalid_imports = []

        # Act
        for source in checker._markdown_files(roots):
            text = source.read_text(encoding="utf-8")
            rust_blocks = re.findall(r"^```rust[^\n]*\n(.*?)^```", text, re.MULTILINE | re.DOTALL)
            if any(re.search(r"\buse\s+flektor_(?:domain|adapters)\b", block) for block in rust_blocks):
                invalid_imports.append(source.relative_to(ROOT))

        # Assert
        self.assertEqual(invalid_imports, [])

    def test_external_doc_examples_compile_against_the_sdk_by_path(self):
        # Arrange
        manifest = ROOT / "sdk/rust/tests/external-doc-examples/Cargo.toml"

        # Act
        result = subprocess.run(
            ["cargo", "check", "--manifest-path", str(manifest), "--locked"],
            cwd=ROOT,
            capture_output=True,
            text=True,
        )

        # Assert
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)


if __name__ == "__main__":
    unittest.main()
