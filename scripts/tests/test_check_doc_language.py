import json
import re
import tempfile
import unittest
from pathlib import Path

from check_doc_links import DocLinkChecker
from check_doc_language import LanguageChecker


ROOT = Path(__file__).resolve().parents[2]


class LanguageCheckerTests(unittest.TestCase):
    def test_checker_flags_spanish_accents_and_function_words_outside_code_blocks(self):
        # Arrange
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "guide.md"
            source.write_text(
                "# Guide\n\nEl motor se ejecuta aquí.\n\n"
                "```text\nEl texto en código no se analiza.\n```\n",
                encoding="utf-8",
            )
            checker = LanguageChecker(root=root, include=("**/*.md",))

            # Act
            findings = checker.scan()

        # Assert
        self.assertEqual(len(findings), 1)
        self.assertEqual(findings[0].line, 3)
        self.assertEqual(findings[0].reason, "Spanish accent")

    def test_checker_flags_unaccented_spanish_prose(self):
        # Arrange
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "guide.md"
            source.write_text(
                "The engine validates workflow input before execution.\n\n"
                "Caso: el comando se ejecuta con timeout.\n",
                encoding="utf-8",
            )
            checker = LanguageChecker(root=root, include=("**/*.md",))

            # Act
            findings = checker.scan()

        # Assert
        self.assertEqual(len(findings), 1)
        self.assertEqual(findings[0].line, 3)
        self.assertEqual(findings[0].reason, "Spanish function-word density")

    def test_checker_respects_requested_exclusions_and_documented_exceptions(self):
        # Arrange
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            excluded = root / "docs" / "drafts" / "proposal.md"
            excepted = root / "docs" / "reports" / "legacy.md"
            included = root / "docs" / "features" / "guide.md"
            for path in (excluded, excepted, included):
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text("El documento está en español.\n", encoding="utf-8")
            exceptions = {"docs/reports/legacy.md": "Retained historical analysis pending removal."}
            checker = LanguageChecker(
                root=root,
                include=("**/*.md",),
                exclude=("docs/drafts/",),
                exceptions=exceptions,
            )

            # Act
            findings = checker.scan()

        # Assert
        self.assertEqual([finding.path for finding in findings], ["docs/features/guide.md"])

    def test_checker_ignores_legacy_anchor_slugs_but_scans_visible_prose(self):
        # Arrange
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "guide.md"
            source.write_text(
                '<a id="publicación-antigua"></a>\n'
                "The release guide is available here.\n\n"
                "El motor se ejecuta aquí.\n",
                encoding="utf-8",
            )
            checker = LanguageChecker(root=root, include=("**/*.md",))

            # Act
            findings = checker.scan()

        # Assert
        self.assertEqual(len(findings), 1)
        self.assertEqual(findings[0].line, 4)

    def test_checker_scans_rust_comments_but_ignores_string_and_raw_string_content(self):
        # Arrange
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "src" / "lib.rs"
            source.parent.mkdir()
            source.write_text(
                'let ordinary = "texto en español";\n'
                'let raw = r#"// comentario falso con acentos: canción"#;\n'
                '// El comentario explica la ejecución aquí.\n',
                encoding="utf-8",
            )
            checker = LanguageChecker(root=root, include=("**/*.rs",))

            # Act
            findings = checker.scan()

        # Assert
        self.assertEqual(len(findings), 1)
        self.assertEqual(findings[0].line, 3)

    def test_exception_file_requires_a_non_empty_reason(self):
        # Arrange
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            exception_file = root / "language-exceptions.json"
            exception_file.write_text(
                json.dumps({"formatVersion": 1, "exceptions": {"legacy.md": ""}}),
                encoding="utf-8",
            )

            # Act
            with self.assertRaisesRegex(ValueError, "non-empty reason"):
                LanguageChecker(root=root, exceptions_path=Path("language-exceptions.json"))

            # Assert
            self.assertTrue(exception_file.exists())

    def test_translated_files_keep_resolvable_links_and_anchors(self):
        # Arrange
        checker = DocLinkChecker(ROOT)
        roots = [
            ROOT / "README.md",
            ROOT / "AGENTS.md",
            ROOT / "CONTRIBUTING.md",
            ROOT / "RELEASE.md",
            ROOT / "docs/features",
            ROOT / "docs/releasing/README.md",
            ROOT / "docs/reference/glossary.md",
            ROOT / "scripts/README.md",
            ROOT / "sdk/typescript/README.md",
            ROOT / "sdk/typescript/packages/sdk/README.md",
        ]

        # Act
        broken = checker.check(checker.collect(roots))

        # Assert
        self.assertEqual(broken, [])

    def test_contract_strings_and_fixtures_are_unchanged(self):
        # Arrange
        spanish_contract = 'const ERROR: &str = "entrada inválida";'
        spanish_fixture = 'r#"{"label":"ejecución"}"#'
        source = (
            f"{spanish_contract}\n{spanish_fixture}\n"
            "// This comment describes the fixture.\n"
        )
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            rust_file = root / "fixture.rs"
            rust_file.write_text(source, encoding="utf-8")
            checker = LanguageChecker(root=root, include=("**/*.rs",))

            # Act
            findings = checker.scan()

        # Assert
        self.assertEqual(findings, [])
        self.assertIn(spanish_contract, source)
        self.assertIn(spanish_fixture, source)

    def test_language_policy_is_recorded_in_features_readme_agents_and_contributing(self):
        # Arrange
        documents = {
            "docs/features/README.md": (ROOT / "docs/features/README.md").read_text(encoding="utf-8"),
            "AGENTS.md": (ROOT / "AGENTS.md").read_text(encoding="utf-8"),
            "CONTRIBUTING.md": (ROOT / "CONTRIBUTING.md").read_text(encoding="utf-8"),
        }

        # Act
        policies = {
            name: "permanent documentation" in text.casefold() and "english" in text.casefold()
            for name, text in documents.items()
        }

        # Assert
        self.assertTrue(all(policies.values()), policies)
        self.assertIn("commit messages", documents["docs/features/README.md"])

    def test_glossary_defines_required_terms_and_terminology_is_consistent(self):
        # Arrange
        glossary = (ROOT / "docs/reference/glossary.md").read_text(encoding="utf-8")
        features = ROOT / "docs/features"
        required_terms = (
            "Host",
            "Worker",
            "Session",
            "Engine",
            "Core",
            "Module",
            "Extension",
            "Service",
            "Connector",
            "Provider",
            "Plugin",
            "Adapter",
            "Port",
            "Artifact",
            "Owner key",
            "Execution",
            "Run",
            "Scope",
        )
        required_layers = (
            "engine_domain",
            "engine_expressions",
            "engine_ports",
            "engine_application",
            "engine_runtime",
            "engine_adapters",
            "engine_composition",
            "engine_extension_api",
            "extensions_code",
            "plugins_api",
            "hosting",
            "transport",
            "infrastructure",
            "sdk_rust",
            "repository_tools",
        )

        # Act
        missing_terms = [
            term
            for term in required_terms
            if not re.search(rf"\b{re.escape(term)}\b", glossary, re.I)
        ]
        missing_layers = [layer for layer in required_layers if f"`{layer}`" not in glossary]
        confusing_host_runtime = []
        for path in features.rglob("*.md"):
            for line_number, line in enumerate(path.read_text(encoding="utf-8").splitlines(), start=1):
                if line.lstrip().startswith("#") and re.search(r"\bHost\s+runtime\b", line, re.I):
                    confusing_host_runtime.append(f"{path.relative_to(ROOT)}:{line_number}")

        # Assert
        self.assertEqual(missing_terms, [])
        self.assertEqual(missing_layers, [])
        self.assertEqual(confusing_host_runtime, [])
        self.assertIn("docs/reference/glossary.md", (ROOT / "README.md").read_text(encoding="utf-8"))
        self.assertIn("glossary.md", (ROOT / "docs/features/README.md").read_text(encoding="utf-8"))


if __name__ == "__main__":
    unittest.main()
