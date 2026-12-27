import re
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
GUIDE_PATH = ROOT / "docs" / "operations" / "data-handling.md"
SYMBOL_REFERENCE = re.compile(
    r"`((?:[A-Za-z0-9_.-]+/)+[A-Za-z0-9_.-]+\.rs)::([A-Za-z_][A-Za-z0-9_]*)`"
)


class TestDataHandlingDocumentation(unittest.TestCase):
    def test_every_cited_symbol_exists_in_the_tree(self):
        # Arrange
        guide = GUIDE_PATH.read_text(encoding="utf-8")
        references = SYMBOL_REFERENCE.findall(guide)

        # Act
        missing = []
        for relative_path, symbol in references:
            source_path = ROOT / relative_path
            if not source_path.is_file():
                missing.append(f"{relative_path}::{symbol} (file missing)")
                continue
            source = source_path.read_text(encoding="utf-8")
            declaration = re.compile(
                rf"\b(?:struct|enum|trait|type|fn)\s+{re.escape(symbol)}\b"
            )
            if declaration.search(source) is None:
                missing.append(f"{relative_path}::{symbol} (symbol missing)")

        # Assert
        self.assertTrue(references, "The guide must cite source symbols")
        self.assertEqual(missing, [])

    def test_guide_declares_what_it_does_not_cover(self):
        # Arrange
        guide = GUIDE_PATH.read_text(encoding="utf-8")

        # Act
        limits = [
            "not legal advice",
            "does not",
            "PostgreSQL",
            "Kafka",
            "Redis",
        ]

        # Assert
        for limit in limits:
            with self.subTest(limit=limit):
                self.assertIn(limit, guide)

    def test_guide_lists_both_profiles_and_every_data_class(self):
        # Arrange
        guide = GUIDE_PATH.read_text(encoding="utf-8")
        required_terms = [
            "Stateless profile",
            "PostgreSQL durable-production profile",
            "Storage and default lifetime",
            "Redaction",
            "PostgreSQL storage and purge scopes",
            "Redaction and deletion boundary",
            "Inputs and context",
            "Outputs and result",
            "Traces",
            "Snapshots",
            "Journal",
            "Idempotency",
            "Control receipts",
            "Shared state",
            "Business audit",
            "Event ingress",
        ]

        # Act
        missing_terms = [term for term in required_terms if term not in guide]

        # Assert
        self.assertEqual(missing_terms, [])

    def test_each_profile_table_contains_every_data_class(self):
        # Arrange
        guide = GUIDE_PATH.read_text(encoding="utf-8")
        data_classes = [
            "Inputs and context",
            "Outputs and result",
            "Traces",
            "Snapshots",
            "Journal",
            "Idempotency",
            "Control receipts",
            "Shared state",
            "Business audit",
            "Event ingress",
        ]
        profile_tables = [
            guide.split("## Stateless profile", maxsplit=1)[1].split(
                "## PostgreSQL durable-production profile", maxsplit=1
            )[0],
            guide.split("## PostgreSQL durable-production profile", maxsplit=1)[1],
        ]

        # Act
        missing_by_profile = [
            [data_class for data_class in data_classes if f"| {data_class} |" not in table]
            for table in profile_tables
        ]

        # Assert
        self.assertEqual(missing_by_profile, [[], []])

    def test_data_handling_guide_is_linked_from_required_documents(self):
        # Arrange
        linked_documents = [
            ROOT / "docs" / "README.md",
            ROOT / "docs" / "features" / "23-security.md",
            ROOT / "docs" / "guides" / "production.md",
        ]

        # Act
        missing_links = [
            str(document.relative_to(ROOT))
            for document in linked_documents
            if "data-handling.md" not in document.read_text(encoding="utf-8")
        ]

        # Assert
        self.assertEqual(missing_links, [])


if __name__ == "__main__":
    unittest.main()
