import unittest
from pathlib import Path
from tempfile import TemporaryDirectory

from check_source_concentration import ConcentrationError, check_budget


class SourceConcentrationTests(unittest.TestCase):
    def test_shrink_is_allowed_and_growth_requires_a_review(self):
        with self.subTest("shrink"):
            with TemporaryDirectory() as directory:
                root = Path(directory)
                source = root / "src.rs"
                source.write_text("one\ntwo\nthree\n", encoding="utf-8")
                budget = {
                    "schemaVersion": 1,
                    "thresholdLines": 3,
                    "files": {"src.rs": {"lines": 4, "reason": "Existing source owner."}},
                }
                self.assertEqual(check_budget(root, budget), [])
                source.write_text("one\ntwo\nthree\nfour\nfive\n", encoding="utf-8")
                self.assertEqual(len(check_budget(root, budget)), 1)

    def test_other_checkouts_of_the_repository_are_not_measured(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            checkout = root / ".claude/worktrees/other"
            checkout.mkdir(parents=True)
            (checkout / "src.rs").write_text("one\ntwo\nthree\n", encoding="utf-8")
            budget = {"schemaVersion": 1, "thresholdLines": 3, "files": {}}
            self.assertEqual(check_budget(root, budget), [])

    def test_a_new_large_source_needs_a_reasoned_entry(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "new.rs").write_text("one\ntwo\nthree\n", encoding="utf-8")
            budget = {"schemaVersion": 1, "thresholdLines": 3, "files": {}}
            self.assertEqual(len(check_budget(root, budget)), 1)
            budget["files"] = {
                "new.rs": {"lines": 3, "reason": "A reviewed source owner."}
            }
            self.assertEqual(check_budget(root, budget), [])

    def test_a_blank_justification_is_rejected(self):
        with TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "src.rs").write_text("one\ntwo\nthree\n", encoding="utf-8")
            for reason in ("", "  \t"):
                with self.subTest(reason=reason):
                    budget = {
                        "schemaVersion": 1,
                        "thresholdLines": 3,
                        "files": {"src.rs": {"lines": 3, "reason": reason}},
                    }
                    with self.assertRaisesRegex(ConcentrationError, "reason is missing"):
                        check_budget(root, budget)


if __name__ == "__main__":
    unittest.main()
