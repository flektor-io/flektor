from __future__ import annotations

import subprocess
import tempfile
import unittest
from pathlib import Path

from maintainability_report import LARGE_FILE_LINES, MaintainabilityReport


class MaintainabilityReportTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory(prefix="flektor maintainability ")
        self.addCleanup(temporary.cleanup)
        self.repository = Path(temporary.name)
        self.write("orders/Cargo.toml", '[package]\nname = "orders"\n')
        self.write("orders/src/lib.rs", "pub struct Order;\n\nfn existing(order: &Order) {}\n")
        self.git("init", "--quiet")
        self.git("add", ".")
        self.git("-c", "user.name=t", "-c", "user.email=t@localhost", "commit", "--quiet", "-m", "base")

    def git(self, *arguments: str) -> None:
        subprocess.run(["git", "-C", str(self.repository), *arguments], check=True, capture_output=True)

    def write(self, path: str, text: str) -> None:
        target = self.repository / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")

    def findings(self):
        return MaintainabilityReport(self.repository, "HEAD").findings()

    def test_an_unchanged_tree_has_no_findings(self) -> None:
        self.assertEqual(self.findings(), [])

    def test_misplaced_behavior_names_the_owner_type_and_line(self) -> None:
        self.write(
            "orders/src/lib.rs",
            "pub struct Order;\n\nfn existing(order: &Order) {}\n\nfn total(\n    order: &mut Order,\n) -> u32 { 1 }\n",
        )

        (finding,) = self.findings()

        self.assertEqual((finding.path, finding.line, finding.owner), ("orders/src/lib.rs", 5, "orders"))
        self.assertIn("new free function `total`", finding.message)
        self.assertIn("`Order`", finding.remediation)

    def test_helpers_over_foreign_types_are_reported_without_an_owner(self) -> None:
        self.write("orders/src/hex.rs", "fn nibble(value: u8) {}\nfn joined(values: Vec<u8>) {}\n")

        findings = self.findings()

        self.assertEqual(len(findings), 2)
        for finding in findings:
            self.assertIn("No owning type is evident", finding.remediation)

    def test_moved_functions_and_test_sources_are_not_reported(self) -> None:
        self.write("orders/src/lib.rs", "pub struct Order;\nmod moved;\n")
        self.write("orders/src/moved.rs", "fn existing(order: &Order) {}\n")
        self.write("orders/tests/flow.rs", "fn helper() {}\n")

        self.assertEqual(self.findings(), [])

    def test_growth_is_reported_only_for_a_large_file(self) -> None:
        self.write("orders/src/small.rs", "// line\n" * (LARGE_FILE_LINES - 1))
        self.write("orders/src/large.rs", "// line\n" * LARGE_FILE_LINES)

        (finding,) = self.findings()

        self.assertEqual(finding.path, "orders/src/large.rs")
        self.assertIn(f"grew from 0 to {LARGE_FILE_LINES} lines", finding.message)

    def test_an_unknown_base_is_an_error(self) -> None:
        with self.assertRaises(RuntimeError):
            MaintainabilityReport(self.repository, "missing-revision")


if __name__ == "__main__":
    unittest.main()
