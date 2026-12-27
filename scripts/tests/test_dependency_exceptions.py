import io
import json
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from datetime import date
from pathlib import Path
from unittest.mock import patch

from dependency_exceptions import (
    DependencyExceptionReport,
    ExceptionInputs,
    ExceptionReportCli,
    LockedGraph,
    Reach,
)


ROOT = Path(__file__).resolve().parents[2]
TODAY = date(2026, 10, 4)

DENY = """
[advisories]
ignore = [
  { id = "RUSTSEC-0000-0001", reason = "Parser reaches no untrusted input. Remove after upgrading." },
  { id = "RUSTSEC-0000-0002", reason = "Gone from the graph." },
  { id = "RUSTSEC-0000-0003", reason = "bincode is unmaintained, not vulnerable. Remove when dropped." },
  { id = "RUSTSEC-0000-0004", reason = "Only a dev-dependency of a test harness; never shipped." },
]
"""
AUDIT = '[advisories]\nignore = ["RUSTSEC-0000-0001"]\n'
DATED = """
[[exceptions]]
id = "RUSTSEC-0000-0001"
package = "parser"
reason = "Parser reaches no untrusted input."
expires = "2026-10-03"
owner = "Maintainers"
"""


def advisory(identifier, package, informational=None, cvss=None):
    return {
        "advisory": {"id": identifier, "package": package, "informational": informational, "cvss": cvss},
        "package": {"name": package, "version": "1.0.0"},
    }


def receipt(*items):
    return {
        "database": {"last-commit": "abc", "last-updated": "2026-10-03T00:00:00Z"},
        "vulnerabilities": {"list": [item for item in items if not item["advisory"]["informational"]]},
        "warnings": {"unmaintained": [item for item in items if item["advisory"]["informational"]]},
    }


ADVISORIES = (
    advisory("RUSTSEC-0000-0001", "parser", cvss="CVSS:3.1/AV:N/AC:L/PR:N/UI:N/S:U/C:H/I:H/A:H"),
    advisory("RUSTSEC-0000-0003", "bincode", informational="unmaintained"),
    advisory("RUSTSEC-0000-0004", "harness-runtime", informational="unmaintained"),
)


def graph(harness_reach=Reach.TEST_ONLY):
    return LockedGraph(
        {
            ("parser", "1.0.0"): Reach.SHIPPED,
            ("bincode", "1.0.0"): Reach.OPTIONAL,
            ("harness-runtime", "1.0.0"): harness_reach,
        }
    )


def build(harness_reach=Reach.TEST_ONLY, advisories=ADVISORIES, audit=AUDIT, dated=DATED):
    inputs = ExceptionInputs.parse(DENY, audit, dated, TODAY)
    report = DependencyExceptionReport(inputs, receipt(*advisories), graph(harness_reach), TODAY)
    return {row["id"]: row for row in report.to_json()["exceptions"]}


class DependencyExceptionReportTests(unittest.TestCase):
    def test_expired_entry_unmatched_id_informational_difference_and_shipped_dev_are_distinct(self):
        # Arrange
        baseline = build()

        # Act
        rows = build(harness_reach=Reach.SHIPPED)

        # Assert
        self.assertEqual(rows["RUSTSEC-0000-0001"]["flags"], ["expired"])
        self.assertEqual(rows["RUSTSEC-0000-0002"]["flags"], ["unmatched"])
        self.assertEqual(rows["RUSTSEC-0000-0003"]["flags"], ["informational-difference"])
        self.assertIn("test-only-claim-reachable", rows["RUSTSEC-0000-0004"]["flags"])
        self.assertNotIn("test-only-claim-reachable", baseline["RUSTSEC-0000-0004"]["flags"])

    def test_dev_dependency_reachable_through_an_optional_feature_is_flagged(self):
        rows = build(harness_reach=Reach.OPTIONAL)

        self.assertIn("test-only-claim-reachable", rows["RUSTSEC-0000-0004"]["flags"])

    def test_vulnerability_missing_from_a_tool_is_not_explained_away(self):
        rows = build(audit="[advisories]\nignore = []\n", dated="")

        row = rows["RUSTSEC-0000-0001"]
        self.assertEqual(row["flags"], ["unexplained-difference"])
        self.assertEqual(
            {name: item["explained"] for name, item in row["absent_from"].items()},
            {"cargo-audit": False, "dated-policy": False},
        )

    def test_vulnerability_without_severity_is_missing_evidence_for_the_dated_policy(self):
        advisories = (advisory("RUSTSEC-0000-0001", "parser"), *ADVISORIES[1:])

        rows = build(advisories=advisories, dated="")

        self.assertIn("unknown-severity", rows["RUSTSEC-0000-0001"]["flags"])

    def test_dated_entry_naming_another_package_is_unmatched(self):
        rows = build(dated=DATED.replace('package = "parser"', 'package = "other"'))

        self.assertIn("unmatched", rows["RUSTSEC-0000-0001"]["flags"])

    def test_lockfile_only_package_explains_its_absence_from_cargo_deny(self):
        inputs = ExceptionInputs.parse("[advisories]\nignore = []\n", AUDIT, "", TODAY)
        locked = LockedGraph({("parser", "1.0.0"): Reach.LOCKFILE_ONLY})

        report = DependencyExceptionReport(inputs, receipt(ADVISORIES[0]), locked, TODAY)

        absence = report.to_json()["exceptions"][0]["absent_from"]["cargo-deny"]
        self.assertTrue(absence["explained"])

    def test_metadata_is_merged_and_missing_evidence_is_named(self):
        rows = build()

        self.assertEqual(rows["RUSTSEC-0000-0001"]["owner"], "Maintainers")
        self.assertEqual(rows["RUSTSEC-0000-0001"]["review_by"], "2026-10-03")
        self.assertEqual(rows["RUSTSEC-0000-0001"]["removal_condition"], ["Remove after upgrading."])
        self.assertEqual(rows["RUSTSEC-0000-0003"]["missing_evidence"], ["owner", "review date"])
        self.assertEqual(
            rows["RUSTSEC-0000-0002"]["missing_evidence"], ["owner", "review date", "removal condition"]
        )

    def test_graph_classifies_each_locked_package_by_its_widest_reach(self):
        locked = LockedGraph.from_sets(
            locked={("a", "1"), ("b", "1"), ("c", "1"), ("d", "1")},
            shipped={("a", "1")},
            optional={("a", "1"), ("b", "1")},
            everything={("a", "1"), ("b", "1"), ("c", "1")},
        )

        self.assertEqual(
            [locked.reach[(name, "1")] for name in "abcd"],
            [Reach.SHIPPED, Reach.OPTIONAL, Reach.TEST_ONLY, Reach.LOCKFILE_ONLY],
        )

    def test_receipt_without_a_feed_date_is_rejected(self):
        inputs = ExceptionInputs.parse(DENY, AUDIT, DATED, TODAY)

        with self.assertRaises(ValueError):
            DependencyExceptionReport(inputs, {"vulnerabilities": {"list": []}}, graph(), TODAY)

    def test_cli_reports_without_gating_and_leaves_inputs_untouched(self):
        sources = [ROOT / name for name in ExceptionInputs.PATHS]
        before = [path.read_bytes() for path in sources]
        with tempfile.TemporaryDirectory() as directory:
            audit_report = Path(directory) / "audit.json"
            audit_report.write_text(json.dumps(receipt()), encoding="utf-8")
            output = Path(directory) / "report.json"
            with patch.object(LockedGraph, "collect", return_value=graph()):
                with redirect_stdout(io.StringIO()) as printed:
                    exit_code = ExceptionReportCli().run(
                        ["--audit-report", str(audit_report), "--output", str(output)]
                    )
            payload = json.loads(output.read_text(encoding="utf-8"))

        self.assertEqual(exit_code, 0)
        self.assertEqual(payload["feed"]["commit"], "abc")
        self.assertIn("| ID |", printed.getvalue())
        self.assertEqual([path.read_bytes() for path in sources], before)

    def test_cli_fails_when_inputs_cannot_be_read(self):
        with redirect_stderr(io.StringIO()):
            exit_code = ExceptionReportCli().run(["--audit-report", "/nonexistent/receipt.json"])

        self.assertEqual(exit_code, 2)


if __name__ == "__main__":
    unittest.main()
