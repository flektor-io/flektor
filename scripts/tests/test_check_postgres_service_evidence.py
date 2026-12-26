"""The PostgreSQL service evidence accepts only cases that passed and recorded a database."""

import os
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/internal"))

import check_postgres_service_evidence as evidence


class PostgresServiceEvidenceTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.records = Path(temp.name)

    def statuses(self, outcomes, recorded):
        for case in recorded:
            (self.records / case).write_text("11.0", encoding="utf-8")
        output = "".join(f"test {evidence.CASES[case]} ... {outcome}\n"
                         for case, outcome in outcomes.items())
        return {case: result["status"]
                for case, result in evidence.evaluate(output, self.records).items()}

    def test_passed_and_recorded_cases_are_completed(self):
        every = dict.fromkeys(evidence.CASES, "ok")
        self.assertEqual(set(self.statuses(every, evidence.CASES).values()), {"completed"})

    def test_failed_and_missing_cases_are_distinct(self):
        statuses = self.statuses(
            {"compaction-race": "FAILED", "stale-fence": "ok"}, ["compaction-race"])
        self.assertEqual(statuses, {
            "compaction-race": "failed", "stale-fence": "missing", "scoped-receipt": "missing"})

    def test_an_opt_out_runs_nothing(self):
        with patch.dict(os.environ, {"FLEKTOR_TEST_SERVICES": ""}), \
                patch.object(evidence.subprocess, "run") as run, patch("builtins.print"):
            self.assertEqual(evidence.main(), 0)
        run.assert_not_called()


if __name__ == "__main__":
    unittest.main()
