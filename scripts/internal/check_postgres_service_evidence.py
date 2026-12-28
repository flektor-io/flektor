#!/usr/bin/env python3
"""Require the named PostgreSQL service cases and report how each one ended."""

import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile


ROOT = Path(__file__).resolve().parents[2]
REPORT = ROOT / "target/service-evidence/postgres.json"
CASES = {
    "compaction-race":
        "postgres_journal_patches::commits_during_a_compaction_keep_the_journal_readable",
    "stale-fence": "postgres_promises::owned_settlement_rejects_a_stale_claim_fence",
    "scoped-receipt": "postgres_messages::signal_receipts_are_idempotent_ordered_and_scoped",
}


def command() -> list[str]:
    return ["cargo", "test", "--locked", "-p", "flektor-host", "--features", "host,postgres,protocol",
            "--test", "postgres", "--", "--exact", "--test-threads=1", *CASES.values()]


def evaluate(output: str, records: Path) -> dict[str, dict[str, str]]:
    """A case is completed only when it passed and recorded a database after its assertions."""
    results = {}
    for case, test in CASES.items():
        outcome = re.search(rf"^test {re.escape(test)} \.\.\. (ok|FAILED)\b", output, re.MULTILINE)
        record = records / case
        if outcome and outcome[1] == "FAILED":
            results[case] = {"status": "failed"}
        elif outcome and record.is_file():
            results[case] = {"status": "completed",
                             "database_version": record.read_text(encoding="utf-8").strip()}
        else:
            results[case] = {"status": "missing"}
    return results


def main() -> int:
    if os.environ.get("FLEKTOR_TEST_SERVICES") != "1":
        print("OPT-OUT PostgreSQL service evidence: set FLEKTOR_TEST_SERVICES=1 to require it")
        return 0
    REPORT.parent.mkdir(parents=True, exist_ok=True)
    REPORT.unlink(missing_ok=True)
    with tempfile.TemporaryDirectory() as records:
        environment = {**os.environ, "FLEKTOR_TEST_RECEIPT_DIR": records}
        run = subprocess.run(command(), cwd=ROOT, env=environment, text=True,
                             stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False)
        print(run.stdout, end="")
        results = evaluate(run.stdout, Path(records))
    passed = run.returncode == 0 and all(r["status"] == "completed" for r in results.values())
    report = {"passed": passed, "cases": results}
    REPORT.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    print(json.dumps(report, indent=2))
    return 0 if passed else 1


if __name__ == "__main__":
    sys.exit(main())
