import json
import tempfile
import unittest
from pathlib import Path

import check_connector_promotion
import run_connector_promotion


KIND_CASE = "local_kind_cluster_executes_a_digest_pinned_job_and_confirms_cleanup"


class FakeHarness:
    """Answer Cargo test commands the way libtest selects, lists and reports cases."""

    def __init__(self, targets, run_output=None):
        # {target: {name: (ignored, passes)}}
        self.targets = targets
        self.run_output = run_output
        self.commands = []

    def __call__(self, command):
        self.commands.append(command)
        separator = command.index("--")
        target = command[command.index("--test") + 1]
        arguments = command[separator + 1 :]
        filters = [argument for argument in arguments if not argument.startswith("--")]
        cases = self.targets[target]
        selected = [
            name
            for name, (ignored, _) in cases.items()
            if ("--ignored" not in arguments or ignored)
            and all(name == value if "--exact" in arguments else value in name for value in filters)
        ]
        if "--list" in arguments:
            listing = "".join(f"{name}: test\n" for name in selected)
            return 0, f"{listing}\n{len(selected)} tests, 0 benchmarks\n"
        if self.run_output is not None:
            return self.run_output
        skipped = [name for name in selected if cases[name][0] and "--ignored" not in arguments]
        executed = [name for name in selected if name not in skipped]
        failed = sum(not cases[name][1] for name in executed)
        verdict = "FAILED" if failed else "ok"
        output = (
            f"\nrunning {len(selected)} tests\n\ntest result: {verdict}. "
            f"{len(executed) - failed} passed; {failed} failed; {len(skipped)} ignored; "
            f"0 measured; {len(cases) - len(selected)} filtered out; finished in 0.01s\n\n"
        )
        return (101 if failed else 0), output


def entry(package_id):
    return next(
        value
        for value in check_connector_promotion.matrix()
        if value["packageId"] == package_id
    )


class KubernetesPromotionSelectionTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.evidence = Path(directory.name)

    def campaign(self, cases, run_output=None):
        harness = FakeHarness({"promotion": cases}, run_output)
        run_connector_promotion.run(entry("flektor-kubernetes"), self.evidence, harness)
        return harness

    def counts(self, target="promotion"):
        return json.loads((self.evidence / f"{target}.counts.json").read_text())

    def test_the_declared_ignored_case_executes_once(self):
        harness = self.campaign({KIND_CASE: (True, True), "fixture_case": (False, True)})

        self.assertEqual(
            self.counts(), {"selected": 1, "executed": 1, "ignored": 0, "failed": 0}
        )
        self.assertEqual(harness.commands[-1][-4:], ["--nocapture", "--ignored", "--exact", KIND_CASE])
        self.assertIn("test result: ok. 1 passed", (self.evidence / "promotion.log").read_text())

    def test_discovery_alone_executes_nothing(self):
        harness = FakeHarness({"promotion": {KIND_CASE: (True, True)}})

        run_connector_promotion.discover(entry("flektor-kubernetes"), self.evidence, harness)

        self.assertEqual(len(harness.commands), 1)
        self.assertIn("--list", harness.commands[0])

    def test_rejects_a_renamed_function(self):
        with self.assertRaisesRegex(ValueError, "expected"):
            self.campaign({"renamed_kind_case": (True, True)})

    def test_rejects_a_removed_ignore_attribute(self):
        with self.assertRaisesRegex(ValueError, "expected"):
            self.campaign({KIND_CASE: (False, True)})

    def test_rejects_an_ambiguous_substring(self):
        with self.assertRaisesRegex(ValueError, "expected"):
            self.campaign({KIND_CASE: (True, True), f"{KIND_CASE}_twice": (True, True)})

    def test_rejects_zero_executed_tests(self):
        nothing = (
            0,
            "test result: ok. 0 passed; 0 failed; 0 ignored; 0 measured; 15 filtered out; "
            "finished in 0.00s\n",
        )
        with self.assertRaisesRegex(ValueError, "executed"):
            self.campaign({KIND_CASE: (True, True)}, run_output=nothing)

    def test_rejects_a_failing_test_and_keeps_its_counts(self):
        with self.assertRaisesRegex(ValueError, "failed"):
            self.campaign({KIND_CASE: (True, False)})

        self.assertEqual(
            self.counts(), {"selected": 1, "executed": 1, "ignored": 0, "failed": 1}
        )

    def test_rejects_an_unrecognized_harness_result_and_keeps_the_raw_log(self):
        with self.assertRaisesRegex(ValueError, "harness result"):
            self.campaign({KIND_CASE: (True, True)}, run_output=(0, "all good\n"))

        self.assertIn("all good", (self.evidence / "promotion.log").read_text())

    def test_rejects_a_failed_process_despite_a_passing_result_line(self):
        crashed = (
            101,
            "test result: ok. 1 passed; 0 failed; 0 ignored; 0 measured; 14 filtered out; "
            "finished in 0.01s\n",
        )
        with self.assertRaisesRegex(ValueError, "status 101"):
            self.campaign({KIND_CASE: (True, True)}, run_output=crashed)


class UnfilteredPromotionTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.evidence = Path(directory.name)

    def test_each_messaging_target_provides_its_own_evidence(self):
        harness = FakeHarness(
            {
                "kafka_conformance": {"kafka_case": (False, True)},
                "promotion": {"amqp_case": (False, True), "sqs_case": (False, True)},
            }
        )

        run_connector_promotion.run(entry("flektor-messaging"), self.evidence, harness)

        for target, total in (("kafka_conformance", 1), ("promotion", 2)):
            counts = json.loads((self.evidence / f"{target}.counts.json").read_text())
            self.assertEqual(
                counts, {"selected": total, "executed": total, "ignored": 0, "failed": 0}
            )

    def test_a_failing_first_target_does_not_hide_the_second(self):
        harness = FakeHarness(
            {
                "kafka_conformance": {"kafka_case": (False, False)},
                "promotion": {"amqp_case": (False, True)},
            }
        )

        with self.assertRaisesRegex(ValueError, "kafka_conformance"):
            run_connector_promotion.run(entry("flektor-messaging"), self.evidence, harness)

        self.assertTrue((self.evidence / "promotion.counts.json").is_file())

    def test_rejects_an_empty_second_messaging_target(self):
        harness = FakeHarness(
            {"kafka_conformance": {"kafka_case": (False, True)}, "promotion": {}}
        )

        with self.assertRaisesRegex(ValueError, "promotion: discovery selected no tests"):
            run_connector_promotion.run(entry("flektor-messaging"), self.evidence, harness)

    def test_an_unrelated_connector_keeps_its_ignored_tests_ignored(self):
        harness = FakeHarness(
            {"promotion": {"local_case": (False, True), "opt_in_case": (True, True)}}
        )

        run_connector_promotion.run(entry("flektor-http"), self.evidence, harness)

        counts = json.loads((self.evidence / "promotion.counts.json").read_text())
        self.assertEqual(counts, {"selected": 2, "executed": 1, "ignored": 1, "failed": 0})


if __name__ == "__main__":
    unittest.main()
