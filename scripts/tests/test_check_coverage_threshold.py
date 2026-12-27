import importlib.util
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "internal" / "check_coverage_threshold.py"
SPEC = importlib.util.spec_from_file_location("check_coverage_threshold", SCRIPT)
check = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(check)

ROOT = Path("/repo")


def report(*files):
    return {
        "data": [
            {
                "files": [
                    {
                        "filename": f"/repo/{name}",
                        "summary": {"lines": {"covered": covered, "count": count}},
                    }
                    for name, covered, count in files
                ]
            }
        ]
    }


def targets(*components, minimum=85.0):
    return {
        "minimumLinePercent": minimum,
        "components": [
            {"name": name, "include": include} for name, include in components
        ],
    }


class CoverageScript(unittest.TestCase):
    def test_the_workspace_tests_run_once_for_every_report(self):
        # Arrange
        script = SCRIPT.with_name("check_coverage.sh").read_text(encoding="utf-8")

        # Act
        test_runs = script.count("--all-targets")

        # Assert
        self.assertEqual(test_runs, 1)


class GlobToRegex(unittest.TestCase):
    def test_double_star_crosses_directories_and_single_star_does_not(self):
        # Arrange
        deep = check.glob_to_regex("crates/api/src/**/*.rs")
        shallow = check.glob_to_regex("crates/api/src/*.rs")

        # Act
        deep_nested = deep.match("crates/api/src/a/b/c.rs")
        deep_direct = deep.match("crates/api/src/c.rs")
        shallow_direct = shallow.match("crates/api/src/c.rs")
        shallow_nested = shallow.match("crates/api/src/a/c.rs")
        deep_non_rust = deep.match("crates/api/src/c.txt")

        # Assert
        self.assertIsNotNone(deep_nested)
        self.assertIsNotNone(deep_direct)
        self.assertIsNotNone(shallow_direct)
        self.assertIsNone(shallow_nested)
        self.assertIsNone(deep_non_rust)


class Evaluate(unittest.TestCase):
    def test_component_above_the_minimum_passes(self):
        # Arrange
        data = report(("a/x.rs", 95, 100), ("a/y.rs", 80, 100), ("b/z.rs", 1, 100))

        # Act
        results, errors = check.evaluate(data, targets(("a", ["a/*.rs"])), ROOT)

        # Assert
        self.assertEqual(errors, [])
        self.assertAlmostEqual(results[0]["percent"], 87.5)
        self.assertEqual(results[0]["count"], 200)

    def test_component_at_exactly_the_minimum_fails_because_it_must_exceed_it(self):
        # Arrange
        data = report(("a/x.rs", 85, 100))

        # Act
        _, errors = check.evaluate(data, targets(("a", ["a/*.rs"])), ROOT)

        # Assert
        self.assertEqual(len(errors), 1)

    def test_a_high_component_does_not_hide_a_low_one(self):
        # Arrange
        data = report(("a/x.rs", 100, 100), ("b/y.rs", 10, 100))

        # Act
        _, errors = check.evaluate(
            data, targets(("a", ["a/*.rs"]), ("b", ["b/*.rs"])), ROOT
        )

        # Assert
        self.assertEqual(len(errors), 1)
        self.assertTrue(errors[0].startswith("b:"))

    def test_test_files_are_excluded_from_the_production_denominator(self):
        # Arrange
        data = report(("a/x.rs", 86, 100), ("a/x_tests.rs", 100, 100))
        configured = targets(("a", ["a/*.rs"]))
        configured["components"][0]["exclude"] = ["**/*_tests.rs"]

        # Act
        results, errors = check.evaluate(data, configured, ROOT)

        # Assert
        self.assertEqual(errors, [])
        self.assertEqual(results[0]["count"], 100)
        self.assertEqual(results[0]["covered"], 86)

    def test_unmatched_component_is_an_error(self):
        # Arrange
        data = report(("a/x.rs", 100, 100))

        # Act
        _, errors = check.evaluate(data, targets(("missing", ["nope/*.rs"])), ROOT)

        # Assert
        self.assertEqual(len(errors), 1)
        self.assertIn("no instrumented files matched", errors[0])

    def test_absorbed_module_paths_match_the_owning_crate(self):
        # Arrange
        data = report(("src/../crates/api/src/profile.rs", 90, 100))

        # Act
        results, errors = check.evaluate(
            data, targets(("profile", ["crates/api/src/profile.rs"])), ROOT
        )

        # Assert
        self.assertEqual(errors, [])
        self.assertEqual(results[0]["files"], [("crates/api/src/profile.rs", 90, 100)])

    def test_files_outside_the_root_keep_their_absolute_path(self):
        with tempfile.TemporaryDirectory() as directory:
            # Arrange
            base = Path(directory).resolve()
            root = base / "repo"
            internal = root / "src" / "x.rs"
            external = base / "elsewhere" / "x.rs"
            for path in (internal, external):
                path.parent.mkdir(parents=True)
                path.touch()

            # Act
            internal_name = check.relative_filename(str(internal), root)
            external_name = check.relative_filename(str(external), root)

            # Assert
            self.assertEqual(internal_name, "src/x.rs")
            self.assertEqual(external_name, external.as_posix())
            self.assertTrue(external_name.startswith(external.drive + "/"))


class CoverageGateTests(unittest.TestCase):
    def test_global_coverage_below_minimum_fails_even_when_components_pass(self):
        # Arrange
        data = report(("a/x.rs", 95, 100), ("other/y.rs", 10, 100))
        configured = targets(("a", ["a/*.rs"]))
        configured["minimumGlobalLinePercent"] = 80.0

        # Act
        gate = check.CoverageGate(data, configured, ROOT)

        # Assert
        self.assertEqual(gate.component_errors, [])
        self.assertAlmostEqual(gate.global_percent(), 52.5)
        self.assertEqual(len(gate.errors()), 1)
        self.assertTrue(gate.errors()[0].startswith("global:"))

    def test_global_coverage_above_minimum_passes(self):
        # Arrange
        data = report(("a/x.rs", 95, 100), ("other/y.rs", 70, 100))
        configured = targets(("a", ["a/*.rs"]))
        configured["minimumGlobalLinePercent"] = 80.0

        # Act
        gate = check.CoverageGate(data, configured, ROOT)

        # Assert
        self.assertEqual(gate.errors(), [])
        self.assertAlmostEqual(gate.component_percent("a"), 95.0)

    def test_global_coverage_exactly_at_the_minimum_fails(self):
        # Arrange
        data = report(("a/x.rs", 90, 100), ("other/y.rs", 70, 100))
        configured = targets(("a", ["a/*.rs"]))
        configured["minimumGlobalLinePercent"] = 80.0

        # Act
        errors = check.CoverageGate(data, configured, ROOT).errors()

        # Assert
        self.assertEqual(len(errors), 1)
        self.assertIn("must exceed 80.00%", errors[0])

    def test_a_missing_global_minimum_only_enforces_components(self):
        # Arrange
        data = report(("a/x.rs", 95, 100), ("other/y.rs", 0, 100))

        # Act
        errors = check.CoverageGate(data, targets(("a", ["a/*.rs"])), ROOT).errors()

        # Assert
        self.assertEqual(errors, [])

    def test_trend_reports_positive_and_negative_deltas_against_previous_summary(self):
        # Arrange
        data = report(("a/x.rs", 90, 100), ("b/y.rs", 80, 100))
        gate = check.CoverageGate(data, targets(("a", ["a/*.rs"]), ("b", ["b/*.rs"])), ROOT)
        previous = {
            "global": {"percent": 80.0},
            "components": [{"name": "a", "percent": 85.0}, {"name": "b", "percent": 82.0}],
        }

        # Act
        rows = {name: delta for name, _, delta in gate.trend(previous).rows()}
        markdown = gate.trend(previous).markdown()

        # Assert
        self.assertAlmostEqual(rows["global"], 5.0)
        self.assertAlmostEqual(rows["a"], 5.0)
        self.assertAlmostEqual(rows["b"], -2.0)
        self.assertIn("| a | 90.00% | +5.00 pp |", markdown)
        self.assertIn("| b | 80.00% | -2.00 pp |", markdown)

    def test_trend_without_a_previous_summary_marks_every_delta_unknown(self):
        # Arrange
        data = report(("a/x.rs", 90, 100))
        gate = check.CoverageGate(data, targets(("a", ["a/*.rs"])), ROOT)

        # Act
        rows = gate.trend(None).rows()

        # Assert
        self.assertEqual([delta for _, _, delta in rows], [None, None])
        self.assertIn("n/a", gate.trend(None).markdown())

    def test_summary_records_global_and_component_figures(self):
        # Arrange
        data = report(("a/x.rs", 90, 100), ("other/y.rs", 10, 100))
        gate = check.CoverageGate(data, targets(("a", ["a/*.rs"])), ROOT)

        # Act
        summary = gate.summary()

        # Assert
        self.assertEqual(summary["schemaVersion"], 1)
        self.assertEqual(summary["global"]["count"], 200)
        self.assertEqual(summary["components"][0]["name"], "a")
        self.assertAlmostEqual(summary["components"][0]["percent"], 90.0)


if __name__ == "__main__":
    raise SystemExit(unittest.main())
