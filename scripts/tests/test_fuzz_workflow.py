import re
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]


class FuzzWorkflowTests(unittest.TestCase):
    def test_decimal_formula_uses_the_target_matrix_and_bounded_settings(self) -> None:
        workflow = (ROOT / ".github" / "workflows" / "fuzz.yml").read_text(encoding="utf-8")
        matrix = workflow.split("        target:\n", maxsplit=1)[1].split(
            "    steps:", maxsplit=1
        )[0]
        targets = re.findall(r"^\s+- ([a-z0-9_]+)$", matrix, flags=re.MULTILINE)

        self.assertIn("workflow_dispatch:", workflow)
        self.assertIn("pgoutput_decoder", targets)
        self.assertIn("decimal_formula", targets)
        self.assertIn("datetime_pattern", targets)
        self.assertEqual(workflow.count('NIGHTLY_SECONDS: "300"'), 1)
        self.assertEqual(workflow.count('WEEKLY_SECONDS: "1800"'), 1)
        self.assertIn('-timeout=10 -rss_limit_mb=2048 -max_len="$MAX_LEN"', workflow)
        run_target = re.sub(r"\\\r?\n[ \t]*", " ", workflow).split(
            "- name: Run the target", maxsplit=1
        )[1].split("- name: Upload crash artifacts", maxsplit=1)[0]
        guard = re.search(
            r'if (?P<condition>\[ "\$TARGET" = "pgoutput_decoder" \].*?)\s*;\s*then',
            run_target,
            re.DOTALL,
        )
        self.assertIsNotNone(guard)
        for target in (
            "pgoutput_decoder",
            "decimal_formula",
            "tier1_regex_json",
            "datetime_pattern",
            "extended_template",
            "extended_csv",
            "extended_xml",
        ):
            self.assertIn(f'[ "$TARGET" = "{target}" ]', guard.group("condition"))
        self.assertIn('if [ "$TARGET" = "decimal_formula" ]; then MAX_LEN=4096; fi', run_target)
        self.assertIn('-max_len="$MAX_LEN"', run_target)

    def test_fuzz_directories_and_artifacts_are_scoped_to_the_target(self) -> None:
        workflow = (ROOT / ".github" / "workflows" / "fuzz.yml").read_text(encoding="utf-8")

        self.assertIn('mkdir -p "work/$TARGET" "corpus/$TARGET"', workflow)
        self.assertIn('"work/$TARGET" "corpus/$TARGET"', workflow)
        self.assertIn('name: fuzz-crashes-${{ matrix.target }}', workflow)
        self.assertIn('path: fuzz/artifacts/${{ matrix.target }}', workflow)
        self.assertIn('name: fuzz-corpus-${{ matrix.target }}', workflow)
        self.assertIn('path: fuzz/work/${{ matrix.target }}', workflow)
        self.assertIn("retention-days: 14", workflow)

    def test_the_matrix_runs_every_fuzz_target(self) -> None:
        workflow = (ROOT / ".github" / "workflows" / "fuzz.yml").read_text(encoding="utf-8")
        matrix = workflow.split("        target:\n", maxsplit=1)[1].split("    steps:", maxsplit=1)[0]

        self.assertEqual(
            set(re.findall(r"^\s+- ([a-z0-9_]+)$", matrix, flags=re.MULTILINE)),
            {path.stem for path in (ROOT / "fuzz" / "fuzz_targets").glob("*.rs")},
        )


if __name__ == "__main__":
    unittest.main()
