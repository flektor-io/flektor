from __future__ import annotations

import sys
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))

from mutants_report import AcceptedMutants, MutantRun, SurvivingMutants

MISSED = (
    "engine/host-api/src/domain/state/keys.rs:42:9: replace StateKey::is_empty -> bool with true\n"
    "engine/host-api/src/domain/state/pins.rs:7:5: replace PinSet::len -> usize with 0\n"
)


class MutantsReportTests(unittest.TestCase):
    def test_mutants_runner_fails_on_new_survivor_not_in_accepted_list(self) -> None:
        # Arrange
        survivors = SurvivingMutants.from_missed_text(MISSED)
        accepted = AcceptedMutants(
            {"engine/host-api/src/domain/state/keys.rs: replace StateKey::is_empty -> bool with true": "empty keys are rejected earlier"}
        )

        # Act
        new = accepted.new_survivors(survivors)

        # Assert
        self.assertEqual(new, ["engine/host-api/src/domain/state/pins.rs: replace PinSet::len -> usize with 0"])

    def test_accepted_survivors_ignore_line_number_drift(self) -> None:
        # Arrange
        accepted = AcceptedMutants(
            {"engine/host-api/src/domain/state/keys.rs: replace StateKey::is_empty -> bool with true": "reviewed"}
        )
        moved = SurvivingMutants.from_missed_text(
            "engine/host-api/src/domain/state/keys.rs:99:9: replace StateKey::is_empty -> bool with true\n"
        )

        # Act
        new = accepted.new_survivors(moved)

        # Assert
        self.assertEqual(new, [])

    def test_accepted_entries_without_a_reason_are_reported(self) -> None:
        # Arrange
        accepted = AcceptedMutants({"a.rs: replace f -> bool with true": "  ", "b.rs: replace g -> u8 with 0": "why"})

        # Act
        unjustified = accepted.unjustified()

        # Assert
        self.assertEqual(unjustified, ["a.rs: replace f -> bool with true"])

    def test_accepted_entries_that_no_longer_survive_are_stale(self) -> None:
        # Arrange
        accepted = AcceptedMutants({"gone.rs: replace f -> bool with true": "old"})
        survivors = SurvivingMutants.from_missed_text(MISSED)

        # Act
        stale = accepted.stale(survivors)

        # Assert
        self.assertEqual(stale, ["gone.rs: replace f -> bool with true"])

    def test_non_mutant_lines_are_ignored(self) -> None:
        # Arrange
        text = "\nnot a mutant line\n"

        # Act
        survivors = SurvivingMutants.from_missed_text(text)

        # Assert
        self.assertEqual(survivors.identifiers, [])

    def test_parent_directory_prefix_keeps_the_package_owner_path(self) -> None:
        # Arrange
        text = "src/../engine/host-api/src/domain/state/keys.rs:31:9: replace StateKeys::saga_stack -> SagaStack with Default::default()\n"

        # Act
        survivors = SurvivingMutants.from_missed_text(text)

        # Assert
        self.assertEqual(
            survivors.identifiers,
            ["engine/host-api/src/domain/state/keys.rs: replace StateKeys::saga_stack -> SagaStack with Default::default()"],
        )

    def test_contract_owner_paths_keep_the_reviewed_domain_mutant_identity(self) -> None:
        # Arrange
        text = (
            "engine/host-api/src/domain/state/keys.rs:31:9: "
            "replace StateKeys::saga_stack -> SagaStack with Default::default()\n"
        )

        # Act
        survivors = SurvivingMutants.from_missed_text(text)

        # Assert
        self.assertEqual(
            survivors.identifiers,
            ["engine/host-api/src/domain/state/keys.rs: replace StateKeys::saga_stack -> SagaStack with Default::default()"],
        )

    def test_a_run_without_mutants_is_rejected(self) -> None:
        # Arrange
        empty = MutantRun(0)
        tested = MutantRun(12)

        # Act
        outcomes = (empty.tested_anything(), tested.tested_anything())

        # Assert
        self.assertEqual(outcomes, (False, True))


if __name__ == "__main__":
    unittest.main()
