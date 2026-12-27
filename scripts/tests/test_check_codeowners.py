from __future__ import annotations

import subprocess
import tempfile
import unittest
from pathlib import Path

import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))

from check_codeowners import CodeownersChecker


class CodeownersCheckerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary_directory.name)
        (self.root / ".github").mkdir()
        (self.root / "architecture").mkdir()
        (self.root / "engine/domain").mkdir(parents=True)
        (self.root / ".github/CODEOWNERS").write_text(
            "* @flektor-io/maintainers\n"
            "/.github/ @flektor-io/maintainers\n"
            "/architecture/ @flektor-io/maintainers\n"
            "/engine/ @flektor-io/maintainers\n"
            "/engine/domain/ @flektor-io/maintainers\n",
            encoding="utf-8",
        )
        (self.root / "architecture/layers.toml").write_text(
            '[layers.engine_domain]\npackage_paths = ["engine/domain"]\n',
            encoding="utf-8",
        )
        (self.root / "engine/domain/Cargo.toml").write_text("[package]\n", encoding="utf-8")
        subprocess.run(["git", "init", "-q"], cwd=self.root, check=True)
        subprocess.run(["git", "add", "."], cwd=self.root, check=True)

    def tearDown(self) -> None:
        self.temporary_directory.cleanup()

    def test_codeowners_covers_every_top_level_folder_and_crate_and_paths_exist(self) -> None:
        # Arrange
        checker = CodeownersChecker.load(self.root)

        # Act
        errors = checker.errors()

        # Assert
        self.assertEqual(errors, [])
        self.assertEqual(checker.uncovered_paths(), [])
        self.assertEqual(checker.missing_paths(), [])

    def test_uncovered_paths_requires_an_explicit_rule_for_each_package(self) -> None:
        # Arrange
        codeowners = self.root / ".github/CODEOWNERS"
        codeowners.write_text(
            codeowners.read_text(encoding="utf-8").replace(
                "/engine/domain/ @flektor-io/maintainers\n", ""
            ),
            encoding="utf-8",
        )

        # Act
        uncovered = CodeownersChecker.load(self.root).uncovered_paths()

        # Assert
        self.assertEqual(uncovered, ["engine/domain"])

    def test_missing_paths_reports_stale_codeowners_patterns_and_layer_paths(self) -> None:
        # Arrange
        codeowners = self.root / ".github/CODEOWNERS"
        codeowners.write_text(
            codeowners.read_text(encoding="utf-8") + "/engine/removed/ @flektor-io/maintainers\n",
            encoding="utf-8",
        )

        # Act
        missing = CodeownersChecker.load(self.root).missing_paths()

        # Assert
        self.assertEqual(missing, ["engine/removed"])

    def test_global_rule_must_route_to_the_maintainers_team(self) -> None:
        # Arrange
        codeowners = self.root / ".github/CODEOWNERS"
        codeowners.write_text(
            codeowners.read_text(encoding="utf-8").replace(
                "* @flektor-io/maintainers", "* @someone/else"
            ),
            encoding="utf-8",
        )

        # Act
        errors = CodeownersChecker.load(self.root).errors()

        # Assert
        self.assertTrue(any("global '*' rule" in error for error in errors))

    def test_layer_package_paths_can_span_multiple_lines(self) -> None:
        # Arrange
        (self.root / "engine/domain/Cargo.toml").write_text("[package]\n", encoding="utf-8")
        layers = self.root / "architecture/layers.toml"
        layers.write_text(
            '[layers.engine_domain]\npackage_paths = [\n  "engine/domain",\n]\n',
            encoding="utf-8",
        )

        # Act
        paths = CodeownersChecker._load_layer_paths(layers)

        # Assert
        self.assertEqual(paths, {"engine_domain": ["engine/domain"]})


if __name__ == "__main__":
    unittest.main()
