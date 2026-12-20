from __future__ import annotations

import re
import unittest
from collections import Counter
from pathlib import Path

from ci_affected import CargoGraph, ROOT


DOCUMENT = ROOT / "docs/development/component-loops.md"


class ComponentLoopDocumentationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.document = DOCUMENT.read_text(encoding="utf-8")
        cls.graph = CargoGraph.from_workspace(ROOT)
        cls.rows = [
            [cell.strip() for cell in line.strip().strip("|").split("|")]
            for line in cls.document.splitlines()
            if line.startswith("|") and "---" not in line
        ]

    def test_every_workspace_package_is_owned_by_exactly_one_component_row(self) -> None:
        counts: Counter[str] = Counter()
        for row in self.rows[1:]:
            owner_cell = row[1]
            counts.update(re.findall(r"`([a-zA-Z0-9_-]+)`", owner_cell))

        packages_by_root = {
            root: self.graph.names_by_id[package_id]
            for package_id, root in self.graph.roots_by_id.items()
        }
        for root, package in packages_by_root.items():
            with self.subTest(package=package, root=root):
                self.assertEqual(counts[package], 1)
        self.assertEqual(set(counts), set(self.graph.ids_by_name))

    def test_check_commands_name_a_suite_that_exists(self) -> None:
        source = (ROOT / "scripts/check.sh").read_text(encoding="utf-8")
        suite_case = source.split("case $suite in", maxsplit=1)[1]
        available = {
            alias
            for label in re.findall(r"^\s*([a-z][a-z0-9_-]*(?:\|[a-z][a-z0-9_-]*)*)\)", suite_case, re.MULTILINE)
            for alias in label.split("|")
        }
        commands = re.findall(r"`\./scripts/check\.sh\s+([a-z][a-z0-9_-]*)", self.document)

        self.assertTrue(commands)
        for suite in commands:
            with self.subTest(suite=suite):
                self.assertIn(suite, available)

    def test_cargo_package_commands_name_workspace_packages(self) -> None:
        commands = re.findall(r"`[^`]*\bcargo\s+(?:check|test|run)\s+([^`]*)`", self.document)
        package_names = set(self.graph.ids_by_name)

        for command in commands:
            selected = re.findall(r"(?:^|\s)-p\s+([a-zA-Z0-9_-]+)", command)
            for package in selected:
                with self.subTest(package=package, command=command):
                    self.assertIn(package, package_names)

    def test_nearest_readme_links_resolve(self) -> None:
        targets = re.findall(r"\[[^\]]+\]\(([^)]+README\.md)\)", self.document)

        self.assertTrue(targets)
        for target in targets:
            with self.subTest(target=target):
                self.assertTrue((DOCUMENT.parent / target).resolve().is_file())


if __name__ == "__main__":
    unittest.main()
