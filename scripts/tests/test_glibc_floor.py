import importlib.util
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts/release/check_glibc_floor.py"
SPEC = importlib.util.spec_from_file_location("check_glibc_floor", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
checker = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(checker)


class GlibcFloorTests(unittest.TestCase):
    def test_finds_versioned_requirements_and_ignores_private_symbol(self) -> None:
        output = "Version needs section: GLIBC_2.17 GLIBC_2.28 GLIBC_PRIVATE"
        self.assertEqual(checker.required_versions(output), [(2, 17, 0), (2, 28, 0)])

    def test_accepts_exact_floor_and_rejects_newer_requirement(self) -> None:
        self.assertLessEqual(max(checker.required_versions("GLIBC_2.28")), (2, 28, 0))
        self.assertGreater(max(checker.required_versions("GLIBC_2.29")), (2, 28, 0))

    def test_requires_inspectable_glibc_symbols(self) -> None:
        with self.assertRaisesRegex(ValueError, "no inspectable"):
            checker.required_versions("no version requirements")

    def test_parses_floor(self) -> None:
        self.assertEqual(checker.parse_version("2.28"), (2, 28, 0))


if __name__ == "__main__":
    unittest.main()
