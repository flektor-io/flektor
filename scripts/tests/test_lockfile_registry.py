import subprocess
import tempfile
import unittest
from pathlib import Path

from lockfile_registry import LockfileDisposition, LockfileRegistry


class LockfileRegistryTests(unittest.TestCase):
    def test_registry_parses_all_supported_dispositions(self):
        registry = LockfileRegistry.parse(
            'version = 1\n'
            '[[lockfiles]]\npath = "Cargo.lock"\necosystem = "rust"\n'
            'disposition = "blocking"\nreason = "workspace"\n'
            '[[lockfiles]]\npath = "fuzz/Cargo.lock"\necosystem = "rust"\n'
            'disposition = "report-only"\nreason = "not shipped"\n'
            '[[lockfiles]]\npath = "vendor/Cargo.lock"\necosystem = "rust"\n'
            'disposition = "excluded"\nreason = "duplicate resolution"\n'
        )

        self.assertEqual(
            [entry.disposition for entry in registry.entries],
            [LockfileDisposition.BLOCKING, LockfileDisposition.REPORT_ONLY, LockfileDisposition.EXCLUDED],
        )

    def test_registry_rejects_duplicate_paths_and_wrong_ecosystems(self):
        entry = (
            '[[lockfiles]]\npath = "Cargo.lock"\necosystem = "rust"\n'
            'disposition = "blocking"\nreason = "workspace"\n'
        )
        with self.assertRaisesRegex(ValueError, "duplicate"):
            LockfileRegistry.parse("version = 1\n" + entry + entry)
        with self.assertRaisesRegex(ValueError, "ecosystem"):
            LockfileRegistry.parse(
                'version = 1\n[[lockfiles]]\npath = "Cargo.lock"\necosystem = "typescript"\n'
                'disposition = "blocking"\nreason = "wrong"\n'
            )

    def test_guard_fails_when_a_tracked_lockfile_is_unregistered(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            subprocess.run(["git", "init", "-q", str(root)], check=True)
            (root / "Cargo.lock").write_text("", encoding="utf-8")
            (root / "extra" ).mkdir()
            (root / "extra/bun.lock").write_text("", encoding="utf-8")
            subprocess.run(["git", "-C", str(root), "add", "Cargo.lock", "extra/bun.lock"], check=True)
            registry = LockfileRegistry.parse(
                'version = 1\n[[lockfiles]]\npath = "Cargo.lock"\necosystem = "rust"\n'
                'disposition = "blocking"\nreason = "workspace"\n'
            )

            errors = registry.validate_tracked(root)

        self.assertEqual(errors, ("unregistered tracked lockfile: extra/bun.lock",))


if __name__ == "__main__":
    unittest.main()
