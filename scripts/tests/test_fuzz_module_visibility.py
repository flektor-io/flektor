import json
import os
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from check_fuzz_module_visibility import FuzzModuleVisibilityGate, EXPECTED_DIAGNOSTIC


class FuzzModuleVisibilityTests(unittest.TestCase):
    def test_consumer_uses_only_the_required_stable_features(self):
        # Arrange
        gate = FuzzModuleVisibilityGate(Path("/tmp/flektor"))

        # Act
        manifest = gate.manifest()

        # Assert
        self.assertIn('default-features = false', manifest)
        self.assertIn('features = ["protocol", "plugin-manager"]', manifest)
        expected_path = json.dumps(str(Path("/tmp/flektor/sdk/rust")))
        self.assertIn(f"path = {expected_path}", manifest)

    def test_target_dir_uses_the_environment_override(self):
        with patch.dict(os.environ, {"CARGO_TARGET_DIR": "/tmp/flektor-target"}):
            gate = FuzzModuleVisibilityGate(Path("/tmp/flektor"))

            self.assertEqual(gate.cargo_target_dir(), Path("/tmp/flektor-target"))

    def test_child_cargo_command_uses_the_environment_target_dir(self):
        target = Path("/tmp/flektor-target")
        diagnostic = f"error: {EXPECTED_DIAGNOSTIC}"
        completed = SimpleNamespace(returncode=1, stdout="", stderr=diagnostic)
        with patch.dict(os.environ, {"CARGO_TARGET_DIR": str(target)}):
            with patch("check_fuzz_module_visibility.subprocess.run", return_value=completed) as run:
                self.assertTrue(FuzzModuleVisibilityGate(Path("/tmp/flektor")).check())

        command = run.call_args.args[0]
        target_option = command.index("--target-dir")
        self.assertEqual(command[target_option + 1], str(target))

    def test_target_dir_defaults_to_the_repository_target(self):
        with patch.dict(os.environ):
            os.environ.pop("CARGO_TARGET_DIR", None)
            gate = FuzzModuleVisibilityGate(Path("/tmp/flektor"))

            self.assertEqual(gate.cargo_target_dir(), Path("/tmp/flektor/target"))

    def test_consumer_attempts_to_import_the_hidden_module(self):
        # Arrange
        gate = FuzzModuleVisibilityGate()

        # Act
        source = gate.consumer_source()

        # Assert
        self.assertIn("use flektor_sdk::fuzzing::FuzzEntryPoints;", source)

    def test_gate_accepts_the_missing_module_diagnostic(self):
        # Arrange
        diagnostic = f"error: {EXPECTED_DIAGNOSTIC}"

        # Act
        accepted = FuzzModuleVisibilityGate.is_expected_failure(101, diagnostic)

        # Assert
        self.assertTrue(accepted)

    def test_gate_rejects_an_unrelated_compilation_failure(self):
        # Arrange
        diagnostic = "error: failed to resolve dependency"

        # Act
        accepted = FuzzModuleVisibilityGate.is_expected_failure(101, diagnostic)

        # Assert
        self.assertFalse(accepted)

    def test_gate_rejects_a_successful_import(self):
        # Arrange
        diagnostic = f"warning: {EXPECTED_DIAGNOSTIC}"

        # Act
        accepted = FuzzModuleVisibilityGate.is_expected_failure(0, diagnostic)

        # Assert
        self.assertFalse(accepted)


if __name__ == "__main__":
    unittest.main()
