import os
import subprocess
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]


class HeavyDependencyMeasurementTests(unittest.TestCase):
    def test_measurement_builds_linkable_artifacts_and_records_their_sizes(self):
        # Arrange
        with tempfile.TemporaryDirectory() as temporary_directory:
            temporary_path = Path(temporary_directory)
            cargo_bin = temporary_path / "bin"
            cargo_bin.mkdir()
            cargo_stub = cargo_bin / "cargo"
            cargo_stub.write_text(
                "#!/bin/sh\n"
                "case \"$1\" in\n"
                "  tree) printf 'fixture tree\\n' ;;\n"
                "  metadata) printf '{}\\n' ;;\n"
                "  build) mkdir -p \"$CARGO_TARGET_DIR/debug/deps\"; "
                "printf 'fixture artifact' > \"$CARGO_TARGET_DIR/debug/deps/libfixture.rlib\" ;;\n"
                "  *) exit 2 ;;\n"
                "esac\n",
                encoding="utf-8",
            )
            cargo_stub.chmod(0o755)
            output_directory = temporary_path / "measurement"
            environment = os.environ.copy()
            environment["PATH"] = f"{cargo_bin}{os.pathsep}{environment['PATH']}"

            # Act
            result = subprocess.run(
                ["bash", str(ROOT / "scripts/internal/measure_heavy_dependencies.sh"), str(output_directory)],
                check=False,
                capture_output=True,
                text=True,
                env=environment,
            )

            # Assert
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn("libfixture.rlib", (output_directory / "artifact-sizes-kib.txt").read_text())
            self.assertIn("real ", (output_directory / "dataframe.clean.time").read_text())
            self.assertIn("measurement output:", result.stdout)


if __name__ == "__main__":
    unittest.main()
