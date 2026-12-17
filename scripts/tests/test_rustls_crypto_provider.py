import subprocess
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]


class RustlsCryptoProviderTests(unittest.TestCase):
    def test_loopback_bridge_uses_ring_without_aws_lc(self) -> None:
        # Arrange
        command = [
            "cargo",
            "tree",
            "-p",
            "flektor-app-loopback",
            "-e",
            "features",
            "--locked",
        ]

        # Act
        result = subprocess.run(
            command,
            cwd=ROOT,
            capture_output=True,
            check=True,
            text=True,
        )

        # Assert
        self.assertIn("ring feature", result.stdout)
        self.assertNotIn("aws-lc-rs", result.stdout)
        self.assertNotIn("aws-lc-sys", result.stdout)


if __name__ == "__main__":
    unittest.main()
