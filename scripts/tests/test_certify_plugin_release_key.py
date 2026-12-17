#!/usr/bin/env python3
import base64
import importlib.util
import json
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts/internal/certify_plugin_release_key.py"
PUBLISHER = ROOT / "scripts/internal/publish_plugin_packages.py"
SPEC = importlib.util.spec_from_file_location("publish_plugin_packages", PUBLISHER)
assert SPEC is not None
assert SPEC.loader is not None
publish_plugin_packages = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(publish_plugin_packages)


@unittest.skipUnless(shutil.which("openssl"), "OpenSSL is required for Ed25519 certificate tests")
class CertifyPluginReleaseKeyTests(unittest.TestCase):
    def test_offline_root_certifies_ci_release_key(self):
        # Arrange
        with tempfile.TemporaryDirectory(prefix="flektor-release-key-test-") as temporary:
            directory = Path(temporary)
            root_private = directory / "root.pem"
            root_public = directory / "root.pub"
            release_private = directory / "release.pem"
            release_public = directory / "release.pub"
            subprocess.run(["openssl", "genpkey", "-algorithm", "Ed25519", "-out", str(root_private)], check=True)
            subprocess.run(["openssl", "pkey", "-in", str(root_private), "-pubout", "-out", str(root_public)], check=True)
            subprocess.run(["openssl", "genpkey", "-algorithm", "Ed25519", "-out", str(release_private)], check=True)
            subprocess.run(["openssl", "pkey", "-in", str(release_private), "-pubout", "-out", str(release_public)], check=True)

            # Act
            result = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPT),
                    "--root-id",
                    "production-root",
                    "--key-id",
                    "release-ci",
                    "--root-private-key",
                    str(root_private),
                    "--release-public-key",
                    str(release_public),
                    "--not-after",
                    "2030-01-01T00:00:00Z",
                ],
                capture_output=True,
                text=True,
                check=False,
            )
            certificate = json.loads(result.stdout)
            root_der = subprocess.run(
                ["openssl", "pkey", "-pubin", "-in", str(root_public), "-outform", "DER"],
                capture_output=True,
                check=True,
            ).stdout
            root_key = base64.b64encode(root_der[-32:]).decode("ascii")
            trust_file = directory / "first-party.json"
            trust_file.write_text(
                json.dumps(
                    {
                        "roots": [{"id": "production-root", "publicKey": root_key, "status": "active"}],
                        "releaseKeys": [certificate],
                    }
                ),
                encoding="utf-8",
            )

            # Assert
            self.assertEqual(result.returncode, 0, result.stderr)
            publish_plugin_packages.validate_release_roots(trust_file)
            document = json.loads(trust_file.read_text(encoding="utf-8"))
            document["releaseKeys"][0].pop("notAfter")
            trust_file.write_text(json.dumps(document), encoding="utf-8")
            with self.assertRaisesRegex(
                publish_plugin_packages.PublicationError,
                "release key certificate requires an expiry",
            ):
                publish_plugin_packages.validate_release_roots(trust_file)

    def test_tampered_release_key_certificate_is_rejected(self):
        # Arrange
        with tempfile.TemporaryDirectory(prefix="flektor-release-key-test-") as temporary:
            directory = Path(temporary)
            root_private = directory / "root.pem"
            root_public = directory / "root.pub"
            release_private = directory / "release.pem"
            release_public = directory / "release.pub"
            subprocess.run(["openssl", "genpkey", "-algorithm", "Ed25519", "-out", str(root_private)], check=True)
            subprocess.run(["openssl", "pkey", "-in", str(root_private), "-pubout", "-out", str(root_public)], check=True)
            subprocess.run(["openssl", "genpkey", "-algorithm", "Ed25519", "-out", str(release_private)], check=True)
            subprocess.run(["openssl", "pkey", "-in", str(release_private), "-pubout", "-out", str(release_public)], check=True)
            result = subprocess.run(
                [
                    sys.executable,
                    str(SCRIPT),
                    "--root-id",
                    "production-root",
                    "--key-id",
                    "release-ci",
                    "--root-private-key",
                    str(root_private),
                    "--release-public-key",
                    str(release_public),
                    "--not-after",
                    "2030-01-01T00:00:00Z",
                ],
                capture_output=True,
                text=True,
                check=True,
            )
            certificate = json.loads(result.stdout)
            certificate["signature"] = base64.b64encode(bytes(64)).decode("ascii")
            root_der = subprocess.run(
                ["openssl", "pkey", "-pubin", "-in", str(root_public), "-outform", "DER"],
                capture_output=True,
                check=True,
            ).stdout
            trust_file = directory / "first-party.json"
            trust_file.write_text(
                json.dumps(
                    {
                        "roots": [
                            {
                                "id": "production-root",
                                "publicKey": base64.b64encode(root_der[-32:]).decode("ascii"),
                                "status": "active",
                            }
                        ],
                        "releaseKeys": [certificate],
                    }
                ),
                encoding="utf-8",
            )

            # Act
            try:
                publish_plugin_packages.validate_release_roots(trust_file)
            except publish_plugin_packages.PublicationError as error:
                message = str(error)
            else:
                message = ""

            # Assert
            self.assertIn("does not match", message)


if __name__ == "__main__":
    unittest.main()
