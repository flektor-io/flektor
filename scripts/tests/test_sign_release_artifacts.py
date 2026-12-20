from __future__ import annotations

import subprocess
import os
import shutil
import tempfile
import unittest
import json
from pathlib import Path

from sign_release_artifacts import ReleaseArtifactError, ReleaseArtifactSigner


class ReleaseArtifactSignerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory(prefix="flektor-release-signature-test-")
        self.root = Path(self.temporary.name)
        self.artifacts = self.root / "artifacts"
        self.artifacts.mkdir()
        (self.artifacts / "flektorctl.tar.gz").write_bytes(b"cli archive")
        self.previous_openssl = os.environ.get("FLEKTOR_OPENSSL")
        openssl = shutil.which("openssl") or "openssl"
        homebrew_openssl = Path("/opt/homebrew/opt/openssl@3/bin/openssl")
        if homebrew_openssl.is_file():
            openssl = str(homebrew_openssl)
        os.environ["FLEKTOR_OPENSSL"] = openssl
        self.private_key = self.root / "private.pem"
        self.public_key = self.root / "public.pem"
        subprocess.run(
            [openssl, "genpkey", "-algorithm", "ED25519", "-out", str(self.private_key)],
            check=True,
            capture_output=True,
        )
        subprocess.run(
            [openssl, "pkey", "-in", str(self.private_key), "-pubout", "-out", str(self.public_key)],
            check=True,
            capture_output=True,
        )
        self.signer = ReleaseArtifactSigner(
            self.artifacts,
            self.artifacts / "release-artifacts.json",
            self.artifacts / "release-artifacts.json.sig",
        )

    def tearDown(self) -> None:
        if self.previous_openssl is None:
            os.environ.pop("FLEKTOR_OPENSSL", None)
        else:
            os.environ["FLEKTOR_OPENSSL"] = self.previous_openssl
        self.temporary.cleanup()

    def test_signs_and_verifies_the_exact_artifact_inventory(self) -> None:
        # Arrange
        self.signer.sign(self.private_key, "local-test-key")

        # Act
        verified = self.signer.verify(public_key=self.public_key)

        # Assert
        self.assertEqual(verified["keyId"], "local-test-key")
        self.assertEqual([entry["path"] for entry in verified["artifacts"]], ["flektorctl.tar.gz"])

    def test_verify_rejects_changed_and_unlisted_artifacts(self) -> None:
        # Arrange
        self.signer.sign(self.private_key, "local-test-key")
        (self.artifacts / "flektorctl.tar.gz").write_bytes(b"changed archive")

        # Act
        with self.assertRaisesRegex(ReleaseArtifactError, "do not match the signed inventory"):
            self.signer.verify(public_key=self.public_key)

        # Assert
        self.assertTrue((self.artifacts / "release-artifacts.json.sig").is_file())

    def test_verify_accepts_flat_release_downloads_and_rejects_extra_files(self) -> None:
        # Arrange
        nested = self.artifacts / "native"
        nested.mkdir()
        (nested / "flektor-native-host.zip").write_bytes(b"native archive")
        (self.artifacts / "flektorctl.tar.gz").unlink()
        self.signer.sign(self.private_key, "local-test-key")
        downloaded = self.root / "downloaded"
        downloaded.mkdir()
        (downloaded / "flektor-native-host.zip").write_bytes(b"native archive")
        (downloaded / "release-artifacts.json").write_bytes(
            (self.artifacts / "release-artifacts.json").read_bytes()
        )
        (downloaded / "release-artifacts.json.sig").write_bytes(
            (self.artifacts / "release-artifacts.json.sig").read_bytes()
        )
        downloaded_signer = ReleaseArtifactSigner(
            downloaded,
            downloaded / "release-artifacts.json",
            downloaded / "release-artifacts.json.sig",
        )

        # Act
        verified = downloaded_signer.verify(public_key=self.public_key)

        # Assert
        self.assertEqual(verified["artifacts"][0]["path"], "native/flektor-native-host.zip")
        (downloaded / "unexpected.txt").write_text("extra", encoding="utf-8")
        with self.assertRaisesRegex(ReleaseArtifactError, "do not match the signed inventory"):
            downloaded_signer.verify(public_key=self.public_key)

    def test_release_signing_rejects_test_only_trust_roots(self) -> None:
        # Arrange
        trust_roots = self.root / "trust-roots.json"
        trust_roots.write_text(
            json.dumps({"roots": [{"id": "test-only-local"}], "releaseKeys": []}),
            encoding="utf-8",
        )

        # Act
        with self.assertRaisesRegex(ReleaseArtifactError, "test-only"):
            self.signer.sign(self.private_key, "test-key", trust_roots=trust_roots)

        # Assert
        self.assertFalse((self.artifacts / "release-artifacts.json").exists())

    def test_release_signing_rejects_an_empty_first_party_trust_bundle(self) -> None:
        # Arrange
        trust_roots = self.root / "empty-trust-roots.json"
        trust_roots.write_text(
            json.dumps({"roots": [], "releaseKeys": []}),
            encoding="utf-8",
        )

        # Act
        with self.assertRaisesRegex(ReleaseArtifactError, "at least one root"):
            self.signer.sign(self.private_key, "test-key", trust_roots=trust_roots)

        # Assert
        self.assertFalse((self.artifacts / "release-artifacts.json").exists())

    def test_inventory_rejects_symlinks(self) -> None:
        # Arrange
        linked = self.artifacts / "linked.tar.gz"
        linked.symlink_to(self.artifacts / "flektorctl.tar.gz")

        # Act
        with self.assertRaisesRegex(ReleaseArtifactError, "symlinks"):
            self.signer.inventory("local-test-key")

        # Assert
        self.assertTrue(linked.is_symlink())


if __name__ == "__main__":
    unittest.main()
