from __future__ import annotations

import base64
import subprocess
import os
import shutil
import tempfile
import unittest
import json
from datetime import datetime, timezone
from pathlib import Path

from publish_plugin_packages import release_key_certificate_payload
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

    def keypair(self, name: str) -> tuple[Path, bytes]:
        path = self.root / f"{name}.pem"
        self.openssl("genpkey", "-algorithm", "ED25519", "-out", str(path))
        return path, self.openssl("pkey", "-in", str(path), "-pubout", "-outform", "DER")[-32:]

    @staticmethod
    def openssl(*arguments: str) -> bytes:
        return subprocess.run([os.environ["FLEKTOR_OPENSSL"], *arguments], check=True, capture_output=True).stdout

    def rehearsal_bundle(self) -> tuple[dict, dict[str, Path]]:
        """Return a bundle where each of two roots certifies one release key, and every private key."""
        private: dict[str, Path] = {}
        bundle: dict = {"roots": [], "releaseKeys": []}
        expiry = datetime(2999, 1, 1, tzinfo=timezone.utc)
        for name in ("primary", "recovery"):
            root_id, key_id = f"{name}-root", f"{name}-key"
            private[root_id], root_public = self.keypair(root_id)
            private[key_id], key_public = self.keypair(key_id)
            payload = self.root / "certificate"
            payload.write_bytes(release_key_certificate_payload(root_id, key_id, key_public, expiry))
            signature = self.openssl("pkeyutl", "-sign", "-rawin", "-inkey", str(private[root_id]), "-in", str(payload))
            bundle["roots"].append(
                {"id": root_id, "publicKey": base64.b64encode(root_public).decode(), "status": "active", "notAfter": None}
            )
            bundle["releaseKeys"].append({
                "id": key_id,
                "rootId": root_id,
                "publicKey": base64.b64encode(key_public).decode(),
                "signature": base64.b64encode(signature).decode(),
                "status": "active",
                "notAfter": "2999-01-01T00:00:00Z",
            })
        return bundle, private

    def trust(self, bundle: dict) -> Path:
        path = self.root / "rehearsal-roots.json"
        path.write_text(json.dumps(bundle), encoding="utf-8")
        return path

    def test_a_recovery_root_signs_after_the_primary_root_is_revoked(self) -> None:
        bundle, private = self.rehearsal_bundle()
        self.signer.sign(private["primary-key"], "primary-key", self.trust(bundle))
        self.assertEqual(self.signer.verify(trust_roots=self.trust(bundle))["keyId"], "primary-key")

        bundle["roots"][0]["status"] = "revoked"
        roots = self.trust(bundle)

        with self.assertRaisesRegex(ReleaseArtifactError, "root is not active"):
            self.signer.verify(trust_roots=roots)
        self.signer.sign(private["recovery-key"], "recovery-key", roots)
        self.assertEqual(self.signer.verify(trust_roots=roots)["keyId"], "recovery-key")

    def test_an_expired_root_or_a_revoked_or_expired_key_cannot_sign(self) -> None:
        cases = {
            "root is not active": ("roots", "notAfter", "2020-01-01T00:00:00Z"),
            "key is not active": ("releaseKeys", "status", "revoked"),
            # The certificate covers the expiry, so another date is not the certified key.
            "certificate": ("releaseKeys", "notAfter", "2020-01-01T00:00:00Z"),
        }
        for message, (section, field, value) in cases.items():
            bundle, private = self.rehearsal_bundle()
            bundle[section][0][field] = value
            with self.subTest(message), self.assertRaisesRegex(ReleaseArtifactError, message):
                self.signer.sign(private["primary-key"], "primary-key", self.trust(bundle))

    def test_a_root_or_another_issuer_cannot_sign_the_inventory(self) -> None:
        bundle, private = self.rehearsal_bundle()
        roots = self.trust(bundle)

        with self.assertRaisesRegex(ReleaseArtifactError, "not certified"):
            self.signer.sign(private["primary-root"], "primary-root", roots)
        with self.assertRaisesRegex(ReleaseArtifactError, "does not match its certified public key"):
            self.signer.sign(private["recovery-key"], "primary-key", roots)
        bundle["releaseKeys"][0]["rootId"] = "recovery-root"
        with self.assertRaisesRegex(ReleaseArtifactError, "certificate"):
            self.signer.sign(private["primary-key"], "primary-key", self.trust(bundle))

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
