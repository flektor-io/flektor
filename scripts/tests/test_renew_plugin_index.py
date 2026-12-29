from __future__ import annotations

import base64
import hashlib
import json
import shutil
import subprocess
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import patch

import renew_plugin_index as renewal
from check_plugin_promotion import ALREADY_PUBLIC, PROMOTE, check_promotion
from compose_pages_site import REGISTRY_PATH, SiteError, RegistryPair, active_release_keys, compose
from publish_plugin_packages import PublicationError

START = datetime(2027, 1, 1, tzinfo=timezone.utc)
ARCHIVE = b"published archive"


@unittest.skipUnless(shutil.which("openssl"), "OpenSSL signs the disposable indexes")
class RenewPluginIndexTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory(prefix="flektor-renewal-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.key = self.root / "key.pem"
        self.openssl("genpkey", "-algorithm", "ed25519", "-out", str(self.key))
        public = self.openssl("pkey", "-in", str(self.key), "-pubout", "-outform", "DER")[-32:]
        encoded = base64.b64encode(public).decode("ascii")
        root = {"id": "root", "publicKey": encoded, "notAfter": None}
        key = {"id": "release", "rootId": "root", "publicKey": encoded, "notAfter": "2999-01-01T00:00:00Z"}
        self.roots = self.root / "roots.json"
        self.roots.write_text(json.dumps({"roots": [root], "releaseKeys": [key]}), encoding="utf-8")
        self.keys = active_release_keys(self.roots, START)
        self.assets = self.root / "assets"
        self.assets.mkdir()
        (self.assets / "http.tar.zst").write_bytes(ARCHIVE)
        artifact = {
            "assetName": "http.tar.zst",
            "compressedSize": len(ARCHIVE),
            "sha256": "sha256:" + hashlib.sha256(ARCHIVE).hexdigest(),
        }
        self.index = {
            "schema": "flektor.plugin-index/v1",
            "registry": "official",
            "sequence": 7,
            "generatedAt": "2027-01-01T00:00:00Z",
            "expiresAt": "2027-01-31T00:00:00Z",
            "release": "v0.1.0",
            "revokedRoots": ["old-root"],
            "nextRoots": ["next-root"],
            "packages": [{"packageId": "http", "version": "0.1.0", "artifacts": [artifact]}],
        }
        self.current = self.sign("current", json.dumps(self.index).encode("utf-8"))
        self.digest = hashlib.sha256((self.current / "index.json").read_bytes()).hexdigest()

    @staticmethod
    def openssl(*arguments: str) -> bytes:
        return subprocess.run(["openssl", *arguments], check=True, capture_output=True).stdout

    def sign(self, name: str, index: bytes) -> Path:
        directory = self.root / name
        directory.mkdir()
        (directory / "index.json").write_bytes(index)
        self.openssl(
            "pkeyutl", "-sign", "-inkey", str(self.key), "-rawin", "-in", str(directory / "index.json"),
            "-out", str(directory / "index.json.sig"),
        )
        return directory

    def renew(self, current: Path, day: int, name: str, sequence: int = 7) -> Path:
        pair = RegistryPair(current, self.keys)
        index, provenance = renewal.renew(pair, START + timedelta(days=day), sequence, self.digest)
        directory = self.sign(name, index)
        (directory / "provenance.json").write_bytes(provenance)
        return directory

    def test_status_follows_a_controlled_clock(self) -> None:
        expected = {0: "current", 13: "current", 14: "due", 23: "warning", 28: "urgent", 29: "urgent", 31: "expired"}
        for day, state in expected.items():
            with self.subTest(day=day):
                self.assertEqual(renewal.renewal_state(self.index, START + timedelta(days=day))[0], state)

    def test_status_reads_the_public_pair_and_reports_the_deadline(self) -> None:
        def fetch(directory: Path) -> bool:
            shutil.copytree(self.current, directory)
            return True

        with patch.object(renewal, "fetch_previous_generation", fetch), patch("builtins.print"):
            self.assertEqual(renewal.status(self.roots, START + timedelta(days=14)), 0)
            self.assertEqual(renewal.status(self.roots, START + timedelta(days=24)), 1)
        with patch.object(renewal, "fetch_previous_generation", lambda _: False), patch("builtins.print"):
            self.assertEqual(renewal.status(self.roots, START), 0)

    def test_renewal_changes_only_the_sequence_and_the_dates(self) -> None:
        # Day 31 is after a missed renewal: the signed history still permits a higher generation.
        for day, end in ((14, "2027-02-14T00:00:00Z"), (31, "2027-03-03T00:00:00Z")):
            with self.subTest(day=day):
                renewed = json.loads((self.renew(self.current, day, f"day-{day}") / "index.json").read_bytes())
                self.assertEqual((renewed["sequence"], renewed["expiresAt"]), (8, end))
                changed = {name for name in renewed if renewed[name] != self.index[name]}
                self.assertEqual(changed, {"sequence", "generatedAt", "expiresAt"})

    def test_only_one_of_two_concurrent_renewals_is_promoted(self) -> None:
        public = self.current / "index.json"
        first, second = self.renew(self.current, 14, "first"), self.renew(self.current, 15, "second")
        self.assertEqual(check_promotion(first, public, [self.assets]), PROMOTE)
        self.assertEqual(check_promotion(first, first / "index.json", [self.assets]), ALREADY_PUBLIC)
        with self.assertRaisesRegex(PublicationError, "another index was published"):
            check_promotion(second, first / "index.json", [self.assets])
        docs = self.root / "docs"
        docs.mkdir()
        (docs / "index.html").write_text("<h1>Docs</h1>", encoding="utf-8")
        site = self.root / "site"
        self.assertEqual(compose(docs, [self.current, first], site, self.roots), 8)
        self.assertEqual((site / REGISTRY_PATH / "index.json").read_bytes(), (first / "index.json").read_bytes())
        with self.assertRaisesRegex(SiteError, "sequence 8"):
            compose(docs, [first, second], self.root / "conflict", self.roots)

    def test_an_older_or_different_history_is_refused(self) -> None:
        with self.assertRaisesRegex(renewal.RenewalError, "below the accepted 8"):
            self.renew(self.current, 14, "rollback", sequence=8)
        other = self.sign("other", json.dumps({**self.index, "packages": []}).encode("utf-8"))
        with self.assertRaisesRegex(renewal.RenewalError, "differs from the accepted"):
            self.renew(other, 14, "conflict")
        with self.assertRaisesRegex(renewal.RenewalError, "clock"):
            self.renew(self.current, 0, "clock")
        (self.current / "index.json").write_bytes(b"{}")
        with self.assertRaisesRegex(SiteError, "active release key"):
            self.renew(self.current, 14, "changed")


if __name__ == "__main__":
    unittest.main()
