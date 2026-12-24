from __future__ import annotations

import base64
import hashlib
import json
import shutil
import subprocess
import tarfile
import tempfile
import unittest
from pathlib import Path

from compose_pages_site import DOCS_ARCHIVE, MANIFEST, REGISTRY_PATH, SiteError, compose, restore_docs


@unittest.skipUnless(shutil.which("openssl"), "OpenSSL signs the disposable indexes")
class ComposePagesSiteTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory(prefix="flektor-pages-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.key = self.root / "key.pem"
        self.openssl("genpkey", "-algorithm", "ed25519", "-out", str(self.key))
        self.roots = self.root / "roots.json"
        self.write_roots("active")

    @staticmethod
    def openssl(*arguments: str) -> bytes:
        return subprocess.run(["openssl", *arguments], check=True, capture_output=True).stdout

    def write_roots(self, status: str) -> None:
        public = self.openssl("pkey", "-in", str(self.key), "-pubout", "-outform", "DER")[-32:]
        encoded = base64.b64encode(public).decode("ascii")
        document = {
            "roots": [{"id": "root", "publicKey": encoded, "status": "active", "notAfter": None}],
            "releaseKeys": [
                {
                    "id": "release",
                    "rootId": "root",
                    "publicKey": encoded,
                    "status": status,
                    "notAfter": "2999-01-01T00:00:00Z",
                }
            ],
        }
        self.roots.write_text(json.dumps(document), encoding="utf-8")

    def registry(self, sequence: int, note: str = "") -> Path:
        directory = self.root / f"registry-{sequence}{note}"
        directory.mkdir()
        index = directory / "index.json"
        index.write_text(json.dumps({"registry": "official", "sequence": sequence, "note": note}), encoding="utf-8")
        self.openssl(
            "pkeyutl", "-sign", "-inkey", str(self.key), "-rawin", "-in", str(index),
            "-out", str(directory / "index.json.sig"),
        )
        return directory

    def docs(self, name: str, link: str = "latest/") -> Path:
        directory = self.root / name
        (directory / "latest").mkdir(parents=True)
        (directory / "index.html").write_text(f'<h1>{name}</h1><a href="{link}">Latest</a>', encoding="utf-8")
        (directory / "latest/index.html").write_text(
            '<link href="../style.css"><a href="/flektor/">Start</a><a href="https://example.com/x">Out</a>',
            encoding="utf-8",
        )
        (directory / "style.css").write_text("body {}", encoding="utf-8")
        return directory

    def compose(self, docs: Path, registries: list[Path], name: str, first: bool = False) -> Path:
        output = self.root / name
        compose(docs, registries, output, self.roots, first)
        return output

    def renew(self, site: Path, registries: list[Path], name: str) -> Path:
        docs = self.root / f"{name}-docs"
        restore_docs(site, docs)
        return self.compose(docs, [site / REGISTRY_PATH, *registries], name)

    def assert_index(self, site: Path, registry: Path) -> None:
        for name in ("index.json", "index.json.sig"):
            self.assertEqual((site / REGISTRY_PATH / name).read_bytes(), (registry / name).read_bytes())

    def test_both_orders_of_a_docs_change_and_a_renewal_keep_the_newest_of_each(self) -> None:
        old, new = self.registry(4), self.registry(5)
        site = self.compose(self.docs("one"), [old], "site")
        guides = self.docs("two")

        docs_first = self.compose(guides, [site / REGISTRY_PATH], "docs-first")
        self.assert_index(docs_first, old)
        docs_first = self.renew(docs_first, [new], "docs-first-renewed")
        renewal_first = self.renew(site, [new], "renewal-first")
        self.assertIn("one", (renewal_first / "index.html").read_text(encoding="utf-8"))
        # This documentation job started before the renewal, so it also holds the old pair.
        renewal_first = self.compose(guides, [old, renewal_first / REGISTRY_PATH], "renewal-first-guides")

        for result in (docs_first, renewal_first):
            self.assert_index(result, new)
            self.assertIn("two", (result / "index.html").read_text(encoding="utf-8"))
        self.assertEqual((docs_first / DOCS_ARCHIVE).read_bytes(), (renewal_first / DOCS_ARCHIVE).read_bytes())
        self.assertEqual((docs_first / MANIFEST).read_bytes(), (renewal_first / MANIFEST).read_bytes())

    def test_an_incomplete_or_untrusted_pair_blocks_the_site(self) -> None:
        docs = self.docs("docs")
        partial, changed = self.registry(1), self.registry(2)
        (partial / "index.json.sig").unlink()
        (changed / "index.json").write_text('{"registry": "official", "sequence": 9}', encoding="utf-8")
        with self.assertRaisesRegex(SiteError, "must both exist"):
            self.compose(docs, [partial], "partial")
        with self.assertRaisesRegex(SiteError, "active release key"):
            self.compose(docs, [changed], "changed")
        with self.assertRaisesRegex(SiteError, "sequence 3"):
            self.compose(docs, [self.registry(3), self.registry(3, "other")], "conflict")
        revoked = self.registry(4)
        self.write_roots("revoked")
        with self.assertRaisesRegex(SiteError, "active release key"):
            self.compose(docs, [revoked], "revoked")

    def test_a_site_without_an_index_needs_an_explicit_decision(self) -> None:
        docs = self.docs("docs")
        with self.assertRaisesRegex(SiteError, "no plugin index"):
            self.compose(docs, [], "missing")
        site = self.compose(docs, [], "first", first=True)
        self.assertFalse((site / REGISTRY_PATH).exists())
        with self.assertRaisesRegex(SiteError, "is wrong"):
            self.compose(docs, [self.registry(1)], "second", first=True)

    def test_a_broken_link_blocks_the_site(self) -> None:
        pair = self.registry(1)
        for number, link in enumerate(("missing/", "/latest/", "../../outside.html")):
            with self.subTest(link=link), self.assertRaisesRegex(SiteError, "1 broken links"):
                self.compose(self.docs(f"broken-{number}", link), [pair], f"site-{number}")

    def test_a_dead_link_that_rustdoc_copied_does_not_block_the_site(self) -> None:
        pair = self.registry(1)
        for number, (link, accepted) in enumerate((("dispatcher#default", True), ("/other/", False))):
            docs = self.docs(f"rustdoc-{number}")
            (docs / "0.1.0/rust").mkdir(parents=True)
            (docs / "0.1.0/rust/index.html").write_text(f'<a href="{link}">Link</a>', encoding="utf-8")
            with self.subTest(link=link):
                if accepted:
                    self.compose(docs, [pair], f"rustdoc-site-{number}")
                else:
                    with self.assertRaisesRegex(SiteError, "leaves the project path"):
                        self.compose(docs, [pair], f"rustdoc-site-{number}")

    def test_changed_published_documentation_is_refused(self) -> None:
        site = self.compose(self.docs("docs"), [self.registry(1)], "site")
        with (site / DOCS_ARCHIVE).open("ab") as archive:
            archive.write(b"x")
        with self.assertRaisesRegex(SiteError, "does not match"):
            restore_docs(site, self.root / "restored")

    def test_an_archive_entry_outside_the_output_is_refused(self) -> None:
        for number, (name, kind) in enumerate((("../x", tarfile.REGTYPE), ("link", tarfile.SYMTYPE))):
            site = self.root / f"unsafe-{number}"
            site.mkdir()
            entry = tarfile.TarInfo(name)
            entry.type = kind
            with tarfile.open(site / DOCS_ARCHIVE, "w:gz") as archive:
                archive.addfile(entry)
            digest = hashlib.sha256((site / DOCS_ARCHIVE).read_bytes()).hexdigest()
            (site / MANIFEST).write_text(json.dumps({"docsSha256": digest}), encoding="utf-8")
            with self.subTest(name), self.assertRaisesRegex(SiteError, "unsafe entry"):
                restore_docs(site, self.root / f"unsafe-{number}-docs")


if __name__ == "__main__":
    unittest.main()
