from __future__ import annotations

import base64
import hashlib
import io
import json
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import urlopen

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/conformance/consumers"))

from smoke_typescript_consumer import SDK, Consumer, ConsumerError, Registry, verify


def tarball(name: str, version: str) -> bytes:
    manifest = json.dumps({"name": name, "version": version}).encode()
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
        info = tarfile.TarInfo("package/package.json")
        info.size = len(manifest)
        archive.addfile(info, io.BytesIO(manifest))
    return buffer.getvalue()


class TypescriptConsumerTests(unittest.TestCase):
    def test_registry_serves_the_exact_file_with_its_integrity(self) -> None:
        registry = Registry()
        contents = tarball(SDK, "0.1.0")
        registry.add_tarball(contents)

        with registry.serve() as origin:
            with urlopen(f"{origin}/@flektor-io%2fsdk") as response:
                document = json.load(response)
            dist = document["versions"]["0.1.0"]["dist"]
            with urlopen(dist["tarball"]) as response:
                served = response.read()
            with self.assertRaises(HTTPError) as missing:
                urlopen(f"{origin}/@flektor-io%2fruntime-win32-x64-msvc")
            missing.exception.close()

        self.assertEqual(served, contents)
        self.assertEqual(
            dist["integrity"], "sha512-" + base64.b64encode(hashlib.sha512(contents).digest()).decode()
        )
        self.assertEqual(missing.exception.code, 404)

    def test_third_party_modules_do_not_replace_the_packed_sdk(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            for name in ("koffi", "@bufbuild/protobuf", SDK):
                package = Path(directory) / name
                package.mkdir(parents=True)
                (package / "package.json").write_text(json.dumps({"name": name, "version": "9.0.0"}))
            registry = Registry()
            registry.add_modules(Path(directory))

        self.assertEqual(set(registry.versions), {"koffi", "@bufbuild/protobuf"})

    def test_each_consumer_has_the_tools_of_one_runtime(self) -> None:
        self.assertTrue({"node", "npm"}.isdisjoint(Consumer.TOOLS["bun"]))
        self.assertNotIn("bun", Consumer.TOOLS["node"])

    def test_a_directory_without_the_sdk_is_rejected(self) -> None:
        with tempfile.TemporaryDirectory() as directory, self.assertRaisesRegex(ConsumerError, SDK):
            verify("bun", Path(directory), None)


if __name__ == "__main__":
    unittest.main()
