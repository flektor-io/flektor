from __future__ import annotations

import hashlib
import io
import json
import struct
import sys
import tarfile
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.error import HTTPError


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))
import publish_crate_artifact as publisher


class FakeResponse:
    def __init__(self, status: int, body: bytes = b"{}") -> None:
        self.status = status
        self.body = body

    def __enter__(self) -> FakeResponse:
        return self

    def __exit__(self, *_: object) -> None:
        return None

    def read(self) -> bytes:
        return self.body


class PublishCrateArtifactTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory(prefix="flektor-crate-publish-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.crate_path = self.root / "flektor-example-1.0.0.crate"
        self.crate_bytes = self._crate_bytes()
        self.crate_path.write_bytes(self.crate_bytes)

    def _crate_bytes(self) -> bytes:
        buffer = io.BytesIO()
        with tarfile.open(fileobj=buffer, mode="w:gz") as archive:
            files = {
                "flektor-example-1.0.0/Cargo.toml": b'''[package]
name = "flektor-example"
version = "1.0.0"
edition = "2024"
authors = ["Flektor <dev@flektor.io>"]
description = "An exact archive test"
license = "MIT"
readme = "README.md"

[dependencies]
serde-json = { package = "serde_json", version = "^1.0", features = ["preserve_order"], default-features = false }

[target.'cfg(unix)'.dependencies]
libc = "^0.2"

[features]
default = []
graph = ["serde-json/preserve_order"]
''',
                "flektor-example-1.0.0/README.md": b"# Example\n",
            }
            for name, payload in files.items():
                info = tarfile.TarInfo(name)
                info.size = len(payload)
                archive.addfile(info, io.BytesIO(payload))
        return buffer.getvalue()

    def test_metadata_comes_from_the_crate_manifest_and_preserves_aliases(self) -> None:
        metadata, payload = publisher.crate_metadata(self.crate_path)

        self.assertEqual(payload, self.crate_bytes)
        self.assertEqual(metadata["name"], "flektor-example")
        self.assertEqual(metadata["vers"], "1.0.0")
        alias = next(dependency for dependency in metadata["deps"] if dependency["name"] == "serde_json")
        self.assertEqual(alias["explicit_name_in_toml"], "serde-json")
        self.assertFalse(alias["default_features"])
        target_dependency = next(dependency for dependency in metadata["deps"] if dependency["name"] == "libc")
        self.assertEqual(target_dependency["target"], "cfg(unix)")
        self.assertEqual(metadata["readme"], "# Example\n")

    def test_upload_contains_the_exact_validated_archive_bytes(self) -> None:
        expected_sha256 = hashlib.sha256(self.crate_bytes).hexdigest()
        calls = []

        def fake_urlopen(request: object, timeout: float):
            calls.append((request, timeout))
            if request.get_method() == "GET":
                if len(calls) == 1:
                    raise HTTPError(request.full_url, 404, "missing", {}, None)
                return FakeResponse(200, json.dumps({"version": {"checksum": expected_sha256}}).encode())
            self.assertEqual(request.get_method(), "PUT")
            self.assertEqual(request.headers["Authorization"], "Bearer test-token")
            self.assertEqual(request.headers["Content-type"], "application/octet-stream")
            body = request.data
            metadata_size = struct.unpack("<I", body[:4])[0]
            metadata_start = 4
            metadata_end = metadata_start + metadata_size
            metadata = json.loads(body[metadata_start:metadata_end])
            crate_size = struct.unpack("<I", body[metadata_end : metadata_end + 4])[0]
            actual_crate = body[metadata_end + 4 :]
            self.assertEqual(metadata["name"], "flektor-example")
            self.assertEqual(crate_size, len(self.crate_bytes))
            self.assertEqual(actual_crate, self.crate_bytes)
            return FakeResponse(200)

        client = publisher.CratesIoPublisher(
            api_url="https://crates.io/api/v1", poll_interval_seconds=0, publish_timeout_seconds=0
        )
        with patch.object(publisher, "urlopen", side_effect=fake_urlopen):
            actual = client.publish(self.crate_path, "test-token")

        self.assertEqual(actual, expected_sha256)
        self.assertEqual([request.get_method() for request, _ in calls], ["GET", "PUT", "GET"])

    def test_existing_identical_archive_is_not_uploaded(self) -> None:
        expected_sha256 = hashlib.sha256(self.crate_bytes).hexdigest()
        with patch.object(
            publisher,
            "urlopen",
            return_value=FakeResponse(
                200, json.dumps({"version": {"checksum": expected_sha256}}).encode()
            ),
        ) as request:
            actual = publisher.CratesIoPublisher().publish(self.crate_path, "test-token")

        self.assertEqual(actual, expected_sha256)
        self.assertEqual(request.call_count, 1)
        self.assertEqual(request.call_args.args[0].get_method(), "GET")

    def test_existing_different_archive_is_rejected(self) -> None:
        with patch.object(
            publisher,
            "urlopen",
            return_value=FakeResponse(200, json.dumps({"version": {"checksum": "f" * 64}}).encode()),
        ):
            with self.assertRaisesRegex(publisher.CratePublishError, "different bytes"):
                publisher.CratesIoPublisher().publish(self.crate_path, "test-token")

    def test_missing_dependency_version_is_rejected_before_upload(self) -> None:
        malformed = self.root / "flektor-example-1.0.0.crate"
        with tarfile.open(malformed, mode="w:gz") as archive:
            payload = b'[package]\nname="flektor-example"\nversion="1.0.0"\n[dependencies]\nfoo={path="../foo"}\n'
            info = tarfile.TarInfo("flektor-example-1.0.0/Cargo.toml")
            info.size = len(payload)
            archive.addfile(info, io.BytesIO(payload))
        with self.assertRaisesRegex(publisher.CratePublishError, "missing its name or version"):
            publisher.crate_metadata(malformed)


if __name__ == "__main__":
    unittest.main()
