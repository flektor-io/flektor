from __future__ import annotations

import json
import sys
import tempfile
import unittest
from pathlib import Path


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))
import release_candidate_digests as candidate


class ReleaseCandidateDigestTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory(prefix="flektor-release-candidate-")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name) / "candidate"
        self.root.mkdir()
        (self.root / "rust").mkdir()
        (self.root / "rust/flektor-plugin-sdk-1.0.0.crate").write_bytes(b"crate bytes")
        (self.root / "native/runtime.zip").parent.mkdir()
        (self.root / "native/runtime.zip").write_bytes(b"runtime bytes")
        self.manifest_path = Path(temporary.name) / "artifact-digests.json"
        self.manifest = candidate.create_manifest(
            self.root, release_tag="v1.0.0", source_revision="a" * 40
        )
        self.manifest_path.write_text(json.dumps(self.manifest), encoding="utf-8")

    def test_exact_candidate_tree_and_bytes_verify(self) -> None:
        verified = candidate.verify_manifest(
            self.root,
            self.manifest_path,
            release_tag="v1.0.0",
            source_revision="a" * 40,
        )

        self.assertEqual(verified, self.manifest)

    def test_changed_bytes_are_rejected(self) -> None:
        (self.root / "native/runtime.zip").write_bytes(b"changed runtime")

        with self.assertRaisesRegex(candidate.CandidateDigestError, "bytes differ"):
            candidate.verify_manifest(
                self.root,
                self.manifest_path,
                release_tag="v1.0.0",
                source_revision="a" * 40,
            )

    def test_added_files_are_rejected(self) -> None:
        (self.root / "unexpected.txt").write_text("extra", encoding="utf-8")

        with self.assertRaisesRegex(candidate.CandidateDigestError, "files differ"):
            candidate.verify_manifest(
                self.root,
                self.manifest_path,
                release_tag="v1.0.0",
                source_revision="a" * 40,
            )

    def test_candidate_identity_is_bound_to_tag_and_commit(self) -> None:
        with self.assertRaisesRegex(candidate.CandidateDigestError, "identity"):
            candidate.verify_manifest(
                self.root,
                self.manifest_path,
                release_tag="v1.0.1",
                source_revision="a" * 40,
            )

    def test_candidate_paths_reject_parent_segments(self) -> None:
        self.manifest["artifacts"][0]["path"] = "../outside"
        self.manifest_path.write_text(json.dumps(self.manifest), encoding="utf-8")

        with self.assertRaisesRegex(candidate.CandidateDigestError, "invalid artifact entry"):
            candidate.verify_manifest(
                self.root,
                self.manifest_path,
                release_tag="v1.0.0",
                source_revision="a" * 40,
            )

    def test_preexisting_matching_runtime_assets_can_be_reused(self) -> None:
        native = self.root / "native"
        native.mkdir(exist_ok=True)
        manifest = native / "native-host-manifest.json"
        runtime = native / "flektor-native-host-x86_64-unknown-linux-gnu.zip"
        manifest.write_bytes(b"native manifest")
        runtime.write_bytes(b"runtime bytes")
        existing = self.root.parent / "existing-runtime-assets"
        existing.mkdir()
        (existing / manifest.name).write_bytes(manifest.read_bytes())
        (existing / runtime.name).write_bytes(runtime.read_bytes())

        checked = candidate.verify_existing_runtime_assets(self.root, existing)

        self.assertEqual(checked, 2)

    def test_preexisting_runtime_collision_is_rejected(self) -> None:
        native = self.root / "native"
        native.mkdir(exist_ok=True)
        (native / "native-host-manifest.json").write_bytes(b"validated manifest")
        (native / "flektor-native-host-x86_64-unknown-linux-gnu.zip").write_bytes(
            b"validated runtime"
        )
        existing = self.root.parent / "existing-runtime-assets"
        existing.mkdir()
        (existing / "flektor-native-host-x86_64-unknown-linux-gnu.zip").write_bytes(
            b"manual runtime"
        )

        with self.assertRaisesRegex(candidate.CandidateDigestError, "differs from the validated candidate"):
            candidate.verify_existing_runtime_assets(self.root, existing)

    def test_preexisting_untracked_runtime_asset_is_rejected(self) -> None:
        native = self.root / "native"
        native.mkdir(exist_ok=True)
        (native / "native-host-manifest.json").write_bytes(b"validated manifest")
        (native / "flektor-native-host-x86_64-unknown-linux-gnu.zip").write_bytes(
            b"validated runtime"
        )
        existing = self.root.parent / "existing-runtime-assets"
        existing.mkdir()
        (existing / "flektor-native-host-aarch64-unknown-linux-gnu.zip").write_bytes(
            b"untracked runtime"
        )

        with self.assertRaisesRegex(candidate.CandidateDigestError, "not in the validated candidate"):
            candidate.verify_existing_runtime_assets(self.root, existing)


if __name__ == "__main__":
    unittest.main()
