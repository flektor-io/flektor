from __future__ import annotations

import copy
import json
import shutil
import tempfile
import unittest
from pathlib import Path
from typing import Any, Callable

import release_candidate_baseline as baseline


class ReleaseCandidateBaselineTests(unittest.TestCase):
    def test_provisional_release_inputs_match_the_pinned_source_commit(self) -> None:
        manifest = baseline.load_manifest(baseline.ROOT)

        baseline.validate_manifest(baseline.ROOT, manifest)
        self.assertEqual(manifest, baseline.create_manifest(baseline.ROOT))

    def test_changed_frozen_snapshot_hash_is_rejected(self) -> None:
        manifest = copy.deepcopy(baseline.load_manifest(baseline.ROOT))
        manifest["inputGroups"]["rustApiSnapshots"][0]["sha256"] = "0" * 64

        with self.assertRaisesRegex(baseline.CandidateBaselineError, "input changed"):
            baseline.validate_manifest(baseline.ROOT, manifest)

    def test_rfc020_12a_rejects_removed_public_api_member(self) -> None:
        manifest = baseline.load_manifest(baseline.ROOT)
        path = next(
            row["path"]
            for row in manifest["inputGroups"]["rustApiSnapshots"]
            if row["path"] == "api/public-api/flektor-sdk/all-features.txt"
        )
        with tempfile.TemporaryDirectory(prefix="flektor-rfc020-12a-") as temporary_root:
            current_root = self._copy_current_inputs(manifest, Path(temporary_root))
            current_path = current_root / path
            entries = sorted(baseline._public_snapshot_entries(current_path.read_bytes(), path))
            self.assertTrue(entries)
            removed_member = entries[0]
            changed = "\n".join(
                line
                for line in current_path.read_text(encoding="utf-8").splitlines()
                if line.strip() != removed_member
            ) + "\n"
            current_path.write_text(changed, encoding="utf-8")

            with self.assertRaisesRegex(
                baseline.CandidateBaselineError,
                "minor release removes .* public API declaration",
            ):
                baseline.validate_manifest(baseline.ROOT, manifest, current_root)

    def test_rfc020_12a_rejects_a_missing_artifact_consumer(self) -> None:
        manifest = baseline.load_manifest(baseline.ROOT)
        with tempfile.TemporaryDirectory(prefix="flektor-rfc020-12a-consumer-") as temporary_root:
            current_root = self._copy_current_inputs(manifest, Path(temporary_root))
            release_path = current_root / "scripts/internal/release-manifests.json"
            release = json.loads(release_path.read_text(encoding="utf-8"))
            release["manifests"] = [
                row for row in release["manifests"] if row.get("artifact") != "flektor-sdk"
            ]
            release_path.write_text(json.dumps(release), encoding="utf-8")

            with self.assertRaisesRegex(baseline.CandidateBaselineError, "removes frozen artifact"):
                baseline.validate_manifest(baseline.ROOT, manifest, current_root)

    def test_rfc020_12a_accepts_an_additive_public_api_member(self) -> None:
        manifest = baseline.load_manifest(baseline.ROOT)
        path = "api/public-api/flektor-sdk/all-features.txt"
        with tempfile.TemporaryDirectory(prefix="flektor-rfc020-12a-additive-") as temporary_root:
            current_root = self._copy_current_inputs(manifest, Path(temporary_root))
            current_path = current_root / path
            current_path.write_bytes(current_path.read_bytes() + b"pub fn rfc020_additive_probe();\n")

            baseline.validate_manifest(baseline.ROOT, manifest, current_root)

    def test_rfc020_12a_rejects_removed_typescript_export(self) -> None:
        self._assert_fixture_rejected(
            "sdk/typescript/packages/sdk/package.json",
            lambda package: package["exports"].pop("./unstable/authoring"),
            "removes frozen export",
        )

    def test_rfc020_12a_rejects_changed_rust_default_features(self) -> None:
        manifest = baseline.load_manifest(baseline.ROOT)
        path = "sdk/rust/Cargo.toml"
        with tempfile.TemporaryDirectory(prefix="flektor-rfc020-12a-defaults-") as temporary_root:
            current_root = self._copy_current_inputs(manifest, Path(temporary_root))
            current_path = current_root / path
            original = current_path.read_text(encoding="utf-8")
            changed = original.replace('default = ["authoring"]', "default = []", 1)
            self.assertNotEqual(original, changed)
            current_path.write_text(changed, encoding="utf-8")

            with self.assertRaisesRegex(baseline.CandidateBaselineError, "changes Rust default features"):
                baseline.validate_manifest(baseline.ROOT, manifest, current_root)

    def test_rfc020_12a_rejects_removed_release_target(self) -> None:
        manifest = baseline.load_manifest(baseline.ROOT)
        path = "sdk/metadata/inventory/native-host-support.json"
        with tempfile.TemporaryDirectory(prefix="flektor-rfc020-12a-target-") as temporary_root:
            current_root = self._copy_current_inputs(manifest, Path(temporary_root))
            current_path = current_root / path
            current = json.loads(current_path.read_text(encoding="utf-8"))
            current["targets"] = [
                target
                for target in current["targets"]
                if target["triple"] != "aarch64-apple-darwin"
            ]
            current_path.write_text(json.dumps(current), encoding="utf-8")

            with self.assertRaisesRegex(baseline.CandidateBaselineError, "removes a frozen release target"):
                baseline.validate_manifest(baseline.ROOT, manifest, current_root)

    def test_unpublished_artifact_cannot_claim_a_package_hash(self) -> None:
        manifest = copy.deepcopy(baseline.load_manifest(baseline.ROOT))
        manifest["artifacts"][0]["artifactSha256"] = "sha256:" + "a" * 64

        with self.assertRaisesRegex(baseline.CandidateBaselineError, "must not claim"):
            baseline.validate_manifest(baseline.ROOT, manifest)

    def test_incomplete_candidate_input_digest_is_rejected(self) -> None:
        manifest = copy.deepcopy(baseline.load_manifest(baseline.ROOT))
        manifest["inputDigest"] = "sha256:" + "0" * 64

        with self.assertRaisesRegex(baseline.CandidateBaselineError, "full release input digest"):
            baseline.validate_manifest(baseline.ROOT, manifest)

    def test_release_target_inventory_includes_targets_without_an_explicit_flag(self) -> None:
        manifest = baseline.load_manifest(baseline.ROOT)

        self.assertEqual(len(manifest["releaseTargets"]), 6)
        self.assertIn("aarch64-apple-darwin", manifest["releaseTargets"])

    def _assert_fixture_rejected(
        self,
        path: str,
        mutate: Callable[[dict[str, Any]], object],
        expected_error: str,
    ) -> None:
        manifest = baseline.load_manifest(baseline.ROOT)
        with tempfile.TemporaryDirectory(prefix="flektor-rfc020-12a-export-") as temporary_root:
            current_root = self._copy_current_inputs(manifest, Path(temporary_root))
            current_path = current_root / path
            package = json.loads(current_path.read_text(encoding="utf-8"))
            mutate(package)
            current_path.write_text(json.dumps(package), encoding="utf-8")

            with self.assertRaisesRegex(baseline.CandidateBaselineError, expected_error):
                baseline.validate_manifest(baseline.ROOT, manifest, current_root)

    @staticmethod
    def _copy_current_inputs(manifest: dict[str, Any], destination: Path) -> Path:
        paths = {
            "scripts/internal/release-manifests.json",
            "sdk/metadata/inventory/native-host-support.json",
        }
        groups = manifest["inputGroups"]
        for group_name in ("rustApiSnapshots", "typescriptDeclarationSnapshots"):
            paths.update(row["path"] for row in groups[group_name])
        paths.update(artifact["manifest"] for artifact in manifest["artifacts"])
        for relative in paths:
            source = baseline.ROOT / relative
            target = destination / relative
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(source, target)
        return destination


if __name__ == "__main__":
    unittest.main()
