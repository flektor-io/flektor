from __future__ import annotations

import json
import subprocess
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import compatibility_baseline as baseline


class CompatibilityBaselineTests(unittest.TestCase):
    def write_repository(self, manifest: dict, reference: str) -> Path:
        temporary_root = tempfile.TemporaryDirectory(prefix="flektor-baseline-")
        self.addCleanup(temporary_root.cleanup)
        root = Path(temporary_root.name)
        (root / "api").mkdir()
        (root / baseline.MANIFEST_PATH).write_text(
            json.dumps(manifest), encoding="utf-8"
        )
        (root / baseline.REFERENCE_PATH).write_text(reference + "\n", encoding="utf-8")
        return root

    @staticmethod
    def initial_manifest() -> dict:
        return {
            "schemaVersion": 2,
            "initialRelease": "0.1.0",
            "initialBaseline": baseline.INITIAL_BASELINE,
            "initialProtocolBaseline": baseline.INITIAL_PROTOCOL_BASELINE,
            "releaseTag": "v0.1.0",
            "phase": "pre-publication",
            "baseline": {"kind": "commit", "ref": baseline.INITIAL_BASELINE},
            "protocolBaseline": {
                "kind": "commit",
                "ref": baseline.INITIAL_PROTOCOL_BASELINE,
            },
            "afterPublication": {"kind": "tag", "ref": "v0.1.0"},
        }

    def test_shared_initial_commit_is_the_prepublication_baseline(self) -> None:
        root = self.write_repository(self.initial_manifest(), baseline.INITIAL_BASELINE)
        success = subprocess.CompletedProcess([], 0, "", "")

        with patch.object(baseline, "_git", return_value=success):
            actual = baseline.validate_baseline(root, for_release_tag="v0.1.0")

        self.assertEqual(actual, baseline.INITIAL_BASELINE)

    def test_missing_checkpoint_never_updates_refs_or_accepts_head(self) -> None:
        missing = subprocess.CompletedProcess([], 1, "", "")
        with patch.object(baseline, "_git", return_value=missing) as git:
            with self.assertRaisesRegex(baseline.CompatibilityBaselineError, "unavailable"):
                baseline._require_commit(Path("."), baseline.INITIAL_BASELINE)
        self.assertEqual(git.call_count, 1)

    def test_initial_checkpoint_does_not_need_to_be_in_history(self) -> None:
        root = self.write_repository(self.initial_manifest(), baseline.INITIAL_BASELINE)
        found = subprocess.CompletedProcess([], 0, "", "")
        for surface in baseline.SURFACES:
            with self.subTest(surface=surface), patch.object(
                baseline, "_git", return_value=found
            ) as git:
                actual = baseline.validate_baseline(root, surface=surface)
            self.assertEqual(actual, baseline.INITIAL_BASELINE)
            self.assertNotIn("merge-base", [call.args[1] for call in git.call_args_list])

    def test_protocol_ref_cannot_drift_from_reviewed_initial_commit(self) -> None:
        manifest = self.initial_manifest()
        manifest["protocolBaseline"]["ref"] = "a" * 40
        root = self.write_repository(manifest, baseline.INITIAL_BASELINE)
        with patch.object(baseline, "_require_commit"), self.assertRaisesRegex(
            baseline.CompatibilityBaselineError, "protobuf"
        ):
            baseline.validate_baseline(root)

    def test_prepublication_baseline_must_be_the_reviewed_initial_sha(self) -> None:
        manifest = self.initial_manifest()
        manifest["baseline"]["ref"] = "f" * 40
        root = self.write_repository(manifest, "f" * 40)
        success = subprocess.CompletedProcess([], 0, "", "")

        with patch.object(baseline, "_git", return_value=success):
            with self.assertRaisesRegex(baseline.CompatibilityBaselineError, "reviewed initial commit"):
                baseline.validate_baseline(root)

    def test_manifest_and_compatibility_reference_must_match(self) -> None:
        root = self.write_repository(self.initial_manifest(), "e" * 40)
        success = subprocess.CompletedProcess([], 0, "", "")

        with patch.object(baseline, "_git", return_value=success):
            with self.assertRaisesRegex(baseline.CompatibilityBaselineError, "differs"):
                baseline.validate_baseline(root)

    def test_postpublication_state_accepts_only_a_resolvable_release_tag(self) -> None:
        manifest = self.initial_manifest()
        manifest["phase"] = "published"
        manifest["baseline"] = {"kind": "tag", "ref": "v0.1.0"}
        manifest["protocolBaseline"] = {"kind": "tag", "ref": "v0.1.0"}
        manifest["afterPublication"] = None
        root = self.write_repository(manifest, "v0.1.0")
        success = subprocess.CompletedProcess([], 0, "", "")

        with patch.object(baseline, "_git", return_value=success):
            actual = baseline.validate_baseline(root)

        self.assertEqual(actual, "v0.1.0")

    def test_preparation_requires_a_resolvable_older_tag_for_later_releases(self) -> None:
        manifest = self.initial_manifest()
        manifest["releaseTag"] = "v0.1.1"
        manifest["baseline"] = {"kind": "tag", "ref": "v0.1.0"}
        manifest["afterPublication"] = {"kind": "tag", "ref": "v0.1.1"}
        root = self.write_repository(manifest, "v0.1.0")
        unavailable = subprocess.CompletedProcess([], 1, "", "missing tag")

        with patch.object(baseline, "_git", return_value=unavailable):
            with self.assertRaisesRegex(baseline.CompatibilityBaselineError, "tag is unavailable"):
                baseline.validate_baseline(root)

    def test_preparation_rejects_a_resolvable_tag_outside_checkout_history(self) -> None:
        manifest = self.initial_manifest()
        manifest["releaseTag"] = "v0.1.1"
        manifest["baseline"] = {"kind": "tag", "ref": "v0.1.0"}
        manifest["afterPublication"] = {"kind": "tag", "ref": "v0.1.1"}
        root = self.write_repository(manifest, "v0.1.0")
        resolved = subprocess.CompletedProcess([], 0, "commit\n", "")
        not_ancestor = subprocess.CompletedProcess([], 1, "", "not reachable")

        with patch.object(baseline, "_git", side_effect=[resolved, not_ancestor]):
            with self.assertRaisesRegex(
                baseline.CompatibilityBaselineError, "not an ancestor"
            ):
                baseline.validate_baseline(root)

    def test_release_tag_must_match_prepublication_metadata(self) -> None:
        root = self.write_repository(self.initial_manifest(), baseline.INITIAL_BASELINE)
        success = subprocess.CompletedProcess([], 0, "", "")

        with patch.object(baseline, "_git", return_value=success):
            with self.assertRaisesRegex(baseline.CompatibilityBaselineError, "does not match"):
                baseline.validate_baseline(root, for_release_tag="v0.1.1")

    def test_repository_uses_the_shared_initial_commit(self) -> None:
        actual = baseline.validate_baseline()

        self.assertEqual(actual, baseline.INITIAL_BASELINE)

    def test_protocol_surface_uses_its_reviewed_checkpoint(self) -> None:
        root = self.write_repository(self.initial_manifest(), baseline.INITIAL_BASELINE)
        success = subprocess.CompletedProcess([], 0, "", "")

        with patch.object(baseline, "_git", return_value=success):
            actual = baseline.validate_baseline(root, surface="protobuf")

        self.assertEqual(actual, baseline.INITIAL_PROTOCOL_BASELINE)

    def test_repository_selects_the_consolidated_checkpoint_for_both_surfaces(self) -> None:
        self.assertEqual(baseline.validate_baseline(), baseline.INITIAL_BASELINE)
        self.assertEqual(
            baseline.validate_baseline(surface="protobuf"),
            baseline.INITIAL_PROTOCOL_BASELINE,
        )

    def test_repository_phase_is_explicitly_prepublication(self) -> None:
        self.assertEqual(baseline.compatibility_phase(), "pre-publication")


if __name__ == "__main__":
    raise SystemExit(unittest.main())
