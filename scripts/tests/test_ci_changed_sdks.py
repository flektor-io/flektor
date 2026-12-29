from __future__ import annotations

import json
import re
import unittest
from pathlib import Path

from ci_affected import AffectedSelection, CargoGraph
from ci_changed_sdks import ChangedPaths, SDK_NAMES, SdkCiMatrix, VERSION_PATTERN

ROOT = Path(__file__).resolve().parents[2]


class ChangedPathsTests(unittest.TestCase):
    def test_typescript_changes_select_the_typescript_lane(self) -> None:
        changed = ChangedPaths(("sdk/typescript/packages/sdk/src/index.ts",))
        self.assertEqual(changed.affected_sdks(), ("typescript",))

    def test_shared_contracts_select_the_stable_sdk_lane(self) -> None:
        changed = ChangedPaths(("contracts/1.0.0/control.proto",))
        self.assertEqual(changed.affected_sdks(), SDK_NAMES)

    def test_native_host_packager_selects_the_stable_sdk_lane(self) -> None:
        changed = ChangedPaths(("scripts/release/package_native_hosts.py",))
        self.assertEqual(changed.affected_sdks(), SDK_NAMES)

    def test_documentation_changes_select_no_sdk_lane(self) -> None:
        changed = ChangedPaths(("docs/new-process.md", "scripts/README.md"))
        self.assertEqual(changed.affected_sdks(), ())


class SdkCiMatrixTests(unittest.TestCase):
    def setUp(self) -> None:
        self.matrix = SdkCiMatrix.read(ROOT / "sdk/metadata/ci/ci-matrix.json")
        self.graph = CargoGraph.from_workspace()

    def test_minimum_versions_match_typescript_manifests(self) -> None:
        workspace = json.loads((ROOT / "sdk/typescript/package.json").read_text(encoding="utf-8"))
        sdk = json.loads((ROOT / "sdk/typescript/packages/sdk/package.json").read_text(encoding="utf-8"))
        minimum = self.matrix.values["typescript"]["minimum"]
        self.assertEqual(minimum["node"], workspace["engines"]["node"].removeprefix(">="))
        self.assertEqual(minimum["node"], sdk["engines"]["node"].removeprefix(">="))
        self.assertEqual(
            self.matrix.values["typescript"]["current"]["bun"],
            workspace["packageManager"].removeprefix("bun@"),
        )

    def test_current_versions_are_numeric_and_explicit(self) -> None:
        versions = self.matrix.values["typescript"]["current"].values()
        self.assertTrue(all(VERSION_PATTERN.fullmatch(str(version)) for version in versions))

    def test_contract_change_selects_rust_and_typescript_consumers(self) -> None:
        path = "contracts/1.0.0/proto/flektor_engine_v1.proto"
        changed = ChangedPaths((path,))
        selection = AffectedSelection.from_paths((path,), self.graph)
        outputs = self.matrix.action_outputs(changed, selection, force_full=True)
        self.assertTrue(outputs["full_suite"])
        self.assertEqual(
            tuple((smoke["sdk"], smoke.get("node")) for smoke in outputs["consumer_smokes"]["include"]),
            (
                ("rust", None),
                *(
                    ("typescript", self.matrix.values["typescript"][version]["node"])
                    for version in ("minimum", "current")
                ),
            ),
        )
        self.assertEqual(
            tuple(smoke["target"] for smoke in outputs["musl_smokes"]["include"]),
            ("x86_64-unknown-linux-musl", "aarch64-unknown-linux-musl"),
        )

    def test_a_pull_request_leaves_alpine_and_older_versions_to_the_nightly_run(self) -> None:
        # Arrange
        paths = ("scripts/release/build_native_host_alpine.sh",)
        changed = ChangedPaths(paths)
        selection = AffectedSelection.from_paths(paths, self.graph)

        for force_full, versions, alpine in (
            (False, ["current"], False),
            (True, ["minimum", "current"], True),
        ):
            with self.subTest(force_full=force_full):
                # Act
                outputs = self.matrix.action_outputs(changed, selection, force_full)

                # Assert
                jobs = outputs["matrices"]["typescript"]["include"]
                smokes = [
                    smoke for smoke in outputs["consumer_smokes"]["include"]
                    if smoke["sdk"] == "typescript"
                ]
                self.assertEqual([job["version"] for job in jobs], versions)
                self.assertEqual([smoke["node"] for smoke in smokes], [job["node"] for job in jobs])
                self.assertEqual(bool(outputs["musl_smokes"]["include"]), alpine)

    def test_a_version_matrix_change_runs_every_version(self) -> None:
        # Arrange
        paths = ("sdk/metadata/ci/ci-matrix.json",)

        # Act
        outputs = self.matrix.action_outputs(
            ChangedPaths(paths), AffectedSelection.from_paths(paths, self.graph)
        )

        # Assert
        jobs = outputs["matrices"]["typescript"]["include"]
        self.assertEqual([job["version"] for job in jobs], ["minimum", "current"])

    def test_policy_change_skips_sdk_jobs(self) -> None:
        paths = ("scripts/internal/check_dco.py",)
        outputs = self.matrix.action_outputs(
            ChangedPaths(paths), AffectedSelection.from_paths(paths, self.graph)
        )
        self.assertEqual(outputs["sdks"], [])
        self.assertFalse(outputs["quickstarts"])

    def test_documentation_change_skips_sdk_and_quickstart_jobs(self) -> None:
        paths = ("docs/features/README.md",)
        outputs = self.matrix.action_outputs(
            ChangedPaths(paths), AffectedSelection.from_paths(paths, self.graph)
        )
        self.assertTrue(outputs["docs_only"])
        self.assertEqual(outputs["sdks"], [])
        self.assertFalse(outputs["quickstarts"])
        self.assertEqual(outputs["musl_smokes"]["include"], [])


if __name__ == "__main__":
    unittest.main()
