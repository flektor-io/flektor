import copy
import json
import subprocess
import tempfile
import unittest
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))
from types import SimpleNamespace

import conformance


ROOT = Path(__file__).resolve().parents[2]
MANIFEST = ROOT / conformance.MANIFEST_NAME


class ConformanceTests(unittest.TestCase):
    def test_manifest_rejects_missing_fixture(self):
        manifest = conformance.load_manifest(MANIFEST)
        manifest["requiredFixtures"] = ["contracts/1.0.0/fixtures/missing.json"]

        with self.assertRaisesRegex(conformance.ConformanceError, "referenced fixture is missing"):
            conformance.validate_manifest(manifest, ROOT)

    def test_manifest_rejects_unknown_scenario(self):
        manifest = conformance.load_manifest(MANIFEST)
        lane = next(lane for lane in manifest["lanes"] if lane["name"] == "playground-scenarios")
        lane["scenarioIds"].append("scn-9999-unknown")

        with self.assertRaisesRegex(conformance.ConformanceError, "unknown scenario ids"):
            conformance.validate_manifest(manifest, ROOT)

    def test_lane_selection_is_exact(self):
        manifest = conformance.load_manifest(MANIFEST)

        selected = conformance.select_lanes(manifest, ["wasm-runtime", "rust-fixtures"])

        self.assertEqual([lane["name"] for lane in selected], ["rust-fixtures", "wasm-runtime"])

    def test_failed_fixture_is_attributed_to_lane_and_file(self):
        manifest = conformance.load_manifest(MANIFEST)
        metadata = conformance.validate_manifest(manifest, ROOT)
        lane = manifest["lanes"][1]

        def fake_runner(command, **kwargs):
            return SimpleNamespace(
                returncode=1,
                stdout="Authoring fixture mismatch for authoring-structural.json",
                stderr="",
            )

        with tempfile.TemporaryDirectory(dir=ROOT / "target") as directory:
            temporary_root = Path(directory)
            temporary_lane = copy.deepcopy(lane)
            temporary_lane["artifact"] = "target/conformance/test-typescript-fixtures.json"
            result = conformance.execute_lane(
                ROOT,
                temporary_lane,
                sorted(metadata["fixtures"]),
                metadata["scenarios"],
                manifest["scenarioSource"],
                runner=fake_runner,
            )

        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["attribution"][0]["fixture"], "contracts/1.0.0/fixtures/authoring-structural.json")
        self.assertEqual(result["attribution"][0]["source"], "contracts/1.0.0/fixtures/authoring-structural.json")

    def test_timed_out_lane_decodes_partial_byte_output(self):
        manifest = conformance.load_manifest(MANIFEST)
        metadata = conformance.validate_manifest(manifest, ROOT)
        lane = copy.deepcopy(manifest["lanes"][0])
        lane["artifact"] = "target/conformance/test-timeout.json"

        def timed_out_runner(command, **kwargs):
            raise subprocess.TimeoutExpired(
                command,
                kwargs["timeout"],
                output=b"partial stdout",
                stderr=b"partial stderr",
            )

        with tempfile.TemporaryDirectory(dir=ROOT / "target"):
            result = conformance.execute_lane(
                ROOT,
                lane,
                sorted(metadata["fixtures"]),
                metadata["scenarios"],
                manifest["scenarioSource"],
                runner=timed_out_runner,
            )

        self.assertEqual(result["status"], "failed")
        self.assertIn("partial stdout", result["output"])
        self.assertIn("partial stderr", result["output"])
        self.assertIn("lane timed out after", result["output"])

    def test_missing_lane_toolchain_fails_with_a_descriptive_error(self):
        # Arrange
        manifest = conformance.load_manifest(MANIFEST)
        metadata = conformance.validate_manifest(manifest, ROOT)
        lane = copy.deepcopy(manifest["lanes"][0])
        lane["artifact"] = "target/conformance/test-missing-toolchain.json"

        def missing_toolchain(command, **kwargs):
            raise FileNotFoundError(command[0])

        # Act
        result = conformance.execute_lane(
            ROOT,
            lane,
            sorted(metadata["fixtures"]),
            metadata["scenarios"],
            manifest["scenarioSource"],
            runner=missing_toolchain,
        )

        # Assert
        self.assertEqual(result["status"], "failed")
        self.assertIn("lane command could not start (cargo)", result["output"])

    def test_manifest_runs_typescript_code_worker_against_local_host(self):
        # Arrange
        manifest = conformance.load_manifest(MANIFEST)
        conformance.validate_manifest(manifest, ROOT)

        # Act
        lane = next(lane for lane in manifest["lanes"] if lane["name"] == "typescript-code-worker-e2e")

        # Assert
        self.assertEqual(
            lane["command"],
            ["bun", "run", "--cwd", "sdk/typescript", "test:conformance:code-worker"],
        )
        package_manifest = json.loads((ROOT / "sdk/typescript/package.json").read_text(encoding="utf-8"))
        self.assertIn(
            "bun --preload ./scripts/test-engine-preload.ts",
            package_manifest["scripts"]["test:conformance:code-worker"],
        )
        self.assertEqual(lane["timeoutSeconds"], 600)
        self.assertIn("contracts/1.0.0/fixtures/worker-protocol.json", lane["fixtures"])
        self.assertIn("extensions/code/contracts/fixtures/code-worker.json", lane["fixtures"])
        self.assertIn("extensions/code/contracts/fixtures/workflow-call.json", lane["fixtures"])

    def test_manifest_preloads_rust_engine_utilities_for_typescript_facade_cases(self):
        manifest = conformance.load_manifest(MANIFEST)
        conformance.validate_manifest(manifest, ROOT)

        lane = next(lane for lane in manifest["lanes"] if lane["name"] == "facade-typescript")

        self.assertEqual(
            lane["command"],
            [
                "bun",
                "test",
                "--preload",
                "./sdk/typescript/scripts/test-engine-preload.ts",
                "sdk/typescript/packages/sdk/src/__tests__/facade-corpus.test.ts",
            ],
        )

    def test_manifest_enables_sdk_test_support_for_rust_fixture_lanes(self):
        # Arrange
        manifest = conformance.load_manifest(MANIFEST)
        conformance.validate_manifest(manifest, ROOT)

        # Act
        code_lane = next(lane for lane in manifest["lanes"] if lane["name"] == "rust-code-workflow-call-fixture")
        worker_lane = next(lane for lane in manifest["lanes"] if lane["name"] == "rust-worker-protocol-fixture")

        # Assert
        self.assertEqual(code_lane["command"][code_lane["command"].index("--features") + 1], "code,testing")
        self.assertEqual(worker_lane["command"][worker_lane["command"].index("--features") + 1], "protocol,testing")

    def test_manifest_runs_http_provider_from_its_own_manifest(self):
        # Arrange
        manifest = conformance.load_manifest(MANIFEST)
        conformance.validate_manifest(manifest, ROOT)

        # Act
        lane = next(lane for lane in manifest["lanes"] if lane["name"] == "capability-provider-http")

        # Assert
        self.assertEqual(
            lane["command"],
            ["cargo", "test", "--manifest-path", "connectors/http/provider/Cargo.toml", "--all-features", "--locked"],
        )

    def test_manifest_runs_playground_from_its_own_manifest(self):
        # Arrange
        manifest = conformance.load_manifest(MANIFEST)
        conformance.validate_manifest(manifest, ROOT)

        # Act
        lane = next(lane for lane in manifest["lanes"] if lane["name"] == "playground-scenarios")

        # Assert
        self.assertEqual(
            lane["command"],
            ["cargo", "test", "--manifest-path", "apps/playground/Cargo.toml", "--all-targets", "--all-features", "--locked"],
        )
        self.assertEqual(lane["timeoutSeconds"], 900)

    def test_code_workflow_interoperability_fixture_lists_required_routes_and_sdks(self):
        # Arrange
        fixture_path = ROOT / "extensions/code/contracts/fixtures/workflow-call.json"

        # Act
        fixture = json.loads(fixture_path.read_text(encoding="utf-8"))

        # Assert
        self.assertEqual(fixture["languages"], ["rust", "typescript"])
        self.assertEqual(
            fixture["routes"],
            [
                {"caller": "graph", "destination": "graph"},
                {"caller": "code", "destination": "code"},
                {"caller": "graph", "destination": "code"},
                {"caller": "code", "destination": "graph"},
                {"caller": "graph-defer", "destination": "code"},
            ],
        )

    def test_json_result_contains_only_selected_lanes(self):
        # Arrange
        manifest = conformance.load_manifest(MANIFEST)

        # Act
        lane = next(lane for lane in manifest["lanes"] if lane["name"] == "playground-scenarios")

        # Assert
        self.assertEqual(manifest["schemaVersion"], 1)
        self.assertEqual(len(manifest["lanes"]), 21)
        self.assertEqual(len(lane["scenarioIds"]), 82)


if __name__ == "__main__":
    unittest.main()
