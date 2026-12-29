from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/internal"))

from gates_selftest import (
    BreakageKind,
    CompatibilityGate,
    CommandRunner,
    GateResult,
    GitWorktree,
    InjectedBreakage,
)
import generate_contract_bundle


class GateSelfTestTests(unittest.TestCase):
    def test_command_runner_uses_a_distinct_cargo_cache_per_worktree(self) -> None:
        # Arrange
        runner = CommandRunner(ROOT)
        first = ROOT / "target/gates-selftest-worktree-a"
        second = ROOT / "target/gates-selftest-worktree-b"

        # Act
        first_target = runner.target_directory(first)
        second_target = runner.target_directory(second)

        # Assert
        self.assertNotEqual(first_target, second_target)
        self.assertIn("gates-selftest", first_target.parts)

    def test_semver_gate_skips_only_before_the_first_publication(self) -> None:
        # Arrange
        outputs = {}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            internal = root / "scripts/internal"
            internal.mkdir(parents=True)
            shutil.copy(ROOT / "scripts/internal/check_semver.sh", internal)
            tools = root / "tools"
            tools.mkdir()
            tool = tools / "cargo-semver-checks"
            tool.write_text("#!/bin/sh\necho cargo-semver-checks 0.0.0\n", encoding="utf-8")
            tool.chmod(0o755)
            environment = {**os.environ, "PATH": f"{tools}{os.pathsep}{os.environ['PATH']}"}

            # Act
            for reference in ("baseline/v0.1.0", "v0.1.0"):
                (internal / "compatibility_baseline.py").write_text(f"print({reference!r})\n", encoding="utf-8")
                result = subprocess.run(
                    ["sh", str(internal / "check_semver.sh")],
                    env=environment,
                    check=False,
                    capture_output=True,
                    text=True,
                )
                outputs[reference] = (result.returncode, result.stdout + result.stderr)

        # Assert
        self.assertEqual(outputs["baseline/v0.1.0"][0], 0)
        self.assertIn("SKIP SemVer comparison:", outputs["baseline/v0.1.0"][1])
        self.assertIn("API snapshots remain enforced", outputs["baseline/v0.1.0"][1])
        self.assertEqual(outputs["v0.1.0"][0], 1)
        self.assertNotIn("SKIP", outputs["v0.1.0"][1])

    def test_contract_breakages_mutate_their_canonical_sources(self) -> None:
        # Arrange
        cases = (
            (BreakageKind.ERROR_RECLASSIFICATION, "contracts/1.0.0/errors.json"),
            (BreakageKind.ABI_PRIMITIVE_CHANGE, "contracts/1.0.0/sdk-abi.json"),
            (BreakageKind.OPERATION_CHANGE, "contracts/1.0.0/operations.json"),
            (BreakageKind.LIMIT_CHANGE, "contracts/1.0.0/limits.json"),
            (
                BreakageKind.JSON_SCHEMA_BREAKING_CHANGE,
                "contracts/1.0.0/schemas/host-options.schema.json",
            ),
            (
                BreakageKind.TRANSPORT_PROTO_FIELD_TYPE_CHANGE,
                "transport/proto/flektor_control_v1.proto",
            ),
            (
                BreakageKind.PLUGIN_HOST_PROTO_FIELD_TYPE_CHANGE,
                "hosting/proto/plugin/flektor_plugin_v1.proto",
            ),
        )

        for kind, relative_path in cases:
            with self.subTest(kind=kind.value):
                with tempfile.TemporaryDirectory(prefix="flektor-gate-injection-") as temporary_root:
                    repository = Path(temporary_root)
                    source = repository / relative_path
                    source.parent.mkdir(parents=True)
                    source.write_text(
                        (ROOT / relative_path).read_text(encoding="utf-8"),
                        encoding="utf-8",
                    )
                    before = source.read_text(encoding="utf-8")

                    # Act
                    kind.apply(repository)

                    # Assert
                    self.assertNotEqual(source.read_text(encoding="utf-8"), before)
                    if kind is BreakageKind.OPERATION_CHANGE:
                        operation = json.loads(source.read_text(encoding="utf-8"))["operations"][0]
                        self.assertEqual(
                            operation["digest"],
                            generate_contract_bundle.digest(
                                {
                                    key: operation[key]
                                    for key in generate_contract_bundle.OPERATION_DESCRIPTOR_KEYS
                                }
                            ),
                        )

    def test_gate_accepts_an_unchanged_surface(self) -> None:
        # Arrange
        result = GateResult(0, "")

        # Act
        problem = result.verify(False, CompatibilityGate.SEMVER.diagnostic())

        # Assert
        self.assertIsNone(problem)

    def test_sdk_api_gate_fails_when_a_public_method_is_removed(self) -> None:
        # Arrange
        result = GateResult(1, "Public API changed for flektor-sdk (default).")
        breakage = InjectedBreakage(
            "public method removal",
            BreakageKind.REMOVE_PUBLIC_METHOD,
            CompatibilityGate.SDK_PUBLIC_API,
            True,
        )

        # Act
        problem = breakage.verify(result)

        # Assert
        self.assertIsNone(problem)

    def test_sdk_api_injection_removes_the_current_sdk_method(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory(prefix="flektor-sdk-api-") as temporary_root:
            repository = Path(temporary_root)
            relative = Path("sdk/rust/src/authoring/workflow.rs")
            source = repository / relative
            source.parent.mkdir(parents=True)
            source.write_text((ROOT / relative).read_text(encoding="utf-8"), encoding="utf-8")

            # Act
            BreakageKind.REMOVE_PUBLIC_METHOD.apply(repository)
            mutated = source.read_text(encoding="utf-8")

            # Assert
            self.assertNotIn("    pub fn yaml(&self) -> String {", mutated)
            self.assertIn("    pub fn json(&self) -> Value {", mutated)

    def test_proto_gate_fails_when_a_field_number_is_reused(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory(prefix="flektor-proto-reuse-") as temporary_root:
            repository = Path(temporary_root)
            proto = repository / "contracts/1.0.0/proto/flektor_engine_v1.proto"
            proto.parent.mkdir(parents=True)
            proto.write_text("message InvokeRequest {\n  string operation = 1;\n}\n", encoding="utf-8")

            # Act
            BreakageKind.FIELD_NUMBER_REUSE.apply(repository)

            # Assert
            self.assertIn("string operation_name = 1;", proto.read_text(encoding="utf-8"))

    def test_proto_gate_fails_when_a_field_type_changes(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory(prefix="flektor-proto-type-") as temporary_root:
            repository = Path(temporary_root)
            proto = repository / "contracts/1.0.0/proto/flektor_engine_v1.proto"
            proto.parent.mkdir(parents=True)
            proto.write_text("message InvokeRequest {\n  string operation = 1;\n}\n", encoding="utf-8")

            # Act
            BreakageKind.FIELD_TYPE_CHANGE.apply(repository)

            # Assert
            self.assertIn("int32 operation = 1;", proto.read_text(encoding="utf-8"))

    def test_proto_gate_passes_on_an_additive_field(self) -> None:
        # Arrange
        result = GateResult(0, "")
        breakage = InjectedBreakage(
            "additive protobuf field",
            BreakageKind.ADDITIVE_PROTO_FIELD,
            CompatibilityGate.PROTOBUF,
            False,
        )
        with tempfile.TemporaryDirectory(prefix="flektor-proto-additive-") as temporary_root:
            repository = Path(temporary_root)
            proto = repository / "contracts/1.0.0/proto/flektor_engine_v1.proto"
            proto.parent.mkdir(parents=True)
            proto.write_text("message HealthRequest {}\n", encoding="utf-8")

            # Act
            breakage.apply(repository)
            problem = breakage.verify(result)

            # Assert
            self.assertIsNone(problem)
            self.assertIn("compatibility_probe = 1;", proto.read_text(encoding="utf-8"))

    def test_contract_gate_fails_when_a_contract_constant_changes(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory(prefix="flektor-contract-constant-") as temporary_root:
            repository = Path(temporary_root)
            contract = repository / "contracts/1.0.0/contract.json"
            contract.parent.mkdir(parents=True)
            contract.write_text(
                '{\n  "schemaVersion": 1,\n  "contractVersion": "1.0.0",\n'
                '  "components": {"nested": {"contractVersion": "1.0.0"}}\n}\n',
                encoding="utf-8",
            )
            breakage = InjectedBreakage(
                "contract version change",
                BreakageKind.CONTRACT_VERSION_CHANGE,
                CompatibilityGate.CONTRACT,
                True,
            )
            result = GateResult(1, "error: contract bundle contractVersion must be 1.0.0")

            # Act
            breakage.apply(repository)
            problem = breakage.verify(result)

            # Assert
            self.assertIsNone(problem)
            content = contract.read_text(encoding="utf-8")
            self.assertIn('"contractVersion": "1.0.1"', content)
            self.assertIn('"contractVersion": "1.0.0"', content)

    def test_public_api_gate_fails_when_the_plugin_sdk_or_host_api_surface_changes(self) -> None:
        # Arrange
        cases = (
            (
                BreakageKind.PLUGIN_SDK_API_CHANGE,
                CompatibilityGate.PLUGIN_PUBLIC_API,
                "plugins/api/src/api/mod.rs",
                "pub use types::{JsonMap, JsonObject, sha256_hex, sha256_json};\n",
                "pub use types::{JsonObject, sha256_hex, sha256_json};\n",
                "flektor-plugin-sdk",
            ),
            (
                BreakageKind.SDK_CONTRACTS_API_CHANGE,
                CompatibilityGate.SDK_PUBLIC_API,
                "sdk/rust/src/lib.rs",
                "    FeatureDecisionSnapshot, FeatureDecisionType, ResolvedFeatureDecision, SemanticDecisionCatalog,\n",
                "    FeatureDecisionSnapshot, ResolvedFeatureDecision, SemanticDecisionCatalog,\n",
                "flektor-sdk",
            ),
        )
        for kind, gate, relative_path, original, expected, package in cases:
            with self.subTest(kind=kind.value):
                with tempfile.TemporaryDirectory(prefix="flektor-public-api-") as temporary_root:
                    repository = Path(temporary_root)
                    source = repository / relative_path
                    source.parent.mkdir(parents=True)
                    source.write_text(original, encoding="utf-8")
                    breakage = InjectedBreakage(kind.value, kind, gate, True)
                    result = GateResult(1, f"Public API changed for {package} (default).")

                    # Act
                    breakage.apply(repository)
                    problem = breakage.verify(result)

                    # Assert
                    self.assertIsNone(problem)
                    self.assertEqual(source.read_text(encoding="utf-8"), expected)
                    self.assertEqual(gate.command(repository)[-2:], ["--package", package])

    def test_public_api_gate_reports_an_unchanged_surface_after_injection(self) -> None:
        # Arrange
        breakage = InjectedBreakage(
            "plugin SDK public item removal",
            BreakageKind.PLUGIN_SDK_API_CHANGE,
            CompatibilityGate.PLUGIN_PUBLIC_API,
            True,
        )

        # Act
        problem = breakage.verify(GateResult(0, "Public API snapshots match."))

        # Assert
        self.assertEqual("the gate passed after a breaking change was injected", problem)

    def test_public_api_gate_rejects_failure_for_a_different_package(self) -> None:
        # Arrange
        breakage = InjectedBreakage(
            "SDK contracts public item removal",
            BreakageKind.SDK_CONTRACTS_API_CHANGE,
            CompatibilityGate.SDK_PUBLIC_API,
            True,
        )

        # Act
        problem = breakage.verify(GateResult(1, "Public API changed for flektor-plugin-sdk (default)."))

        # Assert
        self.assertIn("flektor-sdk", problem or "")

    def test_selftest_restores_the_worktree_after_each_injection(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory(prefix="flektor-worktree-source-") as temporary_root:
            temporary_path = Path(temporary_root)
            repository = temporary_path / "repository"
            repository.mkdir()
            self._initialize_repository(repository)
            tracked = repository / "tracked.txt"
            tracked.write_text("working tree change\n", encoding="utf-8")
            untracked = repository / "new.txt"
            untracked.write_text("untracked source\n", encoding="utf-8")
            destinations = [temporary_path / "injection-0", temporary_path / "injection-1"]

            # Act
            cleanup_states = []
            copied_content = []
            for destination in destinations:
                with GitWorktree(repository, destination) as worktree:
                    copied_content.append(
                        (
                            (worktree / "tracked.txt").read_text(encoding="utf-8"),
                            (worktree / "new.txt").read_text(encoding="utf-8"),
                        )
                    )
                cleanup_states.append(not destination.exists())
            worktree_listing = self._run_git(repository, "worktree", "list", "--porcelain")

            # Assert
            self.assertEqual(
                copied_content,
                [("working tree change\n", "untracked source\n")] * len(destinations),
            )
            self.assertTrue(all(cleanup_states))
            self.assertEqual(worktree_listing.count("worktree "), 1)

    @staticmethod
    def _initialize_repository(repository: Path) -> str:
        (repository / "api").mkdir(parents=True, exist_ok=True)
        (repository / "api/semver-baseline.txt").write_text("a" * 40 + "\n", encoding="utf-8")
        (repository / "tracked.txt").write_text("committed content\n", encoding="utf-8")
        commands = (
            ("init", "-q"),
            ("config", "user.name", "Flektor Test"),
            ("config", "user.email", "flektor-test@example.invalid"),
            ("add", "api/semver-baseline.txt", "tracked.txt"),
            ("commit", "-q", "-m", "baseline"),
        )
        for command in commands:
            subprocess_result = subprocess.run(
                ["git", *command], cwd=repository, capture_output=True, text=True, check=False
            )
            if subprocess_result.returncode != 0:
                raise RuntimeError(subprocess_result.stderr)
        return GateSelfTestTests._run_git(repository, "rev-parse", "HEAD").strip()

    @staticmethod
    def _run_git(repository: Path, *arguments: str) -> str:
        result = subprocess.run(
            ["git", *arguments], cwd=repository, capture_output=True, text=True, check=True
        )
        return result.stdout


if __name__ == "__main__":
    unittest.main()
