#!/usr/bin/env python3

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
from dataclasses import dataclass
from enum import Enum
from pathlib import Path
from typing import Callable

from compatibility_baseline import CompatibilityBaselineError, validate_baseline
import generate_contract_bundle


ROOT = Path(__file__).resolve().parents[2]


@dataclass(frozen=True)
class GateResult:
    return_code: int
    output: str

    def verify(self, expected_failure: bool, diagnostic: str) -> str | None:
        if expected_failure:
            if self.return_code == 0:
                return "the gate passed after a breaking change was injected"
            if diagnostic.casefold() not in self.output.casefold():
                return f"the gate failed without its expected diagnostic: {diagnostic}"
            return None
        if self.return_code != 0:
            return "the gate rejected a compatible or unchanged schema"
        return None


class CompatibilityGate(Enum):
    SEMVER = "semver"
    PROTOBUF = "protobuf"
    CONTRACT = "contract"
    PLUGIN_PUBLIC_API = "plugin-public-api"
    SDK_PUBLIC_API = "sdk-public-api"

    def command(self, repository_root: Path) -> list[str]:
        if self is CompatibilityGate.SEMVER:
            return [str(repository_root / "scripts/internal/check_semver.sh")]
        if self in (CompatibilityGate.PLUGIN_PUBLIC_API, CompatibilityGate.SDK_PUBLIC_API):
            package = (
                "flektor-plugin-sdk"
                if self is CompatibilityGate.PLUGIN_PUBLIC_API
                else "flektor-sdk"
            )
            return [str(repository_root / "scripts/internal/check_api.sh"), "--package", package]
        if self is CompatibilityGate.PROTOBUF:
            return [str(repository_root / "scripts/internal/check_proto_breaking.sh")]
        return [
            sys.executable,
            str(repository_root / "scripts/internal/generate_contract_bundle.py"),
            "--check",
        ]

    def diagnostic(self) -> str:
        if self is CompatibilityGate.SEMVER:
            return "semver incompatibilities were detected"
        if self is CompatibilityGate.PROTOBUF:
            return "protobuf compatibility check failed"
        if self is CompatibilityGate.PLUGIN_PUBLIC_API:
            return "Public API changed for flektor-plugin-sdk"
        if self is CompatibilityGate.SDK_PUBLIC_API:
            return "Public API changed for flektor-sdk"
        return "contract bundle contractVersion must be 1.0.0"

    def run(self, repository_root: Path, runner: CommandRunner) -> GateResult:
        return runner.run(self.command(repository_root), repository_root)


class BreakageKind(Enum):
    FIELD_NUMBER_REUSE = "field number reuse"
    FIELD_TYPE_CHANGE = "field type change"
    ADDITIVE_PROTO_FIELD = "additive protobuf field"
    REMOVE_PUBLIC_METHOD = "public method removal"
    CONTRACT_VERSION_CHANGE = "contract version change"
    ERROR_RECLASSIFICATION = "error-code classification change"
    ABI_PRIMITIVE_CHANGE = "ABI primitive type change"
    OPERATION_CHANGE = "operation contract change"
    LIMIT_CHANGE = "contract limit change"
    JSON_SCHEMA_BREAKING_CHANGE = "JSON Schema required-property change"
    TRANSPORT_PROTO_FIELD_TYPE_CHANGE = "transport protobuf field type change"
    PLUGIN_HOST_PROTO_FIELD_TYPE_CHANGE = "plugin-host protobuf field type change"
    PLUGIN_SDK_API_CHANGE = "plugin SDK public item removal"
    SDK_CONTRACTS_API_CHANGE = "SDK contracts public item removal"

    def apply(self, repository_root: Path) -> None:
        if self is BreakageKind.FIELD_NUMBER_REUSE:
            self._replace_once(
                repository_root / "contracts/1.0.0/proto/flektor_engine_v1.proto",
                "message InvokeRequest {\n  string operation = 1;",
                "message InvokeRequest {\n  string operation_name = 1;",
            )
        elif self is BreakageKind.FIELD_TYPE_CHANGE:
            self._replace_once(
                repository_root / "contracts/1.0.0/proto/flektor_engine_v1.proto",
                "message InvokeRequest {\n  string operation = 1;",
                "message InvokeRequest {\n  int32 operation = 1;",
            )
        elif self is BreakageKind.ADDITIVE_PROTO_FIELD:
            self._replace_once(
                repository_root / "contracts/1.0.0/proto/flektor_engine_v1.proto",
                "message HealthRequest {}",
                "message HealthRequest {\n  string compatibility_probe = 1;\n}",
            )
        elif self is BreakageKind.TRANSPORT_PROTO_FIELD_TYPE_CHANGE:
            self._replace_once(
                repository_root / "transport/proto/flektor_control_v1.proto",
                "string organization_id = 1;",
                "bytes organization_id = 1;",
            )
        elif self is BreakageKind.PLUGIN_HOST_PROTO_FIELD_TYPE_CHANGE:
            self._replace_once(
                repository_root / "hosting/proto/plugin/flektor_plugin_v1.proto",
                "string package_id = 4;",
                "bytes package_id = 4;",
            )
        elif self is BreakageKind.REMOVE_PUBLIC_METHOD:
            self._remove_public_method(repository_root / "sdk/rust/src/authoring/workflow.rs")
        elif self is BreakageKind.ERROR_RECLASSIFICATION:
            self._mutate_json(
                repository_root / "contracts/1.0.0/errors.json",
                lambda document: self._change_first_error_category(document),
            )
        elif self is BreakageKind.ABI_PRIMITIVE_CHANGE:
            self._mutate_json(
                repository_root / "contracts/1.0.0/sdk-abi.json",
                lambda document: self._change_first_abi_field_kind(document),
            )
        elif self is BreakageKind.OPERATION_CHANGE:
            self._mutate_json(
                repository_root / "contracts/1.0.0/operations.json",
                lambda document: self._narrow_first_operation(document),
            )
        elif self is BreakageKind.LIMIT_CHANGE:
            self._mutate_json(
                repository_root / "contracts/1.0.0/limits.json",
                lambda document: self._change_first_limit(document),
            )
        elif self is BreakageKind.JSON_SCHEMA_BREAKING_CHANGE:
            self._mutate_json(
                repository_root / "contracts/1.0.0/schemas/host-options.schema.json",
                lambda document: self._add_required_schema_property(document),
            )
        elif self is BreakageKind.PLUGIN_SDK_API_CHANGE:
            self._replace_once(
                repository_root / "plugins/api/src/api/mod.rs",
                "pub use types::{JsonMap, JsonObject, sha256_hex, sha256_json};",
                "pub use types::{JsonObject, sha256_hex, sha256_json};",
            )
        elif self is BreakageKind.SDK_CONTRACTS_API_CHANGE:
            self._replace_once(
                repository_root / "sdk/rust/src/lib.rs",
                "    FeatureDecisionSnapshot, FeatureDecisionType, ResolvedFeatureDecision, SemanticDecisionCatalog,\n",
                "    FeatureDecisionSnapshot, ResolvedFeatureDecision, SemanticDecisionCatalog,\n",
            )
        elif self is BreakageKind.CONTRACT_VERSION_CHANGE:
            self._replace_once(
                repository_root / "contracts/1.0.0/contract.json",
                '  "schemaVersion": 1,\n  "contractVersion": "1.0.0"',
                '  "schemaVersion": 1,\n  "contractVersion": "1.0.1"',
            )
        else:
            raise RuntimeError(f"Unhandled compatibility breakage: {self.value}")

    @staticmethod
    def _mutate_json(path: Path, mutation: Callable[[dict[str, object]], None]) -> None:
        document = json.loads(path.read_text(encoding="utf-8"))
        mutation(document)
        path.write_text(
            json.dumps(document, indent=2, ensure_ascii=False) + "\n",
            encoding="utf-8",
        )

    @staticmethod
    def _change_first_error_category(document: dict[str, object]) -> None:
        errors = document["errors"]
        error = errors[0]
        error["category"] = "internal" if error["category"] != "internal" else "conflict"

    @staticmethod
    def _change_first_abi_field_kind(document: dict[str, object]) -> None:
        field = document["primitives"][0]["fields"][0]
        field["kind"] = "bytes" if field["kind"] != "bytes" else "utf8"

    @staticmethod
    def _narrow_first_operation(document: dict[str, object]) -> None:
        operation = document["operations"][0]
        limits = operation["limits"]
        field = "outputBytes" if "outputBytes" in limits else next(iter(limits))
        limits[field] -= 1
        operation["digest"] = generate_contract_bundle.digest(
            {
                key: operation[key]
                for key in generate_contract_bundle.OPERATION_DESCRIPTOR_KEYS
            }
        )

    @staticmethod
    def _change_first_limit(document: dict[str, object]) -> None:
        document["limits"][0]["value"] += 1

    @staticmethod
    def _add_required_schema_property(document: dict[str, object]) -> None:
        required = document.setdefault("required", [])
        if "compatibilityProbe" in required:
            raise RuntimeError("Schema mutation point is already present")
        required.append("compatibilityProbe")

    @staticmethod
    def _replace_once(path: Path, old: str, new: str) -> None:
        source = path.read_text(encoding="utf-8")
        if source.count(old) != 1:
            raise RuntimeError(f"Expected one mutation point in {path}")
        path.write_text(source.replace(old, new, 1), encoding="utf-8")

    @staticmethod
    def _remove_public_method(path: Path) -> None:
        source = path.read_text(encoding="utf-8")
        signature = "    pub fn yaml(&self) -> String {"
        signature_index = source.find(signature)
        attribute_index = source.rfind("#[expect(", 0, signature_index)
        close_index = source.find("\n    }", signature_index)
        if signature_index < 0 or attribute_index < 0 or close_index < 0:
            raise RuntimeError(f"Expected public Document::yaml method in {path}")
        end_index = close_index + len("\n    }")
        if source[end_index : end_index + 1] == "\n":
            end_index += 1
        path.write_text(source[:attribute_index] + source[end_index:], encoding="utf-8")


@dataclass(frozen=True)
class InjectedBreakage:
    name: str
    kind: BreakageKind
    gate: CompatibilityGate
    expected_failure: bool
    expected_diagnostic: str | None = None

    def apply(self, repository_root: Path) -> None:
        self.kind.apply(repository_root)

    def verify(self, result: GateResult) -> str | None:
        return result.verify(
            self.expected_failure,
            self.expected_diagnostic or self.gate.diagnostic(),
        )


class CommandRunner:
    def __init__(self, cache_root: Path = ROOT) -> None:
        self.cache_root = cache_root.resolve()

    def target_directory(self, repository_root: Path) -> Path:
        identity = hashlib.sha256(
            str(repository_root.resolve()).encode("utf-8")
        ).hexdigest()[:16]
        return self.cache_root / "target" / "gates-selftest" / identity

    def run(self, command: list[str], repository_root: Path) -> GateResult:
        environment = os.environ.copy()
        environment["CARGO_TARGET_DIR"] = str(self.target_directory(repository_root))
        result = subprocess.run(
            command,
            cwd=repository_root,
            env=environment,
            capture_output=True,
            text=True,
            check=False,
        )
        return GateResult(result.returncode, result.stdout + result.stderr)


class GitWorktree:
    def __init__(self, repository_root: Path, destination: Path) -> None:
        self.repository_root = repository_root
        self.destination = destination

    def __enter__(self) -> Path:
        subprocess.run(
            ["git", "worktree", "add", "--detach", str(self.destination), "HEAD"],
            cwd=self.repository_root,
            check=True,
            capture_output=True,
            text=True,
        )
        try:
            self._copy_working_changes()
        except Exception:
            self.close()
            raise
        return self.destination

    def __exit__(self, exception_type: object, exception: object, traceback: object) -> None:
        self.close()

    def close(self) -> None:
        if self.destination.exists():
            subprocess.run(
                ["git", "worktree", "remove", "--force", str(self.destination)],
                cwd=self.repository_root,
                check=True,
                capture_output=True,
                text=True,
            )
        subprocess.run(
            ["git", "worktree", "prune"],
            cwd=self.repository_root,
            check=True,
            capture_output=True,
            text=True,
        )

    def _copy_working_changes(self) -> None:
        patch = subprocess.run(
            ["git", "diff", "--binary", "HEAD"],
            cwd=self.repository_root,
            check=True,
            capture_output=True,
        ).stdout
        if patch:
            subprocess.run(
                ["git", "apply", "--binary", "-"],
                cwd=self.destination,
                input=patch,
                check=True,
                capture_output=True,
            )

        untracked = subprocess.run(
            ["git", "ls-files", "--others", "--exclude-standard"],
            cwd=self.repository_root,
            check=True,
            capture_output=True,
            text=True,
        ).stdout.splitlines()
        for relative_path in untracked:
            source = self.repository_root / relative_path
            destination = self.destination / relative_path
            if source.is_dir():
                shutil.copytree(source, destination, dirs_exist_ok=True)
            else:
                destination.parent.mkdir(parents=True, exist_ok=True)
                shutil.copy2(source, destination)


BREAKAGES = (
    InjectedBreakage(
        "protobuf field number reuse",
        BreakageKind.FIELD_NUMBER_REUSE,
        CompatibilityGate.PROTOBUF,
        True,
    ),
    InjectedBreakage(
        "protobuf field type change",
        BreakageKind.FIELD_TYPE_CHANGE,
        CompatibilityGate.PROTOBUF,
        True,
    ),
    InjectedBreakage(
        "additive protobuf field",
        BreakageKind.ADDITIVE_PROTO_FIELD,
        CompatibilityGate.PROTOBUF,
        False,
    ),
    InjectedBreakage(
        "transport protobuf field type change",
        BreakageKind.TRANSPORT_PROTO_FIELD_TYPE_CHANGE,
        CompatibilityGate.PROTOBUF,
        True,
    ),
    InjectedBreakage(
        "plugin-host protobuf field type change",
        BreakageKind.PLUGIN_HOST_PROTO_FIELD_TYPE_CHANGE,
        CompatibilityGate.PROTOBUF,
        True,
    ),
    InjectedBreakage(
        "public SDK method removal",
        BreakageKind.REMOVE_PUBLIC_METHOD,
        CompatibilityGate.SDK_PUBLIC_API,
        True,
    ),
    InjectedBreakage(
        "contract version change",
        BreakageKind.CONTRACT_VERSION_CHANGE,
        CompatibilityGate.CONTRACT,
        True,
    ),
    InjectedBreakage(
        "error-code classification change",
        BreakageKind.ERROR_RECLASSIFICATION,
        CompatibilityGate.CONTRACT,
        True,
        "error removed or reclassified",
    ),
    InjectedBreakage(
        "ABI primitive type change",
        BreakageKind.ABI_PRIMITIVE_CHANGE,
        CompatibilityGate.CONTRACT,
        True,
        "ABI field removed, retagged, narrowed, or retyped",
    ),
    InjectedBreakage(
        "operation contract change",
        BreakageKind.OPERATION_CHANGE,
        CompatibilityGate.CONTRACT,
        True,
        "operation removed or narrowed",
    ),
    InjectedBreakage(
        "contract limit change",
        BreakageKind.LIMIT_CHANGE,
        CompatibilityGate.CONTRACT,
        True,
        "limit removed or changed",
    ),
    InjectedBreakage(
        "JSON Schema required-property change",
        BreakageKind.JSON_SCHEMA_BREAKING_CHANGE,
        CompatibilityGate.CONTRACT,
        True,
        "JSON schema adds required property",
    ),
    InjectedBreakage(
        "plugin SDK public item removal",
        BreakageKind.PLUGIN_SDK_API_CHANGE,
        CompatibilityGate.PLUGIN_PUBLIC_API,
        True,
    ),
    InjectedBreakage(
        "SDK contracts public item removal",
        BreakageKind.SDK_CONTRACTS_API_CHANGE,
        CompatibilityGate.SDK_PUBLIC_API,
        True,
    ),
)


class GateSelfTest:
    def __init__(
        self, repository_root: Path = ROOT, runner: CommandRunner | None = None
    ) -> None:
        self.repository_root = repository_root.resolve()
        self.runner = runner or CommandRunner(self.repository_root)

    def run(self) -> int:
        self._validate_baseline()
        for gate in CompatibilityGate:
            result = gate.run(self.repository_root, self.runner)
            if result.return_code != 0:
                self._report_failure(f"clean-tree {gate.value} check", result)
                return 1
            if gate is CompatibilityGate.SEMVER and "SKIP SemVer comparison:" in result.output:
                print(f"SKIP clean-tree {gate.value} gate: {result.output.strip()}")
            else:
                print(f"PASS clean-tree {gate.value} gate")

        with tempfile.TemporaryDirectory(prefix="flektor-gates-selftest-") as temporary_root:
            for index, breakage in enumerate(BREAKAGES):
                worktree_path = Path(temporary_root) / f"injection-{index}"
                try:
                    with GitWorktree(self.repository_root, worktree_path) as worktree:
                        breakage.apply(worktree)
                        result = breakage.gate.run(worktree, self.runner)
                        problem = breakage.verify(result)
                        if problem:
                            self._report_failure(f"{breakage.name}: {problem}", result)
                            return 1
                        expectation = "rejected" if breakage.expected_failure else "accepted"
                        print(f"PASS {breakage.name}: gate {expectation} the injected change")
                except (OSError, RuntimeError, subprocess.CalledProcessError) as error:
                    print(f"FAIL {breakage.name}: {error}", file=sys.stderr)
                    return 1
        return 0

    def _validate_baseline(self) -> None:
        try:
            validate_baseline(self.repository_root)
        except CompatibilityBaselineError as error:
            raise RuntimeError(str(error)) from error

    @staticmethod
    def _report_failure(description: str, result: GateResult) -> None:
        print(f"FAIL {description}", file=sys.stderr)
        if result.output:
            print(result.output, file=sys.stderr)


if __name__ == "__main__":
    raise SystemExit(GateSelfTest().run())
