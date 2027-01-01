from __future__ import annotations

import json
import tempfile
import unittest
import zipfile
from pathlib import Path
from unittest.mock import patch

from artifact_sizes import ArtifactSizes, render_markdown

RUST_PACKAGES = ("flektor-contracts", "flektor-plugin-sdk", "flektor-core", "flektor-runtime", "flektor-host", "flektor-sdk")


def size_budget_entries(
    targets: list[tuple[str, str]],
    npm_packages: tuple[str, ...] = (),
) -> dict[str, dict[str, dict[str, int | None]]]:
    budgets = {
        f"bridge/{target}/universal": {
            "limitsBytes": {
                "strippedBytes": None,
                "gzipBytes": None,
                "assetBytes": None,
                "assetGzipBytes": None,
            }
        }
        for target, _ in targets
    }
    budgets.update(
        {
            "wasm/sdk": {
                "limitsBytes": {"bytes": None, "gzipBytes": None, "brotliBytes": None}
            },
            "wasm/kernel": {
                "limitsBytes": {"bytes": None, "gzipBytes": None, "brotliBytes": None}
            },
            **{f"rust/{package}": {"limitsBytes": {"tarballBytes": None}} for package in RUST_PACKAGES},
            "npm/@flektor-io/sdk": {"limitsBytes": {"tarballBytes": None}},
            **{
                f"npm/{package}": {"limitsBytes": {"tarballBytes": None}}
                for package in npm_packages
            },
        }
    )
    return budgets


def create_sdk_pr_artifacts(artifact_root: Path) -> None:
    native = artifact_root / "native/flektor-native-host-x86_64-unknown-linux-gnu-universal.zip"
    native.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(native, "w") as archive:
        archive.writestr("libflektor_host_loopback.so", b"bridge")
        archive.writestr("bridge-manifest.json", b"{}")
    wasm = artifact_root / "sdk/typescript/packages/sdk/dist/wasm/flektor_sdk_shared_core_wasm_bg.wasm"
    wasm.parent.mkdir(parents=True, exist_ok=True)
    wasm.write_bytes(b"wasm")
    kernel_wasm = artifact_root / "sdk/typescript/packages/kernel/dist/wasm/flektor_kernel_wasm_bg.wasm"
    kernel_wasm.parent.mkdir(parents=True, exist_ok=True)
    kernel_wasm.write_bytes(b"kernel-wasm")
    rust = artifact_root / "rust"
    rust.mkdir()
    for package in RUST_PACKAGES:
        (rust / f"{package}-1.0.0.crate").write_bytes(package.encode())
    npm = artifact_root / "typescript"
    npm.mkdir()
    (npm / "flektor-io-sdk-1.0.0.tgz").write_bytes(b"npm")


class ArtifactSizesTests(unittest.TestCase):
    def test_sdk_tarball_has_a_six_mib_hard_ceiling(self) -> None:
        # Arrange
        budget_path = Path(__file__).parents[1] / "config/size-budgets.json"
        budgets = json.loads(budget_path.read_text(encoding="utf-8"))

        # Act
        sdk_budget = budgets["artifacts"]["npm/@flektor-io/sdk"]

        # Assert
        self.assertEqual(sdk_budget["mode"], "hard-ceiling")
        self.assertEqual(sdk_budget["limitsBytes"]["tarballBytes"], 6 * 1024 * 1024)

    def test_measured_authoring_and_kernel_wasm_fit_tightened_ceilings(self) -> None:
        budget_path = Path(__file__).parents[1] / "config/size-budgets.json"
        budgets = json.loads(budget_path.read_text(encoding="utf-8"))["artifacts"]
        expected = {
            "wasm/sdk": {"bytes": 5 * 1024 * 1024, "gzipBytes": 1_835_008, "brotliBytes": 1_310_720},
            "wasm/kernel": {"bytes": 5_767_168, "gzipBytes": 1_835_008, "brotliBytes": 1_310_720},
        }

        for artifact, limits in expected.items():
            self.assertEqual(budgets[artifact]["mode"], "hard-ceiling")
            self.assertEqual(budgets[artifact]["limitsBytes"], limits)

    def test_runtime_packages_have_twenty_four_mib_hard_ceilings(self) -> None:
        budget_path = Path(__file__).parents[1] / "config/size-budgets.json"
        budgets = json.loads(budget_path.read_text(encoding="utf-8"))
        support_path = Path(__file__).parents[2] / "sdk/metadata/inventory/native-host-support.json"
        support = json.loads(support_path.read_text(encoding="utf-8"))

        for target in support["targets"]:
            if target.get("release", True):
                artifact = budgets["artifacts"][f"npm/{target['npmPackage']}"]
                self.assertEqual(artifact["mode"], "hard-ceiling")
                self.assertEqual(artifact["limitsBytes"]["tarballBytes"], 24 * 1024 * 1024)

    def test_budget_entries_match_the_published_artifacts(self) -> None:
        # Arrange
        budget_path = Path(__file__).parents[1] / "config/size-budgets.json"
        budgets = json.loads(budget_path.read_text(encoding="utf-8"))
        root = Path(__file__).parents[2]
        sizes = ArtifactSizes(root, root, (), budget_path, "sdk-pr")

        # Act
        published = sizes._all_release_artifact_ids()

        # Assert
        self.assertEqual(set(budgets["artifacts"]), published)

    def test_budget_exceeded_beyond_tolerance_fails(self) -> None:
        # Arrange
        baseline = 100
        measured = 103

        # Act
        result = ArtifactSizes.evaluate(measured, baseline, 0.02)

        # Assert
        self.assertEqual(result["status"], "over budget")
        self.assertEqual(result["deltaBytes"], 3)
        self.assertAlmostEqual(result["deltaPercent"], 3.0)

    def test_budget_within_tolerance_passes(self) -> None:
        # Arrange
        baseline = 100
        measured = 101.5

        # Act
        result = ArtifactSizes.evaluate(measured, baseline, 0.02)

        # Assert
        self.assertEqual(result["status"], "within tolerance")
        self.assertAlmostEqual(result["deltaPercent"], 1.5)

    def test_missing_artifact_is_reported_and_fails(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "sdk/metadata/inventory").mkdir(parents=True)
            (root / "sdk/metadata/inventory/native-host-support.json").write_text(
                json.dumps(
                    {
                        "targets": [
                            {
                                "triple": "x86_64-unknown-linux-gnu",
                                "library": "libflektor_host_loopback.so",
                            }
                        ],
                        "profiles": ["runtime", "testing", "service"],
                        "artifact": {"profile": "universal", "featureSet": "universal"},
                    }
                ),
                encoding="utf-8",
            )
            budget = root / "budgets.json"
            budget.write_text(
                json.dumps(
                    {
                        "schemaVersion": 1,
                        "toleranceRatio": 0.02,
                        "artifacts": size_budget_entries(
                            [("x86_64-unknown-linux-gnu", "libflektor_host_loopback.so")]
                        ),
                    }
                ),
                encoding="utf-8",
            )
            checker = ArtifactSizes(root, root / "artifacts", (), budget, "sdk-pr")

            # Act
            report, failures = checker.run()

        # Assert
        self.assertIn("bridge/x86_64-unknown-linux-gnu/universal", report["notMeasured"])
        self.assertTrue(any("required release artifact was not measured" in item for item in failures))

    def test_unbaselined_metrics_remain_visible_in_report_mode(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sdk = root / "sdk"
            sdk.mkdir()
            (root / "sdk/metadata/inventory").mkdir(parents=True)
            (root / "sdk/metadata/inventory/native-host-support.json").write_text(
                json.dumps(
                    {
                        "targets": [
                            {
                                "triple": "x86_64-unknown-linux-gnu",
                                "library": "libflektor_host_loopback.so",
                            }
                        ],
                        "profiles": ["runtime", "testing", "service"],
                        "artifact": {"profile": "universal", "featureSet": "universal"},
                    }
                ),
                encoding="utf-8",
            )
            artifact_root = root / "artifacts"
            create_sdk_pr_artifacts(artifact_root)
            budget = root / "budgets.json"
            budget.write_text(
                json.dumps(
                    {
                        "schemaVersion": 1,
                        "toleranceRatio": 0.02,
                        "baselineRevision": None,
                        "baselineStatus": "pending-measurement",
                        "artifacts": size_budget_entries(
                            [("x86_64-unknown-linux-gnu", "libflektor_host_loopback.so")]
                        ),
                    }
                ),
                encoding="utf-8",
            )
            checker = ArtifactSizes(root, artifact_root, (), budget, "sdk-pr")

            # Act
            with patch.object(ArtifactSizes, "_brotli", return_value=b"br"):
                report, failures = checker.run()
            markdown = render_markdown(report)

        # Assert
        self.assertEqual(failures, [])
        self.assertEqual(report["baselineStatus"], "pending-measurement")
        self.assertEqual(
            {item["status"] for item in report["artifacts"]["bridge/x86_64-unknown-linux-gnu/universal"]["budget"].values()},
            {"unbaselined"},
        )
        self.assertIn("Baseline status: `pending-measurement`", markdown)
        self.assertIn("| `bridge/x86_64-unknown-linux-gnu/universal` | `measured` | `strippedBytes` | 6 B | unbaselined |", markdown)
        self.assertIn("fail `--check`", markdown)

    def test_hard_ceiling_is_enforced_without_measured_baseline_tolerance(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "sdk/metadata/inventory").mkdir(parents=True)
            (root / "sdk/metadata/inventory/native-host-support.json").write_text(
                json.dumps(
                    {
                        "targets": [
                            {
                                "triple": "x86_64-unknown-linux-gnu",
                                "library": "libflektor_host_loopback.so",
                            }
                        ],
                        "profiles": ["runtime", "testing", "service"],
                        "artifact": {"profile": "universal", "featureSet": "universal"},
                    }
                ),
                encoding="utf-8",
            )
            artifact_root = root / "artifacts"
            create_sdk_pr_artifacts(artifact_root)
            budgets = size_budget_entries(
                [("x86_64-unknown-linux-gnu", "libflektor_host_loopback.so")]
            )
            budgets["bridge/x86_64-unknown-linux-gnu/universal"] = {
                "mode": "hard-ceiling",
                "limitsBytes": {
                    "strippedBytes": 5,
                    "gzipBytes": 100,
                    "assetBytes": 1024,
                    "assetGzipBytes": 1024,
                },
            }
            budget = root / "budgets.json"
            budget.write_text(
                json.dumps(
                    {"schemaVersion": 1, "toleranceRatio": 0.5, "artifacts": budgets}
                ),
                encoding="utf-8",
            )
            checker = ArtifactSizes(root, artifact_root, (), budget, "sdk-pr")

            # Act
            _, failures = checker.run(require_budgets=True)

        # Assert
        self.assertTrue(any("strippedBytes" in failure and "above the 5 byte budget" in failure for failure in failures))

    def test_size_check_fails_when_a_measured_artifact_has_no_budget(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "sdk/metadata/inventory").mkdir(parents=True)
            (root / "sdk/metadata/inventory/native-host-support.json").write_text(
                json.dumps(
                    {
                        "targets": [
                            {
                                "triple": "x86_64-unknown-linux-gnu",
                                "library": "libflektor_host_loopback.so",
                            }
                        ],
                        "profiles": ["runtime", "testing", "service"],
                        "artifact": {"profile": "universal", "featureSet": "universal"},
                    }
                ),
                encoding="utf-8",
            )
            budgets = size_budget_entries(
                [("x86_64-unknown-linux-gnu", "libflektor_host_loopback.so")]
            )
            del budgets["rust/flektor-sdk"]
            budget = root / "budgets.json"
            budget.write_text(
                json.dumps(
                    {
                        "schemaVersion": 1,
                        "toleranceRatio": 0.02,
                        "artifacts": budgets,
                    }
                ),
                encoding="utf-8",
            )
            artifact_root = root / "artifacts"
            create_sdk_pr_artifacts(artifact_root)
            checker = ArtifactSizes(root, artifact_root, (), budget, "sdk-pr")

            # Act
            _, failures = checker.run(require_budgets=True)

        # Assert
        self.assertTrue(any("no active size budget" in failure for failure in failures))
        self.assertIn(
            "rust/flektor-sdk: required size budget entry is missing",
            failures,
        )

    def test_release_profile_measures_only_published_products_and_native_archives(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            targets = (
                ("aarch64-apple-darwin", "libflektor_host_loopback.dylib", "@flektor-io/runtime-darwin-arm64"),
                ("x86_64-unknown-linux-gnu", "libflektor_host_loopback.so", "@flektor-io/runtime-linux-x64-gnu"),
                ("aarch64-unknown-linux-gnu", "libflektor_host_loopback.so", "@flektor-io/runtime-linux-arm64-gnu"),
                ("x86_64-unknown-linux-musl", "libflektor_host_loopback.so", "@flektor-io/runtime-linux-x64-musl"),
                ("aarch64-unknown-linux-musl", "libflektor_host_loopback.so", "@flektor-io/runtime-linux-arm64-musl"),
                ("x86_64-pc-windows-msvc", "flektor_host_loopback.dll", "@flektor-io/runtime-win32-x64-msvc"),
            )
            target_libraries = [(target, library) for target, library, _ in targets]
            sdk = root / "sdk"
            sdk.mkdir()
            (root / "sdk/metadata/inventory").mkdir(parents=True)
            (root / "sdk/metadata/inventory/native-host-support.json").write_text(
            json.dumps({
                "targets": [
                    {"triple": target, "library": library, "npmPackage": package}
                    for target, library, package in targets
                ],
                "profiles": ["runtime", "testing", "service"],
                "artifact": {"profile": "universal", "featureSet": "universal"},
            }),
                encoding="utf-8",
            )
            artifact_root = root / "release"
            for target, library in target_libraries:
                path = artifact_root / "native" / f"flektor-native-host-{target}-universal.zip"
                path.parent.mkdir(parents=True, exist_ok=True)
                with zipfile.ZipFile(path, "w") as archive:
                    archive.writestr(library, b"bridge")
            wasm_path = artifact_root / "sdk/typescript/packages/sdk/dist/wasm/flektor_sdk_shared_core_wasm_bg.wasm"
            wasm_path.parent.mkdir(parents=True, exist_ok=True)
            wasm_path.write_bytes(b"wasm")
            kernel_wasm_path = artifact_root / "sdk/typescript/packages/kernel/dist/wasm/flektor_kernel_wasm_bg.wasm"
            kernel_wasm_path.parent.mkdir(parents=True, exist_ok=True)
            kernel_wasm_path.write_bytes(b"kernel-wasm")
            npm_dir = artifact_root / "typescript"
            npm_dir.mkdir(parents=True)
            (npm_dir / "flektor-io-sdk-1.0.0.tgz").write_bytes(b"npm-sdk")
            for _, _, package in targets:
                (npm_dir / f"{package.removeprefix('@').replace('/', '-')}-1.0.0.tgz").write_bytes(b"runtime")
            rust_dir = artifact_root / "rust"
            rust_dir.mkdir(parents=True)
            for package in RUST_PACKAGES:
                (rust_dir / f"{package}-1.0.0.crate").write_bytes(package.encode())
            budget = root / "budgets.json"
            budget.write_text(
                json.dumps(
                    {
                        "schemaVersion": 1,
                        "toleranceRatio": 0.02,
                        "artifacts": size_budget_entries(
                            target_libraries,
                            tuple(package for _, _, package in targets),
                        ),
                    }
                ),
                encoding="utf-8",
            )
            checker = ArtifactSizes(root, artifact_root, (), budget, "release")

            # Act
            with patch.object(ArtifactSizes, "_brotli", return_value=b"br"):
                report, failures = checker.run()

        # Assert
        expected = {
            *(f"bridge/{target}/universal" for target, _ in target_libraries),
            "wasm/sdk",
            "wasm/kernel",
            "npm/@flektor-io/sdk",
            *(f"npm/{package}" for _, _, package in targets),
            *(f"rust/{package}" for package in RUST_PACKAGES),
        }
        self.assertEqual(set(report["artifacts"]), expected)
        self.assertEqual(failures, [])

    def test_synthetic_rust_tarball_growth_fails_the_release_size_gate(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sdk = root / "sdk"
            sdk.mkdir()
            (root / "sdk/metadata/inventory").mkdir(parents=True)
            (root / "sdk/metadata/inventory/native-host-support.json").write_text(
                json.dumps({
                    "targets": [],
                    "profiles": ["runtime", "testing", "service"],
                    "artifact": {"profile": "universal", "featureSet": "universal"},
                }),
                encoding="utf-8",
            )
            artifact_root = root / "release"
            crate_dir = artifact_root / "rust"
            crate_dir.mkdir(parents=True)
            for package in RUST_PACKAGES:
                payload = b"x" * 103 if package == "flektor-sdk" else package.encode()
                (crate_dir / f"{package}-1.0.0.crate").write_bytes(payload)
            wasm = artifact_root / "sdk/typescript/packages/sdk/dist/wasm/flektor_sdk_shared_core_wasm_bg.wasm"
            wasm.parent.mkdir(parents=True)
            wasm.write_bytes(b"wasm")
            kernel_wasm = artifact_root / "sdk/typescript/packages/kernel/dist/wasm/flektor_kernel_wasm_bg.wasm"
            kernel_wasm.parent.mkdir(parents=True)
            kernel_wasm.write_bytes(b"kernel-wasm")
            npm = artifact_root / "typescript"
            npm.mkdir()
            (npm / "flektor-io-sdk-1.0.0.tgz").write_bytes(b"npm")
            budgets = size_budget_entries([])
            budgets["rust/flektor-sdk"]["limitsBytes"]["tarballBytes"] = 100
            budget = root / "budgets.json"
            budget.write_text(
                json.dumps(
                    {
                        "schemaVersion": 1,
                        "toleranceRatio": 0.02,
                        "artifacts": budgets,
                    }
                ),
                encoding="utf-8",
            )
            checker = ArtifactSizes(root, artifact_root, (), budget, "release")

            # Act
            report, failures = checker.run()

        # Assert
        self.assertEqual(report["artifacts"]["rust/flektor-sdk"]["budget"]["tarballBytes"]["status"], "over budget")
        self.assertTrue(any("rust/flektor-sdk/tarballBytes" in failure for failure in failures))


if __name__ == "__main__":
    unittest.main()
