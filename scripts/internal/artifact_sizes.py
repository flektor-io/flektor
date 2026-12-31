#!/usr/bin/env python3
"""Measure release SDK artifacts and compare them with versioned size budgets."""

from __future__ import annotations

import argparse
import gzip
import json
import re
import shutil
import subprocess
import sys
import zipfile
import io
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[2]
DEFAULT_BUDGETS = ROOT / "scripts/config/size-budgets.json"
DEFAULT_ARTIFACT_ROOT = ROOT / "target/release-artifacts"
SDK_PR_TARGET = "x86_64-unknown-linux-gnu"


class ArtifactSizeError(ValueError):
    """Raised when the size-budget manifest or measurement input is invalid."""


class ArtifactSizes:
    """Discover available SDK artifacts, measure them, and evaluate budgets."""

    def __init__(
        self,
        root: Path,
        artifact_root: Path,
        extra_roots: tuple[Path, ...],
        budget_path: Path,
        profile: str,
    ) -> None:
        self.root = root.resolve()
        self.artifact_root = artifact_root.resolve()
        self.extra_roots = tuple(path.resolve() for path in extra_roots)
        self.budget_path = budget_path.resolve()
        self.profile = profile

    def run(self, require_budgets: bool = False) -> tuple[dict[str, Any], list[str]]:
        budgets = self._read_budgets()
        paths = self._discover_artifacts()
        all_release_ids = self._all_release_artifact_ids()
        budget_ids = self._expected_artifact_ids(all_release_ids)
        rows: dict[str, Any] = {}
        failures: list[str] = []
        for artifact_id in sorted(budget_ids - set(budgets["artifacts"])):
            failures.append(f"{artifact_id}: required size budget entry is missing")
        for artifact_id in sorted(set(budgets["artifacts"]) - all_release_ids):
            failures.append(f"{artifact_id}: budget entry does not match a published artifact")
        tolerance = budgets["toleranceRatio"]
        for artifact_id, path in sorted(paths.items()):
            metrics, unavailable_metrics = self._measure(path, artifact_id)
            artifact_budget = budgets["artifacts"].get(artifact_id, {})
            metric_budgets = artifact_budget.get("limitsBytes", {})
            budget_mode = artifact_budget.get("mode", "measured")
            artifact_tolerance = 0 if budget_mode == "hard-ceiling" else tolerance
            metric_results = {}
            for metric, measured in metrics.items():
                result = self.evaluate(measured, metric_budgets.get(metric), artifact_tolerance)
                metric_results[metric] = result
                if require_budgets and result["status"] == "unbaselined":
                    failures.append(f"{artifact_id}/{metric}: no active size budget is configured")
                if result["status"] == "over budget":
                    delta_percent = result["deltaPercent"]
                    relative_delta = (
                        f"{delta_percent:+.2f}%"
                        if delta_percent is not None
                        else "not comparable to a zero-byte baseline"
                    )
                    failures.append(
                        f"{artifact_id}/{metric}: {measured} bytes is {result['deltaBytes']} bytes "
                        f"({relative_delta}) above the {result['limitBytes']} byte budget"
                    )
            rows[artifact_id] = {
                "path": self._display_path(path),
                "metrics": metrics,
                "unavailableMetrics": unavailable_metrics,
                "budgetMode": budget_mode,
                "budget": metric_results,
            }

        for artifact_id in sorted(budget_ids - set(rows)):
            failures.append(f"{artifact_id}: required release artifact was not measured")

        missing = sorted(budget_ids - set(rows))
        report = {
            "schemaVersion": 1,
            "profile": self.profile,
            "toleranceRatio": tolerance,
            "baselineRevision": budgets.get("baselineRevision"),
            "baselineStatus": budgets.get("baselineStatus", "unspecified"),
            "baselineWaiverDecision": budgets.get("baselineWaiverDecision"),
            "measuredArtifactCount": len(rows),
            "notMeasured": missing,
            "artifacts": rows,
            "failures": failures,
        }
        return report, failures

    def _all_release_artifact_ids(self) -> set[str]:
        support = json.loads(
            (self.root / "sdk/metadata/inventory/native-host-support.json").read_text(encoding="utf-8")
        )
        identifiers = {
            f"bridge/{target['triple']}/{support['artifact']['profile']}"
            for target in support["targets"]
            if target.get("release", True)
        }
        identifiers.update(
            f"npm/{target['npmPackage']}"
            for target in support["targets"]
            if target.get("release", True) and isinstance(target.get("npmPackage"), str)
        )
        identifiers.update(
            {
                "wasm/sdk",
                "wasm/kernel",
                "rust/flektor-contracts",
                "rust/flektor-core",
                "rust/flektor-runtime",
                "rust/flektor-host",
                "rust/flektor-sdk",
                "rust/flektor-plugin-sdk",
                "npm/@flektor-io/sdk",
            }
        )
        support_targets = {target["triple"] for target in support["targets"] if target.get("release", True)}
        if (self.root / "apps/cli/Cargo.toml").is_file():
            identifiers.update(f"cli/{target}" for target in support_targets)
        catalog_path = self.root / "plugins/manager/publication-catalog.json"
        if catalog_path.is_file():
            catalog = json.loads(catalog_path.read_text(encoding="utf-8"))
            for package in catalog.get("packages", []):
                for variant in package.get("variants", []):
                    identifiers.update(
                        f"plugin/{package['packageId']}/{target}"
                        for target in variant.get("targets", [])
                    )
        return identifiers

    def _expected_artifact_ids(self, all_release_ids: set[str]) -> set[str]:
        if self.profile == "release":
            return all_release_ids
        support = json.loads(
            (self.root / "sdk/metadata/inventory/native-host-support.json").read_text(encoding="utf-8")
        )
        target = next(
            (
                item
                for item in support["targets"]
                if item["triple"] == SDK_PR_TARGET and item.get("release", True)
            ),
            None,
        )
        runtime_package = (
            f"npm/{target['npmPackage']}"
            if target is not None and isinstance(target.get("npmPackage"), str)
            else None
        )
        expected = {
            f"bridge/{SDK_PR_TARGET}/universal",
            "wasm/sdk",
            "wasm/kernel",
            "rust/flektor-contracts",
            "rust/flektor-core",
            "rust/flektor-runtime",
            "rust/flektor-host",
            "rust/flektor-sdk",
            "rust/flektor-plugin-sdk",
            "npm/@flektor-io/sdk",
        }
        if runtime_package is not None:
            expected.add(runtime_package)
        return all_release_ids.intersection(
            expected
        )

    @staticmethod
    def evaluate(actual: int, limit: int | None, tolerance: float) -> dict[str, Any]:
        if limit is None:
            return {
                "status": "unbaselined",
                "limitBytes": None,
                "deltaBytes": None,
                "deltaPercent": None,
            }
        delta = actual - limit
        delta_percent = (actual / limit - 1) * 100 if limit else (0.0 if actual == 0 else None)
        status = "over budget" if actual > limit * (1 + tolerance) else "within tolerance"
        return {
            "status": status,
            "limitBytes": limit,
            "deltaBytes": delta,
            "deltaPercent": delta_percent,
        }

    def _read_budgets(self) -> dict[str, Any]:
        document = json.loads(self.budget_path.read_text(encoding="utf-8"))
        if document.get("schemaVersion") != 1:
            raise ArtifactSizeError("size budgets must use schemaVersion 1")
        tolerance = document.get("toleranceRatio")
        artifacts = document.get("artifacts")
        if not isinstance(tolerance, (int, float)) or not 0 <= tolerance < 1:
            raise ArtifactSizeError("toleranceRatio must be a number between 0 and 1")
        if not isinstance(artifacts, dict):
            raise ArtifactSizeError("size budgets must contain an artifacts object")
        for artifact_id, entry in artifacts.items():
            limits = entry.get("limitsBytes") if isinstance(entry, dict) else None
            mode = entry.get("mode", "measured") if isinstance(entry, dict) else None
            if mode not in {"measured", "hard-ceiling"}:
                raise ArtifactSizeError(f"{artifact_id}: mode must be measured or hard-ceiling")
            if not isinstance(limits, dict) or any(
                value is not None and (not isinstance(value, int) or value < 0)
                for value in limits.values()
            ):
                raise ArtifactSizeError(f"{artifact_id}: limitsBytes must map metrics to non-negative integers or null")
        return document

    def _discover_artifacts(self) -> dict[str, Path]:
        result: dict[str, Path] = {}
        support = json.loads((self.root / "sdk/metadata/inventory/native-host-support.json").read_text(encoding="utf-8"))
        targets = support["targets"]
        if self.profile == "sdk-pr":
            targets = [target for target in targets if target["triple"] == SDK_PR_TARGET]
        for target in targets:
            target_id = target["triple"]
            artifact_profile = support["artifact"]["profile"]
            path = self._first_file(
                (
                    self.artifact_root / "native" / f"flektor-native-host-{target_id}-{artifact_profile}.zip",
                    self.root / "target/native-host-artifacts" / f"native-host-{target_id}-{artifact_profile}" / target["library"],
                    self.root / "target/native-host-artifacts" / artifact_profile / target_id / "release" / target["library"],
                    self.root / "target/native-host-build" / target_id / support["artifact"]["featureSet"] / target_id / "release" / target["library"],
                    self.root / "target" / target_id / "release" / target["library"],
                )
            )
            if path is not None:
                result[f"bridge/{target_id}/{artifact_profile}"] = path

        for name, candidates in self._wasm_candidates().items():
            if self.profile == "sdk-pr" and name not in {"sdk", "kernel"}:
                continue
            path = self._first_file(candidates)
            if path is not None:
                result[f"wasm/{name}"] = path

        for path in self._rust_tarballs():
            package_id = self._rust_package_id(path)
            if package_id is not None:
                result[package_id] = path
        for path in self._npm_tarballs():
            package_id = self._npm_package_id(path)
            if package_id is not None:
                result[package_id] = path
        if (self.root / "apps/cli/Cargo.toml").is_file():
            support = json.loads((self.root / "sdk/metadata/inventory/native-host-support.json").read_text(encoding="utf-8"))
            for target in support["targets"]:
                triple = target["triple"]
                suffix = "zip" if triple.endswith("-msvc") else "tar.gz"
                folder = self.artifact_root / "cli"
                matches = sorted(folder.glob(f"flektorctl-*-{triple}.{suffix}")) if folder.is_dir() else []
                if len(matches) > 1:
                    raise ArtifactSizeError(f"CLI target {triple} has multiple staged archives")
                if matches and not target.get("release", True):
                    raise ArtifactSizeError(f"CLI archive for excluded target {triple}")
                if matches:
                    result[f"cli/{triple}"] = matches[0]
        catalog_path = self.root / "plugins/manager/publication-catalog.json"
        if catalog_path.is_file():
            catalog = json.loads(catalog_path.read_text(encoding="utf-8"))
            for package in catalog.get("packages", []):
                for variant in package.get("variants", []):
                    for target in variant.get("targets", []):
                        path = self.artifact_root / "plugins" / (
                            f"{package['packageId']}-{package['version']}-{target}.tar.zst"
                        )
                        if path.is_file():
                            result[f"plugin/{package['packageId']}/{target}"] = path
        return result

    def _rust_tarballs(self) -> list[Path]:
        folder = self.artifact_root / "rust"
        return sorted(folder.glob("*.crate")) if folder.is_dir() else []

    @staticmethod
    def _rust_package_id(path: Path) -> str | None:
        for package in (
            "flektor-contracts",
            "flektor-plugin-sdk",
            "flektor-core",
            "flektor-runtime",
            "flektor-host",
            "flektor-sdk",
        ):
            if re.match(rf"{package}-[0-9]", path.name):
                return f"rust/{package}"
        return None

    def _wasm_candidates(self) -> dict[str, tuple[Path, ...]]:
        roots = (self.artifact_root, *self.extra_roots, self.root)
        sdk_suffixes = (
            Path("sdk/typescript/packages/sdk/dist/wasm/flektor_sdk_shared_core_wasm_bg.wasm"),
            Path("sdk/typescript/packages/wasm/dist/wasm/flektor_sdk_shared_core_wasm_bg.wasm"),
            Path("sdk/typescript/.generated/wasm/flektor_sdk_shared_core_wasm_bg.wasm"),
        )
        candidates = [root / suffix for root in roots for suffix in sdk_suffixes]
        candidates.extend(
            archive
            for root in roots
            for archive in sorted((root / "typescript").glob("flektor-io-sdk-*.tgz"))
        )
        kernel_suffixes = (
            Path("sdk/typescript/packages/kernel/dist/wasm/flektor_kernel_wasm_bg.wasm"),
            Path("sdk/typescript/.generated/wasm-kernel/flektor_kernel_wasm_bg.wasm"),
        )
        kernel_candidates = [
            root / suffix for root in roots for suffix in kernel_suffixes
        ]
        return {"sdk": tuple(candidates), "kernel": tuple(kernel_candidates)}

    def _npm_tarballs(self) -> list[Path]:
        paths: set[Path] = set()
        for folder in (
            self.artifact_root / "typescript",
            self.root / "sdk/typescript/packages/sdk",
            *sorted((self.root / "sdk/typescript/packages").glob("runtime-*")),
        ):
            if folder.exists():
                paths.update(folder.glob("*.tgz"))
        return sorted(paths)

    def _npm_package_id(self, path: Path) -> str | None:
        if path.name.startswith("flektor-io-sdk-"):
            return "npm/@flektor-io/sdk"
        support = json.loads(
            (self.root / "sdk/metadata/inventory/native-host-support.json").read_text(encoding="utf-8")
        )
        for target in support["targets"]:
            package_name = target.get("npmPackage")
            if isinstance(package_name, str):
                filename_prefix = f"{package_name.removeprefix('@').replace('/', '-')}-"
                if path.name.startswith(filename_prefix):
                    return f"npm/{package_name}"
        return None

    def _measure(self, path: Path, artifact_id: str) -> tuple[dict[str, int], list[str]]:
        payload = path.read_bytes()
        if artifact_id.startswith("bridge/"):
            library = payload
            if zipfile.is_zipfile(path):
                with zipfile.ZipFile(io.BytesIO(payload)) as archive:
                    candidates = [
                        name for name in archive.namelist()
                        if name.lower().endswith((".dylib", ".so", ".dll"))
                    ]
                    if len(candidates) != 1:
                        raise ArtifactSizeError(f"{path.name} must contain exactly one native bridge library")
                    library = archive.read(candidates[0])
            return (
                {
                    "strippedBytes": len(library),
                    "gzipBytes": len(gzip.compress(library, compresslevel=9, mtime=0)),
                    "assetBytes": len(payload),
                    "assetGzipBytes": len(gzip.compress(payload, compresslevel=9, mtime=0)),
                },
                [],
            )
        if artifact_id.startswith("wasm/"):
            metrics = {
                "bytes": len(payload),
                "gzipBytes": len(gzip.compress(payload, compresslevel=9, mtime=0)),
            }
            compressed = self._brotli(payload)
            unavailable = []
            if compressed is not None:
                metrics["brotliBytes"] = len(compressed)
            else:
                unavailable.append("brotliBytes")
            return metrics, unavailable
        if artifact_id.startswith("npm/"):
            return {"tarballBytes": len(payload)}, []
        if artifact_id.startswith("rust/"):
            return {"tarballBytes": len(payload)}, []
        if artifact_id.startswith("cli/") or artifact_id.startswith("plugin/"):
            return {"archiveBytes": len(payload)}, []
        raise ArtifactSizeError(f"unsupported artifact kind: {artifact_id}")

    @staticmethod
    def _brotli(payload: bytes) -> bytes | None:
        try:
            import brotli

            return brotli.compress(payload, quality=11)
        except ImportError:
            executable = shutil.which("brotli")
            if executable is None:
                return None
            result = subprocess.run(
                [executable, "--quality=11", "--stdout"],
                input=payload,
                capture_output=True,
                check=False,
            )
            if result.returncode != 0:
                raise ArtifactSizeError("Brotli compression failed")
            return result.stdout

    def _display_path(self, path: Path) -> str:
        try:
            return path.resolve().relative_to(self.root).as_posix()
        except ValueError:
            return str(path)

    @staticmethod
    def _first_file(paths: tuple[Path, ...]) -> Path | None:
        return next((path for path in paths if path.is_file()), None)


def render_markdown(report: dict[str, Any]) -> str:
    lines = [
        "# SDK artifact size report",
        "",
        f"Profile: `{report['profile']}`",
        f"Baseline status: `{report.get('baselineStatus', 'unspecified')}`",
        f"Measured artifacts: {report['measuredArtifactCount']}",
        f"Measured-baseline tolerance: {report['toleranceRatio']:.0%}; hard ceilings have no tolerance.",
    ]
    if report.get("baselineWaiverDecision") is not None:
        lines.append(f"Baseline waiver decision: {report['baselineWaiverDecision']}")
    lines.extend((
        "",
        "| Artifact | Budget mode | Metric | Size | Limit | Delta | Result |",
        "| --- | --- | --- | ---: | ---: | ---: | --- |",
    ))
    for artifact_id, artifact in report["artifacts"].items():
        for metric, size in artifact["metrics"].items():
            budget = artifact["budget"][metric]
            limit = "unbaselined" if budget["limitBytes"] is None else f"{budget['limitBytes']:,} B"
            if budget["deltaBytes"] is None:
                delta = "—"
            elif budget["deltaPercent"] is None:
                delta = f"{budget['deltaBytes']:+,} B (n/a)"
            else:
                delta = f"{budget['deltaBytes']:+,} B ({budget['deltaPercent']:+.2f}%)"
            lines.append(
                f"| `{artifact_id}` | `{artifact['budgetMode']}` | `{metric}` | {size:,} B | {limit} | {delta} | {budget['status']} |"
            )
        for metric in artifact["unavailableMetrics"]:
            lines.append(
                f"| `{artifact_id}` | `{artifact['budgetMode']}` | `{metric}` | — | — | — | encoder unavailable |"
            )
    for artifact_id in report["notMeasured"]:
        lines.append(f"| `{artifact_id}` | — | — | — | unbaselined | — | not measured |")
    if not report["artifacts"] and not report["notMeasured"]:
        lines.append("| — | — | — | — | — | — | no artifacts available |")
    lines.extend((
        "",
        "Null measured baselines are reported as `unbaselined` and fail `--check`; hard ceilings are enforced without tolerance.",
        "",
    ))
    return "\n".join(lines)


def write_reports(report: dict[str, Any], output_dir: Path) -> None:
    output_dir.mkdir(parents=True, exist_ok=True)
    (output_dir / "artifact-sizes.json").write_text(
        json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8"
    )
    (output_dir / "artifact-sizes.md").write_text(render_markdown(report), encoding="utf-8")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=("sdk-pr", "release"), default="release")
    parser.add_argument("--root", type=Path, default=ROOT)
    parser.add_argument("--artifact-root", type=Path, default=DEFAULT_ARTIFACT_ROOT)
    parser.add_argument("--extra-root", action="append", type=Path, default=[])
    parser.add_argument("--budgets", type=Path, default=DEFAULT_BUDGETS)
    parser.add_argument("--output-dir", type=Path, default=ROOT / "target/size-report")
    parser.add_argument("--check", action="store_true", help="return non-zero when a budget is exceeded")
    arguments = parser.parse_args()
    try:
        report, failures = ArtifactSizes(
            arguments.root,
            arguments.artifact_root,
            tuple(arguments.extra_root),
            arguments.budgets,
            arguments.profile,
        ).run(require_budgets=arguments.check)
        write_reports(report, arguments.output_dir)
    except (OSError, json.JSONDecodeError, ArtifactSizeError, KeyError, TypeError) as error:
        print(f"artifact_sizes: {error}", file=sys.stderr)
        return 2
    markdown = render_markdown(report)
    print(markdown, end="")
    if failures:
        for failure in failures:
            print(f"artifact_sizes: {failure}", file=sys.stderr)
        return 1 if arguments.check else 0
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
