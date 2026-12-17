from __future__ import annotations

import tomllib
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
CONTRACTS_MANIFEST = ROOT / "engine/host-api/Cargo.toml"
SDK_MANIFEST = ROOT / "sdk/rust/Cargo.toml"


def manifest(path: Path) -> dict[str, object]:
    return tomllib.loads(path.read_text(encoding="utf-8"))


class OwnerFeatureGraphTests(unittest.TestCase):
    def test_sdk_forwards_only_declared_contract_features(self) -> None:
        # Arrange
        contracts_features = set(manifest(CONTRACTS_MANIFEST)["features"])
        sdk_features = manifest(SDK_MANIFEST)["features"]
        missing: list[str] = []

        # Act
        for name, dependencies in sdk_features.items():
            for dependency in dependencies:
                if not dependency.startswith("flektor-contracts/"):
                    continue
                owner_feature = dependency.removeprefix("flektor-contracts/").rstrip("?")
                if owner_feature not in contracts_features:
                    missing.append(f"{name}: flektor-contracts/{owner_feature}")

        # Assert
        self.assertEqual([], missing)

    def test_sdk_feature_graph_does_not_name_retired_facade_packages(self) -> None:
        # Arrange
        sdk = manifest(SDK_MANIFEST)
        feature_text = repr(sdk["features"])
        dependencies = repr(sdk["dependencies"])

        # Assert
        for retired in (
            "flektor-host-api",
            "flektor-domain",
            "flektor-ports",
            "flektor-application",
            "flektor-expressions",
            "flektor-adapters",
            "flektor-kernel",
            "flektor-assemble",
        ):
            with self.subTest(package=retired):
                self.assertNotIn(retired, feature_text + dependencies)


if __name__ == "__main__":
    unittest.main()
