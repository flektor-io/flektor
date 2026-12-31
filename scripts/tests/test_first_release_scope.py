from __future__ import annotations

import copy
import hashlib
import json
import re
import tempfile
import unittest
from pathlib import Path

from check_first_release_scope import (
    ReleaseScopeChecker,
    apply_receipts,
    archive_name,
    availability_inventory,
    cargo_rows,
    check_archives,
    check_receipt_digests,
    expected_archives,
    load_receipts,
    release_availability,
    render_availability,
    runtime_manifests,
)
from release_version_schema import ReleaseVersionError
from release_versioning import ReleaseVersions

ROOT = Path(__file__).resolve().parents[2]


class FirstReleaseScopeTests(unittest.TestCase):
    def test_availability_distinguishes_scope_from_observed_publication(self) -> None:
        checker = ReleaseScopeChecker(ROOT)
        self.assertEqual(checker.check(), [])
        host = checker._read_json("sdk/metadata/inventory/native-host-support.json")
        self.assertIsNotNone(host)
        report = availability_inventory(checker.inventory, host, cargo_rows(ROOT))
        self.assertEqual(report, availability_inventory(checker.inventory, host, cargo_rows(ROOT)))
        artifacts = report["artifacts"]
        self.assertEqual(sum(row["scope"] == "planned" for row in artifacts), 213)
        self.assertEqual(sum(row["scope"] == "deferred" for row in artifacts), 0)
        self.assertEqual(sum(row["scope"] == "excluded" for row in artifacts), 2)
        self.assertTrue(all(row["availability"] == "unknown" for row in artifacts))
        self.assertTrue(all(row["digest"] is None and row["evidence"] is None for row in artifacts))
        identities = [(row["kind"], row["name"], row["target"]) for row in artifacts]
        self.assertEqual(len(identities), len(set(identities)))
        npm = [row for row in artifacts if row["kind"] == "npm"]
        self.assertIsNone(next(row["target"] for row in npm if row["name"] == "@flektor-io/sdk"))
        self.assertEqual(
            {row["target"] for row in npm if row["target"] is not None},
            set(checker.inventory["hostTargets"]),
        )
        self.assertEqual(
            {row["target"] for row in artifacts if row["scope"] == "excluded"},
            {"x86_64-apple-darwin", "aarch64-pc-windows-msvc"},
        )

    def test_public_inventory_is_exact_for_both_staging_layouts(self) -> None:
        checker = ReleaseScopeChecker(ROOT)
        self.assertEqual(checker.check(), [])
        plan = checker.inventory
        self.assertEqual(plan["productCount"], 213)
        self.assertEqual(plan["connectorSboms"], 87)
        self.assertEqual(plan["hostTargets"], plan["cliTargets"])
        self.assertEqual(len(plan["consumerChecks"]), 12)
        self.assertEqual(plan["consumerChecks"][0][0], "bun")
        self.assertEqual(len(plan["cargo"]), 13)
        self.assertEqual(len(runtime_manifests(ROOT)), 6)
        for flat in (False, True):
            with self.subTest(flat=flat), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                for group, files in expected_archives(plan).items():
                    folder = root if flat else root / group
                    folder.mkdir(exist_ok=True)
                    for name in files:
                        (folder / name).write_bytes(b"fixture")
                self.assertEqual(check_archives(plan, root, flat=flat), [])
                (folder / name).rename(folder / "stale.cdx.json")
                errors = check_archives(plan, root, flat=flat)
                self.assertEqual(len(errors), 2)
                self.assertIn("missing", errors[0])
                self.assertIn("unexpected", errors[1])

    def test_public_readback_covers_every_staged_owner_archive(self) -> None:
        staged = cargo_rows(ROOT)
        self.assertEqual(len(staged), 13)
        self.assertEqual(staged, cargo_rows(ROOT, "v0.2.0"))
        self.assertEqual({row.split("\t")[2] for row in staged}, {ReleaseVersions(ROOT).version()})

    def test_release_scope_matches_prd_and_source_manifests(self) -> None:
        # Arrange
        checker = ReleaseScopeChecker(ROOT)

        # Act
        errors = checker.check()

        # Assert
        self.assertEqual(errors, [])

    def test_scope_checker_rejects_a_missing_release_target(self) -> None:
        # Arrange
        checker = ReleaseScopeChecker(ROOT)
        plan = checker._load_plan()
        self.assertIsNotNone(plan)
        plan["runtimeTargets"].pop()

        # Act
        checker._compare("runtimeTargets", plan, checker._runtime_targets(), "native runtime targets")

        # Assert
        self.assertTrue(any("native runtime targets" in error for error in checker.errors))

    def test_first_release_runtime_targets_match_every_released_sdk_target(self) -> None:
        # Arrange
        checker = ReleaseScopeChecker(ROOT)
        host = checker._read_json("sdk/metadata/inventory/native-host-support.json")
        # Act
        selected = checker._runtime_targets()
        host_targets = {
            item["triple"]
            for item in host["targets"]
            if item.get("release", True)
        }

        # Assert
        self.assertEqual(set(selected), host_targets)
        self.assertEqual(len(selected), 6)
        self.assertEqual(
            set(selected),
            {
                "aarch64-apple-darwin",
                "x86_64-unknown-linux-gnu",
                "aarch64-unknown-linux-gnu",
                "x86_64-unknown-linux-musl",
                "aarch64-unknown-linux-musl",
                "x86_64-pc-windows-msvc",
            },
        )

    def test_sdk_supported_targets_match_released_inventory(self) -> None:
        checker = ReleaseScopeChecker(ROOT)
        host = checker._read_json("sdk/metadata/inventory/native-host-support.json")
        self.assertIsNotNone(host)
        released = {
            item["triple"]
            for item in host["targets"]
            if item.get("release", True)
        }
        conformance = checker._read_json("sdk/metadata/conformance/native-bridge-conformance.json")
        source = (ROOT / "sdk/typescript/packages/sdk/src/native-host-package.ts").read_text(
            encoding="utf-8"
        )
        match = re.search(
            r"NATIVE_BRIDGE_SUPPORTED_TARGETS\s*=\s*\[(.*?)\]\s*as const",
            source,
            re.DOTALL,
        )
        self.assertIsNotNone(match)
        supported = set(re.findall(r"'([^']+)'", match.group(1)))

        self.assertEqual(supported, released)
        self.assertIsNotNone(conformance)
        self.assertEqual(set(conformance["supportedTargets"]), released)
        self.assertNotIn("aarch64-pc-windows-msvc", supported)
        self.assertNotIn("x86_64-apple-darwin", supported)

    def test_first_release_registry_allowlist_contains_sdk_runtime_and_cargo_packages(self) -> None:
        checker = ReleaseScopeChecker(ROOT)

        self.assertEqual(
            checker._sdk_products(),
            [
                "@flektor-io/cli",
                "@flektor-io/cli-darwin-arm64",
                "@flektor-io/cli-linux-arm64-gnu",
                "@flektor-io/cli-linux-arm64-musl",
                "@flektor-io/cli-linux-x64-gnu",
                "@flektor-io/cli-linux-x64-musl",
                "@flektor-io/cli-win32-x64-msvc",
                "@flektor-io/runtime-darwin-arm64",
                "@flektor-io/runtime-linux-arm64-gnu",
                "@flektor-io/runtime-linux-arm64-musl",
                "@flektor-io/runtime-linux-x64-gnu",
                "@flektor-io/runtime-linux-x64-musl",
                "@flektor-io/runtime-win32-x64-msvc",
                "@flektor-io/sdk",
                "flektor-cli",
                "flektor-connector-decision-table",
                "flektor-connector-http",
                "flektor-connector-http-provider",
                "flektor-connector-s3",
                "flektor-connector-s3-provider",
                "flektor-contracts",
                "flektor-core",
                "flektor-host",
                "flektor-infrastructure-identity-oidc",
                "flektor-plugin-sdk",
                "flektor-runtime",
                "flektor-sdk",
            ],
        )

    def test_user_guide_deferred_capability_announcement_is_rejected(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            (root / "README.md").write_text(
                "Install an MCP server to query workflow state.\n", encoding="utf-8"
            )
            (root / "docs/guides").mkdir(parents=True)
            (root / "docs/getting-started").mkdir(parents=True)
            checker = ReleaseScopeChecker(root)

            # Act
            checker._check_guide_claims()

            # Assert
            self.assertEqual(
                checker.errors,
                ["Deferred capability announced in README.md:1"],
            )

    def test_user_guide_can_state_that_a_deferred_capability_is_unavailable(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory() as temporary_directory:
            root = Path(temporary_directory)
            (root / "README.md").write_text(
                "The MCP server is deferred for version 1.0.\n", encoding="utf-8"
            )
            (root / "docs/guides").mkdir(parents=True)
            (root / "docs/getting-started").mkdir(parents=True)
            checker = ReleaseScopeChecker(root)

            # Act
            checker._check_guide_claims()

            # Assert
            self.assertEqual(checker.errors, [])


class ReleaseReceiptTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.inventory, cls.planned = release_availability(ROOT, ROOT / "no-receipts")

    def setUp(self) -> None:
        self.report = copy.deepcopy(self.planned)

    def claims(self, kind: str, state: str, **changes: object) -> list[dict[str, object]]:
        return [
            {
                "kind": kind,
                "name": row["name"],
                "target": row["target"],
                "version": row["version"],
                "state": state,
                "digest": "sha256:" + hashlib.sha256(repr(row["name"]).encode()).hexdigest(),
                "evidence": "run 1",
                "consumerCheck": "run 2",
                **changes,
            }
            for row in self.report["artifacts"]
            if row["kind"] == kind and row["scope"] != "excluded"
        ]

    def apply(self, *claims: list[dict[str, object]]) -> list[str]:
        return apply_receipts(
            self.report,
            [
                {"schemaVersion": 1, "candidate": self.report["candidate"], "revision": "a" * 40, "artifacts": rows}
                for rows in claims
            ],
        )

    def test_a_deferred_product_can_be_validated_but_not_published(self) -> None:
        for row in self.report["artifacts"]:
            if row["kind"] == "cargo":
                row["scope"] = "deferred"
        self.assertEqual(self.apply(self.claims("cargo", "validated")), [])
        errors = self.apply(self.claims("cargo", "published"))
        self.assertEqual(len(errors), 13)
        self.assertTrue(all("publication is deferred" in error for error in errors))

    def test_the_sdk_cannot_be_published_before_its_runtime_packages(self) -> None:
        claims = self.claims("npm", "published")
        runtimes = [claim for claim in claims if claim["target"]]
        self.assertEqual(self.apply(runtimes[:-1]), [])
        self.assertEqual(
            self.apply([claim for claim in claims if claim["target"] is None]),
            [f"npm {runtimes[-1]['name']}: the SDK is published without this runtime package"],
        )
        self.assertEqual(self.apply(runtimes[-1:]), [])

    def test_an_unsupported_target_cannot_have_a_receipt(self) -> None:
        claim = self.claims("native-host", "built")[0] | {"target": "x86_64-apple-darwin"}
        self.assertEqual(
            self.apply([claim]),
            ["native-host flektor-native-host x86_64-apple-darwin: not in the release scope"],
        )

    def test_a_plugin_can_be_updated_apart_from_the_candidate(self) -> None:
        for row in self.report["artifacts"]:
            if row["name"] == "flektor-cache":
                row["version"] = "9.9.9"
        updated = [claim for claim in self.claims("connector", "published") if claim["name"] == "flektor-cache"]
        self.assertTrue(updated)
        self.assertEqual(self.apply(updated), [])
        page = render_availability(self.report)
        self.assertRegex(page, r"\| connector \| `flektor-cache` \| 9\.9\.9 \|.*published")
        self.assertIn(f"| cli | `flektorctl` | {self.report['candidate']} |", page)

    def test_contradictory_receipts_are_rejected(self) -> None:
        claim = self.claims("cli", "published")[0]
        cases = {
            f"differs from {claim['version']}": {"version": "9.9.9"},
            "SHA-256 digest": {"digest": "latest"},
            "evidence reference": {"evidence": " "},
            "clean consumer check": {"consumerCheck": None},
            "unknown state": {"state": "available"},
        }
        for message, change in cases.items():
            with self.subTest(message=message):
                errors = self.apply([claim | change])
                self.assertEqual(len(errors), 1)
                self.assertIn(message, errors[0])
        self.assertEqual(self.apply([claim]), [])
        errors = self.apply([claim | {"state": "withdrawn", "digest": "sha256:" + "0" * 64}])
        self.assertEqual(len(errors), 1)
        self.assertIn("different digests", errors[0])

    def test_receipts_of_an_earlier_release_do_not_describe_the_candidate(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            receipt = {"schemaVersion": 1, "candidate": "0.0.1", "revision": "a" * 40, "artifacts": []}
            Path(directory, "0.0.1-01.json").write_text(json.dumps(receipt), encoding="utf-8")
            report = release_availability(ROOT, Path(directory))[1]
            self.assertTrue(all(row["availability"] == "unknown" for row in report["artifacts"]))
            self.assertIn("Earlier releases with receipts, not repeated below: `0.0.1`.", render_availability(report))
            Path(directory, "9.9.9-01.json").write_text(json.dumps(receipt | {"candidate": "9.9.9"}), encoding="utf-8")
            with self.assertRaisesRegex(ReleaseVersionError, "receipt names candidate 9.9.9"):
                release_availability(ROOT, Path(directory))

    def test_the_latest_state_wins_in_any_receipt_order(self) -> None:
        built, published = self.claims("cli", "built"), self.claims("cli", "published")
        self.assertEqual(self.apply(published, built), [])
        reverse = self.report
        self.report = copy.deepcopy(self.planned)
        self.assertEqual(self.apply(built, published), [])
        self.assertEqual(self.report, reverse)
        self.assertEqual(render_availability(self.report), render_availability(reverse))
        self.assertTrue(
            all(row["availability"] == "unknown" for row in self.report["artifacts"] if row["kind"] != "cli")
        )

    def test_receipt_digests_match_the_candidate_archives(self) -> None:
        profile = self.inventory["artifactProfile"]
        planned = [row for row in self.report["artifacts"] if row["scope"] == "planned" and row["kind"] != "cargo"]
        names = {archive_name(row, profile) for row in planned}
        self.assertEqual(names, set().union(*expected_archives(self.inventory).values()))
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for row in self.report["artifacts"]:
                if row["kind"] == "cli":
                    (root / archive_name(row, profile)).write_bytes(b"archive")
            digest = "sha256:" + hashlib.sha256(b"archive").hexdigest()
            self.assertEqual(self.apply(self.claims("cli", "built", digest=digest)), [])
            self.assertEqual(check_receipt_digests(self.report, profile, root), [])
            changed, missing = sorted(root.iterdir())[:2]
            changed.write_bytes(b"other")
            missing.unlink()
            self.assertEqual(len(check_receipt_digests(self.report, profile, root)), 2)

    def test_receipt_files_are_read_with_a_closed_schema(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "receipt.json"
            receipt = {"schemaVersion": 1, "candidate": self.report["candidate"], "revision": "a" * 40,
                       "artifacts": self.claims("cli", "built")}
            path.write_text(json.dumps(receipt), encoding="utf-8")
            report = release_availability(ROOT, Path(directory))[1]
            self.assertEqual(sum(row["availability"] == "built" for row in report["artifacts"]), 6)
            path.write_text(json.dumps(receipt | {"note": "x"}), encoding="utf-8")
            with self.assertRaisesRegex(ReleaseVersionError, "receipt.json"):
                load_receipts(Path(directory))


if __name__ == "__main__":
    unittest.main()
