from __future__ import annotations

import json
import tempfile
import tomllib
import unittest
from datetime import date
from pathlib import Path

from check_licenses_ecosystems import LicenseReport
from third_party_licenses import (
    CargoAboutCollector,
    ComponentIdentity,
    Ecosystem,
    LicenseException,
    LicenseExpressionReader,
    LicensePolicy,
    LicenseTextReader,
    NoticeComponent,
    NoticeDocument,
    TypeScriptCollector,
    tomllib,
)


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]


class ThirdPartyLicenseTests(unittest.TestCase):
    def test_typescript_notice_collector_reads_the_published_package_dependencies(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            package = root / "sdk/typescript/packages/sdk"
            dependency = root / "sdk/typescript/node_modules/alpha"
            package.mkdir(parents=True)
            dependency.mkdir(parents=True)
            (package / "package.json").write_text(
                json.dumps({"dependencies": {"alpha": "1.0.0"}}), encoding="utf-8"
            )
            (dependency / "package.json").write_text(
                json.dumps({"name": "alpha", "version": "1.0.0", "license": "MIT"}),
                encoding="utf-8",
            )
            (dependency / "LICENSE").write_text(
                "MIT License\n\nPermission is hereby granted, free of charge.", encoding="utf-8"
            )

            components = TypeScriptCollector(root, LicensePolicy(("MIT",)), {}).collect()

        self.assertEqual(
            [component.identity for component in components],
            [ComponentIdentity("alpha", "1.0.0")],
        )

    def test_typescript_notices_do_not_depend_on_the_host(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            packages = {
                "sdk/typescript/packages/sdk": {"dependencies": {"native": "1.0.0"}},
                "sdk/typescript/node_modules/native": {
                    "name": "native", "version": "1.0.0", "license": "MIT",
                    "optionalDependencies": {"native-linux-x64": "1.0.0"},
                },
                "sdk/typescript/node_modules/native-linux-x64": {
                    "name": "native-linux-x64", "version": "1.0.0", "license": "MIT",
                    "os": ["linux"], "cpu": ["x64"],
                },
            }
            for directory, package in packages.items():
                (root / directory).mkdir(parents=True)
                (root / directory / "package.json").write_text(json.dumps(package), encoding="utf-8")
                (root / directory / "LICENSE").write_text("MIT License", encoding="utf-8")

            # Act
            components = TypeScriptCollector(root, LicensePolicy(("MIT",)), {}).collect()

        # Assert
        self.assertEqual([component.identity.name for component in components], ["native"])

    def test_license_inference_and_policy_select_allowed_spdx_choices(self) -> None:
        texts = {
            "MIT-0": "MIT No Attribution\n\nPermission is hereby granted, free of charge.",
            "ISC": "Permission to use, copy, modify, and/or distribute this software for any purpose with or without fee is hereby granted, provided that the above copyright notice and this permission notice appear in all copies.",
            "0BSD": "Permission to use, copy, modify, and/or distribute this software for any purpose with or without fee is hereby granted.",
            "BSD-2-Clause": "Redistribution and use in source and binary forms, with or without modification, are permitted.",
            "BSD-3-Clause": "Redistribution and use in source and binary forms, with or without modification, are permitted. Neither the name of the project nor the names of its contributors may be used.",
        }

        inferred = {name: LicenseExpressionReader.infer(text) for name, text in texts.items()}
        policy = LicensePolicy(
            ("0BSD", "Apache-2.0", "Apache-2.0 WITH LLVM-exception", "MIT", "BSD-3-Clause", "ISC")
        )

        self.assertEqual(inferred, {name: name for name in texts})
        self.assertEqual(policy.choose("Apache-2.0 OR MIT"), "MIT")
        self.assertIsNone(policy.choose("LGPL-2.1-or-later"))
        self.assertIsNone(policy.choose(None))
        self.assertEqual(policy.choose("ISC AND (Apache-2.0 OR ISC)"), "ISC")

    def test_license_reader_does_not_return_a_different_license_choice(self) -> None:
        with tempfile.TemporaryDirectory() as temporary_directory:
            package = Path(temporary_directory)
            (package / "LICENSE-Apache").write_text(
                "Apache License\nVersion 2.0, January 2004", encoding="utf-8"
            )
            selected = LicenseTextReader().read_directory_for(package, "MIT")
        self.assertIsNone(selected)

    def test_deny_and_cargo_about_share_the_allowed_license_list(self) -> None:
        deny = tomllib.loads((REPOSITORY_ROOT / "deny.toml").read_text(encoding="utf-8"))
        about = tomllib.loads((REPOSITORY_ROOT / "about.toml").read_text(encoding="utf-8"))
        allowed = set(deny["licenses"]["allow"])

        self.assertFalse({"LGPL-2.1-or-later", "BSL-1.0"}.intersection(allowed))
        self.assertEqual(allowed, set(about["accepted"]))
        self.assertIn("CDLA-Permissive-2.0", allowed)

    def test_rust_license_exception_is_limited_by_package_version_and_ecosystem(self) -> None:
        policy = LicensePolicy.from_deny_file(REPOSITORY_ROOT / "deny.toml")
        identity = ComponentIdentity("xxhash-rust", "0.8.21")

        selected = policy.choose("BSL-1.0", identity, Ecosystem.RUST, date(2026, 11, 3))
        wrong_version = policy.choose(
            "BSL-1.0", ComponentIdentity("xxhash-rust", "0.8.20"), Ecosystem.RUST, date(2026, 11, 3)
        )
        wrong_ecosystem = policy.choose("BSL-1.0", identity, Ecosystem.TYPESCRIPT, date(2026, 11, 3))
        expired = policy.choose("BSL-1.0", identity, Ecosystem.RUST, date(2027, 5, 4))

        self.assertEqual(selected, "BSL-1.0")
        self.assertIsNone(wrong_version)
        self.assertIsNone(wrong_ecosystem)
        self.assertIsNone(expired)

    def test_rust_exceptions_equal_the_ones_in_the_dependency_policy(self) -> None:
        deny = tomllib.loads((REPOSITORY_ROOT / "deny.toml").read_text(encoding="utf-8"))
        policy = tomllib.loads((REPOSITORY_ROOT / "license-policy.toml").read_text(encoding="utf-8"))

        allowed = {(item["crate"], license_id) for item in deny["licenses"]["exceptions"] for license_id in item["allow"]}
        mirrored = {
            (f"{item['name']}@{item['version']}", item["license"])
            for item in policy["exceptions"]
            if item["ecosystem"] == "Rust"
        }

        self.assertEqual(mirrored, allowed)

    def test_cargo_notice_collector_applies_rust_component_exceptions(self) -> None:
        exception = LicenseException(
            Ecosystem.RUST,
            "xxhash-rust",
            "0.8.21",
            "BSL-1.0",
            "scoped test exception",
            date(2099, 1, 1),
        )
        collector = CargoAboutCollector(REPOSITORY_ROOT, LicensePolicy(("MIT",), (exception,)))
        crate = {"name": "xxhash-rust", "version": "0.8.21", "source": "registry", "authors": []}
        collector._cache[(REPOSITORY_ROOT / "Cargo.toml", (), None)] = {
            "crates": [{"package": crate, "license": "BSL-1.0"}],
            "licenses": [
                {
                    "id": "BSL-1.0",
                    "text": "Boost Software License - Version 1.0",
                    "used_by": [{"crate": crate}],
                }
            ],
        }

        components = collector.collect(REPOSITORY_ROOT / "Cargo.toml")
        self.assertEqual([component.license_id for component in components], ["BSL-1.0"])

    def test_notice_writer_deduplicates_identical_license_text_and_sorts_components(self) -> None:
        license_text = "MIT License\n\nCopyright (c) Example"
        document = NoticeDocument(
            [
                NoticeComponent(ComponentIdentity("zeta", "2.0"), Ecosystem.RUST, "MIT", (), license_text),
                NoticeComponent(ComponentIdentity("alpha", "1.0"), Ecosystem.TYPESCRIPT, "MIT", (), license_text),
            ]
        )

        rendered = document.render()
        self.assertLess(rendered.index("alpha 1.0"), rendered.index("zeta 2.0"))
        self.assertEqual(rendered.count("[MIT]"), 1)
        self.assertEqual(rendered.count("MIT License"), 1)

    def test_license_report_audits_rust_and_typescript_artifacts(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            write_sbom(root / "rust-flektor-sdk.cdx.json", "flektor-sdk")
            write_sbom(root / "npm-sdk.cdx.json", "@flektor-io/sdk")
            report = LicenseReport(LicensePolicy(("MIT", "Apache-2.0"))).build(
                root, generated_at="2026-10-05"
            )

        self.assertEqual({item["ecosystem"] for item in report["artifacts"]}, {"Rust", "TypeScript"})
        self.assertEqual(report["generatedDate"], "2026-10-05")
        self.assertEqual(report["licenseCounts"], {"MIT": 4})

    def test_license_report_rejects_an_unknown_component_license(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            write_sbom(root / "rust-flektor-sdk.cdx.json", "flektor-sdk")
            unknown = {
                "metadata": {"component": {"name": "@flektor-io/sdk", "version": "1.0.0", "licenses": [{"license": {"id": "MIT"}}]}},
                "components": [{"name": "unknown-dependency", "version": "0.1", "licenses": []}],
            }
            (root / "npm-sdk.cdx.json").write_text(json.dumps(unknown), encoding="utf-8")

            with self.assertRaisesRegex(ValueError, "unknown or disallowed license UNKNOWN"):
                LicenseReport(LicensePolicy(("MIT", "Apache-2.0"))).build(root, generated_at="2026-10-05")


def write_sbom(path: Path, name: str) -> None:
    document = {
        "metadata": {"component": {"name": name, "version": "1.0.0", "licenses": [{"license": {"id": "MIT"}}]}},
        "components": [{"name": "dependency", "version": "2.0", "licenses": [{"expression": "Apache-2.0 OR MIT"}]}],
    }
    path.write_text(json.dumps(document), encoding="utf-8")


if __name__ == "__main__":
    unittest.main()
