from __future__ import annotations

import re
import subprocess
import sys
import tempfile
import os
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/internal"))

from build_api_reference import ApiReferenceBuilder
from render_status import StatusRenderer


class GuideTests(unittest.TestCase):
    def test_guides_have_checklists_links_and_do_not_duplicate_reference_content(self) -> None:
        # Arrange
        guide_names = (
            "write-and-test-a-workflow.md",
            "write-a-connector.md",
            "debug-a-stuck-workflow.md",
            "production.md",
        )
        feature_reference = re.compile(r"\]\((\.\./features/[^)#]+)")

        # Act
        errors = []
        for name in guide_names:
            path = ROOT / "docs/guides" / name
            contents = path.read_text(encoding="utf-8")
            if "## Checklist" not in contents or len(contents.splitlines()) > 120:
                errors.append(f"{name}: missing concise checklist")
            if not feature_reference.search(contents):
                errors.append(f"{name}: missing feature reference")
            for destination in re.findall(r"\]\(([^)#]+)", contents):
                if "://" not in destination and not (path.parent / destination).is_file():
                    errors.append(f"{name}: broken link {destination}")

        # Assert
        self.assertEqual(errors, [])

    def test_debug_guide_operations_exist_in_operations_proto(self) -> None:
        # Arrange
        guide = (ROOT / "docs/guides/debug-a-stuck-workflow.md").read_text(encoding="utf-8")
        proto = (ROOT / "transport/proto/flektor_control_v1.proto").read_text(encoding="utf-8")
        methods = re.findall(r"\brpc\s+(\w+)\s*\(", proto)

        # Act
        documented = re.findall(r"ControlService\.(\w+)", guide)
        operations_exist = all(operation in methods for operation in documented)
        action_types_exist = all(f"message {action} {{}}" in proto for action in ("Pause", "Resume", "Cancel"))

        # Assert
        self.assertTrue(documented)
        self.assertTrue(operations_exist)
        self.assertTrue(action_types_exist)

    # Compiles the connector example in release-sized builds; the CI policy lane leaves it out.
    @unittest.skipIf(os.environ.get("FLEKTOR_SKIP_BUILD_TESTS") == "1", "build tests are disabled")
    def test_connector_guide_example_builds_outside_the_monorepo(self) -> None:
        # Arrange
        command = [
            "python3",
            "scripts/internal/verify_quickstarts.py",
            "--languages",
            "rust",
            "--include-connectors",
        ]

        # Act
        result = subprocess.run(command, cwd=ROOT, check=False)

        # Assert
        self.assertEqual(result.returncode, 0)

    def test_status_table_is_generated_and_check_fails_on_drift(self) -> None:
        # Arrange
        renderer = StatusRenderer(ROOT)

        # Act
        generated_errors = renderer.check()
        status_path = ROOT / "docs/reference/status.md"
        contents = status_path.read_text(encoding="utf-8")
        status_path.write_text(contents + "\nDrift.\n", encoding="utf-8")
        drift_errors = renderer.check()
        status_path.write_text(contents, encoding="utf-8")

        # Assert
        self.assertEqual(generated_errors, [])
        self.assertEqual(len(drift_errors), 1)

    def test_docs_site_builds_previews_without_replacing_the_release_site(self) -> None:
        # Arrange
        workflow = (ROOT / ".github/workflows/docs-site.yml").read_text(encoding="utf-8")
        builder = (ROOT / "scripts/internal/build_api_reference.py").read_text(encoding="utf-8")

        # Act
        required = (
            '"cargo", "doc"',
            "typedoc",
        )
        builds_supported = all(item in builder for item in required)
        dispatch_builds = "workflow_dispatch:" in workflow and "build:" in workflow
        deploy_is_release_only = "actions/deploy-pages" not in workflow and "release:" not in workflow

        # Assert
        self.assertTrue(builds_supported)
        self.assertNotIn("pdoc", builder)
        self.assertNotIn("dokkaGeneratePublicationHtml", builder)
        self.assertTrue(dispatch_builds)
        self.assertTrue(deploy_is_release_only)
        self.assertRegex(workflow, r"actions/upload-artifact@[0-9a-f]{40}\b")

    def test_api_reference_contains_only_supported_sdk_versions(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / "site"
            historical = output / "0.9.0"
            historical.mkdir(parents=True)
            (historical / "index.html").write_text("old release", encoding="utf-8")
            current = output / "1.0.0"
            current.mkdir()
            builder = ApiReferenceBuilder("v1.0.0", output, ROOT)

            # Act
            builder._write_index(current)
            builder._write_site_index()
            site_index = (output / "index.html").read_text(encoding="utf-8")
            api_index = (current / "index.html").read_text(encoding="utf-8")

            # Assert
            self.assertIn('href="latest/"', site_index)
            self.assertNotIn('href="0.9.0/"', site_index)
            self.assertIn('href="1.0.0/"', site_index)
            self.assertIn("rust/index.html", api_index)
            self.assertIn("typescript/index.html", api_index)
            self.assertNotIn("python/index.html", api_index)
            self.assertNotIn("jvm/index.html", api_index)
            self.assertNotIn("pkg.go.dev", api_index)

    def test_api_reference_is_a_preview_unless_it_is_built_for_a_release(self) -> None:
        for release, expected in ((False, "Preview"), (True, "Latest release")):
            with self.subTest(release=release), tempfile.TemporaryDirectory() as directory:
                output = Path(directory)
                builder = ApiReferenceBuilder("0.1.0", output, ROOT, release=release)

                builder._write_site_index()

                index = (output / "index.html").read_text(encoding="utf-8")
                self.assertIn(f">{expected} (0.1.0)</a>", index)
                self.assertEqual("not the documentation of a published release" in index, not release)

    def test_rust_reference_keeps_the_files_its_pages_load(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "demo.rs"
            source.write_text("//! Demo.\n/// A type.\npub struct A;\n", encoding="utf-8")
            subprocess.run(
                ["rustdoc", str(source), "--crate-name", "flektor_sdk", "-o", str(root / "doc")],
                check=True,
                capture_output=True,
            )
            site = root / "rust"

            # Act
            ApiReferenceBuilder("0.1.0", root / "site", ROOT)._copy_rustdoc(root / "doc", site)

            # Assert
            page = (site / "flektor_sdk/index.html").read_text(encoding="utf-8")
            loaded = [
                path
                for path in re.findall(r'(?:href|src)="(\.\./[^"#$]+\.\w+)[#"]', page)
                if not (site / "flektor_sdk" / path).resolve().is_file()
            ]
            self.assertIn("../static.files/", page)
            self.assertEqual(loaded, [])
            self.assertTrue((site / "index.html").is_file())

    def test_current_guides_do_not_name_an_unreleased_product_version(self) -> None:
        # The contract bundle is 1.0.0 already, but the product is not.
        claim = re.compile(r"\bFlektor(?:'s)? 1\.\d")
        guides = [
            path
            for directory in ("docs", "apps", "engine", "hosting", "infrastructure", "plugins", "sdk")
            for path in subprocess.check_output(
                ["git", "ls-files", f"{directory}/*.md"], cwd=ROOT, text=True
            ).splitlines()
            if not path.startswith(("docs/RFC/", "docs/analysis/", "docs/releasing/"))
        ]

        claims = [path for path in guides if claim.search((ROOT / path).read_text(encoding="utf-8"))]

        self.assertGreater(len(guides), 100)
        self.assertEqual(claims, [])

    def test_production_guide_documents_postgres_requirements_and_limits(self) -> None:
        # Arrange
        guide = (ROOT / "docs/guides/production.md").read_text(encoding="utf-8")

        # Act
        required = (
            "stateless and PostgreSQL durable profiles",
            "PostgreSQL 16 or later",
            "PostgreSQL is Flektor 0.1.0's only durable execution backend",
            "../operations/data-handling.md",
        )
        present = [text in guide for text in required]

        # Assert
        self.assertEqual(present, [True, True, True, True])


if __name__ == "__main__":
    unittest.main()
