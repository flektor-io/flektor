from __future__ import annotations

import os
import json
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from quickstarts.artifacts import ArtifactBuilder
from quickstarts.artifacts import RUST_PUBLIC_PACKAGES
from quickstarts.models import ArtifactSet, ExternalProject
from quickstarts.projects import (
    ProjectBoundary,
    ProjectInstaller,
    npm_uses_install_script_policy,
    replace_published_rust_sdk_dependency,
)
from quickstarts.snippets import DocSnippet, DocSnippetRunner
from quickstarts.verifier import STABLE_LANGUAGES, QuickstartVerifier


ROOT = Path(__file__).resolve().parents[2]


class QuickstartVerificationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.verifier = QuickstartVerifier(STABLE_LANGUAGES)

    def test_quickstart_projects_exist_with_own_manifests_and_identical_workflow(self) -> None:
        # Arrange
        manifests = {
            "rust": ("Cargo.toml",),
            "typescript": ("package.json",),
        }

        # Act
        self.verifier._validate_repository_examples()

        # Assert
        workflow = (ROOT / "examples/quickstart/workflow.yaml").read_bytes()
        expected = (ROOT / "examples/quickstart/expected.json").read_bytes()
        for spec in self.verifier.specs:
            for manifest in manifests[spec.language]:
                self.assertTrue((spec.project / manifest).is_file())
            self.assertEqual((spec.project / "workflow.yaml").read_bytes(), workflow)
            self.assertEqual((spec.project / "expected.json").read_bytes(), expected)

    def test_testing_workflow_is_shared_by_both_sdk_examples(self) -> None:
        fixtures = (
            "testing-workflow.yaml",
            "testing-delay-workflow.yaml",
            "testing-compensation-workflow.yaml",
        )
        self.assertTrue((ROOT / "examples/quickstart/rust/tests/workflow_testing.rs").is_file())
        self.assertTrue(
            (ROOT / "examples/quickstart/typescript/src/testing.test.js").is_file()
        )
        for fixture in fixtures:
            with self.subTest(fixture=fixture):
                source = ROOT / "examples/quickstart/rust" / fixture
                self.assertEqual(
                    source.read_bytes(),
                    (ROOT / "examples/quickstart/typescript" / fixture).read_bytes(),
                )

    def test_stable_guide_code_matches_examples(self) -> None:
        # Arrange
        guides = [self.verifier.guide_root / f"{language}.md" for language in STABLE_LANGUAGES]

        # Act
        snippets = [self.verifier.snippets.extract(guide) for guide in guides]

        # Assert
        self.verifier._validate_repository_examples()
        self.assertEqual([len(items) for items in snippets], [1] * len(STABLE_LANGUAGES))

    def test_rust_guide_manifest_matches_published_quickstart_dependencies(self) -> None:
        # Arrange
        rust_spec = next(spec for spec in self.verifier.specs if spec.language == "rust")

        # Act
        self.verifier._validate_rust_guide_manifest(rust_spec)

        # Assert
        self.assertTrue((rust_spec.project / "Cargo.toml").is_file())

    def test_rust_connector_project_skips_quickstart_only_test_target(self) -> None:
        # Arrange
        installer = ProjectInstaller(ROOT, ProjectBoundary(ROOT))
        quickstart = ROOT / "examples/quickstart/rust"
        connector = ROOT / "examples/connectors/minimal-rust"

        # Act
        quickstart_commands = installer._rust_commands(quickstart)
        connector_commands = installer._rust_commands(connector)

        # Assert
        self.assertEqual(
            quickstart_commands,
            (
                ("cargo", "test", "--offline", "--locked", "--test", "workflow_testing"),
                ("cargo", "test", "--offline", "--locked", "--test", "consumer_tasks"),
                ("cargo", "run", "--offline", "--locked"),
            ),
        )
        self.assertEqual(connector_commands, (("cargo", "run", "--offline", "--locked"),))

    def test_rust_quickstart_caret_requirement_can_be_replaced_with_published_artifact_path(self) -> None:
        # Arrange
        manifest = '[dependencies]\nflektor-sdk = "1.0"\n'

        # Act
        rewritten = replace_published_rust_sdk_dependency(manifest, '"/external/flektor-sdk"')

        # Assert
        self.assertEqual(rewritten, '[dependencies]\nflektor-sdk = { path = "/external/flektor-sdk" }\n')

    def test_rust_quickstart_replaces_the_dependency_and_its_testing_variant(self) -> None:
        # Arrange
        manifest = (
            '[dependencies]\nflektor-sdk = { version = "0.1", features = ["runtime"] }\n'
            '[dev-dependencies]\nflektor-sdk = { version = "0.1", features = ["testing"] }\n'
        )

        # Act
        rewritten = replace_published_rust_sdk_dependency(manifest, '"/external/flektor-sdk"')

        # Assert
        self.assertNotIn("version", rewritten)
        self.assertEqual(rewritten.count('path = "/external/flektor-sdk"'), 2)

    def test_rust_artifact_packages_the_six_direct_owners_in_dependency_order(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory(prefix="flektor-quickstart-artifacts-") as temporary:
            root = Path(temporary)
            output = root / "output"
            output.mkdir()
            for package in RUST_PUBLIC_PACKAGES:
                manifest = root / ArtifactBuilder._manifest_path(package)
                manifest.parent.mkdir(parents=True, exist_ok=True)
                manifest.write_text(
                    f'[package]\nname = "{package}"\nversion = "0.1.0"\n',
                    encoding="utf-8",
                )
            packages = root / "target/package"
            packages.mkdir(parents=True)
            builder = ArtifactBuilder(root, output)

            def package_owner(command: list[str], **_options: object) -> None:
                package = command[command.index("--package") + 1]
                (packages / f"{package}-0.1.0.crate").touch()

            # Act
            with patch.object(builder, "_run", side_effect=package_owner) as run:
                artifact = builder._build_rust()

            # Assert
            self.assertEqual(
                [call.args[0][call.args[0].index("--package") + 1] for call in run.call_args_list],
                list(RUST_PUBLIC_PACKAGES),
            )
            self.assertEqual(
                sorted(path.name for path in artifact.glob("*.crate")),
                sorted(f"{package}-0.1.0.crate" for package in RUST_PUBLIC_PACKAGES),
            )

    def test_rust_guide_manifest_rejects_unverified_storage_features(self) -> None:
        # Arrange
        guide_manifest = """
[dependencies]
flektor-sdk = { version = \"=1.0.0\", default-features = false, features = [\"protocol\", \"yaml\"] }
"""
        project_manifest = guide_manifest.replace('"yaml"]', '"yaml", "postgres"]')

        # Act
        with self.assertRaisesRegex(ValueError, "dependencies differ"):
            QuickstartVerifier._validate_rust_manifest_dependencies(
                guide_manifest, project_manifest
            )

    def test_npm_11_explicitly_allows_the_koffi_native_install_script(self) -> None:
        self.assertTrue(npm_uses_install_script_policy("11.19.1"))

    def test_npm_10_keeps_its_automatic_dependency_install_script_behavior(self) -> None:
        self.assertFalse(npm_uses_install_script_policy("10.9.4"))

    def test_typescript_quickstart_uses_an_isolated_runtime_cache(self) -> None:
        # Arrange
        spec = next(spec for spec in self.verifier.specs if spec.language == "typescript")
        installer = ProjectInstaller(ROOT, ProjectBoundary(ROOT))
        artifact = Path("/tmp/flektor-sdk.tgz")
        with tempfile.TemporaryDirectory(prefix="flektor-quickstart-prepare-") as temporary:
            temporary_root = Path(temporary)

            # Act
            with patch.object(installer, "_install", return_value=(("npm", "start"),)):
                project = installer.prepare(
                    spec, temporary_root, ArtifactSet({"typescript": artifact})
                )

            # Assert
            self.assertEqual(
                project.environment["FLEKTOR_CACHE_DIR"],
                str(temporary_root / "runtime-cache"),
            )

    def test_rust_quickstart_runs_with_the_default_stack(self) -> None:
        # Arrange
        spec = next(spec for spec in self.verifier.specs if spec.language == "rust")
        installer = ProjectInstaller(ROOT, ProjectBoundary(ROOT))
        artifact = Path("/tmp/flektor-sdk.crate")
        with tempfile.TemporaryDirectory(prefix="flektor-quickstart-prepare-") as temporary:
            temporary_root = Path(temporary)

            # Act
            with patch.dict(os.environ, {}, clear=True), patch.object(
                installer, "_install", return_value=(("cargo", "test"),)
            ):
                project = installer.prepare(
                    spec, temporary_root, ArtifactSet({"rust": artifact})
                )

            # Assert
            self.assertNotIn("RUST_MIN_STACK", project.environment)

    def test_typescript_artifact_refreshes_generated_contracts_and_wasm_before_build(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory(prefix="flektor-quickstart-artifacts-") as temporary:
            output = Path(temporary)
            builder = ArtifactBuilder(ROOT, output)

            def package_sdk(command: list[str], **_options: object) -> SimpleNamespace:
                destination = Path(command[command.index("--pack-destination") + 1])
                archive = destination / "flektor-io-sdk-1.0.0.tgz"
                archive.touch()
                return SimpleNamespace(
                    stdout=json.dumps([{"filename": archive.name}]),
                )

            # Act
            with (
                patch.object(builder, "_run") as run,
                patch("quickstarts.artifacts.subprocess.run", side_effect=package_sdk),
            ):
                builder._build_typescript()

            # Assert
            self.assertEqual(
                [call.args[0] for call in run.call_args_list],
                [
                    ["bun", "install", "--frozen-lockfile"],
                    ["bun", "run", "generate"],
                    ["bun", "run", "generate:wasm"],
                    ["bun", "run", "generate:wasm-kernel"],
                    ["bun", "run", "build"],
                ],
            )

    def test_example_with_monorepo_path_fails_verification(self) -> None:
        # Arrange
        boundary = ProjectBoundary(ROOT)
        with tempfile.TemporaryDirectory(prefix="flektor-quickstart-boundary-") as temporary:
            project = Path(temporary)
            (project / "Cargo.toml").write_text(
                f'# checkout: {ROOT}\n', encoding="utf-8"
            )

            # Act
            error = None
            try:
                boundary.validate(project)
            except ValueError as caught:
                error = caught

            # Assert
            self.assertIsNotNone(error)
            self.assertIn("references the repository checkout", str(error))

    def test_run_marked_snippets_extract_only_marked_blocks(self) -> None:
        # Arrange
        runner = DocSnippetRunner()
        with tempfile.TemporaryDirectory(prefix="flektor-quickstart-doc-") as temporary:
            guide = Path(temporary) / "guide.md"
            guide.write_text(
                "```python\nignored = True\n```\n\n"
                "<!-- run -->\n```python\nprint('verified')\n```\n",
                encoding="utf-8",
            )

            # Act
            snippets = runner.extract(guide)

            # Assert
            self.assertEqual(len(snippets), 1)
            self.assertEqual(snippets[0].language, "python")
            self.assertEqual(snippets[0].code, "print('verified')\n")

    def test_run_marked_snippet_executes_from_external_project(self) -> None:
        # Arrange
        runner = DocSnippetRunner()
        with tempfile.TemporaryDirectory(prefix="flektor-quickstart-run-") as temporary:
            root = Path(temporary)
            project = ExternalProject(
                language="python",
                root=root,
                source=root / "main.py",
                commands=((sys.executable, "main.py"),),
                environment=os.environ.copy(),
            )

            # Act
            output = runner.run(DocSnippet("python", "print('verified')\n"), project)

            # Assert
            self.assertEqual(output.strip(), "verified")

    def test_failing_run_marked_snippet_breaks_verification(self) -> None:
        # Arrange
        runner = DocSnippetRunner()
        with tempfile.TemporaryDirectory(prefix="flektor-quickstart-failure-") as temporary:
            root = Path(temporary)
            project = ExternalProject(
                language="python",
                root=root,
                source=root / "main.py",
                commands=((sys.executable, "main.py"),),
                environment=os.environ.copy(),
            )

            # Act
            error = None
            try:
                runner.run(DocSnippet("python", "raise SystemExit(1)\n"), project)
            except RuntimeError as caught:
                error = caught

            # Assert
            self.assertIsNotNone(error)
            self.assertIn("quickstart command failed", str(error))

    def test_readme_links_each_quickstart(self) -> None:
        # Arrange
        readme = (ROOT / "README.md").read_text(encoding="utf-8")

        # Act
        linked = [
            f"docs/getting-started/{language}.md" in readme for language in STABLE_LANGUAGES
        ]

        # Assert
        self.assertTrue(all(linked))

    def test_quickstarts_workflow_runs_stable_sdks_in_the_nightly_run(self) -> None:
        # Arrange
        workflow = (ROOT / ".github/workflows/sdk-quality.yml").read_text(encoding="utf-8")
        quickstarts_job = workflow.split("  quickstarts:\n", maxsplit=1)[1].split(
            "\n  package-native-bridge:", maxsplit=1
        )[0]

        # Act
        runs_nightly = "\n  schedule:\n" in workflow
        skips_pull_requests = "github.event_name != 'pull_request'" in quickstarts_job
        verifies_stable_sdks = (
            "run: python3 scripts/internal/verify_quickstarts.py --languages rust typescript"
            in quickstarts_job
        )

        # Assert
        self.assertTrue(runs_nightly)
        self.assertTrue(skips_pull_requests)
        self.assertTrue(verifies_stable_sdks)


if __name__ == "__main__":
    unittest.main()
