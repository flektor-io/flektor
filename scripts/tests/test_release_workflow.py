from __future__ import annotations

import importlib.util
import json
import os
import re
import subprocess
import sys
import tempfile
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from threading import Thread

import yaml


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
DOWNLOAD_ARTIFACT_REF = "actions/download-artifact@9000827ccba6bdab643e8b6fd33ac0654aef8333"
UPLOAD_ARTIFACT_REF = "actions/upload-artifact@cf430e030ddbb5b0abf93d22962f4752f3646cd9"
PUBLICATION_JOBS = {
    "publish-crates",
    "promote-npm",
    "prepare-draft-release",
    "sign-release-artifacts",
    "publish-release-assets",
    "publish-native-runtimes",
    "publish-audit-report",
    "publish-npm",
    "publish-plugins",
    "verify-published-artifacts",
    "deploy-plugin-registry",
    "finalize-release",
}
PLUGIN_BUILD_SPEC = importlib.util.spec_from_file_location(
    "flektor_build_plugin_sidecars",
    Path(__file__).resolve().parents[1] / "release/build_plugin_sidecars.py",
)
assert PLUGIN_BUILD_SPEC is not None and PLUGIN_BUILD_SPEC.loader is not None
PLUGIN_BUILD = importlib.util.module_from_spec(PLUGIN_BUILD_SPEC)
PLUGIN_BUILD_SPEC.loader.exec_module(PLUGIN_BUILD)


def simulate_release_jobs(
    jobs: dict[str, dict], confirm: str, failed: frozenset[str] = frozenset(), reuse_build_run_id: str = ""
) -> dict[str, str]:
    """Return each job result under the GitHub Actions rules for `needs` and `if`.

    Without a status function, GitHub adds `success()`, which also inspects indirect dependencies:
    one skipped ancestor skips the job.
    """
    results: dict[str, str] = {}
    ancestors: dict[str, set[str]] = {}

    def run(name: str) -> None:
        if name in results:
            return
        needs = jobs[name].get("needs", [])
        needs = [needs] if isinstance(needs, str) else needs
        for need in needs:
            run(need)
        ancestors[name] = set(needs).union(*(ancestors[need] for need in needs))
        succeeded = all(results[ancestor] == "success" for ancestor in ancestors[name])
        condition = str(jobs[name].get("if", "success()")).strip()
        condition = condition.removeprefix("${{").removesuffix("}}").strip()
        if not re.search(r"\b(always|cancelled|failure|success)\(\)", condition):
            condition = f"success() && ({condition})"
        condition = re.sub(r"needs(?:\.([\w-]+)|\['([\w-]+)'\])\.result", r"needs['\1\2']", condition)
        condition = condition.replace("inputs.confirm", "confirm")
        condition = condition.replace("inputs.reuse_build_run_id", "reuse_build_run_id")
        condition = condition.replace("&&", " and ").replace("||", " or ")
        condition = re.sub(r"!(?!=)", " not ", condition)
        scope = {
            "__builtins__": {},
            "always": lambda: True,
            "cancelled": lambda: False,
            "failure": lambda: any(results[ancestor] == "failure" for ancestor in ancestors[name]),
            "success": lambda: succeeded,
            "confirm": confirm,
            "reuse_build_run_id": reuse_build_run_id,
            "needs": {need: results[need] for need in needs},
        }
        selected = eval(" ".join(condition.split()), scope)
        results[name] = "skipped" if not selected else "failure" if name in failed else "success"

    for job in jobs:
        run(job)
    return results


class ReleaseWorkflowTests(unittest.TestCase):
    def test_macos_bridges_are_postprocessed_before_upload_and_required_for_assembly(self) -> None:
        workflow = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )
        native_steps = workflow["jobs"]["native-hosts"]["steps"]
        build = next(step for step in native_steps if step.get("name") == "Build release bridge library")
        postprocess = next(
            step for step in native_steps if step.get("name") == "Strip, sign and verify macOS bridge library"
        )
        upload_index = next(
            index
            for index, step in enumerate(native_steps)
            if step.get("name") == "Upload native bridge artifact"
        )
        self.assertNotIn("CARGO_PROFILE_RELEASE_STRIP=none", build["run"])
        self.assertIn("-apple-darwin", postprocess["if"])
        self.assertIn("postprocess_darwin_library", postprocess["run"])
        self.assertLess(native_steps.index(build), native_steps.index(postprocess))
        self.assertLess(native_steps.index(postprocess), upload_index)
        self.assertEqual(workflow["jobs"]["validate"]["env"]["FLEKTOR_DARWIN_ARTIFACT_PREPARED"], "1")

    def test_service_profile_e2e_packages_matching_universal_artifacts(self) -> None:
        script = (REPOSITORY_ROOT / "scripts/tests/run_service_profile_e2e.sh").read_text(
            encoding="utf-8"
        )

        self.assertIn("--features universal --lib --bin flektor-engine-host", script)
        self.assertIn("-p flektor-app-process-launcher --bin flektor-process-host", script)
        self.assertIn("f'{target}/universal'", script)
        self.assertIn("FLEKTOR_SKIP_NATIVE_BUILD", script)

    def test_release_build_step_uses_the_thin_process_launcher_and_runs_its_protocol_test(self) -> None:
        workflow = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )
        steps = workflow["jobs"]["native-hosts"]["steps"]
        launcher = next(step for step in steps if step.get("name") == "Build release process Host executable")

        self.assertIn("cargo build -p flektor-app-process-launcher", launcher["run"])
        self.assertIn("cargo test -p flektor-app-process-launcher --test managed_process", launcher["run"])
        self.assertIn("FLEKTOR_LOOPBACK_LIBRARY", launcher["env"])
        self.assertEqual(sum(job.get("name") == "Build release process Host executable" for job in steps), 1)

    def test_musl_targets_use_alpine_build_and_installed_sdk_smokes(self) -> None:
        release = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )
        sdk_quality = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/sdk-quality.yml").read_text(encoding="utf-8")
        )
        turbo = json.loads((REPOSITORY_ROOT / "sdk/typescript/turbo.json").read_text(encoding="utf-8"))

        alpine_build = next(
            step
            for step in release["jobs"]["native-hosts"]["steps"]
            if step.get("name") == "Build and test the musl native Host in Alpine"
        )
        smoke_job = sdk_quality["jobs"]["sdk-musl-consumer-smokes"]
        smoke_step = next(
            step
            for step in smoke_job["steps"]
            if step.get("name") == "Build the musl bridge and smoke the installed SDK in Alpine"
        )
        cli_job = release["jobs"]["build-cli"]
        cli_musl_build = next(
            step for step in cli_job["steps"]
            if step.get("name") == "Build the release CLI"
        )

        self.assertIn("-unknown-linux-musl", alpine_build["if"])
        self.assertIn("scripts/release/build_native_host_alpine.sh", alpine_build["run"])
        self.assertEqual(smoke_job["runs-on"], "${{ matrix.runner }}")
        self.assertEqual(smoke_job["strategy"]["matrix"], "${{ fromJSON(needs.changes.outputs.musl_smokes) }}")
        self.assertIn("scripts/tests/run_musl_sdk_smoke.sh", smoke_step["run"])
        smoke_script = (REPOSITORY_ROOT / "scripts/tests/run_musl_sdk_smoke.sh").read_text(encoding="utf-8")
        alpine_script = (REPOSITORY_ROOT / "scripts/release/build_native_host_alpine.sh").read_text(encoding="utf-8")
        cli_alpine_script = (REPOSITORY_ROOT / "scripts/release/build_cli_alpine.sh").read_text(encoding="utf-8")
        glibc_script = (REPOSITORY_ROOT / "scripts/release/build_native_host_glibc.sh").read_text(encoding="utf-8")
        binaryen_installer = (REPOSITORY_ROOT / "scripts/toolchain/install_binaryen.sh").read_text(encoding="utf-8")
        self.assertIn("smoke-installed-package.mjs\" \"$pack_dir/smoke-installed-package.mjs\"", smoke_script)
        self.assertIn("FLEKTOR_SKIP_MUSL_BUILD", smoke_script)
        self.assertIn('"$target" universal "$source_revision"', smoke_script)
        self.assertIn("/universal/$target/release/libflektor_host_loopback.so", smoke_script)
        self.assertIn("/universal/$target/release/flektor-process-host", smoke_script)
        self.assertIn("FLEKTOR_CARGO_BUILD_JOBS", alpine_script)
        self.assertIn('"CARGO_BUILD_JOBS=$cargo_build_jobs"', alpine_script)
        self.assertIn("build_cli_alpine.sh", cli_musl_build["run"])
        self.assertIn("protobuf-dev", cli_alpine_script)
        self.assertIn("cargo build --package flektor-cli", cli_alpine_script)
        for script in (alpine_script, cli_alpine_script):
            self.assertIn('trap "chown -R $HOST_UID:$HOST_GID', script)
            self.assertIn('--env HOST_UID="$(id -u)"', script)
        self.assertIn("protoc-33.0-linux-$protoc_arch.zip", glibc_script)
        self.assertIn("4b96bc91f8b54d829b8c3ca2207ff1ceb774843321e4fa5a68502faece584272", glibc_script)
        self.assertIn('grep -Fx "libprotoc 33.0"', glibc_script)
        self.assertIn("runuser --user flektor-builder", glibc_script)
        self.assertTrue(any(step.get("uses") == "./.github/actions/install-protoc" for step in cli_job["steps"]))
        self.assertIn('Linux/aarch64)', binaryen_installer)
        self.assertIn("binaryen-version_${version}-aarch64-linux.tar.gz", binaryen_installer)
        self.assertIn("89c07ea56faf38d0fbecf36ca8ec0721756716185f265b568e133d427f299bf8", binaryen_installer)
        self.assertEqual(
            set(turbo["tasks"]["@flektor-io/sdk#build"]["passThroughEnv"]),
            {
                "FLEKTOR_BRIDGE_LIBRARIES",
                "FLEKTOR_PROCESS_HOSTS",
                "FLEKTOR_SKIP_NATIVE_BUILD",
                "FLEKTOR_SOURCE_REVISION",
            },
        )

    def test_registry_verification_waits_for_a_new_version(self) -> None:
        # Arrange
        jobs = yaml.safe_load((REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8"))["jobs"]
        script = next(
            step["run"] for step in jobs["verify-published-artifacts"]["steps"]
            if step.get("name") == "Download and verify the published SDK and native runtime artifacts"
        )
        declaration = next(line for line in script.splitlines() if line.startswith("fetch=("))
        statuses = [404, 404, 200]
        requests: list[int] = []

        class Registry(BaseHTTPRequestHandler):
            def do_GET(self) -> None:
                status = statuses[len(requests)]
                requests.append(status)
                self.send_response(status)
                self.end_headers()
                self.wfile.write(b"published")

            def log_message(self, *_: object) -> None:
                pass

        with HTTPServer(("127.0.0.1", 0), Registry) as server:
            Thread(target=server.serve_forever, daemon=True).start()

            # Act
            result = subprocess.run(
                ["bash", "-euc", declaration.replace("--retry-delay 20", "--retry-delay 1")
                 + f'\n"${{fetch[@]}}" http://127.0.0.1:{server.server_port}/package'],
                check=True, capture_output=True, text=True,
            )
            server.shutdown()

        # Assert
        self.assertEqual(requests, statuses)
        self.assertTrue(result.stdout.endswith("published"))
        self.assertEqual(script.count('"${fetch[@]}"'), 5)
        self.assertNotIn("curl", script.replace(declaration, ""))

    def test_alpine_builds_compile_with_jemalloc(self) -> None:
        for script in ("build_cli_alpine.sh", "build_native_host_alpine.sh", "build_plugin_sidecars_alpine.sh"):
            with self.subTest(script=script):
                # Act
                text = (REPOSITORY_ROOT / "scripts/release" / script).read_text(encoding="utf-8")
                packages = text[text.index("apk add"):].replace("\\\n", " ").splitlines()[0].split()

                # Assert
                self.assertIn("--env RUSTC_WRAPPER=/workspace/scripts/release/rustc_with_jemalloc.sh", text)
                self.assertIn("jemalloc", packages)

    def test_release_manifest_contains_the_first_release_products(self) -> None:
        # Arrange
        manifests = json.loads(
            (REPOSITORY_ROOT / "scripts/internal/release-manifests.json").read_text(
                encoding="utf-8"
            )
        )["manifests"]

        # Act
        products = {manifest["product"] for manifest in manifests}
        ecosystems = {manifest["ecosystem"] for manifest in manifests}

        # Assert
        self.assertEqual(
            products,
            {
                "flektor-sdk",
                "flektor-plugin-sdk",
                "flektor-contracts",
                "flektor-core",
                "flektor-runtime",
                "flektor-host",
                "workspace dependencies",
                "@flektor-io/sdk",
                "flektor-cli",
                "flektor-connector-http",
                "flektor-connector-http-provider",
                "flektor-connector-s3",
                "flektor-connector-s3-provider",
                "flektor-connector-decision-table",
                "flektor-infrastructure-identity-oidc",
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
            },
        )
        self.assertEqual(ecosystems, {"cargo", "npm"})
        first_release_products = {
            manifest["product"]
            for manifest in manifests
            if manifest.get("firstRelease") is True
        }
        self.assertEqual(
            first_release_products,
            {
                "flektor-sdk",
                "flektor-plugin-sdk",
                "flektor-contracts",
                "flektor-core",
                "flektor-runtime",
                "flektor-host",
                "@flektor-io/sdk",
                "flektor-cli",
                "flektor-connector-http",
                "flektor-connector-http-provider",
                "flektor-connector-s3",
                "flektor-connector-s3-provider",
                "flektor-connector-decision-table",
                "flektor-infrastructure-identity-oidc",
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
            },
        )

    def test_validation_stages_the_exact_npm_and_cargo_candidates(self) -> None:
        # Arrange
        workflow = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )
        validate = workflow["jobs"]["validate"]
        npm_publish = workflow["jobs"]["publish-npm"]
        supply_chain = workflow["jobs"]["supply-chain"]
        verify = workflow["jobs"]["verify-published-artifacts"]

        # Act
        validate_script = "\n".join(step.get("run", "") for step in validate["steps"])
        npm_script = "\n".join(step.get("run", "") for step in npm_publish["steps"])
        sbom_script = "\n".join(step.get("run", "") for step in supply_chain["steps"])
        verify_script = "\n".join(step.get("run", "") for step in verify["steps"])
        sbom_source = (REPOSITORY_ROOT / "scripts/internal/generate_sboms.py").read_text(
            encoding="utf-8"
        )

        # Assert
        for package_name in ("flektor-plugin-sdk", "flektor-sdk"):
            self.assertIn(package_name, validate_script)
            self.assertIn(package_name, sbom_source)
        self.assertIn("sdk/typescript/packages/sdk && npm pack", validate_script)
        self.assertNotIn("packages/kernel && npm pack", validate_script)
        self.assertIn("check_first_release_scope.py --published-cargo", verify_script)
        self.assertIn('done < "$RUNNER_TEMP/public-cargo.tsv"', verify_script)
        self.assertIn("check_first_release_scope.py --stage-cargo", validate_script)
        self.assertNotIn("publish-rust", workflow["jobs"])
        self.assertNotIn("rust-sdk-installed-smokes", workflow["jobs"])
        self.assertNotIn("publish_crate_artifact.py", npm_script)
        self.assertNotIn("flektor-host-api", validate_script + npm_script + sbom_script + verify_script)

    def test_release_workflow_runs_the_version_check_before_registry_jobs_and_keeps_permissions(
        self,
    ) -> None:
        # Arrange
        workflow_path = REPOSITORY_ROOT / ".github/workflows/release.yml"
        workflow = yaml.safe_load(workflow_path.read_text(encoding="utf-8"))
        validate = workflow["jobs"]["validate"]
        steps = workflow["jobs"]["verify-validation-run"]["steps"]
        self.assertIn("verify-validation-run", validate["needs"])
        version_checks = [
            index for index, step in enumerate(steps)
            if "release_version.py --check --tag \"$RELEASE_TAG\"" in step.get("run", "")
        ]
        publish_jobs = (
            "publish-crates",
            "publish-npm",
            "publish-plugins",
        )

        # Act
        version_check_precedes_registry = bool(version_checks) and all(
            "validate" in workflow["jobs"][name]["needs"] for name in publish_jobs
        )
        registry_permissions = {
            name: workflow["jobs"][name].get("permissions") for name in publish_jobs
        }

        # Assert
        self.assertEqual(workflow["permissions"], {"actions": "read", "contents": "read"})
        self.assertEqual(len(version_checks), 1)
        self.assertTrue(version_check_precedes_registry)
        self.assertEqual(
            registry_permissions,
            {
                "publish-crates": {"actions": "read", "contents": "read", "id-token": "write"},
                "publish-npm": {"actions": "read", "contents": "read", "id-token": "write"},
                "publish-plugins": {
                    "actions": "read",
                    "contents": "read",
                },
            },
        )
        self.assertEqual(
            {job for job in workflow["jobs"] if job.startswith("publish-")},
            {
                "publish-crates",
                "publish-npm",
                "publish-plugins",
                "publish-native-runtimes",
                "publish-release-assets",
                "publish-audit-report",
                "publish-validation-proof",
            },
        )
        events = workflow.get("on", workflow.get(True))
        self.assertEqual(set(events), {"workflow_dispatch"})
        self.assertEqual(events["workflow_dispatch"]["inputs"]["confirm"]["type"], "choice")
        self.assertFalse(events["workflow_dispatch"]["inputs"]["validation_run_id"]["required"])
        self.assertEqual(
            events["workflow_dispatch"]["inputs"]["confirm"]["options"],
            ["VALIDATE", "PUBLISH"],
        )

    def test_release_version_check_runs_in_the_scripts_suite_without_network(self) -> None:
        # Arrange
        check_script = (REPOSITORY_ROOT / "scripts/check.sh").read_text(encoding="utf-8")

        # Act
        release_suite = "release-version)" in check_script
        scripts_suite = 'run_step "release version consistency"' in check_script

        # Assert
        self.assertTrue(release_suite)
        self.assertTrue(scripts_suite)
        self.assertIn('python3 "$internal/release_version.py" --check', check_script)
        version_script = (REPOSITORY_ROOT / "scripts/internal/release_version.py").read_text()
        self.assertNotIn("urllib", version_script)
        self.assertNotIn("requests", version_script)

    def test_releasing_guide_contains_the_checklist_and_is_linked(self) -> None:
        # Arrange
        guide_path = REPOSITORY_ROOT / "docs/releasing/README.md"
        release = (REPOSITORY_ROOT / "RELEASE.md").read_text(encoding="utf-8")
        policy = (REPOSITORY_ROOT / "docs/reference/versioning-policy.md").read_text(encoding="utf-8")

        # Act
        guide = guide_path.read_text(encoding="utf-8") if guide_path.is_file() else ""

        # Assert
        self.assertIn("docs/releasing/README.md", release)
        self.assertIn("../releasing/README.md", policy)
        for required in (
            "0.1.0 manual release runbook",
            "without GitHub Actions",
            "partial publication",
            "rollback",
            "retire",
            "maintainers",
        ):
            self.assertIn(required.lower(), guide.lower())

    def test_pull_request_size_gate_stages_published_rust_and_npm_tarballs(self) -> None:
        # Arrange
        workflow = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/sdk-quality.yml").read_text(
                encoding="utf-8"
            )
        )
        size_job = next(
            job
            for job in workflow["jobs"].values()
            if any(
                "artifact_sizes.py" in step.get("run", "")
                for step in job.get("steps", [])
            )
        )
        steps = size_job["steps"]
        stage_index = next(
            index
            for index, step in enumerate(steps)
            if step.get("name") == "Stage published SDK packages for size measurement"
        )
        check_index = next(
            index
            for index, step in enumerate(steps)
            if "artifact_sizes.py --profile sdk-pr --check" in step.get("run", "")
        )

        # Act
        staging = steps[stage_index]["run"]

        # Assert
        self.assertLess(stage_index, check_index)
        self.assertIn("CARGO_TARGET_DIR", staging)
        self.assertIn("cargo +1.100.1 package", staging)
        self.assertIn("check_first_release_scope.py --stage-cargo", staging)
        self.assertNotIn("tomllib.load", staging)
        self.assertNotIn("flektor-assemble", staging)
        self.assertIn("npm pack", staging)

    def test_runtime_release_matrix_is_checked_against_the_declared_target_inventory(self) -> None:
        # Arrange
        workflow = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(
                encoding="utf-8"
            )
        )
        job = workflow["jobs"]["publish-native-runtimes"]
        publish_script = "\n".join(step.get("run", "") for step in job["steps"])

        # Act
        checks_declared_matrix = (
            'for target in support["targets"]' in publish_script
            and 'for profile in support["profiles"]' in publish_script
            and 'actual != expected' in publish_script
        )

        # Assert
        self.assertTrue(checks_declared_matrix)
        self.assertNotIn('len(manifest["entries"]) != 6', publish_script)

    def test_publish_runs_every_publication_job_although_the_builds_are_skipped(self) -> None:
        jobs = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )["jobs"]
        validation_only = {
            "audit-candidate",
            "native-sdk-smokes",
            "native-hosts",
            "build-cli",
            "build-plugin-sidecars",
            "package-plugin-artifacts",
            "validate-release-signature",
            "publish-validation-proof",
        }

        for confirm, skipped in (("PUBLISH", validation_only), ("VALIDATE", PUBLICATION_JOBS)):
            with self.subTest(confirm=confirm):
                results = simulate_release_jobs(jobs, confirm)
                self.assertEqual({name for name in jobs if results[name] == "skipped"}, skipped)
                self.assertNotIn("failure", results.values())

    def test_a_failed_job_stops_every_publication_job_that_depends_on_it(self) -> None:
        jobs = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )["jobs"]

        def depends_on(name: str, target: str) -> bool:
            needs = jobs[name].get("needs", [])
            needs = [needs] if isinstance(needs, str) else needs
            return any(need == target or depends_on(need, target) for need in needs)

        completed = simulate_release_jobs(jobs, "PUBLISH")
        for failed in (name for name, result in completed.items() if result == "success"):
            with self.subTest(failed=failed):
                results = simulate_release_jobs(jobs, "PUBLISH", frozenset({failed}))
                dependents = {name for name in PUBLICATION_JOBS if depends_on(name, failed)}
                self.assertEqual({name for name in dependents if results[name] != "skipped"}, set())

    def test_the_final_check_reads_the_flat_layout_of_release_assets(self) -> None:
        jobs = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )["jobs"]
        script = jobs["finalize-release"]["steps"][-1]["run"]
        self.assertIn('"$verify_dir/validation-run.json"', script)
        self.assertIn('"$verify_dir/candidate-digests.json"', script)
        self.assertNotIn("$verify_dir/provenance/", script)

    def test_plugin_publication_reads_the_release_once_instead_of_once_per_asset(self) -> None:
        jobs = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )["jobs"]
        for step in jobs["publish-plugins"]["steps"]:
            loops = re.findall(r"^for .*?^done", step.get("run", ""), re.MULTILINE | re.DOTALL)
            with self.subTest(step=step.get("name")):
                self.assertFalse([loop for loop in loops if "gh release" in loop])

    def test_registry_publication_jobs_require_successful_target_validation(self) -> None:
        # Arrange
        workflow = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(
                encoding="utf-8"
            )
        )
        jobs = workflow["jobs"]
        publishers = (
            "publish-native-runtimes",
            "publish-crates",
            "publish-npm",
            "publish-plugins",
        )

        # Act
        validation_depends_on_targets = (
            "native-hosts" in jobs["validate"]["needs"]
        )
        all_publishers_depend_on_validation = all(
            "validate" in jobs[name]["needs"]
            and "needs.validate.result == 'success'" in jobs[name].get("if", "")
            for name in publishers
        )

        # Assert
        self.assertTrue(validation_depends_on_targets)
        self.assertTrue(all_publishers_depend_on_validation)

    def test_plugin_registry_signer_is_certified_by_an_embedded_offline_root(self) -> None:
        # Arrange
        workflow = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(
                encoding="utf-8"
            )
        )
        publish_script = "\n".join(
            step.get("run", "")
            for step in workflow["jobs"]["publish-plugins"]["steps"]
        )
        previous_index_step = next(
            step
            for step in workflow["jobs"]["publish-plugins"]["steps"]
            if "Verify the previous signed registry generation" == step.get("name")
        )
        previous_index_script = previous_index_step["run"]
        signature_step = next(
            step
            for step in workflow["jobs"]["publish-plugins"]["steps"]
            if step.get("name") == "Verify plugin index signature against the certified release key"
        )
        signature_script = signature_step["run"]

        # Act
        validates_certified_key = "roots.get(\"releaseKeys\", [])" in publish_script
        signs_only_with_certified_key = (
            "registry signing key does not match an active root-certified release key"
            in publish_script
        )
        previous_index_uses_delegated_keys = (
            "roots.get(\"releaseKeys\", [])" in previous_index_script
            and "roots_by_id.get(release_key.get(\"rootId\"))" in previous_index_script
            and "expiry <= now" in previous_index_script
        )
        signer_requires_a_live_issuer = (
            "roots_by_id.get(release_key.get(\"rootId\"))" in publish_script
            and "expiry <= now" in publish_script
            and "release_key.get(\"notAfter\") is None" in publish_script
        )
        index_signature_uses_only_live_delegated_keys = (
            "roots_by_id.get(release_key.get(\"rootId\"))" in signature_script
            and "expiry <= now" in signature_script
            and "release_key.get(\"notAfter\") is None" in signature_script
        )

        # Assert
        self.assertTrue(validates_certified_key)
        self.assertTrue(signs_only_with_certified_key)
        self.assertTrue(previous_index_uses_delegated_keys)
        self.assertTrue(signer_requires_a_live_issuer)
        self.assertTrue(index_signature_uses_only_live_delegated_keys)

    def test_release_validation_builds_all_products_and_signs_with_an_ephemeral_key(self) -> None:
        # Arrange
        workflow = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )
        jobs = workflow["jobs"]

        # Act
        validate_signature = jobs["validate-release-signature"]
        validation_script = "\n".join(step.get("run", "") for step in validate_signature["steps"])
        product_builds = {
            name: jobs[name].get("if", "")
            for name in (
                "build-cli",
                "prepare-plugin-matrix",
                "build-plugin-sidecars",
                "package-plugin-artifacts",
            )
        }

        # Assert
        self.assertIn("inputs.confirm == 'VALIDATE'", validate_signature["if"])
        self.assertIn("openssl genpkey -algorithm ED25519", validation_script)
        self.assertIn("--trust-roots hosting/trust-roots/first-party.json", validation_script)
        self.assertIn("Production verification rejected the ephemeral key", validation_script)
        self.assertTrue(all("inputs.confirm == 'VALIDATE'" in condition for condition in product_builds.values()))
        self.assertIn("package-plugin-artifacts", jobs["supply-chain"]["needs"])
        self.assertIn("cli/", (REPOSITORY_ROOT / "scripts/config/size-budgets.json").read_text(encoding="utf-8"))
        self.assertIn("plugin/", (REPOSITORY_ROOT / "scripts/config/size-budgets.json").read_text(encoding="utf-8"))

    def test_publish_reuses_build_artifacts_from_a_successful_validation_of_the_tag(self) -> None:
        # Arrange
        workflow = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )
        jobs = workflow["jobs"]
        verification = jobs["verify-validation-run"]
        proof = jobs["publish-validation-proof"]

        # Act
        verification_script = "\n".join(
            step.get("run", "") for step in verification["steps"]
        )
        proof_script = "\n".join(step.get("run", "") for step in proof["steps"])
        verify_steps = jobs["verify-validation-run"]["steps"]
        verify_script = "\n".join(step.get("run", "") for step in verify_steps)

        # Assert
        self.assertEqual(
            verification["permissions"],
            {"actions": "read", "contents": "read"},
        )
        self.assertIn("run.get(\"conclusion\") != \"success\"", verification_script)
        self.assertIn('"sourceRevision": sys.argv[3]', verification_script)
        self.assertIn('"mode": "VALIDATE"', proof_script)
        self.assertIn('"sourceRevision": os.environ["SOURCE_REVISION"]', proof_script)
        self.assertIn('"runAttempt": int(os.environ["GITHUB_RUN_ATTEMPT"])', proof_script)
        self.assertIn("release_candidate_digests.py create", proof_script)
        self.assertIn("artifact-digests.json", proof_script)
        self.assertIn("release_candidate_digests.py verify", verify_script)
        for job_name in ("native-hosts", "build-cli", "build-plugin-sidecars"):
            self.assertEqual(
                jobs[job_name]["if"], "inputs.confirm == 'VALIDATE' && inputs.reuse_build_run_id == ''"
            )

        for job_name in ("validate", "supply-chain", "publish-crates", "publish-npm"):
            steps = jobs[job_name]["steps"]
            candidate_downloads = [
                step for step in steps
                if step.get("uses") == DOWNLOAD_ARTIFACT_REF
                and step.get("if") == "inputs.confirm == 'PUBLISH'"
                and step.get("with", {}).get("name") == "release-sbom-subjects"
            ]
            if job_name in ("publish-crates", "publish-npm"):
                candidate_downloads = [
                    step for step in steps
                    if step.get("uses") == DOWNLOAD_ARTIFACT_REF
                    and step.get("with", {}).get("name") == "release-sbom-subjects"
                ]
            self.assertTrue(candidate_downloads, job_name)
            self.assertTrue(
                all(
                    step.get("with", {}).get("run-id") == "${{ inputs.validation_run_id }}"
                    for step in candidate_downloads
                ),
                job_name,
            )

    def test_validation_from_main_records_and_builds_the_tagged_commit(self) -> None:
        # Arrange
        workflow = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )
        jobs = workflow["jobs"]

        # Act
        dispatched_commit_uses = {
            (job_name, step.get("name"))
            for job_name, job in jobs.items()
            for step in job.get("steps", [])
            if re.search(r"GITHUB_SHA|github\.sha", json.dumps(step))
        }

        # Assert
        step_name = "Read the size limits of the dispatched workflow"
        self.assertEqual(dispatched_commit_uses, {("validate", step_name), ("supply-chain", step_name)})

    def test_publish_accepts_only_the_tag_commit_or_a_later_commit_of_main(self) -> None:
        # Arrange
        workflow = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )
        step = next(
            step
            for step in workflow["jobs"]["verify-validation-run"]["steps"]
            if step.get("name") == "Require a validation workflow from the tag or from main"
        )

        with tempfile.TemporaryDirectory() as directory:
            repository = Path(directory)

            def git(*arguments: str) -> str:
                return subprocess.run(
                    ["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-c", "commit.gpgsign=false", *arguments],
                    cwd=repository,
                    check=True,
                    capture_output=True,
                    text=True,
                ).stdout.strip()

            def commit(message: str) -> str:
                git("commit", "--allow-empty", "--message", message)
                return git("rev-parse", "HEAD")

            git("init", "--initial-branch", "main")
            before = commit("before")
            tagged = commit("tagged")
            git("tag", "--no-sign", "v9.9.9")
            later = commit("later")
            git("update-ref", "refs/remotes/origin/main", later)
            git("checkout", "--quiet", "-b", "side", tagged)
            unmerged = commit("unmerged")

            expected = {before: False, tagged: True, later: True, unmerged: False, "f" * 40: False}
            for revision, accepted in expected.items():
                with self.subTest(revision=revision):
                    # Act
                    result = subprocess.run(
                        ["bash", "-c", step["run"]],
                        cwd=repository,
                        env={**os.environ, "RELEASE_TAG": "v9.9.9", "VALIDATION_REVISION": revision},
                        capture_output=True,
                        text=True,
                        check=False,
                    )

                    # Assert
                    self.assertEqual(result.returncode == 0, accepted, result.stderr)

    def test_validation_with_earlier_builds_skips_only_the_build_jobs(self) -> None:
        # Arrange
        jobs = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )["jobs"]
        builds = {"native-hosts", "build-cli", "build-plugin-sidecars"}

        # Act
        results = simulate_release_jobs(jobs, "VALIDATE", reuse_build_run_id="7")
        rejected = simulate_release_jobs(
            jobs, "VALIDATE", failed=frozenset({"verify-validation-run"}), reuse_build_run_id="7"
        )

        # Assert
        self.assertEqual({name for name in jobs if results[name] == "skipped"}, builds | PUBLICATION_JOBS)
        self.assertNotIn("failure", results.values())
        for name in ("validate", "package-plugin-artifacts", "supply-chain", "publish-validation-proof"):
            self.assertEqual(rejected[name], "skipped", name)

    def test_a_failed_build_stops_the_validation(self) -> None:
        # Arrange
        jobs = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )["jobs"]

        for failed in ("native-hosts", "build-cli", "build-plugin-sidecars", "package-plugin-artifacts", "supply-chain"):
            with self.subTest(failed):
                # Act
                results = simulate_release_jobs(jobs, "VALIDATE", failed=frozenset({failed}))

                # Assert
                self.assertEqual(results["publish-validation-proof"], "skipped")

    def test_every_build_download_reads_the_selected_run(self) -> None:
        # Arrange
        jobs = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )["jobs"]

        # Act
        downloads = {
            step["with"]["pattern"]: step["with"]
            for name in ("validate", "package-plugin-artifacts")
            for step in jobs[name]["steps"]
            if step.get("uses") == DOWNLOAD_ARTIFACT_REF
            and step.get("if") == "inputs.confirm == 'VALIDATE'"
            and "pattern" in step["with"]
        }

        # Assert
        self.assertEqual(
            set(downloads), {"native-host-*", "native-process-host-*", "cli-build-*", "plugin-build-*"}
        )
        for inputs in downloads.values():
            self.assertEqual(inputs["run-id"], "${{ inputs.reuse_build_run_id || github.run_id }}")
            self.assertEqual(inputs["github-token"], "${{ inputs.reuse_build_run_id && github.token }}")

    def test_validation_reuses_only_complete_builds_of_the_same_tag_and_commit(self) -> None:
        # Arrange
        jobs = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )["jobs"]
        steps = {step.get("name"): step for step in jobs["verify-validation-run"]["steps"]}
        run = {
            "path": ".github/workflows/release.yml",
            "event": "workflow_dispatch",
            "status": "completed",
            "conclusion": "failure",
            "head_sha": "a" * 40,
            "head_repository": {"full_name": "example/project"},
        }
        built = [
            {"name": f"{jobs[name]['name'].split('${{')[0]}target)", "conclusion": "success"}
            for name in ("native-hosts", "build-cli", "build-plugin-sidecars")
        ]
        built.append({"name": "Generate SBOMs and audit third-party licenses", "conclusion": "failure"})
        failed_build = [{**built[0], "conclusion": "failure"}, *built[1:]]

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            environment = {
                **os.environ,
                "GIT_CONFIG_GLOBAL": os.devnull,
                "PATH": f"{root / 'bin'}{os.pathsep}{os.environ['PATH']}",
                "RELEASE_TAG": "v9.9.9",
                "GITHUB_REPOSITORY": "example/project",
                "GITHUB_SERVER_URL": "https://example.invalid",
                "GITHUB_RUN_ID": "7",
                "RUNNER_TEMP": str(root / "temp"),
                "FIXTURES": str(root / "fixtures"),
                "GITHUB_OUTPUT": str(root / "output"),
                "GITHUB_STEP_SUMMARY": str(root / "summary"),
            }
            for name in ("bin", "temp", "fixtures", "repository"):
                (root / name).mkdir()
            gh = root / "bin/gh"
            gh.write_text(
                "#!/usr/bin/env bash\n"
                "set -euo pipefail\n"
                'case "$*" in\n'
                '  *"/jobs?"*) cat "$FIXTURES/jobs.jsonl" ;;\n'
                '  api*) cat "$FIXTURES/run.json" ;;\n'
                '  *"--name release-build-source --dir "*) mkdir -p "${@: -1}"; cp "$FIXTURES/source.json" "${@: -1}/" ;;\n'
                "  *) exit 1 ;;\n"
                "esac\n",
                encoding="utf-8",
            )
            gh.chmod(0o755)
            repository = root / "repository"

            def execute(script: str, **extra: str) -> subprocess.CompletedProcess[str]:
                return subprocess.run(
                    ["bash", "-c", script],
                    cwd=repository,
                    env={**environment, **extra},
                    capture_output=True,
                    text=True,
                    check=False,
                )

            prepared = execute(
                "git init --quiet && git -c user.name=t -c user.email=t@example.invalid "
                "-c commit.gpgsign=false commit --quiet --allow-empty --message tagged"
            )
            self.assertEqual(prepared.returncode, 0, prepared.stderr)
            recorded = execute(steps["Record the source of the builds"]["run"])
            self.assertEqual(recorded.returncode, 0, recorded.stderr)
            source = json.loads(
                (repository / "target/release-build-source/source.json").read_text(encoding="utf-8")
            )
            cases = {
                "later failure": (run, built, source, "7", True),
                "not a run ID": (run, built, source, "7/../8", False),
                "another workflow": ({**run, "path": ".github/workflows/ci.yml"}, built, source, "7", False),
                "another event": ({**run, "event": "push"}, built, source, "7", False),
                "still running": ({**run, "status": "in_progress"}, built, source, "7", False),
                "a fork": ({**run, "head_repository": {"full_name": "other/project"}}, built, source, "7", False),
                "another tag": (run, built, {**source, "releaseTag": "v9.9.8"}, "7", False),
                "another commit": (run, built, {**source, "sourceRevision": "b" * 40}, "7", False),
                "another run": (run, built, source, "8", False),
                "a failed build": (run, failed_build, source, "7", False),
                "a missing build": (run, built[1:], source, "7", False),
            }
            for name, (run_record, job_records, source_record, run_id, accepted) in cases.items():
                with self.subTest(name):
                    fixtures = root / "fixtures"
                    (fixtures / "run.json").write_text(json.dumps(run_record), encoding="utf-8")
                    (fixtures / "jobs.jsonl").write_text(
                        "".join(json.dumps(job) + "\n" for job in job_records), encoding="utf-8"
                    )
                    (fixtures / "source.json").write_text(json.dumps(source_record), encoding="utf-8")
                    (root / "output").write_text("", encoding="utf-8")

                    # Act
                    result = execute(steps["Verify the earlier builds of this tag"]["run"], BUILD_RUN_ID=run_id)

                    # Assert
                    self.assertEqual(result.returncode == 0, accepted, result.stderr)
                    output = (root / "output").read_text(encoding="utf-8")
                    self.assertEqual(output, f"revision={'a' * 40}\n" if accepted else "")

    def test_native_library_sizes_are_checked_before_packaging(self) -> None:
        # Arrange
        steps = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )["jobs"]["validate"]["steps"]
        names = [step.get("name") for step in steps]
        check = steps[names.index("Check the native library sizes before packaging")]["run"]
        support = json.loads(
            (REPOSITORY_ROOT / "sdk/metadata/inventory/native-host-support.json").read_text(encoding="utf-8")
        )
        targets = [target for target in support["targets"] if target.get("release", True)]

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for name in (
                "scripts/internal/artifact_sizes.py",
                "sdk/metadata/inventory/native-host-support.json",
            ):
                (root / name).parent.mkdir(parents=True, exist_ok=True)
                (root / name).write_bytes((REPOSITORY_ROOT / name).read_bytes())
            budgets = root / "target/release-policy/scripts/config/size-budgets.json"
            budgets.parent.mkdir(parents=True)
            limits = {
                f"bridge/{target['triple']}/universal": {
                    "mode": "hard-ceiling",
                    "limitsBytes": {"strippedBytes": 100, "gzipBytes": 100},
                }
                for target in targets
            }
            budgets.write_text(
                json.dumps({"schemaVersion": 1, "toleranceRatio": 0.1, "artifacts": limits}), encoding="utf-8"
            )
            libraries = [
                root / "target/native-host-artifacts" / f"native-host-{target['triple']}-universal" / target["library"]
                for target in targets
            ]
            for library in libraries:
                library.parent.mkdir(parents=True)

            def execute() -> subprocess.CompletedProcess[str]:
                return subprocess.run(
                    ["bash", "-c", check],
                    cwd=root,
                    env={**os.environ, "RUNNER_TEMP": directory},
                    capture_output=True,
                    text=True,
                    check=False,
                )

            # Act
            for library in libraries:
                library.write_bytes(b"0" * 100)
            accepted = execute()
            libraries[0].write_bytes(b"0" * 101)
            oversized = execute()
            libraries[0].unlink()
            missing = execute()
            budgets.write_text("{}", encoding="utf-8")
            invalid = execute()

        # Assert
        self.assertEqual(accepted.returncode, 0, accepted.stderr)
        for result in (oversized, missing):
            self.assertNotEqual(result.returncode, 0)
            self.assertIn(f"bridge/{targets[0]['triple']}/universal", result.stderr)
        self.assertNotEqual(invalid.returncode, 0)
        self.assertIn("schemaVersion", invalid.stdout)
        self.assertLess(
            names.index("Check the native library sizes before packaging"),
            names.index("Install the TypeScript dependencies"),
        )

    def test_release_size_gate_reads_the_limits_of_the_dispatched_workflow(self) -> None:
        # Arrange
        workflow = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )
        steps = {step.get("name"): step for step in workflow["jobs"]["supply-chain"]["steps"]}

        # Act
        limits = steps["Read the size limits of the dispatched workflow"]["with"]
        gate = steps["Measure release artifacts and enforce size budgets"]["run"]

        # Assert
        self.assertEqual(limits["ref"], "${{ github.sha }}")
        self.assertEqual(limits["sparse-checkout"], "scripts/config/size-budgets.json")
        self.assertIn(f"--budgets {limits['path']}/scripts/config/size-budgets.json", gate)
        self.assertIn("--check", gate)

    def test_publish_mode_never_rebuilds_release_subjects(self) -> None:
        workflow = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )
        jobs = workflow["jobs"]
        validate = jobs["validate"]
        validate_steps = {
            step.get("name", ""): step
            for step in validate["steps"]
            if step.get("run") or step.get("uses")
        }
        for name in (
            "Stage native runtime profiles for all targets",
            "Check publishable Rust SDKs",
            "Validate TypeScript npm SDK",
            "Stage exact release artifact subjects",
        ):
            self.assertEqual(validate_steps[name].get("if"), "inputs.confirm == 'VALIDATE'")

        published = simulate_release_jobs(jobs, "PUBLISH")
        for name in ("package-plugin-artifacts", "native-hosts", "build-cli", "build-plugin-sidecars"):
            self.assertEqual(published[name], "skipped")
        supply_chain = jobs["supply-chain"]
        supply_steps = {step.get("name", ""): step for step in supply_chain["steps"]}
        for name in (
            "Install pinned Brotli encoder",
            "Generate, check lockfile coverage, and validate SBOM schemas",
            "Enforce SDK license policy and write release report",
        ):
            self.assertEqual(supply_steps[name].get("if"), "inputs.confirm == 'VALIDATE'")

        npm_script = "\n".join(step.get("run", "") for step in jobs["publish-npm"]["steps"])
        self.assertNotIn("publish-rust", jobs)
        self.assertNotIn("rust-sdk-installed-smokes", jobs)
        self.assertNotRegex(npm_script, r"(?m)^\s*npm pack(?:\s|$)")
        self.assertNotIn("bun ", npm_script)
        self.assertNotIn("run build", npm_script)
        self.assertIn("npm publish \"$GITHUB_WORKSPACE/target/release-artifacts/typescript/", npm_script)
        self.assertIn("--access public --tag candidate", npm_script)
        self.assertNotIn("dist-tag", npm_script)
        self.assertIn("release_state.py npm-plan", npm_script)
        self.assertNotIn("packages/kernel/package.json", npm_script)

    def test_existing_runtime_assets_are_preflighted_before_publication(self) -> None:
        workflow = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )
        jobs = workflow["jobs"]
        verification = jobs["verify-validation-run"]
        verification_script = "\n".join(step.get("run", "") for step in verification["steps"])

        self.assertIn("releases/tags/$RELEASE_TAG", verification_script)
        self.assertIn("native-host-manifest.json", verification_script)
        self.assertIn("flektor-native-host-", verification_script)
        self.assertIn("verify-existing-runtime-assets", verification_script)
        self.assertIn("HTTP 404", verification_script)
        self.assertIn("verify-validation-run", jobs["publish-npm"]["needs"])
        self.assertIn("verify-validation-run", jobs["prepare-draft-release"]["needs"])

    def test_validation_proof_and_candidate_digest_manifest_are_bound_to_the_successful_run(self) -> None:
        workflow = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )
        jobs = workflow["jobs"]
        proof = jobs["publish-validation-proof"]
        verify = jobs["verify-validation-run"]
        verify_script = "\n".join(step.get("run", "") for step in verify["steps"])

        self.assertIn('"mode": "VALIDATE"', "\n".join(step.get("run", "") for step in proof["steps"]))
        self.assertIn('"runId": int(os.environ["GITHUB_RUN_ID"])', "\n".join(step.get("run", "") for step in proof["steps"]))
        self.assertIn('"runAttempt": int(os.environ["GITHUB_RUN_ATTEMPT"])', "\n".join(step.get("run", "") for step in proof["steps"]))
        self.assertIn("release_candidate_digests.py verify", verify_script)
        self.assertNotIn("attestations", verify.get("permissions", {}))
        self.assertFalse(any("actions/attest" in step.get("uses", "") for job in jobs.values() for step in job.get("steps", [])))

    def test_plugin_release_builds_are_grouped_by_native_target(self) -> None:
        workflow = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )
        jobs = workflow["jobs"]
        prepare = jobs["prepare-plugin-matrix"]
        build = jobs["build-plugin-sidecars"]
        script = (REPOSITORY_ROOT / "scripts/release/build_plugin_sidecars.py").read_text(encoding="utf-8")
        catalog = json.loads((REPOSITORY_ROOT / "plugins/manager/publication-catalog.json").read_text(encoding="utf-8"))
        target_groups = [
            PLUGIN_BUILD.packages_for_target(catalog, target["triple"])
            for target in catalog["targets"]
            if any(target["triple"] in variant["targets"] for package in catalog["packages"] for variant in package["variants"])
        ]

        self.assertIn("targets", prepare["outputs"])
        self.assertNotIn("variants:", prepare["outputs"])
        self.assertIn("outputs.targets", build["strategy"]["matrix"]["include"])
        self.assertEqual(len(target_groups), 6)
        self.assertEqual(sum(map(len, target_groups)), 87)
        self.assertIn("Test, build, and stage every provider for the target", json.dumps(build))
        self.assertIn("build_plugin_sidecars.py", json.dumps(build))
        self.assertIn('"--test-threads=1"', script)
        self.assertEqual(
            next(step["with"]["name"] for step in build["steps"] if step.get("uses", "").startswith("actions/upload-artifact@")),
            "plugin-build-${{ matrix.artifact }}",
        )

        support = json.loads((REPOSITORY_ROOT / "sdk/metadata/inventory/native-host-support.json").read_text(encoding="utf-8"))
        released_native_targets = sum(target.get("release", True) for target in support["targets"])
        cli_targets = sum(target.get("release", True) and not target["triple"].endswith("-apple-darwin")
                          for target in support["targets"])
        windows_parts = 2
        matrix_count = released_native_targets * 2 + cli_targets + len(catalog["targets"]) + windows_parts - 1
        estimated_validation_jobs = len(jobs) - 4 + matrix_count
        self.assertEqual(estimated_validation_jobs, 45)
        self.assertNotIn("for profile in support[\"profiles\"]", "\n".join(step.get("run", "") for step in jobs["prepare-native-matrix"]["steps"]))

        smoke_job = jobs["native-sdk-smokes"]
        smoke_scripts = "\n".join(step.get("run", "") for step in smoke_job["steps"])
        self.assertEqual(
            smoke_job["strategy"]["matrix"]["include"],
            "${{ fromJSON(needs['prepare-native-matrix'].outputs.smoke_targets) }}",
        )
        self.assertIn("scripts/release/smoke_npm_candidate.sh", smoke_scripts)
        smoke = (REPOSITORY_ROOT / "scripts/release/smoke_npm_candidate.sh").read_text(encoding="utf-8")
        self.assertIn("for profile in runtime service testing", smoke)
        self.assertNotIn("profile: ${{ matrix.profile }}", json.dumps(smoke_job))

    def test_sdk_smokes_install_the_staged_candidate(self) -> None:
        # Arrange
        jobs = yaml.safe_load((REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8"))["jobs"]
        smoke = (REPOSITORY_ROOT / "scripts/release/smoke_npm_candidate.sh").read_text(encoding="utf-8")

        # Act
        steps = jobs["native-sdk-smokes"]["steps"]
        candidates = [step["with"]["name"] for step in steps if step.get("uses") == DOWNLOAD_ARTIFACT_REF]

        # Assert
        self.assertEqual(candidates, ["release-sbom-inputs"])
        self.assertIn("inputs.confirm == 'VALIDATE'", jobs["native-sdk-smokes"]["if"])
        self.assertIn("native-sdk-smokes", jobs["supply-chain"]["needs"])
        self.assertIn("audit-candidate", jobs["supply-chain"]["needs"])
        self.assertNotIn("native-sdk-smokes", jobs["publish-npm"]["needs"])
        self.assertFalse(any("bun " in step.get("run", "") for step in steps))
        self.assertIn("*-unknown-linux-musl)", smoke)
        self.assertIn("-alpine sh ./run.sh", smoke)

    def test_validation_packages_the_approved_native_builds(self) -> None:
        # Arrange
        jobs = yaml.safe_load((REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8"))["jobs"]

        # Act
        environment = jobs["validate"]["env"]

        # Assert
        self.assertEqual(environment["FLEKTOR_SKIP_NATIVE_BUILD"], "1")

    def test_validation_installs_the_notice_tools_before_the_notices(self) -> None:
        # Arrange
        jobs = yaml.safe_load((REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8"))["jobs"]

        # Act
        names = [step.get("name") for step in jobs["audit-candidate"]["steps"]]
        notices = names.index("Generate one runtime notice set for each target")

        # Assert
        for tool in ("Install Rust toolchain", "Install pinned cargo-about", "Install the TypeScript dependencies"):
            self.assertLess(names.index(tool), notices)

    def test_gnu_linux_binaries_use_the_glibc_baseline(self) -> None:
        # Arrange
        jobs = yaml.safe_load((REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8"))["jobs"]
        builders = {
            "build-cli": "build_cli_glibc_docker.sh",
            "build-plugin-sidecars": "build_plugin_sidecars_docker.sh",
        }

        for job, script in builders.items():
            with self.subTest(job=job):
                # Act
                step = next(step for step in jobs[job]["steps"] if script in step.get("run", ""))
                direct = [step["if"] for step in jobs[job]["steps"]
                          if step.get("name") == "Build the release CLI on hosted runners"
                          or "build_plugin_sidecars.py" in step.get("run", "")]

                # Assert
                self.assertIn("endsWith(matrix.target, '-unknown-linux-gnu')", step["if"])
                self.assertIn("check_glibc_floor.py --maximum 2.28", step["run"])
                self.assertTrue(direct)
                for condition in direct:
                    self.assertRegex(condition, r"runner\.os (!= 'Linux'|== 'macOS'|== 'Windows')")

    def test_heavy_linux_jobs_prepare_the_runner(self) -> None:
        # Arrange
        jobs = yaml.safe_load((REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8"))["jobs"]

        # Act
        actions = {
            name: [step.get("uses") for step in jobs[name]["steps"]] for name in ("validate", "build-plugin-sidecars")
        }
        provider_build = next(
            step
            for step in jobs["build-plugin-sidecars"]["steps"]
            if "build_plugin_sidecars.py" in step.get("run", "")
        )

        # Assert
        for uses in actions.values():
            self.assertIn("./.github/actions/free-disk-space", uses)
            self.assertIn("./.github/actions/runner-memory", uses)
        self.assertEqual(provider_build["env"]["CARGO_PROFILE_DEV_DEBUG"], "0")

    def test_windows_providers_use_the_complete_perl(self) -> None:
        # Arrange
        workflow = (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")

        # Act
        selection = workflow.find("OPENSSL_SRC_PERL=")
        providers = workflow.find("Test, build, and stage every provider for the target")

        # Assert
        self.assertNotEqual(selection, -1)
        self.assertLess(selection, providers)

    def test_windows_connector_builds_load_the_msvc_environment(self) -> None:
        # Arrange
        jobs = yaml.safe_load((REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8"))["jobs"]

        # Act
        steps = [step for step in jobs["build-plugin-sidecars"]["steps"]
                 if "build_plugin_sidecars.py" in step.get("run", "") and "Windows" in step["if"]]

        # Assert
        self.assertEqual(len(steps), 1)
        self.assertEqual(steps[0]["shell"], "cmd")
        self.assertLess(steps[0]["run"].index("vcvars64.bat"), steps[0]["run"].index("build_plugin_sidecars.py"))

    def test_plugin_build_plan_preserves_provider_features_and_runner_checks(self) -> None:
        catalog = json.loads((REPOSITORY_ROOT / "plugins/manager/publication-catalog.json").read_text(encoding="utf-8"))
        linux = PLUGIN_BUILD.packages_for_target(catalog, "x86_64-unknown-linux-gnu")
        sql = next(package for package in linux if package["packageId"] == "flektor-sql")
        sql_commands = PLUGIN_BUILD.cargo_commands(sql)

        self.assertIn(["--features", "sql-postgres,sql-mysql"], [
            command[index:index + 2]
            for command in sql_commands
            for index, value in enumerate(command[:-1])
            if value == "--features"
        ])
        self.assertTrue(all("x86_64-unknown-linux-gnu" in command for command in sql_commands))
        self.assertEqual(len(sql_commands), 2)

    def test_the_plugin_matrix_builds_every_package_once_on_each_target(self) -> None:
        # Arrange
        jobs = yaml.safe_load((REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8"))["jobs"]
        catalog = json.loads((REPOSITORY_ROOT / "plugins/manager/publication-catalog.json").read_text(encoding="utf-8"))
        script = next(step["run"] for step in jobs["prepare-plugin-matrix"]["steps"] if step.get("id") == "matrix")
        source = script.split("<<'PY' >> \"$GITHUB_OUTPUT\"\n", 1)[1].rsplit("PY", 1)[0]

        # Act
        result = subprocess.run(
            [sys.executable, "-c", source], cwd=REPOSITORY_ROOT, check=True, capture_output=True, text=True,
        )
        matrix = json.loads(next(
            line for line in result.stdout.splitlines() if line.startswith("targets=")
        ).removeprefix("targets="))

        # Assert
        self.assertEqual(len({entry["artifact"] for entry in matrix}), len(matrix))
        for target in {entry["target"] for entry in matrix}:
            with self.subTest(target=target):
                packages = PLUGIN_BUILD.packages_for_target(catalog, target)
                parts = [entry["part"] for entry in matrix if entry["target"] == target]
                built = [package for part in parts for package in PLUGIN_BUILD.packages_for_part(packages, part)]
                self.assertEqual(built, packages)
                self.assertEqual(len(parts), 2 if target.endswith("-windows-msvc") else 1)

    def test_an_invalid_plugin_build_part_is_rejected(self) -> None:
        packages = [{"packageId": name} for name in ("first", "second", "third")]
        for part in ("", "1", "0/2", "3/2", "1/4", "-1/2", "one/2"):
            with self.subTest(part=part), self.assertRaises(PLUGIN_BUILD.PluginBuildError):
                PLUGIN_BUILD.packages_for_part(packages, part)

    def test_privileged_provider_tests_run_apart_from_the_release_binaries(self) -> None:
        # Arrange
        catalog = json.loads((REPOSITORY_ROOT / "plugins/manager/publication-catalog.json").read_text(encoding="utf-8"))
        packages = PLUGIN_BUILD.packages_for_target(catalog, "x86_64-unknown-linux-musl")

        # Act
        privileged = PLUGIN_BUILD.privileged_test_commands(packages)
        unprivileged = [
            command for package in packages for command in PLUGIN_BUILD.unprivileged_commands(package)
        ]

        # Assert
        self.assertEqual([command[command.index("--package") + 1] for command in privileged],
                         ["flektor-connector-shell-provider"])
        self.assertTrue(all(command[2] == "test" for command in privileged))
        self.assertFalse([command for command in unprivileged if command in privileged])
        self.assertEqual(
            len(unprivileged) + len(privileged),
            sum(len(PLUGIN_BUILD.cargo_commands(package)) for package in packages),
        )

    def test_only_the_cgroup_test_container_is_privileged(self) -> None:
        for script in ("build_plugin_sidecars_docker.sh", "build_plugin_sidecars_alpine.sh"):
            with self.subTest(script=script):
                # Arrange
                text = (REPOSITORY_ROOT / "scripts/release" / script).read_text(encoding="utf-8")

                # Act
                privileged = [line.strip() for line in text.splitlines() if "--privileged " in line]

                # Assert
                self.assertEqual(privileged, ["run_builder --only-privileged-tests --privileged --cgroupns=private"])
                self.assertIn("run_builder --without-privileged-tests\n", text)
                self.assertIn("delegate_container_cgroups.sh", text)

    def test_manual_linux_connector_builders_pin_gnu_and_musl_inputs(self) -> None:
        gnu_builder = (REPOSITORY_ROOT / "scripts/release/build_plugin_sidecars_docker.sh").read_text(
            encoding="utf-8"
        )
        musl_builder = (REPOSITORY_ROOT / "scripts/release/build_plugin_sidecars_alpine.sh").read_text(
            encoding="utf-8"
        )
        self.assertIn('target="${1:?target triple is required}"', gnu_builder)
        for target in ("x86_64-unknown-linux-gnu", "aarch64-unknown-linux-gnu"):
            self.assertIn(target, gnu_builder)
        self.assertIn('docker_platform="linux/amd64"', gnu_builder)
        self.assertIn('docker_platform="linux/arm64"', gnu_builder)
        self.assertIn('manylinux_2_28_x86_64', gnu_builder)
        self.assertIn('manylinux_2_28_aarch64', gnu_builder)
        self.assertIn('default-toolchain 1.100.1', gnu_builder)
        self.assertIn('libprotoc 33.0', gnu_builder)
        # The image's system python3 is 3.6; the sidecar builder needs a newer one.
        self.assertIn('python3.15 scripts/release/build_plugin_sidecars.py', gnu_builder)
        self.assertIn('x86_64-unknown-linux-musl', musl_builder)
        self.assertIn('aarch64-unknown-linux-musl', musl_builder)
        self.assertIn('rust:1.100.1-alpine', musl_builder)

    def test_manual_first_release_runbook_has_one_six_target_publish_path(self) -> None:
        runbook = (REPOSITORY_ROOT / "docs/releasing/0.1.0-manual-runbook.md").read_text(
            encoding="utf-8"
        )
        self.assertIn("macOS arm64, four Linux targets, and Windows x64", runbook)
        self.assertIn("87 connector package variants", runbook)
        self.assertIn("build_plugin_sidecars_docker.sh", runbook)
        self.assertIn("build_plugin_sidecars_alpine.sh", runbook)
        self.assertIn("npm publish", runbook)
        self.assertIn("gh release create", runbook)
        self.assertIn("No GitHub Actions workflow is used", runbook)
        self.assertIn("same source SHA", runbook)
        self.assertIn('git switch --detach "$TAG"', runbook)
        self.assertIn("release/v0.1.0-macbook", runbook)
        self.assertIn("release/v0.1.0-windows", runbook)
        self.assertIn("Compress-Archive", runbook)
        self.assertIn("shasum -a 256 --check SHA256SUMS", runbook)
        self.assertNotIn("release/v0.1.0-linux", runbook)

    def test_publication_order_is_public_runtimes_then_single_sdk(self) -> None:
        workflow = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )
        jobs = workflow["jobs"]
        self.assertIn("publish-native-runtimes", jobs["publish-npm"]["needs"])
        self.assertNotIn("publish-rust", jobs)
        npm_script = "\n".join(
            step.get("run", "") for step in jobs["publish-npm"]["steps"]
        )
        self.assertIn("release_state.py npm-plan", npm_script)
        self.assertNotIn("packages/kernel/package.json", npm_script)
        runtime_script = "\n".join(
            step.get("run", "") for step in jobs["publish-native-runtimes"]["steps"]
        )
        runtime_steps = jobs["publish-native-runtimes"]["steps"]
        validate_candidates = next(
            index for index, step in enumerate(runtime_steps)
            if step.get("name") == "Verify exact runtime candidates from the validation run"
        )
        expose_release = next(
            index for index, step in enumerate(runtime_steps)
            if step.get("name") == "Upload exact runtime assets and expose the release"
        )
        verify_public = next(
            index for index, step in enumerate(runtime_steps)
            if step.get("name") == "Verify public runtime URLs anonymously"
        )
        anonymous_step = next(
            step for step in runtime_steps
            if step.get("name") == "Verify public runtime URLs anonymously"
        )
        self.assertNotIn("GH_TOKEN", anonymous_step.get("env", {}))
        self.assertLess(validate_candidates, expose_release)
        self.assertLess(expose_release, verify_public)
        self.assertIn("hashlib.sha256(payload).hexdigest()", runtime_steps[validate_candidates]["run"])
        self.assertIn("draft=false", runtime_script)
        self.assertLess(runtime_script.index('cmp --silent "$asset" "$download_dir/$name"'), runtime_script.index("draft=false"))
        self.assertIn("curl --fail", runtime_script)
        self.assertIn('cmp --silent "$asset" "$download_dir/$name"', runtime_script)
        self.assertIn('cmp --silent "$downloaded" "target/release-artifacts/native/$asset"', runtime_script)
        self.assertIn("sign_release_artifacts.py verify", "\n".join(
            step.get("run", "") for step in jobs["finalize-release"]["steps"]
        ))

    def test_publish_validation_artifacts_expire_after_fourteen_days(self) -> None:
        # Arrange
        workflow = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )
        jobs = workflow["jobs"]
        artifact_jobs = ("native-hosts", "build-cli", "build-plugin-sidecars", "publish-validation-proof")

        # Act
        retention_days = {
            name: [
                step["with"].get("retention-days")
                for step in jobs[name]["steps"]
                if step.get("uses") == UPLOAD_ARTIFACT_REF
            ]
            for name in artifact_jobs
        }

        # Assert
        self.assertTrue(all(days and all(value == 14 for value in days) for days in retention_days.values()))

    def test_release_assets_are_added_without_replacement_and_final_check_is_read_only(self) -> None:
        # Arrange
        workflow = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )
        jobs = workflow["jobs"]
        runtime_script = "\n".join(
            step.get("run", "") for step in jobs["publish-native-runtimes"]["steps"]
        )

        # Act
        upload_script = "\n".join(
            step.get("run", "") for step in jobs["publish-release-assets"]["steps"]
        )
        finalize = jobs["finalize-release"]
        finalize_script = "\n".join(step.get("run", "") for step in finalize["steps"])

        # Assert
        self.assertIn("--draft", "\n".join(step.get("run", "") for step in jobs["prepare-draft-release"]["steps"]))
        self.assertIn("gh release download", upload_script)
        self.assertIn("sign_release_artifacts.py verify", upload_script)
        self.assertNotIn("--clobber", upload_script)
        self.assertIn("draft=false", runtime_script)
        self.assertIn("publish-release-assets", jobs["publish-plugins"]["needs"])
        self.assertIn("release_candidate_digests.py verify", "\n".join(step.get("run", "") for step in jobs["publish-plugins"]["steps"]))
        self.assertIn("verify-published-artifacts", finalize["needs"])
        self.assertIn("sign_release_artifacts.py verify", finalize_script)
        self.assertNotIn("--method PATCH", finalize_script)
        self.assertEqual(jobs["finalize-release"]["permissions"], {"contents": "read"})
        self.assertIn("verify-published-artifacts", jobs["deploy-plugin-registry"]["needs"])
        self.assertIn("deploy-plugin-registry", finalize["needs"])
        self.assertEqual(jobs["sign-release-artifacts"]["environment"], "release-signing")

    def test_consumer_installs_keep_the_native_parts_of_dependencies(self) -> None:
        # Koffi delivers its native library as an optional package of its own.
        for path in (
            ".github/workflows/release.yml",
            "docs/releasing/0.1.0-manual-runbook.md",
            "examples/deployment/typescript-service/Dockerfile",
        ):
            with self.subTest(path):
                text = (REPOSITORY_ROOT / path).read_text(encoding="utf-8")
                self.assertIn("npm install", text)
                self.assertNotIn("--omit=optional", text)

    def test_nothing_is_public_before_the_signed_set_is_complete(self) -> None:
        jobs = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )["jobs"]

        def before(name: str) -> set[str]:
            needs = jobs[name].get("needs", [])
            needs = [needs] if isinstance(needs, str) else needs
            return set(needs).union(*(before(need) for need in needs))

        self.assertIn("publish-release-assets", before("publish-native-runtimes"))
        self.assertIn("sign-release-artifacts", before("publish-release-assets"))
        for name in ("publish-crates", "publish-npm", "publish-plugins"):
            self.assertIn("publish-native-runtimes", before(name))
        self.assertLessEqual(
            {"publish-crates", "publish-npm", "publish-plugins", "verify-published-artifacts"},
            before("deploy-plugin-registry"),
        )
        self.assertIn("verify-published-artifacts", before("promote-npm"))
        self.assertIn("deploy-plugin-registry", before("promote-npm"))
        for name in before("publish-native-runtimes"):
            script = "\n".join(step.get("run", "") for step in jobs[name].get("steps", []))
            self.assertNotIn("-F draft=false", script)
            self.assertNotIn("npm publish", script)

    def test_release_deploys_the_validated_api_site_with_the_signed_registry(self) -> None:
        workflow = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )
        jobs = workflow["jobs"]
        validate_steps = jobs["validate"]["steps"]
        validation_steps = jobs["verify-validation-run"]["steps"]
        plugin_steps = jobs["publish-plugins"]["steps"]
        deploy_steps = jobs["deploy-plugin-registry"]["steps"]
        validate_script = "\n".join(step.get("run", "") for step in validate_steps)
        proof_script = "\n".join(step.get("run", "") for step in validation_steps)
        plugin_script = "\n".join(step.get("run", "") for step in plugin_steps)
        deploy_script = "\n".join(step.get("run", "") for step in deploy_steps)
        validate_artifacts = json.dumps(validate_steps)
        deploy_job = json.dumps(jobs["deploy-plugin-registry"])
        api_download = next(
            step for step in deploy_steps
            if step.get("uses") == DOWNLOAD_ARTIFACT_REF
            and str(step.get("with", {}).get("name", "")).startswith("release-api-reference-")
        )

        self.assertIn("build_api_reference.py", validate_script)
        self.assertIn("release-api-reference-${{ env.RELEASE_TAG }}", validate_artifacts)
        self.assertIn("release-api-reference-${RELEASE_TAG}", proof_script)
        self.assertIn("latest/index.html", proof_script)
        self.assertIn("fetch_plugin_registry.py", plugin_script)
        self.assertIn("bootstrap_plugin_registry", json.dumps(workflow.get("on", workflow.get(True))))
        self.assertIn("No prior public index exists", plugin_script)
        self.assertIn("BOOTSTRAP_PLUGIN_REGISTRY", plugin_script)
        self.assertNotIn("continue-on-error", "\n".join(
            step.get("continue-on-error", "") for step in plugin_steps
        ))
        self.assertNotIn("ref: gh-pages", plugin_script + deploy_script)
        self.assertNotIn("git archive HEAD", deploy_script)
        self.assertEqual(api_download["with"]["run-id"], "${{ inputs.validation_run_id }}")
        self.assertEqual(api_download["with"]["path"], "target/site-docs")
        self.assertIn("fetch_plugin_registry.py", deploy_script)
        self.assertIn("compose_pages_site.py", deploy_script)
        self.assertEqual(jobs["deploy-plugin-registry"]["concurrency"]["group"], "github-pages")
        self.assertIn("signed-plugin-registry-${{ env.RELEASE_TAG }}", deploy_job)
        self.assertIn("actions/upload-pages-artifact@184611a949513b20f61dfa428290541c8711cfdf", "\n".join(
            step.get("uses", "") for step in deploy_steps
        ))

    def test_cross_run_artifact_downloaders_have_actions_read(self) -> None:
        workflow = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )
        workflow_permissions = workflow.get("permissions", workflow.get(True, {}).get("permissions", {}))
        downloaders = []
        for name, job in workflow["jobs"].items():
            downloads_prior_run = any(
                step.get("uses", "").startswith("actions/download-artifact@")
                and "run-id" in step.get("with", {})
                for step in job.get("steps", [])
            )
            if downloads_prior_run:
                permissions = job.get("permissions", workflow_permissions)
                downloaders.append((name, permissions.get("actions")))

        self.assertTrue(downloaders)
        self.assertTrue(all(permission == "read" for _, permission in downloaders), downloaders)

    def test_release_actions_are_pinned_to_full_commit_shas(self) -> None:
        workflow = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )
        external_uses = [
            step["uses"]
            for job in workflow["jobs"].values()
            for step in job.get("steps", [])
            if "uses" in step and not step["uses"].startswith("./")
        ]

        self.assertTrue(external_uses)
        self.assertTrue(
            all(re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+@[0-9a-f]{40}", ref) for ref in external_uses),
            external_uses,
        )
        self.assertNotIn("actions/setup-go", "\n".join(external_uses))

    def test_release_tools_are_downloaded_at_verified_digests(self) -> None:
        installer = (REPOSITORY_ROOT / "scripts/internal/install_release_tools.sh").read_text(
            encoding="utf-8"
        )
        workflow = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )
        release_workflow = (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(
            encoding="utf-8"
        )

        self.assertIn("54a87372498168b2d033e876fd41fa4e8035b872699e525a57046e1f2f09c860", installer)
        self.assertIn("ca69b3d3cd08f889a49dc0a383122f71cc528b83803671df5fd874d97485b108", installer)
        self.assertIn("cyclonedx-cli@sha256:252c2e26f468c25fea1e63ecde1bc3198ad6e9dbb57f5ed3236bddcb2281b3a7", installer)
        self.assertIn("cyclonedx-cli@sha256:252c2e26f468c25fea1e63ecde1bc3198ad6e9dbb57f5ed3236bddcb2281b3a7", release_workflow)
        self.assertNotIn("install.sh", release_workflow)
        self.assertNotIn("go install github.com/google/osv-scanner", release_workflow)
        self.assertEqual(workflow["jobs"]["native-hosts"]["permissions"], {"contents": "read"})
        verify_script = "\n".join(
            step.get("run", "") for step in workflow["jobs"]["verify-validation-run"]["steps"]
        )
        self.assertIn("release_candidate_digests.py verify", verify_script)
        self.assertNotIn("gh attestation verify", verify_script)
        for job_name, job in workflow["jobs"].items():
            if job.get("permissions", {}).get("contents") == "write":
                self.assertEqual(job.get("environment"), "release-publication", job_name)

    def test_crates_use_a_temporary_token_only_when_an_upload_is_pending(self) -> None:
        # Arrange
        workflow = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )
        job = workflow["jobs"]["publish-crates"]
        steps = {step.get("name", ""): step for step in job["steps"]}
        pending = "steps.cargo-check.outputs.crates != ''"

        # Act
        names = list(steps)
        script = "\n".join(step.get("run", "") for step in job["steps"])

        # Assert
        self.assertEqual(job["environment"], "release-publication")
        self.assertLess(
            names.index("Verify exact validated Cargo candidate"),
            names.index("Request a temporary crates.io token"),
        )
        self.assertEqual(steps["Request a temporary crates.io token"]["if"], pending)
        self.assertEqual(steps["Publish the exact validated crates"]["if"], pending)
        self.assertNotIn("secrets.", str(job))
        self.assertNotRegex(script, r"cargo (publish|package)")

    def test_latest_moves_only_after_the_release_is_verified(self) -> None:
        # Arrange
        workflow = yaml.safe_load(
            (REPOSITORY_ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        )

        # Act
        jobs_that_move_tags = {
            name
            for name, job in workflow["jobs"].items()
            if "npm dist-tag" in "\n".join(step.get("run", "") for step in job.get("steps", []))
        }
        job = workflow["jobs"]["promote-npm"]

        # Assert
        self.assertEqual(jobs_that_move_tags, {"promote-npm"})
        self.assertEqual(job["needs"], "finalize-release")
        self.assertEqual(job["environment"], "npm")
        self.assertIn("npm-latest-plan", job["steps"][-1]["run"])

    def test_manual_first_release_runbook_publishes_the_declared_packages(self) -> None:
        runbook = (REPOSITORY_ROOT / "docs/releasing/0.1.0-manual-runbook.md").read_text(
            encoding="utf-8"
        )
        self.assertIn("publish_crate_artifact.py", runbook)
        self.assertIn("@flektor-io/runtime-darwin-arm64", runbook)
        self.assertIn("@flektor-io/runtime-linux-x64-gnu", runbook)
        self.assertIn("@flektor-io/runtime-win32-x64-msvc", runbook)
        self.assertIn("@flektor-io/runtime-linux-arm64-gnu", runbook)
        self.assertIn("@flektor-io/runtime-linux-x64-musl", runbook)
        self.assertIn("@flektor-io/runtime-linux-arm64-musl", runbook)


if __name__ == "__main__":
    unittest.main()
