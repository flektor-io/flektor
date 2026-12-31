from __future__ import annotations

import os
import subprocess
import tempfile
import unittest
from unittest.mock import patch
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]


class CheckSuiteTests(unittest.TestCase):
    def test_public_api_checker_uses_owner_manifests_without_rewriting_the_lock(self) -> None:
        check_api = (ROOT / "scripts/internal/check_api.sh").read_text(encoding="utf-8")

        self.assertIn('flektor-contracts) printf \'%s\\n\' "$repository_root/engine/host-api/Cargo.toml" ;;', check_api)
        self.assertIn('flektor-plugin-sdk) printf \'%s\\n\' "$repository_root/plugins/api/Cargo.toml" ;;', check_api)
        self.assertIn('lock_hash_before=$(git hash-object "$repository_root/Cargo.lock")', check_api)
        self.assertIn('lock_hash_after=$(git hash-object "$repository_root/Cargo.lock")', check_api)

    def test_disk_inventory_is_registered_and_guards_expensive_suites(self) -> None:
        source = (ROOT / "scripts/check.sh").read_text(encoding="utf-8")
        stable = source.split("run_stable() {", 1)[1].split("run_stable_static() {", 1)[0]
        affected = source.split("run_affected_package_checks() {", 1)[1].split(
            "run_all() {", 1
        )[0]
        all_suite = source.split("run_all() {", 1)[1].split("suite=${1:-stable}", 1)[0]

        self.assertIn("disk [options]", source)
        self.assertIn('  disk)\n', source)
        self.assertIn('run_step "disk inventory"', source)
        self.assertIn("evidence        Print the current source-tree evidence identity", source)
        self.assertIn('  evidence)\n', source)
        self.assertIn('run_step "source evidence identity"', source)
        self.assertIn('run_step "disk guard"', stable)
        self.assertIn('run_step "unused Cargo dependencies" cargo machete', source)
        self.assertIn('run_step "disk guard"', affected)
        self.assertIn("run_stable", all_suite)

    def test_plan_suite_is_registered_and_only_prints_an_advisory_plan(self) -> None:
        source = (ROOT / "scripts/check.sh").read_text(encoding="utf-8")
        plan_case = source.split("  plan)\n", 1)[1].split("  plugins)\n", 1)[0]

        self.assertIn("plan [options]", source)
        self.assertIn('run_step "advisory change plan" python3 "$internal/plan_change.py" "$@"', plan_case)

    def test_affected_plugin_sdk_checks_sdk_reexport_api(self) -> None:
        source = (ROOT / "scripts/check.sh").read_text(encoding="utf-8")

        affected_case = source.split("run_affected_package_checks() {", 1)[1].split(
            "run_all() {", 1
        )[0]

        self.assertIn("flektor-plugin-sdk) check_embedded_sdk=1", affected_case)
        self.assertIn("flektor-connector-*|flektor-plugin-sdk) check_embedded_sdk=1 ;;", affected_case)
        self.assertIn('package_args="$package_args -p $package"', affected_case)
        self.assertIn('sh "$internal/check_api.sh" --package flektor-sdk', affected_case)

    def test_affected_suite_fetches_dependencies_before_offline_checks(self) -> None:
        source = (ROOT / "scripts/check.sh").read_text(encoding="utf-8")

        affected_case = source.split("run_affected_package_checks() {", 1)[1].split(
            "run_all() {", 1
        )[0]

        fetch = affected_case.index("cargo fetch --locked")
        self.assertLess(fetch, affected_case.index("run_docs"))

    def test_fuzz_visibility_check_fetches_dependencies_before_running_offline(self) -> None:
        source = (ROOT / "scripts/check.sh").read_text(encoding="utf-8")

        body = source.split("run_fuzz_visibility_check() {", 1)[1].split("\n}", 1)[0]

        self.assertEqual(source.count("check_fuzz_module_visibility.py"), 1)
        self.assertLess(
            body.index("cargo fetch --locked"), body.index("check_fuzz_module_visibility.py")
        )

    def affected_cargo_commands(self, *packages: str) -> list[str]:
        with tempfile.TemporaryDirectory(prefix="flektor-affected-suite-") as temporary:
            root = Path(temporary)
            (root / "scripts/internal").mkdir(parents=True)
            for name in ("scripts/check.sh", "scripts/internal/timing.sh"):
                (root / name).write_text((ROOT / name).read_text(encoding="utf-8"), encoding="utf-8")
            log = root / "cargo.log"
            for name, body in (("python3", ""), ("cargo", 'printf "%s\\n" "$*" >> "$CARGO_LOG"\n')):
                tool = root / "bin" / name
                tool.parent.mkdir(exist_ok=True)
                tool.write_text(f"#!/bin/sh\n{body}", encoding="utf-8")
                tool.chmod(0o755)
            subprocess.run(
                ["sh", str(root / "scripts/check.sh"), "affected", *packages],
                cwd=root,
                env=os.environ | {
                    "PATH": str(root / "bin") + os.pathsep + os.environ["PATH"],
                    "CARGO_LOG": str(log),
                    "FLEKTOR_TIMINGS_FILE": "",
                },
                capture_output=True,
                check=True,
            )
            return log.read_text(encoding="utf-8").splitlines()

    def test_affected_suite_never_enables_all_benchmark_features(self) -> None:
        commands = self.affected_cargo_commands("flektor-host", "flektor-app-benchmarks")

        all_features = [command for command in commands if "--all-features" in command]
        self.assertEqual([command.split()[0] for command in all_features], ["clippy", "test"])
        for command in all_features:
            self.assertIn("-p flektor-host", command)
            self.assertNotIn("flektor-app-benchmarks", command)
        self.assertTrue(any("-p flektor-app-benchmarks" in c and "--features" in c for c in commands))

    def test_affected_suite_with_only_benchmarks_skips_the_all_feature_passes(self) -> None:
        commands = self.affected_cargo_commands("flektor-app-benchmarks")

        self.assertFalse([command for command in commands if "--all-features" in command])

    def test_affected_suite_runs_tests_serially_like_the_stable_suite(self) -> None:
        commands = self.affected_cargo_commands("flektor-host")

        tests = [command for command in commands if command.startswith("test ")]
        self.assertEqual(len(tests), 1)
        self.assertIn("--all-features", tests[0])
        for command in tests:
            self.assertTrue(command.endswith("-- --test-threads=1"), command)

    def test_affected_suite_parts_split_compilation_checks_from_tests(self) -> None:
        with patch.dict(os.environ, {"FLEKTOR_STABLE_PART": "static"}):
            static = self.affected_cargo_commands("flektor-host")
        with patch.dict(os.environ, {"FLEKTOR_STABLE_PART": "tests"}):
            tests = self.affected_cargo_commands("flektor-host")

        self.assertFalse([command for command in static if command.startswith("test ")])
        self.assertTrue([command for command in static if command.startswith("clippy ")])
        self.assertFalse([command for command in tests if command.startswith(("check ", "clippy "))])
        self.assertTrue([command for command in tests if command.startswith("test ")])

    def test_worker_suite_runs_rust_and_typescript_protocol_tests(self) -> None:
        source = (ROOT / "scripts/check.sh").read_text(encoding="utf-8")

        worker_case = source.split("  workers)\n", 1)[1].split("  kill-points", 1)[0]

        self.assertIn("cargo test -p flektor-contracts --lib --features testing", worker_case)
        self.assertIn("ports::worker_stream::tests::", worker_case)
        self.assertIn("cargo test -p flektor-host --features protocol worker_activation_", worker_case)
        self.assertIn("protocol-worker.test.ts", worker_case)
        self.assertIn("code-worker.test.ts", worker_case)
        self.assertNotIn("check_ga_evidence.py", worker_case)

    def test_stable_tests_give_host_api_its_measured_thread_setting(self) -> None:
        source = (ROOT / "scripts/check.sh").read_text(encoding="utf-8")
        workspace_tests = source.split("run_workspace_tests() {", 1)[1].split(
            "run_docs() {", 1
        )[0]

        self.assertIn("test_threads=${FLEKTOR_TEST_THREADS:-1}", workspace_tests)
        self.assertIn("host_api_test_threads=$FLEKTOR_HOST_API_TEST_THREADS", workspace_tests)
        self.assertIn("host_api_test_threads=4", workspace_tests)
        self.assertIn("--exclude flektor-contracts", workspace_tests)
        self.assertIn("cargo test -p flektor-contracts", workspace_tests)
        self.assertIn("--all-targets --all-features --locked", workspace_tests)
        self.assertIn(
            'FLEKTOR_HOST_API_TEST_THREADS must be a positive integer.', workspace_tests
        )

    def test_evidence_manifest_name_describes_the_structural_check(self) -> None:
        result = subprocess.run(
            ["./scripts/check.sh", "--help"],
            cwd=ROOT,
            capture_output=True,
            text=True,
            check=True,
        )

        self.assertIn("evidence-manifest", result.stdout)
        self.assertNotRegex(result.stdout, r"(?m)^  ga\s")
        self.assertRegex(result.stdout, r"(?m)^  workers\s+Rust and TypeScript")

    def test_msrv_suite_checks_the_six_direct_owner_packages(self) -> None:
        source = (ROOT / "scripts/internal/check_msrv.sh").read_text(encoding="utf-8")

        self.assertIn("flektor-plugin-sdk flektor-contracts flektor-core flektor-runtime flektor-host flektor-sdk", source)
        self.assertIn('cargo check -p "$package" --lib --all-features --locked', source)
        self.assertNotIn("flektor-assemble", source)
        self.assertIn("rustup run 1.95.0 cargo check", source)

    def test_published_package_inventory_accepts_the_reviewed_worktree(self) -> None:
        source = (ROOT / "scripts/internal/check_published_sdk.sh").read_text(encoding="utf-8")

        self.assertIn('cargo package --list -p "$package" --locked --allow-dirty', source)
        self.assertIn("-Z direct-minimal-versions", source)
        self.assertNotIn("--lockfile-path", source)
        self.assertIn('trap cleanup EXIT HUP INT TERM', source)
        self.assertIn('--stage "$minimal_versions_root"', source)
        self.assertNotIn('--manifest-path "$repository_root', source)

    def test_contract_suite_materializes_every_wasm_profile_before_package_builds(self) -> None:
        source = (ROOT / "scripts/internal/check_contracts.sh").read_text(encoding="utf-8")

        self.assertIn(".generated/wasm/flektor_sdk_shared_core_wasm.js", source)
        self.assertNotIn("wasm-decision-table", source)
        self.assertNotIn("generate:wasm:decision-table", source)
        self.assertIn(".generated/wasm-kernel/flektor_sdk.js", source)
        self.assertIn("bun run generate:wasm-kernel", source)

    def test_contract_suite_reuses_the_native_host_after_building_it_once(self) -> None:
        source = (ROOT / "scripts/internal/check_contracts.sh").read_text(encoding="utf-8")

        native_host_build = source.index(
            'python3 "$repository_root/scripts/release/package_native_hosts.py"'
        )
        skip_rebuild = source.index("export FLEKTOR_SKIP_NATIVE_BUILD=1")
        package_checks = source.index("bun run check")

        self.assertLess(native_host_build, skip_rebuild)
        self.assertLess(skip_rebuild, package_checks)

    def test_repository_suite_discovers_script_test_modules(self) -> None:
        source = (ROOT / "scripts/check.sh").read_text(encoding="utf-8")
        self.assertIn("python3 -m unittest discover -p 'test_*.py'", source)


if __name__ == "__main__":
    unittest.main()
