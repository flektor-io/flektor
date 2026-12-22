from __future__ import annotations

import json
import subprocess
import tempfile
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from unittest.mock import patch

from ci_affected import CargoGraph, ROOT
from plan_change import ChangePlanner, PlanError, integration_snapshot, load_change_classes, main, parse_porcelain_v1, worktree_paths


class IntegrationTests(unittest.TestCase):
    def test_review_range_survives_local_edits_but_rejects_changed_refs(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)

            def git(*args: str) -> None:
                subprocess.run(["git", "-c", "user.name=Test", "-c", "user.email=test@example.org",
                                *args], cwd=root, check=True, capture_output=True)

            git("init", "-b", "main")
            git("commit", "--allow-empty", "-m", "initial")
            git("switch", "-c", "dev")
            path = root / "shared.md"
            path.write_text("reviewed", encoding="utf-8")
            git("add", "shared.md")
            git("commit", "-m", "candidate")
            path.write_text("parallel edit", encoding="utf-8")
            before = integration_snapshot(root, "main", "dev")
            self.assertEqual(before["paths"], ["shared.md"])
            self.assertTrue(before["fastForward"])
            command = ["plan", "--integration", "--repository", directory,
                       "--base", "main", "--head", "dev",
                       "--expect-base", before["base"], "--expect-head", before["head"]]
            with patch("sys.argv", command), redirect_stdout(StringIO()):
                self.assertEqual(main(), 0)
                git("commit", "--allow-empty", "-m", "parallel commit")
                self.assertEqual(main(), 1)
                git("branch", "-f", "main", "dev")
                self.assertEqual(main(), 1)
            self.assertEqual(path.read_text(encoding="utf-8"), "parallel edit")


def graph_fixture() -> CargoGraph:
    package_roots = (
        ("contracts", "flektor-contracts", "engine/host-api"),
        ("runtime", "flektor-runtime", "engine/runtime"),
        ("benchmarks", "flektor-app-benchmarks", "apps/benchmarks"),
        ("connector", "flektor-connector-http", "connectors/http"),
        ("provider", "flektor-connector-http-provider", "connectors/http/provider"),
    )
    packages = [
        {
            "id": package_id,
            "name": name,
            "manifest_path": f"/repo/{root}/Cargo.toml",
            "targets": [
                {
                    "kind": (
                        ["rlib", "cdylib"]
                        if package_id == "runtime"
                        else ["bin"]
                        if package_id == "benchmarks"
                        else ["lib"]
                    )
                }
            ],
        }
        for package_id, name, root in package_roots
    ]
    metadata = {
        "workspace_members": [package["id"] for package in packages],
        "packages": packages,
        "resolve": {
            "nodes": [
                {"id": "contracts", "deps": []},
                {"id": "runtime", "deps": [{"pkg": "contracts"}]},
                {"id": "connector", "deps": []},
                {"id": "provider", "deps": [{"pkg": "connector"}]},
            ]
        },
    }
    return CargoGraph.from_metadata(
        metadata,
        Path("/repo"),
        source_shares=(),
    )


class PorcelainParsingTests(unittest.TestCase):
    def test_parses_staged_unstaged_untracked_deleted_and_both_rename_paths(self) -> None:
        output = (
            b"M  engine/runtime/src/staged.rs\0"
            b" M engine/runtime/src/unstaged.rs\0"
            b"?? engine/runtime/src/new.rs\0"
            b" D engine/runtime/src/deleted.rs\0"
            b"R  engine/runtime/src/renamed.rs\0engine/runtime/src/original.rs\0"
        )

        paths = parse_porcelain_v1(output)

        self.assertEqual(
            paths,
            (
                "engine/runtime/src/deleted.rs",
                "engine/runtime/src/new.rs",
                "engine/runtime/src/original.rs",
                "engine/runtime/src/renamed.rs",
                "engine/runtime/src/staged.rs",
                "engine/runtime/src/unstaged.rs",
            ),
        )

    def test_rejects_a_rename_without_its_origin_path(self) -> None:
        with self.assertRaises(PlanError):
            parse_porcelain_v1(b"R  engine/runtime/src/renamed.rs\0")

    def test_worktree_reader_accepts_an_injected_status_provider(self) -> None:
        calls: list[Path] = []

        def status_provider(repository: Path) -> bytes:
            calls.append(repository)
            return b"?? docs/new.md\0"

        self.assertEqual(worktree_paths(Path("/repo"), status_provider), ("docs/new.md",))
        self.assertEqual(calls, [Path("/repo")])


class PlannerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.graph = graph_fixture()
        self.planner = ChangePlanner(self.graph, load_change_classes(ROOT))
        self.revision = {
            "formatVersion": 1,
            "head": "a" * 40,
            "dirty": True,
            "tree_digest": "sha256:" + "b" * 64,
            "toolchain": "rustc 1.95.0",
            "host": "x86_64-pc-windows-msvc",
            "untracked": 1,
            "changed": 2,
        }

    def plan(self, paths: tuple[str, ...], **kwargs: object) -> dict[str, object]:
        return self.planner.build(paths, revision=self.revision, **kwargs)

    def test_library_target_detection_includes_rust_library_crate_types(self) -> None:
        self.assertTrue(self.graph.has_library("flektor-runtime"))
        self.assertFalse(self.graph.has_library("flektor-app-benchmarks"))

    def test_contract_source_reports_its_canonical_owner_and_test_command(self) -> None:
        plan = self.plan(("engine/host-api/src/domain/node.rs",))
        record = plan["paths"][0]

        self.assertEqual(record["owner"], "flektor-contracts")
        self.assertEqual(record["compiling_owners"], ["flektor-contracts"])
        self.assertEqual(record["class"], "public-contract-package")
        self.assertFalse(plan["full_suite"])
        self.assertIn("flektor-contracts", plan["packages"])
        self.assertFalse(any("run zero tests" in warning for warning in plan["warnings"]))
        self.assertIn(
            "cargo test -p flektor-contracts --lib --locked <filter>",
            plan["tiers"]["tier2_change"],
        )

    def test_unmapped_and_global_paths_fail_closed(self) -> None:
        for path in ("outside/unknown.data", "Cargo.lock"):
            with self.subTest(path=path):
                plan = self.plan((path,))
                self.assertTrue(plan["full_suite"])
                self.assertEqual(len(plan["packages"]), len(self.graph.names_by_id))
                self.assertTrue(plan["reason"])

    def test_script_class_forces_full_suite(self) -> None:
        plan = self.plan(("scripts/internal/plan_change.py",))

        self.assertTrue(plan["full_suite"])
        self.assertIn("scripts", plan["reason"])

    def test_docs_only_change_uses_the_documentation_lane(self) -> None:
        plan = self.plan(("docs/development/new-guide.md",))

        self.assertFalse(plan["full_suite"])
        self.assertEqual(plan["packages"], [])
        self.assertEqual(plan["tiers"]["tier1_edit"], ["./scripts/check.sh docs-prose"])
        self.assertEqual(plan["tiers"]["tier2_change"], ["./scripts/check.sh docs"])

    def test_connector_change_includes_both_packages_and_public_api_lane(self) -> None:
        plan = self.plan(("connectors/http/provider/src/lib.rs",))
        tier1 = plan["tiers"]["tier1_edit"]
        tier2 = plan["tiers"]["tier2_change"]

        self.assertIn("./scripts/check.sh fast flektor-connector-http", tier1)
        self.assertIn("./scripts/check.sh fast flektor-connector-http-provider", tier1)
        self.assertTrue(
            any(
                command
                == "cargo test -p flektor-connector-http -p flektor-connector-http-provider --lib --locked <filter>"
                for command in tier2
            )
        )
        self.assertIn("./scripts/check.sh api", plan["tiers"]["tier3_integration_ci"])

    def test_typescript_change_lists_typecheck_and_test(self) -> None:
        plan = self.plan(("sdk/typescript/packages/client/src/index.ts",))

        self.assertIn(
            "cd sdk/typescript/packages/client && bun run typecheck",
            plan["tiers"]["tier2_change"],
        )
        self.assertIn(
            "cd sdk/typescript/packages/client && bun run test",
            plan["tiers"]["tier2_change"],
        )

    def test_empty_input_is_not_the_ci_selectors_full_fallback(self) -> None:
        plan = self.plan(())

        self.assertFalse(plan["full_suite"])
        self.assertEqual(plan["reason"], "no changes")

    def test_revision_contains_full_dev03_identity_and_selection(self) -> None:
        plan = self.plan(
            ("engine/runtime/src/lib.rs",),
            selection_mode="range",
            selection_base="base",
            selection_head="head",
        )

        self.assertEqual(plan["revision"]["tree_digest"], self.revision["tree_digest"])
        self.assertEqual(plan["revision"]["changed"], self.revision["changed"])
        self.assertEqual(
            plan["revision"]["selection"],
            {"mode": "range", "base": "base", "head": "head"},
        )

    def test_results_and_json_are_deterministic_for_path_order(self) -> None:
        first = self.plan(("engine/runtime/src/lib.rs", "docs/development/guide.md"))
        second = self.plan(("docs/development/guide.md", "engine/runtime/src/lib.rs"))

        self.assertEqual(first, second)
        self.assertEqual(json.loads(json.dumps(first, sort_keys=True)), first)

    def test_failed_range_read_is_full_suite_instead_of_no_changes(self) -> None:
        plan = self.plan((), input_error="git diff failed; selecting the full suite")

        self.assertTrue(plan["full_suite"])
        self.assertEqual(len(plan["packages"]), len(self.graph.names_by_id))
        self.assertIn("git diff failed", plan["reason"])

    def test_cli_emits_versioned_json_with_identity_and_plan_fields(self) -> None:
        output = StringIO()
        with (
            patch("plan_change._selection_paths", return_value=(("engine/runtime/src/lib.rs",), "paths", None, None, None)),
            patch("plan_change._read_revision", return_value=self.revision),
            patch("plan_change.CargoGraph.from_workspace", return_value=self.graph),
            patch("sys.argv", ["plan_change", "--paths", "engine/runtime/src/lib.rs", "--json"]),
            redirect_stdout(output),
        ):
            exit_code = main()

        payload = json.loads(output.getvalue())
        self.assertEqual(exit_code, 0)
        self.assertEqual(payload["formatVersion"], 1)
        self.assertEqual(payload["revision"]["tree_digest"], self.revision["tree_digest"])
        self.assertEqual(set(payload), {"formatVersion", "revision", "paths", "packages", "tiers", "warnings", "full_suite", "reason"})


if __name__ == "__main__":
    unittest.main()
