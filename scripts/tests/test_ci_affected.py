from __future__ import annotations

import json
import re
import subprocess
import tempfile
import unittest
from contextlib import redirect_stdout
from io import StringIO
from pathlib import Path
from unittest.mock import patch

from ci_affected import (
    AffectedSelection,
    CargoGraph,
    ROOT,
    SourceShare,
    SourceShareDiscoveryError,
    discover_source_shares,
    main,
    read_changed_paths,
)


def metadata_fixture() -> dict[str, object]:
    packages = [
        {"id": "leaf", "name": "flektor-connector-leaf", "manifest_path": "/repo/connectors/leaf/Cargo.toml"},
        {"id": "leaf-provider", "name": "flektor-connector-leaf-provider", "manifest_path": "/repo/connectors/leaf/provider/Cargo.toml"},
        {"id": "runtime", "name": "flektor-runtime", "manifest_path": "/repo/engine/runtime/Cargo.toml"},
        {"id": "app", "name": "flektor-app", "manifest_path": "/repo/apps/app/Cargo.toml"},
    ]
    return {
        "workspace_members": [package["id"] for package in packages],
        "packages": packages,
        "resolve": {
            "nodes": [
                {"id": "leaf", "deps": []},
                {
                    "id": "leaf-provider",
                    "deps": [{"pkg": "leaf", "dep_kinds": [{"kind": "build"}]}],
                },
                {
                    "id": "app",
                    "deps": [{"pkg": "leaf-provider", "dep_kinds": [{"kind": "dev"}]}],
                },
                {"id": "runtime", "deps": []},
            ]
        },
    }


def source_share_metadata_fixture() -> dict[str, object]:
    packages = [
        {"id": "owner", "name": "owner", "manifest_path": "/repo/engine/owner/Cargo.toml"},
        {"id": "includer", "name": "includer", "manifest_path": "/repo/engine/includer/Cargo.toml"},
        {"id": "middle", "name": "middle", "manifest_path": "/repo/engine/middle/Cargo.toml"},
        {"id": "dependent", "name": "dependent", "manifest_path": "/repo/engine/dependent/Cargo.toml"},
    ]
    return {
        "workspace_members": [package["id"] for package in packages],
        "packages": packages,
        "resolve": {
            "nodes": [
                {"id": "owner", "deps": []},
                {"id": "includer", "deps": []},
                {"id": "middle", "deps": [{"pkg": "includer"}]},
                {"id": "dependent", "deps": [{"pkg": "middle"}]},
            ]
        },
    }


def no_deps_workspace_metadata() -> dict[str, object]:
    result = subprocess.run(
        ["cargo", "metadata", "--no-deps", "--format-version", "1", "--locked"],
        cwd=ROOT,
        check=False,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if result.returncode != 0:
        raise unittest.SkipTest(
            "cargo metadata --no-deps is unavailable: "
            + result.stderr.decode(errors="replace").strip()
        )
    return json.loads(result.stdout)


class CargoGraphTests(unittest.TestCase):
    def setUp(self) -> None:
        # Arrange
        self.graph = CargoGraph.from_metadata(metadata_fixture(), Path("/repo"))

    def test_multi_owner_change_selects_the_union_of_their_closures(self) -> None:
        paths = ("connectors/leaf/src/lib.rs", "engine/runtime/src/lib.rs")

        selection = AffectedSelection.from_paths(paths, self.graph)

        self.assertFalse(selection.full_suite)
        self.assertEqual(
            set(selection.packages),
            {"flektor-connector-leaf", "flektor-connector-leaf-provider", "flektor-app", "flektor-runtime"},
        )

    def test_rename_across_owners_selects_both_owners(self) -> None:
        with tempfile.TemporaryDirectory() as directory:

            def git(*arguments: str) -> str:
                command = ["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", *arguments]
                result = subprocess.run(command, cwd=directory, check=True, capture_output=True, text=True)
                return result.stdout.strip()

            source = Path(directory, "connectors/leaf/src/moved.rs")
            source.parent.mkdir(parents=True)
            source.write_text("pub fn moved() {}\n", encoding="utf-8")
            git("init", "--quiet")
            git("add", ".")
            git("commit", "--quiet", "--no-gpg-sign", "--no-verify", "-m", "base")
            base = git("rev-parse", "HEAD")
            Path(directory, "engine/runtime/src").mkdir(parents=True)
            git("mv", "connectors/leaf/src/moved.rs", "engine/runtime/src/moved.rs")
            git("commit", "--quiet", "--no-gpg-sign", "--no-verify", "-m", "move")

            with patch("ci_affected.ROOT", Path(directory)):
                paths = read_changed_paths(base, git("rev-parse", "HEAD"))

        selection = AffectedSelection.from_paths(paths, self.graph)
        self.assertEqual(set(selection.changed_packages), {"flektor-connector-leaf", "flektor-runtime"})

    def test_reverse_closure_includes_build_and_development_dependencies(self) -> None:
        # Arrange
        changed = ("leaf",)

        # Act
        closure = self.graph.package_names(self.graph.dependents_of(changed))

        # Assert
        self.assertEqual(
            closure,
            ("flektor-app", "flektor-connector-leaf", "flektor-connector-leaf-provider"),
        )

    def test_nested_package_paths_select_the_most_specific_owner(self) -> None:
        # Arrange
        path = "connectors/leaf/provider/src/lib.rs"

        # Act
        package_id = self.graph.package_for_path(path)

        # Assert
        self.assertEqual(package_id, "leaf-provider")


class SourceShareSelectionTests(unittest.TestCase):
    def setUp(self) -> None:
        # Arrange
        self.share = SourceShare("engine/owner/src", True, "includer")
        self.graph = CargoGraph.from_metadata(
            source_share_metadata_fixture(),
            Path("/repo"),
            source_shares=(self.share,),
        )

    def test_tree_share_selects_includer_but_not_for_a_path_outside_the_tree(self) -> None:
        # Arrange
        shared_path = "engine/owner/src/a.rs"
        outside_path = "engine/owner/other.rs"

        # Act
        shared_selection = AffectedSelection.from_paths((shared_path,), self.graph)
        outside_selection = AffectedSelection.from_paths((outside_path,), self.graph)

        # Assert
        self.assertIn("includer", shared_selection.changed_packages)
        self.assertIn("includer", shared_selection.packages)
        self.assertNotIn("includer", outside_selection.changed_packages)
        self.assertNotIn("includer", outside_selection.packages)

    def test_file_share_selects_the_file_and_sibling_module_directory(self) -> None:
        # Arrange
        graph = CargoGraph.from_metadata(
            source_share_metadata_fixture(),
            Path("/repo"),
            source_shares=(SourceShare("engine/owner/src/sync.rs", False, "includer"),),
        )

        # Act
        exact = AffectedSelection.from_paths(("engine/owner/src/sync.rs",), graph)
        sibling = AffectedSelection.from_paths(("engine/owner/src/sync/inner.rs",), graph)
        other = AffectedSelection.from_paths(("engine/owner/src/other.rs",), graph)

        # Assert
        self.assertIn("includer", exact.packages)
        self.assertIn("includer", sibling.packages)
        self.assertNotIn("includer", other.packages)

    def test_source_share_includer_dependents_are_selected_transitively(self) -> None:
        # Arrange
        path = "engine/owner/src/a.rs"

        # Act
        selection = AffectedSelection.from_paths((path,), self.graph)

        # Assert
        self.assertIn("includer", selection.packages)
        self.assertIn("middle", selection.packages)
        self.assertIn("dependent", selection.packages)

    def test_paths_without_a_share_keep_their_baseline_package_selection(self) -> None:
        # Arrange
        cases = (
            ("engine/owner/other.rs", ("owner",)),
            ("engine/includer/src/lib.rs", ("dependent", "includer", "middle")),
            ("engine/middle/src/lib.rs", ("dependent", "middle")),
            ("engine/dependent/src/lib.rs", ("dependent",)),
            ("sdk/typescript/src/index.ts", ()),
        )

        # Act
        selections = tuple(
            (path, AffectedSelection.from_paths((path,), self.graph)) for path, _ in cases
        )

        # Assert
        for (path, expected), (selected_path, selection) in zip(cases, selections, strict=True):
            with self.subTest(path=path):
                self.assertEqual(selected_path, path)
                self.assertEqual(selection.packages, expected)
                self.assertEqual(selection.source_shares, ())

    def test_cli_json_reports_sorted_matching_source_shares_and_preserves_existing_keys(self) -> None:
        # Arrange
        graph = CargoGraph.from_metadata(
            source_share_metadata_fixture(),
            Path("/repo"),
            source_shares=(
                SourceShare("engine/owner/src/a.rs", False, "includer"),
                SourceShare("engine/owner/src", True, "includer"),
            ),
        )
        output = StringIO()

        # Act
        with (
            patch("ci_affected.read_changed_paths", return_value=("engine/owner/src/a.rs",)),
            patch("ci_affected.CargoGraph.from_workspace", return_value=graph),
            patch("sys.argv", ["ci_affected", "--base", "base", "--head", "head"]),
            redirect_stdout(output),
        ):
            exit_code = main()
        payload = json.loads(output.getvalue())

        # Assert
        self.assertEqual(exit_code, 0)
        self.assertEqual(
            set(payload),
            {
                "full_suite",
                "packages",
                "changed_packages",
                "docs",
                "docs_only",
                "policy",
                "typescript",
                "reason",
                "source_shares",
            },
        )
        self.assertEqual(
            payload["source_shares"],
            [
                {"prefix": "engine/owner/src", "includer": "includer"},
                {"prefix": "engine/owner/src/a.rs", "includer": "includer"},
            ],
        )

    def test_cli_fails_closed_when_source_share_discovery_fails(self) -> None:
        # Arrange
        output = StringIO()

        # Act
        with (
            patch(
                "ci_affected.read_changed_paths",
                return_value=("engine/host-api/src/domain/mod.rs",),
            ),
            patch(
                "ci_affected.CargoGraph.from_workspace",
                side_effect=SourceShareDiscoveryError("unresolved path"),
            ),
            patch("sys.argv", ["ci_affected", "--base", "base", "--head", "head"]),
            redirect_stdout(output),
        ):
            exit_code = main()
        payload = json.loads(output.getvalue())

        # Assert
        self.assertEqual(exit_code, 0)
        self.assertTrue(payload["full_suite"])
        self.assertEqual(payload["packages"], [])
        self.assertEqual(payload["source_shares"], [])
        self.assertTrue(payload["reason"].startswith("source-sharing discovery failed:"))


class SourceShareDiscoveryTests(unittest.TestCase):
    def setUp(self) -> None:
        # Arrange
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)
        self.root = Path(self.temp_dir.name)
        self.owner_root = self.root / "owner"
        self.includer_root = self.root / "includer"
        self.owner_root.mkdir()
        self.includer_root.mkdir()
        self.graph_roots = {"owner": "owner", "includer": "includer"}

    def write_file(self, path: Path, contents: str) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(contents, encoding="utf-8")

    def test_discovers_a_relative_cross_package_path(self) -> None:
        # Arrange
        self.write_file(self.owner_root / "src/shared.rs", "pub struct Shared;\n")
        self.write_file(
            self.includer_root / "src/lib.rs",
            '#[path = "../../owner/src/shared.rs"] mod shared;\n',
        )

        # Act
        shares = discover_source_shares(self.graph_roots, self.root)

        # Assert
        self.assertEqual(shares, (SourceShare("owner/src/shared.rs", False, "includer"),))

    def test_discovers_a_path_inside_an_inline_module(self) -> None:
        # Arrange
        self.write_file(self.owner_root / "src/inner.rs", "pub struct Inner;\n")
        self.write_file(
            self.includer_root / "src/lib.rs",
            "mod nested {\n"
            '    #[path = "../../../owner/src/inner.rs"]\n'
            "    mod child;\n"
            "}\n",
        )

        # Act
        shares = discover_source_shares(self.graph_roots, self.root)

        # Assert
        self.assertEqual(shares, (SourceShare("owner/src/inner.rs", False, "includer"),))

    def test_unresolved_path_raises_value_error(self) -> None:
        # Arrange
        self.write_file(
            self.includer_root / "src/lib.rs",
            '#[path = "../../owner/src/missing.rs"]\nmod missing;\n',
        )

        # Act / Assert
        with self.assertRaisesRegex(ValueError, r"unresolved #\[path\]"):
            discover_source_shares(self.graph_roots, self.root)

    def test_path_outside_workspace_package_roots_raises_value_error(self) -> None:
        # Arrange
        self.write_file(self.root / "outside.rs", "pub struct Outside;\n")
        self.write_file(
            self.includer_root / "src/lib.rs",
            '#[path = "../../outside.rs"]\nmod outside;\n',
        )

        # Act / Assert
        with self.assertRaisesRegex(ValueError, r"unresolved #\[path\]"):
            discover_source_shares(self.graph_roots, self.root)

    def test_same_package_path_is_ignored(self) -> None:
        # Arrange
        self.write_file(self.includer_root / "src/local.rs", "pub struct Local;\n")
        self.write_file(
            self.includer_root / "src/lib.rs",
            '#[path = "local.rs"]\nmod local;\n',
        )

        # Act
        shares = discover_source_shares(self.graph_roots, self.root)

        # Assert
        self.assertEqual(shares, ())



class AffectedSelectionTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        # Arrange
        try:
            cls.graph = CargoGraph.from_workspace()
        except SourceShareDiscoveryError:
            raise
        except (OSError, RuntimeError, ValueError) as error:
            raise unittest.SkipTest(f"real workspace Cargo metadata is unavailable: {error}") from error

    def test_provider_change_selects_only_its_cargo_dependents(self) -> None:
        # Arrange
        path = "connectors/data-validation/provider/src/lib.rs"

        # Act
        selection = AffectedSelection.from_paths((path,), self.graph)

        # Assert
        self.assertFalse(selection.full_suite)
        self.assertIn("flektor-connector-data-validation-provider", selection.changed_packages)
        self.assertEqual(selection.packages, ("flektor-connector-data-validation-provider",))
        self.assertNotIn("flektor-runtime", selection.packages)
        self.assertNotIn("flektor-sdk", selection.packages)

    def test_plugin_api_change_selects_nearly_the_whole_workspace(self) -> None:
        # Arrange
        path = "plugins/api/src/lib.rs"

        # Act
        selection = AffectedSelection.from_paths((path,), self.graph)

        # Assert
        self.assertFalse(selection.full_suite)
        self.assertIn("flektor-plugin-sdk", selection.changed_packages)
        self.assertIn("flektor-runtime", selection.packages)
        self.assertGreaterEqual(len(selection.packages), len(self.graph.names_by_id) - 10)

    def test_contract_change_selects_the_full_suite(self) -> None:
        # Arrange
        path = "contracts/1.0.0/proto/flektor_engine_v1.proto"

        # Act
        selection = AffectedSelection.from_paths((path,), self.graph)

        # Assert
        self.assertTrue(selection.full_suite)
        self.assertEqual(set(selection.packages), set(self.graph.names_by_id.values()))

    def test_documentation_only_change_selects_only_documentation(self) -> None:
        # Arrange
        paths = (
            "docs/features/README.md",
            "connectors/leaf/README.md",
            "scripts/README.md",
            "CONTRIBUTING.md",
        )

        # Act
        selection = AffectedSelection.from_paths(paths, self.graph)

        # Assert
        self.assertFalse(selection.full_suite)
        self.assertTrue(selection.docs_changed)
        self.assertEqual(selection.packages, ())
        rust_quality = (ROOT / ".github/workflows/rust-quality.yml").read_text(encoding="utf-8")
        plugin_gate = rust_quality.split("  plugin-isolation-gate:\n", maxsplit=1)[1].split(
            "\n  msrv:", maxsplit=1
        )[0]
        self.assertIn("needs: changes", plugin_gate)
        self.assertIn(
            "if: needs.changes.outputs.ready == 'true' && needs.changes.outputs.full_suite == 'true'",
            plugin_gate,
        )

    def test_policy_and_tooling_changes_do_not_select_the_cargo_workspace(self) -> None:
        for path in (
            ".github/CODEOWNERS",
            ".github/workflows/platforms-pr.yml",
            "scripts/internal/check_dco.py",
            "scripts/tests/test_contribute.py",
        ):
            with self.subTest(path=path):
                selection = AffectedSelection.from_paths((path,), self.graph)

                self.assertFalse(selection.full_suite)
                self.assertEqual(selection.packages, ())
                self.assertTrue(selection.policy_changed)

    def test_files_that_define_the_validation_keep_the_full_suite(self) -> None:
        for path in (
            ".github/actions/install-protoc/action.yml",
            ".github/workflows/rust-quality.yml",
            ".github/workflows/sdk-quality.yml",
            "scripts/check.sh",
            "scripts/config/coverage-core-targets.json",
            "scripts/internal/check_msrv.sh",
            "scripts/internal/ci_affected.py",
            "scripts/toolchain/install_uv.sh",
        ):
            with self.subTest(path=path):
                selection = AffectedSelection.from_paths((path,), self.graph)

                self.assertTrue(selection.full_suite)
                self.assertTrue(selection.policy_changed or not path.startswith(("scripts/", ".github/")))

    def test_a_policy_change_keeps_the_packages_changed_with_it(self) -> None:
        selection = AffectedSelection.from_paths(
            ("scripts/internal/check_dco.py", "connectors/decision-table/src/lib.rs"), self.graph
        )

        self.assertFalse(selection.full_suite)
        self.assertTrue(selection.packages)
        self.assertTrue(selection.policy_changed)

    def test_unmapped_path_fails_open_to_the_full_suite(self) -> None:
        # Arrange
        path = "generated/unknown-output.bin"

        # Act
        selection = AffectedSelection.from_paths((path,), self.graph)

        # Assert
        self.assertTrue(selection.full_suite)
        self.assertIn("unmapped path changed", selection.reason or "")

    def test_real_workspace_source_shares_select_the_compiling_packages(self) -> None:
        # Arrange
        name_by_share = {
            (share.prefix, self.graph.names_by_id[share.includer_id])
            for share in self.graph.source_shares
        }
        paths = (
            ("engine/runtime/src/sync.rs", "flektor-app-benchmarks-runtime-loom-tests"),
            (
                "engine/runtime/src/engine/sharded_map.rs",
                "flektor-app-benchmarks-runtime-loom-tests",
            ),
        )

        # Act
        selections = tuple(AffectedSelection.from_paths((path,), self.graph) for path, _ in paths)

        # Assert
        for (path, expected_includer), selection in zip(paths, selections, strict=True):
            with self.subTest(path=path):
                self.assertIn((path.rsplit("/", maxsplit=1)[0] if path.endswith("mod.rs") else path, expected_includer), name_by_share)
                self.assertIn(expected_includer, selection.changed_packages)
                self.assertIn(expected_includer, selection.packages)


class SourceShareWorkspaceGuardTests(unittest.TestCase):
    def test_every_real_cross_package_path_attribute_is_discovered(self) -> None:
        # Arrange
        metadata = no_deps_workspace_metadata()
        members = set(metadata["workspace_members"])
        packages = [package for package in metadata["packages"] if package["id"] in members]
        graph_roots = {
            package["id"]: Path(package["manifest_path"]).resolve().parent.relative_to(ROOT).as_posix()
            for package in packages
        }
        names_by_id = {package["id"]: package["name"] for package in packages}
        shares = discover_source_shares(graph_roots, ROOT)
        expected_shares = {
            ("engine/runtime/src/sync.rs", "flektor-app-benchmarks-runtime-loom-tests"),
            (
                "engine/runtime/src/engine/sharded_map.rs",
                "flektor-app-benchmarks-runtime-loom-tests",
            ),
        }
        actual_shares = {(share.prefix, names_by_id[share.includer_id]) for share in shares}
        metadata["resolve"] = {
            "nodes": [{"id": package_id, "deps": []} for package_id in members]
        }
        graph = CargoGraph.from_metadata(metadata, ROOT, source_shares=shares)
        contracts_selection = AffectedSelection.from_paths(
            ("engine/host-api/src/domain/node.rs",), graph
        )
        package_roots = {
            package_id: (ROOT / package_root).resolve()
            for package_id, package_root in graph_roots.items()
        }
        source_files: set[Path] = set()
        for package_root in package_roots.values():
            for source_file in package_root.rglob("*.rs"):
                relative_file = source_file.relative_to(ROOT)
                if {"target", "node_modules", ".git"}.intersection(relative_file.parts):
                    continue
                source_files.add(source_file)
        attribute = re.compile(r'^\s*#\s*\[\s*path\s*=\s*"([^"]+)"')
        module_declaration = re.compile(r"\bmod\s+([A-Za-z_][A-Za-z_0-9]*)\b")

        def package_for(path: Path) -> str | None:
            relative = path.resolve().relative_to(ROOT).as_posix()
            owners = (
                (package_root.relative_to(ROOT).as_posix(), package_id)
                for package_id, package_root in package_roots.items()
                if relative == package_root.relative_to(ROOT).as_posix()
                or relative.startswith(f"{package_root.relative_to(ROOT).as_posix()}/")
            )
            owner = max(owners, key=lambda item: len(item[0]), default=None)
            return None if owner is None else owner[1]

        # Act / Assert
        self.assertTrue(expected_shares.issubset(actual_shares))
        self.assertIn("flektor-contracts", contracts_selection.changed_packages)
        self.assertIn("flektor-contracts", contracts_selection.packages)
        for source_file in sorted(source_files):
            including_id = package_for(source_file)
            if including_id is None:
                continue
            lines = source_file.read_text(encoding="utf-8").splitlines()
            in_parse_quote = False
            raw_string_closing: str | None = None
            for line_number, line in enumerate(lines):
                if raw_string_closing is not None:
                    if raw_string_closing in line:
                        raw_string_closing = None
                    continue
                raw_string_start = re.search(r'(?<![A-Za-z_0-9])(?:b|c)?r(#+)?"', line)
                if raw_string_start is not None:
                    raw_string_closing = '"' + (raw_string_start.group(1) or "")
                    if raw_string_closing in line[raw_string_start.end() :]:
                        raw_string_closing = None
                    continue
                if "syn::parse_quote!(" in line:
                    in_parse_quote = True
                if in_parse_quote:
                    if line.strip() == ");":
                        in_parse_quote = False
                    continue
                match = attribute.match(line)
                if match is None:
                    continue
                candidates = [source_file.parent / match.group(1)]
                if line[: len(line) - len(line.lstrip())]:
                    module_match = module_declaration.search(line[match.end() :])
                    if module_match is None:
                        for following_line in lines[line_number + 1 :]:
                            stripped = following_line.strip()
                            if not stripped or stripped.startswith("#[") or stripped.startswith("//"):
                                continue
                            module_match = module_declaration.search(following_line)
                            break
                    if module_match is not None:
                        candidates.insert(0, source_file.parent / module_match.group(1) / match.group(1))
                target = next((candidate.resolve() for candidate in candidates if candidate.is_file()), None)
                if target is None:
                    self.fail(f"unresolved #[path] in {source_file}:{line_number + 1}")
                target_id = package_for(target)
                if target_id is None or target_id == including_id:
                    continue
                relative_target = target.relative_to(ROOT).as_posix()
                self.assertTrue(
                    any(share.includer_id == including_id and share.contains(relative_target) for share in shares),
                    f"missing source-sharing edge for {names_by_id[including_id]}: "
                    f"{relative_target} included by {source_file.relative_to(ROOT).as_posix()}",
                )


if __name__ == "__main__":
    unittest.main()
