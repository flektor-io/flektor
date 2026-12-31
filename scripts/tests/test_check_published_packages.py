import importlib.util
import json
import tempfile
import unittest
from pathlib import Path

SCRIPT = Path(__file__).resolve().parents[1] / "internal" / "check_published_packages.py"
SPEC = importlib.util.spec_from_file_location("check_published_packages", SCRIPT)
check = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(check)


def metadata(public=None, sdk_dependencies=None):
    public = set(check.PUBLIC_PACKAGES if public is None else public)
    sdk_dependencies = set(
        check.SDK_OWNER_DEPENDENCIES if sdk_dependencies is None else sdk_dependencies
    )
    packages = []
    for name, relative_manifest in check.PUBLIC_PACKAGES.items():
        dependencies = []
        if name == "flektor-sdk":
            dependencies = [
                {
                    "name": dependency,
                    "path": str(
                        check.ROOT
                        / check.PUBLIC_PACKAGES.get(dependency, "connectors/http")
                    ),
                }
                for dependency in sorted(sdk_dependencies)
            ]
        packages.append(
            {
                "name": name,
                "manifest_path": str(check.ROOT / relative_manifest),
                "publish": None if name in public else [],
                "license": "MIT",
                "dependencies": dependencies,
            }
        )
    return {"packages": packages}


class PublishedPackageTests(unittest.TestCase):
    def test_six_direct_owner_packages_are_publishable(self):
        self.assertEqual(check.package_errors(metadata()), [])

    def test_the_staged_workspace_has_only_published_members_and_no_development_tables(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            check.stage_workspace(root)

            workspace = (root / "Cargo.toml").read_text(encoding="utf-8")
            members = next(
                line for line in workspace.splitlines() if line.startswith("members = ")
            )
            self.assertEqual(
                json.loads(members.removeprefix("members = ")),
                [
                    Path(manifest).parent.as_posix()
                    for manifest in check.PUBLIC_PACKAGES.values()
                ],
            )
            for manifest in check.PUBLIC_PACKAGES.values():
                text = (root / manifest).read_text(encoding="utf-8")
                self.assertNotIn("dev-dependencies", text)
                self.assertIn("[dependencies]", text)

    def test_private_workspace_package_cannot_be_publishable(self):
        result = metadata(public=set(check.PUBLIC_PACKAGES) | {"flektor-connector-cache"})
        result["packages"].append(
            {
                "name": "flektor-connector-cache",
                "manifest_path": str(check.ROOT / "connectors/cache/Cargo.toml"),
                "publish": None,
                "license": "MIT",
                "dependencies": [],
            }
        )
        self.assertEqual(
            check.package_errors(result),
            ["unexpected publishable workspace packages: flektor-connector-cache"],
        )

    def test_sdk_cannot_depend_on_a_private_workspace_package(self):
        dependencies = check.SDK_OWNER_DEPENDENCIES | {"flektor-connector-http"}
        errors = check.package_errors(metadata(sdk_dependencies=dependencies))
        self.assertIn(
            "SDK depends on private workspace packages: flektor-connector-http", errors
        )

    def test_sdk_requires_each_direct_owner(self):
        dependencies = check.SDK_OWNER_DEPENDENCIES - {"flektor-runtime"}
        errors = check.package_errors(metadata(sdk_dependencies=dependencies))
        self.assertIn("SDK is missing direct owner dependencies: flektor-runtime", errors)


if __name__ == "__main__":
    unittest.main()
