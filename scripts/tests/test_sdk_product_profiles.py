import importlib.util
import subprocess
import unittest
from pathlib import Path
from unittest.mock import patch


ROOT = Path(__file__).resolve().parents[2]
SCRIPT = ROOT / "scripts/internal/check_sdk_product_profiles.py"
SPEC = importlib.util.spec_from_file_location("check_sdk_product_profiles", SCRIPT)
assert SPEC is not None and SPEC.loader is not None
profiles = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(profiles)


class ProductProfileChecks(unittest.TestCase):
    def run_tree(self, profile, output):
        result = subprocess.CompletedProcess([], 0, output, "")
        with patch.object(profiles.subprocess, "run", return_value=result):
            return profiles.check_profile(profile)

    def test_authoring_uses_only_the_contract_and_core_owners(self):
        profile = next(item for item in profiles.PROFILES if item.feature == "authoring")
        output = "\n".join(sorted(profile.owners))
        code, detail = self.run_tree(profile, output)
        self.assertEqual(code, 0, detail)

    def test_sdk_profile_rejects_connector_and_infrastructure_packages(self):
        profile = next(item for item in profiles.PROFILES if item.feature == "authoring")
        output = "\n".join([*sorted(profile.owners), "flektor-connector-http"])
        code, detail = self.run_tree(profile, output)
        self.assertNotEqual(code, 0)
        self.assertIn("private connector or infrastructure", detail)

    def test_runtime_requires_all_six_product_owners(self):
        profile = next(item for item in profiles.PROFILES if item.feature == "runtime")
        output = "\n".join(
            [*sorted(profile.owners), "flektor-host v0.1.0 [host,plugin-manager]", "sysinfo"]
        )
        code, detail = self.run_tree(profile, output)
        self.assertEqual(code, 0, detail)

    def test_client_rejects_the_plugin_manager_resolved_through_host(self):
        profile = next(item for item in profiles.PROFILES if item.feature == "client")
        output = "\n".join(
            [*sorted(profile.owners), "flektor-host v0.1.0 [host,plugin-manager,protocol]"]
        )
        code, detail = self.run_tree(profile, output)
        self.assertNotEqual(code, 0)
        self.assertIn("unexpected plugin-manager feature", detail)

    def test_sdk_owner_graph_rejects_a_missing_real_owner(self):
        profile = next(item for item in profiles.PROFILES if item.feature == "runtime")
        output = "\n".join(sorted(profile.owners - {"flektor-runtime"}))
        code, detail = self.run_tree(profile, output)
        self.assertNotEqual(code, 0)
        self.assertIn("owner graph mismatch", detail)


if __name__ == "__main__":
    unittest.main()
