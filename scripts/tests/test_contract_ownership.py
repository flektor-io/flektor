from __future__ import annotations

import json
import sys
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts/internal"))

import check_contract_ownership


class ContractOwnershipTests(unittest.TestCase):
    def test_repository_manifest_has_unique_domains_and_existing_sources(self) -> None:
        manifest = check_contract_ownership.load_manifest()

        check_contract_ownership.validate(manifest)

        domains = manifest["domains"]
        self.assertEqual(len(domains), len({domain["name"] for domain in domains}))

    def test_manifest_rejects_a_missing_source(self) -> None:
        manifest = json.loads(
            (ROOT / "contracts/1.0.0/ownership.json").read_text(encoding="utf-8")
        )
        manifest["domains"][0]["sources"].append("does-not-exist")

        with self.assertRaisesRegex(ValueError, "does not exist"):
            check_contract_ownership.validate(manifest)


if __name__ == "__main__":
    raise SystemExit(unittest.main())
