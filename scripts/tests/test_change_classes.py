from __future__ import annotations

import unittest

from ci_affected import ROOT
from plan_change import load_change_classes, matching_rule


def overlap_prefix(left: str, right: str) -> str | None:
    if left == "*.md" or right == "*.md":
        other = right if left == "*.md" else left
        return other if "/" not in other and other.endswith(".md") else None
    left_path = left.rstrip("/")
    right_path = right.rstrip("/")
    if left_path == right_path:
        return left if left.endswith("/") or right.endswith("/") else left
    if left.endswith("/") and right.startswith(left):
        return right
    if right.endswith("/") and left.startswith(right):
        return left
    return None


class ChangeClassTests(unittest.TestCase):
    def setUp(self) -> None:
        self.rules = load_change_classes(ROOT)

    def test_every_prefix_exists_and_uses_repository_relative_posix_paths(self) -> None:
        for rule in self.rules:
            for prefix in rule.prefixes:
                with self.subTest(class_name=rule.name, prefix=prefix):
                    self.assertNotIn("\\", prefix)
                    if prefix == "*.md":
                        continue
                    self.assertTrue((ROOT / prefix.rstrip("/")).exists())

    def test_first_match_order_has_a_reason_for_each_shadowed_rule(self) -> None:
        for later_index, later in enumerate(self.rules):
            if later.name == "implementation":
                continue
            for earlier in self.rules[:later_index]:
                for earlier_prefix in earlier.prefixes:
                    for later_prefix in later.prefixes:
                        overlap = overlap_prefix(earlier_prefix, later_prefix)
                        if overlap is None:
                            continue
                        explanations = [
                            item
                            for item in later.shadowed_by
                            if item.get("class") == earlier.name and item.get("prefix") == overlap
                        ]
                        with self.subTest(
                            earlier=earlier.name,
                            later=later.name,
                            overlap=overlap,
                        ):
                            self.assertTrue(explanations)
                            self.assertTrue(explanations[0].get("reason", "").strip())

    def test_sensitive_paths_resolve_to_the_first_matching_class(self) -> None:
        cases = {
            "docs/development/guide.md": "docs",
            "scripts/internal/check.py": "scripts",
            "Cargo.toml": "global-manifest",
            "contracts/1.0.0/schema.json": "contract",
            "plugins/host/proto/plugin.proto": "contract",
            "engine/host-api/src/domain/state/snapshot.rs": "persisted-state",
            "engine/runtime/src/runner.rs": "replay-scheduling",
            "plugins/manager/src/verify.rs": "security-ffi",
            "sdk/rust/src/lib.rs": "sdk-owner-packages",
            "sdk/typescript/packages/client/src/index.ts": "typescript",
            "connectors/http/provider/src/lib.rs": "connector",
            "engine/expressions/src/lib.rs": "implementation",
        }
        for path, expected in cases.items():
            with self.subTest(path=path):
                self.assertEqual(matching_rule(path, self.rules).name, expected)

    def test_final_rule_is_the_empty_prefix_default(self) -> None:
        self.assertEqual(self.rules[-1].name, "implementation")
        self.assertEqual(self.rules[-1].prefixes, ("",))


if __name__ == "__main__":
    unittest.main()
