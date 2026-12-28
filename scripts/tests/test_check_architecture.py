#!/usr/bin/env python3

from __future__ import annotations

import sys
import tempfile
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "internal"))

import unittest

import check_architecture


class CheckArchitectureTests(unittest.TestCase):
    def test_free_function_inventory_excludes_methods_tests_callbacks_exports_and_const_calls(self) -> None:
        # Arrange
        source = '''
fn plain() {}
fn main() {}
#[cfg(test)]
fn only_test() {}
#[no_mangle]
pub unsafe extern "C" fn ffi_export() {}
const LIMIT: usize = limit_value();
const fn limit_value() -> usize { 1 }
const fn runtime_helper() -> usize { 2 }
mod nested {
    fn nested_free() {}
    #[serde(default = "default_value")]
    struct Defaults;
    const fn default_value() -> usize { 3 }
    impl Defaults { fn method() {} }
    trait Behavior { fn required(&self); }
    macro_rules! generated { () => { fn template() {} } }
    fn inside_a_block() { fn local_item() {} }
}
#[cfg(test)]
mod tests { fn module_test() {} }
'''

        # Act
        definitions = check_architecture.free_function_definitions(source)
        names = [definition[0] for definition in definitions]
        const_names = check_architecture.const_context_function_names(source)
        counted = [
            name
            for name, is_const, _attributes, _signature, _line_number, _module_path in definitions
            if name not in check_architecture.serde_callback_names(source)
            and not (is_const and name in const_names)
        ]

        # Assert
        self.assertEqual(
            names,
            ["plain", "limit_value", "runtime_helper", "nested_free", "default_value", "inside_a_block"],
        )
        self.assertEqual(counted, ["plain", "runtime_helper", "nested_free", "inside_a_block"])

    def test_free_function_inventory_ratchets_counts_and_checks_reviewed_allowlist(self) -> None:
        # Arrange
        sources = {"crate/src/lib.rs": "fn first() {}\nfn second() {}\n"}
        owners = {"crate/src/lib.rs": "sample-crate"}
        baseline = {"schemaVersion": 1, "crates": {"sample-crate": 1}, "allowlist": {}}

        # Act
        increased = check_architecture.free_function_inventory_violations(sources, owners, baseline)
        baseline["allowlist"] = {"crate/src/lib.rs:2::second": "Required standalone API entry point."}
        allowed = check_architecture.free_function_inventory_violations(sources, owners, baseline)
        baseline["crates"] = {"sample-crate": 2}
        baseline["allowlist"] = {"crate/src/lib.rs:3::removed": "No longer present."}
        stale = check_architecture.free_function_inventory_violations(sources, owners, baseline)
        invalid_schema = check_architecture.free_function_inventory_violations(
            sources,
            owners,
            {"schemaVersion": True, "crates": {"sample-crate": 2}, "allowlist": {}},
        )
        invalid_allowance = check_architecture.free_function_inventory_violations(
            sources,
            owners,
            {
                "schemaVersion": 1,
                "crates": {"sample-crate": 2},
                "allowlist": {"second": "Missing source identity."},
            },
        )

        # Assert
        self.assertEqual(
            increased,
            ["sample-crate has 2 production free functions; baseline is 1"],
        )
        self.assertEqual(allowed, [])
        self.assertEqual(stale, ["stale free-function allowance at crate/src/lib.rs:3::removed"])
        self.assertEqual(invalid_schema, ["unsupported free-function inventory schema version"])
        self.assertEqual(invalid_allowance, ["invalid free-function allowlist entry: 'second'"])

    def test_free_function_inventory_ignores_separate_test_sources(self) -> None:
        # Arrange
        sources = {
            "sample/src/lib.rs": "#[cfg(test)]\nmod support;\nfn production() {}\n",
            "sample/src/support.rs": "fn test_module_helper() {}\n",
            "sample/tests/acceptance.rs": "fn test_helper() {}\n",
        }
        owners = {path: "sample-crate" for path in sources}
        inventory = {"schemaVersion": 1, "crates": {"sample-crate": 1}, "allowlist": {}}

        # Act
        violations = check_architecture.free_function_inventory_violations(sources, owners, inventory)
        test_sources = check_architecture.cfg_test_module_sources(sources)

        # Assert
        self.assertEqual(violations, [])
        self.assertEqual(test_sources, {"sample/src/support.rs"})

    def test_free_function_inventory_excludes_cross_source_serde_callbacks(self) -> None:
        # Arrange
        sources = {
            "sample/src/lib.rs": (
                "mod callbacks;\n"
                "#[serde(deserialize_with = \"callbacks::decode\")]\n"
                "struct Payload;\n"
                "#[serde(with = \"callbacks\")]\n"
                "struct WrappedPayload;\n"
                "fn production() {}\n"
            ),
            "sample/src/callbacks.rs": (
                "pub fn decode() {}\n"
                "pub fn serialize() {}\n"
                "pub fn deserialize() {}\n"
            ),
        }
        owners = {path: "sample-crate" for path in sources}
        inventory = {"schemaVersion": 1, "crates": {"sample-crate": 1}, "allowlist": {}}

        # Act
        violations = check_architecture.free_function_inventory_violations(sources, owners, inventory)

        # Assert
        self.assertEqual(violations, [])

    def test_optional_pinned_egress_allowance_is_limited_to_reqwest_in_its_owner(self) -> None:
        # Assert
        self.assertEqual(
            check_architecture.forbidden_core_external_imports(
                "engine/host-api/src/egress.rs", "use reqwest::Client;"
            ),
            set(),
        )
        self.assertEqual(
            check_architecture.forbidden_core_external_imports(
                "engine/host-api/src/egress.rs", "use reqwest::Client; use sqlx::Pool;"
            ),
            {"sqlx"},
        )
        self.assertEqual(
            check_architecture.forbidden_core_external_imports(
                "engine/core/src/lib.rs", "use reqwest::Client;"
            ),
            {"reqwest"},
        )

    def test_json_schema_profile_has_no_intermediary_workspace_crate(self) -> None:
        # Assert
        self.assertEqual(
            check_architecture.json_schema_shim_violations({"flektor-plugin-sdk"}),
            [],
        )
        self.assertTrue(
            check_architecture.json_schema_shim_violations(
                {"flektor-plugin-sdk", "flektor-json-schema"}
            )
        )

    def test_cross_crate_reexport_bridge_is_rejected(self) -> None:
        # Arrange
        sources = {
            "hosting/src/egress.rs": (
                "//! Forwarded types.\n"
                "pub use flektor_host_api::egress::*;\n"
            ),
            "engine/expressions/src/json.rs": "pub use flektor_domain::utils::JsonOps;\n",
            "sdk/rust/src/local.rs": "pub use crate::runtime::*;\n",
            "hosting/src/with_implementation.rs": (
                "pub use flektor_host_api::egress::*;\n"
                "pub fn compose() {}\n"
            ),
        }

        # Act
        violations = check_architecture.redundant_reexport_violations(
            sources,
            {
                "hosting/src/egress.rs": "flektor-hosting",
                "engine/expressions/src/json.rs": "flektor-expressions",
                "sdk/rust/src/local.rs": "flektor-sdk",
                "hosting/src/with_implementation.rs": "flektor-hosting",
            },
            {
                "flektor_host_api": "flektor-contracts",
                "flektor_domain": "flektor-domain",
            },
            {},
        )

        # Assert
        self.assertEqual(
            violations,
            [
                "engine/expressions/src/json.rs is a redundant re-export bridge from flektor-domain; "
                "depend on its canonical owner or expose the API through its owning facade",
                "hosting/src/egress.rs is a redundant re-export bridge from flektor-contracts; "
                "depend on its canonical owner or expose the API through its owning facade",
            ],
        )

    def test_target_connector_root_is_covered_by_source_guards(self) -> None:
        # Assert
        self.assertIn("connectors", check_architecture.SleepGuard.SOURCE_ROOTS)
        self.assertIn("infrastructure", check_architecture.SleepGuard.SOURCE_ROOTS)
        self.assertIn("plugins", check_architecture.SleepGuard.SOURCE_ROOTS)
        self.assertIn(
            check_architecture.REPOSITORY_ROOT / "connectors",
            check_architecture.SECURITY_SOURCE_ROOTS,
        )
        self.assertIn(
            check_architecture.REPOSITORY_ROOT / "plugins",
            check_architecture.SECURITY_SOURCE_ROOTS,
        )

    def test_approved_upstream_vendors_are_excluded_from_first_party_source_guards(self) -> None:
        # Arrange
        vendor_path = "connectors/dataframe/provider/vendor/polars-utils/src/lib.rs"
        first_party_path = "connectors/dataframe/provider/src/first_party.rs"
        sources = {
            vendor_path: (
                "#![allow(clippy::unwrap_used, clippy::expect_used)]\n"
                "fn unsafe_upstream() { unsafe { operation() } }\n"
                "#[cfg(test)]\nmod tests { fn waits() { sleep(delay); } }\n"
            ),
            first_party_path: "fn unsafe_new_code() { unsafe { operation() } }\n",
        }

        # Act
        unsafe_violations = check_architecture.unsafe_owner_guard_violations(sources)
        sleep_violations = check_architecture.SleepGuard({}).violations(
            {
                vendor_path.replace("src/lib.rs", "tests/test.rs"):
                    "async fn test() { sleep(delay).await; }\n"
            }
        )
        support_sources = self._test_support_sources()
        support_sources[vendor_path] = sources[vendor_path]
        support_violations = check_architecture.test_support_guard_violations(
            support_sources
        )
        inventory = check_architecture.expect_usage_inventory(
            {vendor_path: "#[expect(clippy::unwrap_used)]\nfn upstream() { value.unwrap(); }\n"}
        )
        vendor_security_source = check_architecture.is_security_production_source(
            check_architecture.REPOSITORY_ROOT / vendor_path
        )
        first_party_security_source = check_architecture.is_security_production_source(
            check_architecture.REPOSITORY_ROOT / first_party_path
        )

        # Assert
        self.assertTrue(check_architecture.is_vendored_third_party_source(vendor_path))
        self.assertFalse(check_architecture.is_vendored_third_party_source("vendor/sqlx/src/lib.rs"))
        self.assertFalse(check_architecture.is_vendored_third_party_source(first_party_path))
        self.assertTrue(unsafe_violations)
        self.assertTrue(any(first_party_path in item for item in unsafe_violations))
        self.assertFalse(any(vendor_path in item for item in unsafe_violations))
        self.assertEqual(sleep_violations, [])
        self.assertEqual(support_violations, [])
        self.assertEqual(inventory, {})
        self.assertFalse(vendor_security_source)
        self.assertTrue(first_party_security_source)

    def test_unsafe_owner_guard_accepts_declared_production_owners(self) -> None:
        # Arrange
        sources = self._unsafe_owner_sources()

        # Act
        violations = check_architecture.unsafe_owner_guard_violations(sources)

        # Assert
        self.assertEqual(violations, [])

    def test_unsafe_owner_guard_accepts_reviewed_linux_sandbox_test_code(self) -> None:
        # Arrange
        sources = self._unsafe_owner_sources()
        sources["plugins/api/src/sandbox_linux_tests.rs"] = (
            "fn exercises_descriptor_lifecycle() { unsafe { raw_descriptor_operation() } }\n"
        )

        # Act
        violations = check_architecture.unsafe_owner_guard_violations(sources)

        # Assert
        self.assertEqual(violations, [])

    def test_unsafe_owner_guard_rejects_new_unsafe_in_plugins_host(self) -> None:
        # Arrange
        sources = self._unsafe_owner_sources()
        sources["plugins/host/src/unexpected.rs"] = "fn call() { unsafe { operation() } }\n"

        # Act
        violations = check_architecture.unsafe_owner_guard_violations(sources)

        # Assert
        self.assertTrue(any("plugins/host/src/unexpected.rs" in item for item in violations))

    def test_unsafe_owner_guard_rejects_ungated_benchmark_allocator_declaration(self) -> None:
        # Arrange
        sources = self._unsafe_owner_sources()
        sources["apps/benchmarks/benches/decision_workflow_benchmark.rs"] = (
            "#[allow(unsafe_code)]\nmod allocation_count;\n"
        )

        # Act
        violations = check_architecture.unsafe_owner_guard_violations(sources)

        # Assert
        self.assertTrue(
            any("decision_workflow_benchmark.rs" in item for item in violations)
        )

    def test_unsafe_owner_guard_ignores_comments_literals(self) -> None:
        # Arrange
        sources = self._unsafe_owner_sources()
        sources["plugins/host/src/safe.rs"] = r'''
            // unsafe { comment_only() }
            const EXAMPLE: &str = r#"allow(unsafe_code) unsafe { literal_only() }"#;
            #[cfg(test)]
            mod tests {
                fn example() {}
            }
            fn production() {}
        '''
        sources["plugins/host/tests/fixture.rs"] = (
            'fn test() { let _example = "unsafe { test_only() }"; }'
        )

        # Act
        violations = check_architecture.unsafe_owner_guard_violations(sources)

        # Assert
        self.assertEqual(violations, [])

    def test_unsafe_in_an_integration_test_outside_the_allowlist_is_rejected(self) -> None:
        # Arrange
        sources = self._unsafe_owner_sources()
        sources["plugins/host/tests/unexpected.rs"] = (
            "fn test() { unsafe { operation() } }\n"
        )

        # Act
        violations = check_architecture.unsafe_owner_guard_violations(sources)

        # Assert
        self.assertTrue(any("tests/unexpected.rs" in item for item in violations))

    def test_unsafe_in_a_unit_test_module_outside_an_owner_is_rejected(self) -> None:
        # Arrange
        sources = self._unsafe_owner_sources()
        sources["plugins/host/src/unexpected.rs"] = (
            "#[cfg(test)]\nmod tests { unsafe { operation() } }\n"
        )

        # Act
        violations = check_architecture.unsafe_owner_guard_violations(sources)

        # Assert
        self.assertTrue(any("unexpected.rs" in item for item in violations))

    def test_new_unsafe_allowance_in_an_integration_test_is_rejected(self) -> None:
        # Arrange
        sources = self._unsafe_owner_sources()
        sources["plugins/host/tests/unexpected.rs"] = (
            '#[allow(unsafe_code)]\nfn test() {}\n'
        )

        # Act
        violations = check_architecture.unsafe_owner_guard_violations(sources)

        # Assert
        self.assertTrue(any("unsafe_code allow" in item for item in violations))

    def test_inline_module_paths_are_rejected_in_code(self) -> None:
        # Arrange
        sources = {
            "engine/ports/src/lib.rs": (
                "fn build() -> crate::domain::Item { super::helper(); flektor_domain::Other::new() }\n"
            ),
            "engine/ports/src/nested.rs": "fn call() { self::inner::run(); }\n",
        }

        # Act
        violations = check_architecture.inline_module_path_violations(sources, {"flektor_domain"})

        # Assert
        self.assertEqual(len(violations), 4)
        self.assertTrue(any("crate::domain::Item" in item for item in violations))
        self.assertTrue(any("super::helper" in item for item in violations))
        self.assertTrue(any("flektor_domain::Other::new" in item for item in violations))
        self.assertTrue(any("nested.rs:1" in item and "self::inner::run" in item for item in violations))

    def test_inline_module_paths_allow_imports_literals_and_declarations(self) -> None:
        # Arrange
        sources = {
            "engine/ports/src/lib.rs": r'''
                use crate::domain::Item;
                pub(crate) use super::helper;
                use flektor_domain::{Other, Third};
                // crate::domain::Commented
                const TEXT: &str = "crate::domain::Literal";
                macro_rules! export { () => { $crate::domain::Item } }
                pub(in crate::domain) fn scoped() {}
                fn production(item: Item, other: Other) {}
            ''',
        }

        # Act
        violations = check_architecture.inline_module_path_violations(sources, {"flektor_domain"})

        # Assert
        self.assertEqual(violations, [])

    def test_inline_module_paths_ignore_crates_outside_the_workspace(self) -> None:
        # Arrange
        sources = {"engine/ports/src/lib.rs": "fn call() { flektor_unknown::run(); }\n"}

        # Act
        violations = check_architecture.inline_module_path_violations(sources, {"flektor_domain"})

        # Assert
        self.assertEqual(violations, [])

    def test_repository_sources_have_no_inline_module_paths(self) -> None:
        # Arrange
        errors: list[str] = []
        metadata = check_architecture.cargo_metadata()
        _, _, crate_owners = check_architecture.workspace_production_sources(
            metadata["packages"], set(metadata["workspace_members"])
        )
        workspace_crates = set(crate_owners)

        # Act
        check_architecture.check_inline_module_paths(errors, workspace_crates)

        # Assert
        self.assertEqual(errors, [])

    def test_repository_unsafe_guard_covers_test_sources_and_allowlist(self) -> None:
        # Arrange
        errors: list[str] = []

        # Act
        check_architecture.check_unsafe_owners(errors)

        # Assert
        self.assertEqual(errors, [])

    def test_unsafe_owner_guard_rejects_allow_outside_owner_module_declarations(self) -> None:
        # Arrange
        sources = self._unsafe_owner_sources()
        sources["plugins/host/src/unexpected.rs"] = "#[allow(unsafe_code)]\nfn call() {}\n"

        # Act
        violations = check_architecture.unsafe_owner_guard_violations(sources)

        # Assert
        self.assertTrue(any("unsafe_code allow" in item for item in violations))

    def test_unsafe_owner_guard_rejects_expect_outside_declared_owners(self) -> None:
        # Arrange
        sources = self._unsafe_owner_sources()
        sources["plugins/host/src/unexpected.rs"] = (
            '#[expect(unsafe_code, reason = "new exception")]\nfn call() {}\n'
        )

        # Act
        violations = check_architecture.unsafe_owner_guard_violations(sources)

        # Assert
        self.assertTrue(any("unsafe_code allow/expect" in item for item in violations))

    def test_architecture_guard_requires_test_support_modules_to_stay_feature_gated(self) -> None:
        # Arrange
        sources = self._test_support_sources()
        sources["engine/runtime/src/local/mod.rs"] = "pub mod fault_injection;\n"

        # Act
        violations = check_architecture.test_support_guard_violations(sources)

        # Assert
        self.assertTrue(any("fault_injection.rs" in item and "cfg(test)" in item for item in violations))

    def test_volatile_ports_remain_limited_to_protocol_or_test_builds(self) -> None:
        # Arrange
        sources = self._test_support_sources()
        sources["engine/runtime/src/local/volatile/mod.rs"] = (
            "//! Volatile port implementations.\n"
            "#![allow(clippy::unwrap_used, clippy::expect_used)]\n"
        )

        # Act
        violations = check_architecture.test_support_guard_violations(sources)

        # Assert
        self.assertEqual(violations, [])

    def test_volatile_ports_require_the_protocol_gate(self) -> None:
        # Arrange
        sources = self._test_support_sources()
        sources["engine/runtime/src/local/volatile/mod.rs"] = (
            "//! Volatile port implementations.\n"
            "#![allow(clippy::unwrap_used, clippy::expect_used)]\n"
        )
        sources["engine/runtime/src/local/mod.rs"] = (
            '#[cfg(any(test, feature = "testing"))]\npub mod fault_injection;\n'
            "pub mod volatile;\n"
        )

        # Act
        violations = check_architecture.test_support_guard_violations(sources)

        # Assert
        self.assertTrue(any("protocol Host builds" in item for item in violations))

    def test_architecture_guard_rejects_unwrap_allow_outside_test_support(self) -> None:
        # Arrange
        sources = self._test_support_sources()
        sources["engine/domain/src/unexpected.rs"] = (
            "#![allow(clippy::unwrap_used, clippy::expect_used)]\n"
        )

        # Act
        violations = check_architecture.test_support_guard_violations(sources)

        # Assert
        self.assertTrue(any("unexpected.rs" in item for item in violations))

    def test_architecture_guard_accepts_the_documented_test_support_allowlist(self) -> None:
        # Arrange
        sources = self._test_support_sources()

        # Act
        violations = check_architecture.test_support_guard_violations(sources)

        # Assert
        self.assertEqual(violations, [])

    def test_architecture_guard_accepts_a_test_only_allowance_in_a_test_target(self) -> None:
        # Arrange
        sources = self._test_support_sources()
        sources["engine/domain/src/tests/example.rs"] = (
            "#![cfg_attr(test, allow(clippy::unwrap_used, clippy::expect_used))]\n"
        )

        # Act
        violations = check_architecture.test_support_guard_violations(sources)

        # Assert
        self.assertEqual(violations, [])

    def test_architecture_guard_rejects_an_unconditional_allow_in_a_test_target(self) -> None:
        # Arrange
        sources = self._test_support_sources()
        sources["engine/domain/src/tests/example.rs"] = (
            "#![allow(clippy::unwrap_used, clippy::expect_used)]\n"
        )

        # Act
        violations = check_architecture.test_support_guard_violations(sources)

        # Assert
        self.assertTrue(any("outside test-support modules" in item for item in violations))

    def test_architecture_guard_rejects_a_partial_test_only_allow(self) -> None:
        # Arrange
        sources = self._test_support_sources()
        sources["engine/domain/src/tests/example.rs"] = (
            "#![cfg_attr(test, allow(clippy::unwrap_used))]\n"
        )

        # Act
        violations = check_architecture.test_support_guard_violations(sources)

        # Assert
        self.assertTrue(any("test-only unwrap/expect allow" in item for item in violations))

    def test_expect_inventory_accepts_a_triaged_invariant(self) -> None:
        # Arrange
        sources = {
            "engine/domain/src/example.rs": (
                '#[expect(clippy::expect_used, reason = "validated state")]\n'
                'fn build_value() { let _value = Some(1).expect("value is present"); }\n'
            )
        }
        inventory = {
            "engine/domain/src/example.rs::build_value": {"expect": 1, "unwrap": 0}
        }

        # Act
        violations = check_architecture.expect_inventory_guard_violations(sources, inventory)

        # Assert
        self.assertEqual(violations, [])

    def test_expect_inventory_rejects_a_new_site_inside_a_triaged_function(self) -> None:
        # Arrange
        sources = {
            "engine/domain/src/example.rs": (
                '#[expect(clippy::expect_used, reason = "validated state")]\n'
                'fn build_value() {\n'
                '    let _first = Some(1).expect("value is present");\n'
                '    let _second = Some(2).expect("another value is present");\n'
                '}\n'
            )
        }
        inventory = {
            "engine/domain/src/example.rs::build_value": {"expect": 1, "unwrap": 0}
        }

        # Act
        violations = check_architecture.expect_inventory_guard_violations(sources, inventory)

        # Assert
        self.assertTrue(any("changed triaged unwrap/expect usage" in item for item in violations))

    def test_expect_inventory_counts_fallible_assertion_variants(self) -> None:
        # Arrange
        sources = {
            "engine/domain/src/example.rs": (
                '#[expect(clippy::expect_used, reason = "fixed invalid fixture")]\n'
                '#[expect(clippy::unwrap_used, reason = "fixed valid fixture")]\n'
                'fn check_fixture() {\n'
                '    let _error = Err::<(), ()>(()).expect_err("fixture must fail");\n'
                '    let _value = Ok::<(), ()>(()).unwrap_err();\n'
                '}\n'
            )
        }
        inventory = {
            "engine/domain/src/example.rs::check_fixture": {"expect": 1, "unwrap": 1}
        }

        # Act
        violations = check_architecture.expect_inventory_guard_violations(sources, inventory)

        # Assert
        self.assertEqual(violations, [])

    def test_sleep_guard_rejects_real_sleeps_in_test_modules(self) -> None:
        # Arrange
        sources = {
            "engine/domain/src/example.rs": (
                "#[cfg(test)]\nmod tests {\n"
                "    async fn waits() { tokio::time::sleep(delay).await; }\n"
                "}\n"
            )
        }
        guard = check_architecture.SleepGuard({})

        # Act
        violations = guard.violations(sources)

        # Assert
        self.assertEqual(len(violations), 1)
        self.assertIn("expected 0 allowlisted", violations[0])

    def test_sleep_guard_counts_calls_through_an_imported_sleep_alias(self) -> None:
        # Arrange
        sources = {
            "apps/playground/tests/example.rs": (
                "use std::thread::sleep as ThreadSleep;\n"
                "use tokio::time::{Duration, sleep as TimeSleep};\n"
                "async fn waits() { TimeSleep(delay).await; ThreadSleep(delay); ctx.TimeSleep(1); }\n"
            )
        }
        guard = check_architecture.SleepGuard({})

        # Act
        violations = guard.violations(sources)

        # Assert
        self.assertEqual(len(violations), 1)
        self.assertIn("has 2 real sleep(s) in test code at line(s) 3, 3", violations[0])

    def test_sleep_guard_scans_test_support_feature_modules_but_not_not_test_modules(self) -> None:
        # Arrange
        sources = {
            "engine/runtime/src/support.rs": (
                '#[cfg(any(feature = "testing", test))]\n'
                "mod support { async fn wait() { tokio::time::sleep(delay).await; } }\n"
                "#[cfg(not(test))]\n"
                "mod production { async fn wait() { tokio::time::sleep(delay).await; } }\n"
            )
        }
        guard = check_architecture.SleepGuard({})

        # Act
        violations = guard.violations(sources)

        # Assert
        self.assertEqual(len(violations), 1)
        self.assertIn("line(s) 2", violations[0])

    def test_sleep_guard_accepts_an_exact_allowlist_entry_with_a_reason(self) -> None:
        # Arrange
        sources = {
            "engine/domain/src/tests/lease.rs": (
                "async fn waits_for_external_lease_expiry() {\n"
                "    tokio::time::sleep(expiry).await;\n"
                "}\n"
            )
        }
        guard = check_architecture.SleepGuard(
            {"engine/domain/src/tests/lease.rs": (1, "external database clock")}
        )

        # Act
        violations = guard.violations(sources)

        # Assert
        self.assertEqual(violations, [])

    def test_sleep_guard_ignores_production_modules(self) -> None:
        # Arrange
        sources = {
            "engine/domain/src/worker.rs": (
                "async fn backoff() { tokio::time::sleep(delay).await; }\n"
            )
        }
        guard = check_architecture.SleepGuard({})

        # Act
        violations = guard.violations(sources)

        # Assert
        self.assertEqual(violations, [])

    @staticmethod
    def _test_support_sources() -> dict[str, str]:
        modules = {
            "engine/runtime/src/adapters/conformance.rs": "conformance",
            "engine/runtime/src/local/fault_injection.rs": "fault_injection",
            "engine/core/src/application/plan/fixtures.rs": "fixtures",
        }
        parents = {
            "engine/runtime/src/adapters/mod.rs": "#[cfg(feature = \"testing\")]\npub mod conformance;\n",
            "engine/runtime/src/local/mod.rs": (
                "#[cfg(any(test, feature = \"testing\"))]\npub mod fault_injection;\n"
                "#[cfg(any(test, feature = \"testing\", feature = \"protocol\"))]\npub mod volatile;\n"
            ),
            "engine/core/src/application/plan/mod.rs": "#[cfg(test)]\nmod fixtures;\n",
        }
        sources = dict(parents)
        sources["engine/runtime/src/local/volatile/mod.rs"] = (
            "//! Volatile port implementations.\n"
            "#![allow(clippy::unwrap_used, clippy::expect_used)]\n"
        )
        for relative, module_name in modules.items():
            sources[relative] = (
                f"//! Test support for {module_name}.\n"
                "#![allow(clippy::unwrap_used, clippy::expect_used)]\n"
            )

        return sources

    @staticmethod
    def _unsafe_owner_sources() -> dict[str, str]:
        return {
            "apps/loopback/src/lib.rs": '''
                #[allow(unsafe_code)]
                mod ffi;
            ''',
            "apps/process-launcher/src/main.rs": '''
                #[allow(unsafe_code)]
                mod loader;
            ''',
            "apps/process-launcher/src/loader.rs": '''
                fn load() { unsafe { load_sibling_library() } }
            ''',
            "apps/loopback/src/ffi.rs": '''
                fn call() { unsafe { ffi_operation() } }
                #[cfg(test)]
                mod tests { unsafe { ffi_test_operation() } }
            ''',
            "plugins/api/src/sandbox_linux.rs": (
                "fn call() { unsafe { sandbox_operation() } }\n"
            ),
            "plugins/host/tests/wasm-guest-fixture/src/lib.rs": (
                "unsafe impl GlobalAlloc for GuestAllocator {}\n"
            ),
            "apps/benchmarks/benches/decision_workflow_benchmark.rs": '''
                #[cfg(any(feature = "alloc-count", all(feature = "jemalloc-stats", target_os = "linux")))]
                #[allow(unsafe_code)]
                mod allocation_count;
            ''',
            "apps/benchmarks/benches/kernel_allocation_benchmark.rs": (
                "#[allow(unsafe_code)]\nmod allocation_count;\n"
            ),
            "apps/benchmarks/benches/allocation_count.rs": (
                "unsafe impl GlobalAlloc for CountingAllocator {}\n"
            ),
        }

    def test_sdk_hidden_public_guard_rejects_public_hidden_items(self) -> None:
        # Arrange
        sources = {
            "sdk/rust/src/lib.rs": "#[doc(hidden)]\npub mod internal;\n",
            "sdk/rust/src/private.rs": "#[doc(hidden)]\npub(crate) fn bridge() {}\n",
        }

        # Act
        violations = check_architecture.sdk_hidden_public_violations(sources)

        # Assert
        self.assertEqual(
            violations,
            ["sdk/rust/src/lib.rs:1 exposes a reachable #[doc(hidden)] public item"],
        )

    def test_sdk_public_reexport_guard_rejects_unreviewed_internal_paths(self) -> None:
        # Arrange
        sources = {
            "sdk/rust/src/lib.rs": "pub use crate::domain::internal::Secret;\n",
            "sdk/rust/src/host.rs": (
                "pub use crate::host::internal::HostServerOptions as ListenerOptions;\n"
            ),
        }

        # Act
        violations = check_architecture.sdk_private_path_reexport_violations(sources)

        # Assert
        self.assertEqual(
            violations,
            [
                "sdk/rust/src/lib.rs:1 reexports through a private `internal` path; "
                "publish an owning facade route or review an exact allowlist entry"
            ],
        )

    def test_sdk_source_inventory_includes_nested_owner_modules(self) -> None:
        # Arrange
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            nested = root / "runtime" / "host" / "module.rs"
            nested.parent.mkdir(parents=True)
            nested.write_text("", encoding="utf-8")

            # Act
            sources = check_architecture.sdk_source_files(root)

            # Assert
            self.assertEqual(sources, [nested])

    def test_published_policy_includes_the_six_owner_packages(self) -> None:
        # Assert
        self.assertEqual(
            check_architecture.PUBLISHED_PACKAGES,
            {
                "flektor-contracts",
                "flektor-core",
                "flektor-host",
                "flektor-plugin-sdk",
                "flektor-runtime",
                "flektor-sdk",
            },
        )
        self.assertEqual(
            check_architecture.SDK_SUPPORT_DEPENDENCIES,
            {
                "flektor-contracts",
                "flektor-core",
                "flektor-host",
                "flektor-plugin-sdk",
                "flektor-runtime",
            },
        )

    def test_provider_packages_stay_private_and_isolated(self) -> None:
        # Arrange
        expected_packages = {
            "flektor-connector-s3-provider",
            "flektor-connector-cache-provider",
            "flektor-connector-data-plane-provider",
            "flektor-connector-data-validation-provider",
            "flektor-connector-dataframe-provider",
            "flektor-connector-decision-table-provider",
            "flektor-connector-docker-provider",
            "flektor-connector-http-provider",
            "flektor-connector-kubernetes-provider",
            "flektor-connector-messaging-provider",
            "flektor-connector-python-provider",
            "flektor-connector-reconcile-provider",
            "flektor-connector-shell-provider",
            "flektor-connector-sql-provider",
            "flektor-connector-ssh-provider",
        }

        # Act
        packages = check_architecture.PROVIDER_PACKAGES

        # Assert
        self.assertEqual(packages, expected_packages)
        self.assertIn("flektor-connector-cache", check_architecture.CONNECTOR_PACKAGES)
        self.assertNotIn("flektor-cache", check_architecture.CONNECTOR_PACKAGES)
        self.assertTrue(
            check_architecture.PROVIDER_PACKAGES.isdisjoint(
                check_architecture.PUBLISHED_PACKAGES
            )
        )
        self.assertEqual(
            check_architecture.PROVIDER_FORBIDDEN_DEPENDENTS,
            set(),
        )
        self.assertEqual(
            check_architecture.PROVIDER_ALLOWED_WORKSPACE,
            check_architecture.CONNECTOR_PACKAGES
            | {
                "flektor-contracts",
                "flektor-host",
                "flektor-hosting-testkit",
                "flektor-plugin-sdk",
            },
        )
        self.assertEqual(
            check_architecture.PROVIDER_ARCHITECTURAL_DEPENDENCY_EXCEPTIONS,
            {
                "flektor-connector-messaging-provider": {"rdkafka"},
            },
        )

    def test_only_data_validation_may_import_the_neutral_json_schema_profile(self) -> None:
        # Arrange
        allowed = "use flektor_sdk::plugins::api::{OperatorError};"
        schema_import = "use flektor_sdk::json_schema::SchemaValidator;"
        forbidden = "use flektor_sdk::engine_core::internal::CoreError;"
        documentation_example = "/// use flektor_sdk::http::GraphqlConfig;"

        # Act
        pattern = check_architecture.CONNECTOR_SDK_NEUTRAL_IMPORT
        data_validation_pattern = check_architecture.DATA_VALIDATION_SDK_NEUTRAL_IMPORT
        executable_documentation = check_architecture.RUST_DOC_COMMENT_LINE.sub(
            "", documentation_example
        )

        # Assert
        self.assertIsNone(pattern.search(allowed))
        self.assertIsNotNone(pattern.search(schema_import))
        self.assertIsNone(data_validation_pattern.search(schema_import))
        self.assertIsNotNone(pattern.search(forbidden))
        self.assertIsNone(pattern.search(executable_documentation))

    def test_json_schema_module_has_no_dependency_on_domain_contracts_or_plugins(self) -> None:
        # Arrange
        sources = {
            "issue.rs": "use serde_json::Value;\n",
            "adapter.rs": "use crate::domain::error::ValidationIssue;\n",
        }

        # Act
        violations = check_architecture.json_schema_neutrality_violations(sources)

        # Assert
        self.assertEqual(len(violations), 1)
        self.assertIn("adapter.rs", violations[0])

    def test_json_schema_owner_does_not_reexport_from_the_plugin_sdk_facade(self) -> None:
        # Arrange
        sources = {
            "lib.rs": "pub use flektor_plugin_api::json_schema::SchemaValidator;\n",
        }

        # Act
        violations = check_architecture.json_schema_neutrality_violations(sources)

        # Assert
        self.assertEqual(
            violations,
            ["lib.rs imports disallowed dependency flektor_plugin_api"],
        )

    def test_security_logging_guard_rejects_production_stdout_macros(self) -> None:
        # Arrange
        source = 'fn dispatch() { println!("not emitted"); dbg!(value); }'

        # Act
        violations = check_architecture.rust_debug_output_violations(source)

        # Assert
        self.assertIn("stdout/debug macro", violations)

    def test_security_logging_guard_rejects_sensitive_tracing_fields(self) -> None:
        # Arrange
        source = 'tracing::warn!(token = request.token, detail = "payload");'

        # Act
        violations = check_architecture.rust_debug_output_violations(source)

        # Assert
        self.assertIn("sensitive tracing field", violations)

    def test_security_guard_rejects_credential_equality_comparisons(self) -> None:
        # Arrange
        source = """
        if request.auth_token == expected { return true; }
        if request.identity.token.as_deref() != Some(expected) { return false; }
        if record.lease_token == completion.lease_token { return false; }
        """

        # Act
        violations = check_architecture.rust_debug_output_violations(source)

        # Assert
        self.assertIn("credential equality comparison", violations)

    def test_security_logging_guard_ignores_comments_literals_and_test_modules(self) -> None:
        # Arrange
        source = r'''
            // println!("ignored comment");
            const EXAMPLE: &str = r#"dbg!(payload); tracing::warn!(token = token);"#;
            #[cfg(test)]
            mod tests {
                fn example() {
                    println!("test output");
                    tracing::warn!(payload = input);
                    if request.auth_token == expected { return; }
                }
            }
            fn production() {
                tracing::info!(message = "payload token");
                if record.lease_token == completion.lease_token { return; }
            }
        '''

        # Act
        violations = check_architecture.rust_debug_output_violations(source)

        # Assert
        self.assertEqual(violations, [])

    def test_security_logging_source_classification_keeps_production_and_skips_build_tests(self) -> None:
        # Arrange
        excluded_paths = (
            check_architecture.REPOSITORY_ROOT
            / "apps/loopback/src/bin/flektor-engine-host.rs",
            check_architecture.REPOSITORY_ROOT
            / "plugins/api/src/sandbox_linux_tests.rs",
            check_architecture.REPOSITORY_ROOT
            / "plugins/host/tests/fixture.rs",
            check_architecture.REPOSITORY_ROOT
            / "engine/runtime/build.rs",
        )

        # Act
        included = [
            check_architecture.is_security_production_source(path)
            for path in excluded_paths
        ]

        # Assert
        self.assertEqual(included, [True, False, False, False])

    def test_clock_guard_rejects_an_unclassified_production_call(self) -> None:
        # Arrange
        source = "fn dispatch() { let now = chrono::Utc::now(); }"

        # Act
        violations = check_architecture.utc_now_violations("fixture.rs", source, {})

        # Assert
        self.assertEqual(len(violations), 1)
        self.assertIn("line(s) 1", violations[0])

    def test_clock_guard_ignores_calls_inside_cfg_test_and_literals(self) -> None:
        # Arrange
        source = r'''
            fn production() { let example = "Utc::now()"; }
            #[cfg(test)]
            mod tests {
                fn nested() { let _ = chrono::Utc::now(); }
            }
        '''

        # Act
        violations = check_architecture.utc_now_violations("fixture.rs", source, {})

        # Assert
        self.assertEqual(violations, [])

    def test_clock_guard_accepts_listed_exceptions_but_rejects_added_calls(self) -> None:
        # Arrange
        source = "fn clock() { let now = Utc::now(); }"
        exceptions = {"clock.rs": (1, "system clock implementation")}

        # Act
        allowed = check_architecture.utc_now_violations("clock.rs", source, exceptions)
        expanded = check_architecture.utc_now_violations(
            "clock.rs", source + " fn new_clock() { let _ = Utc::now(); }", exceptions
        )

        # Assert
        self.assertEqual(allowed, [])
        self.assertEqual(len(expanded), 1)
        self.assertIn("expected 1 classified exception", expanded[0])


if __name__ == "__main__":
    raise SystemExit(unittest.main())
