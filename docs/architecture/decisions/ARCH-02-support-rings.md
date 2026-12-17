# ARCH-02: Core, extended, and incubating support rings

**Outcome:** Implemented.

**Context:** Release support is published in three rings. Core receives SemVer and contract-compatibility promises, Extended is stable within a minor series, and Incubating features may change or be removed in any release.

**Decision:** Complete 2026-12-04. All four work packages are implemented and recorded in the closing commit. Local native-host packaging remains pending CI because clang could not create a temporary file in the sandbox; see Validation.

**Evidence:** ./scripts/check.sh sdk-features passed: 14 SDK feature configurations, the native runtime profile, all-features compilation, and both authoring-profile parity tests (one test each). ./scripts/check.sh docs passed: 11 Rust examples compiled, one ignored example has a reason, and the SDK and plugin SDK doctests passed (one and three tests). bun scripts/check-contracts.ts and bun scripts/check-dts-baselines.ts passed after regenerating the contract compatibility baseline from canonical sources. The capability matrix schema accepts the canonical underscore-bearing operation identities. check_support_rings.py, render_status.py --check, the focused assembler checks, and generated contract/API checks passed. ./scripts/check.sh generated validated the generated schemas, catalogs, contract bundle, manifest, protobuf package, Rust API snapshots, and TypeScript…

**Consequences:** Feature and export renames are breaking but happen before the first release. No runtime change.

**Source:** [`docs/RFC/RFC-ARCH-02-support-rings.md`](../../RFC/RFC-ARCH-02-support-rings.md). **Related commit:** ["b7e6b1abcf7d"](https://github.com/flektor-io/flektor/commit/b7e6b1abcf7d78f2584b5f65d9dec5643b58c62c).
