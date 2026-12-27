# Supply chain and publication evidence (7)

Baseline `e70a1ece145cf127f998b358b176e6a2ef254a36` · 2026-12-26 · Clean initial tree.

## Summary

The repository has three advisory exception inventories with different scopes. Make the differences reviewable before renewing exceptions. Release documentation also relies on an obsolete repository visibility assumption.

## Scope and method

Compared TOML entries, dependency scripts, vendor manifest and publication jobs with rg and Get-Content. From scripts/tests with PYTHONPATH=../internal, python -B -m unittest test_audit_ecosystems test_lockfile_registry passed 26 tests. This checks tooling only. No fresh advisory database, dependency resolution, artifact verification, secret access or live release. See [CI-A01](ci-and-documentation-accuracy.md).

## What works well

`scripts/internal/check_dependencies.sh:33`–35 combines locked all-feature deny checks, a negative LGPL test and cargo audit. `deny.toml:26` sets license policy. `Cargo.toml:163` selects local rdkafka 0.40.0. `connectors/messaging/provider/vendor/rdkafka/Cargo.toml:171` confirms the async-std entry is a dev dependency. Preserve that distinction when checking shipped graphs.

In `.github/workflows/release.yml:31`–37 default permissions are read-only and publication is serialized. Lines 947–954 generate SBOMs and check licenses. Lines 1123 and 2133 reference signing secrets in publication steps. Lines 2144–2193 verify the plugin index and 2215–2231 recheck signed inventory. These are configured gates. Actual environment approvals and key custody were outside scope.

## Findings

### SUP-A01 The stated exception mirror is a partial overlap

P1 · Confirmed · S · Tooling only.

`deny.toml:13`–22 lists ten IDs. The reasons group quick-xml, humantime and bincode under Polars, chrono and chrono-tz under scheduling, async-std and pin-utils under vendored tests, rustls-pemfile under AMQP and astral-tokio-tar under testcontainers. `.cargo/audit.toml:1`–11 calls itself a mirror but lists five, including 2026-0459 for SQLite absent from deny. `security/audit-exceptions.toml:3`–21 has three dated entries, two quick-xml and one SQLite, expiring 2027-02-12. The 90-day parser at `scripts/internal/audit_ecosystems.py:392`–407 consumes the latter inventory (711).

A renewal reviewer cannot infer coverage or expiry across tools from one file. Different advisory classes can legitimately require different sets. Document intentional differences and generate a package, scope, owner and review-date comparison. Verify with a test adding one unexplained ID and another representing a documented informational difference. Do not automatically expand ignore lists.

### SUP-A02 The signing rationale assumes a private repository

P3 · Confirmed against supplied repository context · S · Documentation only.

`docs/security/supply-chain.md:12`–16 assumes private hosting while `README.md:15` and the supplied repository context identify a public project. A release owner could dismiss independent provenance options on that basis. Retain certified signatures and describe them independently of account tier. Verify the rationale against repository visibility before publication.

## Already decided or rejected

[RELEASE-02](../RFC/RFC-RELEASE-02-release-orchestration.md) already separates release preparation and recovery. The exception count is neither a vulnerability count nor evidence that shipped dependencies are affected.

## Open questions

Who owns the next dated review and can provide the current locked-graph audit for each shipped profile?
