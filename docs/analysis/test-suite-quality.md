# Test suite quality review

Reviewed on 2026-11-15. The review measures what the test and verification commands select, not
the number of test functions in the repository. Test gaps below are estimates of confidence, not
claims that a defect exists.

## Scope and execution model

Reviewed Rust CI workflows, the repository validation script, package-source sharing for domain
and ports, ignored tests, coverage/mutation/fuzz workflows, selected property tests, and tests for
compatibility-sensitive behavior called out by AGENTS.md. Service-backed tests and test timing
were inspected in source but not run unless listed under Evidence and limitations. The current
checkouts include unrelated documentation edits; no files outside the requested analysis reports
were changed by this review.

The stable full-suite path in scripts/check.sh runs workspace tests across all targets and all
features. Pull-request selection can instead use the affected package selector. Specialized suites
include docs, API, contracts, generated files, dependencies, MSRV, Loom, flaky-test repetition,
coverage, and a narrow cargo-mutants pilot. A green selected-package run is not equivalent to the
full workspace suite.

## Prioritized findings

| ID | Priority estimate | Finding | Prerequisites and scope | Evidence status |
| --- | --- | --- | --- | --- |
| TQ-01 | P1 | Running tests under flektor-domain alone executes zero tests because its source is compiled through flektor-host-api. | Contributor or CI command targets flektor-domain directly. | Confirmed by manifest/source inspection and a dedicated cargo test invocation. |
| TQ-02 | P2 | Three kernel enforcement tests in sandbox-linux are ignored and no CI/script invocation of those ignored tests was found. | Linux runner with delegated cgroups v2; Landlock ABI 10 for one case. | Ignore attributes and repository-wide runner search confirmed; real kernel behavior not tested here. |
| TQ-03 | P2 | Coverage runs as an informational, continue-on-error job; configured thresholds do not block that workflow. | Full-suite GitHub Actions run. | Workflow configuration confirmed. |
| TQ-04 | P2, resolved 2026-12-11 | The scheduled fuzz matrix previously omitted the existing `pgoutput_decoder` target. | Scheduled/manual cargo-fuzz workflow. | TEST-00 adds the target with shared bounds and target-scoped artifacts. The local campaign completed 47,315 runs in 31 seconds without a crash; exact-SHA scheduled Linux CI remains pending. |
| TQ-05 | Tracked | Source-sharing package selection is already recorded in DEV-01; do not duplicate it as a new RFC finding. | Affected validation of domain/ports ownership sources. | Existing DEV-01 describes the selector gap and required direct Host API validation. |

### TQ-01 — Test ownership differs from package names

**Evidence.** The flektor-domain and flektor-ports manifests depend on flektor-host-api and disable
doctests. In engine/host-api/src/lib.rs, source from engine/domain/src and engine/ports/src is
included with path modules. Their unit tests therefore compile into the flektor-host-api library
test binary. I ran
`CARGO_TARGET_DIR=/private/tmp/flektor-audit-target cargo test -p flektor-domain --lib --locked --offline`:
Cargo compiled the facade and reported 0 passed, 0 failed, 0 ignored.

**Condition and impact.** A contributor can see a green cargo test -p flektor-domain command and
mistakenly conclude that domain unit/property tests ran. The same source-sharing fact matters to
affected-package selection and public API validation.

**Remediation.** Keep the owning test command explicit in the relevant README and package metadata:
run the flektor-host-api library tests for embedded domain/ports tests. Prefer CI output that reports
selected package and nonzero test count for those ownership paths.

**Acceptance checks.** Verify the Host API library test count is nonzero and includes a known
domain-owned test. Retain the zero-test facade command as a documented diagnostic, not a passing
test signal.

Sources: [engine/domain/Cargo.toml, flektor-domain manifest](../../engine/host-api/Cargo.toml), [engine/ports/Cargo.toml, flektor-ports manifest](../../engine/host-api/Cargo.toml), and [engine/host-api/src/lib.rs, domain_owner and ports_owner path modules](../../engine/host-api/src/lib.rs). The executed command and zero-test result are recorded below.

### TQ-02 — Ignored Linux enforcement tests

**Evidence.** Three tests in plugins/sandbox-linux/src/lib.rs are marked ignored because they need a
delegated cgroups v2 subtree, with one also requiring Landlock ABI 10. The Linux nightly workflow
sets up cgroups and runs the SDK sidecar_crash integration test, but the source search found no
`--ignored` invocation of these three sandbox unit tests. Ordinary cargo test skips them. This is
separate from the active sidecar crash test.

**Condition and impact.** Kernel-specific enforcement branches can regress while standard Rust CI
remains green. The unit tests are a narrower check than a malicious native-plugin security review;
they do not substitute for the existing security harness or Linux kernel behavior verification.

**Remediation.** Add a targeted Linux job that runs the ignored sandbox tests with delegated cgroups
and the required Landlock capability, or document which equivalent external job owns them. Keep
the job restricted to those tests so its environment requirements are visible.

**Acceptance checks.** CI logs show each ignored test selected, the kernel capability preflight
passed, and each test passed or emitted an explicit infrastructure skip. A normal full-suite run
must continue to report them as ignored until that dedicated job exists.

Sources: [plugins/sandbox-linux/src/lib.rs, ignored cgroup and Landlock tests](../../plugins/api/src/sandbox_linux.rs), [sdk/rust/tests/sidecar_crash.rs, sidecar_crash](../../sdk/rust/tests/sidecar_crash.rs), and [.github/workflows/platforms-nightly.yml, Linux platform test job](../../.github/workflows/platforms-nightly.yml).

### TQ-03 — Coverage thresholds are non-blocking

**Evidence.** The coverage job in .github/workflows/rust-quality.yml is named Informational coverage,
sets continue-on-error, and invokes scripts/check.sh coverage. The coverage script has global and
component thresholds in scripts/config/coverage-targets.json. Those thresholds can fail the job,
but continue-on-error prevents that result from blocking the workflow.

**Condition and impact.** A coverage regression can be visible in uploaded reports without making
the overall quality workflow fail. Coverage also does not establish assertion quality or recovery
boundary coverage.

**Remediation.** Keep coverage informational if that is the intended policy, but report it as such
in contribution guidance. If a coverage threshold becomes a release gate, move the chosen scoped
threshold into a blocking job after verifying platform and feature stability.

**Acceptance checks.** A deliberately lowered threshold should fail the coverage step and the report
should remain available; the current workflow should still be described as non-blocking. No
threshold change is recommended by this review alone.

Sources: [.github/workflows/rust-quality.yml, coverage job](../../.github/workflows/rust-quality.yml), [scripts/check.sh, coverage suite](../../scripts/check.sh), and [scripts/config/coverage-targets.json, configured thresholds](../../scripts/config/coverage-targets.json).

### TQ-04 — Fuzz target missing from the workflow matrix (resolved)

**Evidence.** `fuzz/Cargo.toml` defines `pgoutput_decoder`, and `fuzz/seed_corpus.py` creates its
seed corpus. `.github/workflows/fuzz.yml` now includes the target in its nightly, weekly, and
manually dispatched matrix. Its local 30-second campaign completed 47,315 runs using the checked-in
seed without a crash.

**Condition and impact.** The matrix omission left the decoder without this workflow's scheduled
fuzz budget. PostgreSQL adapter tests remain a separate source of coverage.

**Remediation.** Resolved by TEST-00: add the target to the existing matrix and reuse its 300-second
nightly and 1,800-second weekly budgets, corpus cache, and target-scoped artifacts. A post-ARCH-01
follow-up keeps the independent fuzz workspace buildable and its source path current.

**Acceptance checks.** The workflow matrix names `pgoutput_decoder`; target-specific work/corpus and
failure artifacts are checked by focused workflow tests. The local campaign passes; exact-SHA Linux
scheduled CI remains pending.

Sources: [fuzz/Cargo.toml, pgoutput_decoder target](../../fuzz/Cargo.toml), [fuzz/seed_corpus.py, pgoutput_decoder seeds](../../fuzz/seed_corpus.py), and [.github/workflows/fuzz.yml, scheduled target matrix](../../.github/workflows/fuzz.yml).

## Sensitive-area protection matrix

| Sensitive zone | Existing protection and type | Observed gap or limit |
| --- | --- | --- |
| Canonical JSON, document digest, serialized contracts | Domain canonical document unit tests; shared canonical-number fixtures and contract checks under feature 24; public API and contract scripts. | Fixture agreement does not exercise every serialized persisted type or every adapter path. No full API/contracts suite was run here. |
| Durable history and replay | Replay model unit tests; PostgreSQL conformance; restart tests including `postgres_code_replay_over_300_entries_recovers_after_runtime_restart`; cluster and outbox recovery integrations. | The ordinary transition commit cut is absent from the reviewed process-kill fixtures; see failure-correctness-and-durability.md FC-01. Service-backed tests were not run. |
| Stable errors and secret redaction | Error-code contracts, `docs/security/error-message-audit.md`, static scanner and sentinel tests in neutral/provider code; redaction unit/property tests in runtime. | Scanner is lexical and does not prove that every custom tracing formatter or serialized field is safe; the audit document states this limitation. |
| FFI ownership and panic containment | Unit tests in apps/loopback/src/ffi.rs cover nulls, output buffers, stop lifecycle, start cancellation, and panic status. | No Miri run, sanitizer run, foreign-language ABI campaign, or invalid non-null pointer test was run. Invalid pointers cannot be safely probed by ordinary unit tests. |
| Linux process enforcement | Active SDK sidecar_crash integration in Linux workflow; three ignored kernel-specific unit tests in sandbox-linux. | The ignored tests are not selected by a runner found in this repository. The crash fixture does not prove every Landlock/seccomp/cgroup policy. |
| Concurrency and fencing | Six bounded Loom models for sharded-map and engine membership, run by scripts/check.sh loom; PostgreSQL multi-host and fencing integration tests exist. | Loom models only the modeled state spaces; they do not model database scheduling, all async cancellation points, or broker lock interactions. |
| JSON Schema and input validation | Unit tests in plugins/api JSON Schema validator cover byte, depth, reference-depth, step, and error-count ceilings. | These are in-memory unit cases; transport-body caps are a separate layer and were not fuzzed in this review. |

## Correct behavior verified in source

- scripts/check.sh stable runs formatting, static architecture/configuration/observability checks,
  compile and lint steps, and workspace tests; the affected path selects packages and runs tests for
  that selection.
- Property-based cases exist for workflow batches, durable promises and KV state, feature
  decisions, expression equivalence, transition policy, admission gates, and telemetry/redaction
  contracts.
- Fuzzing uses 13 scheduled targets, a bounded input length of 65,536 bytes, a 10-second per-input
  timeout, a 2,048 MiB RSS limit, and nightly/weekly time budgets. TQ-04's target omission is
  resolved; the exact-SHA Linux campaign remains CI evidence.
- scripts/config/sleep-allowlist.json records intentional test sleeps. Some service recovery tests
  poll real external processes and clocks; unit tests also use Tokio test time where appropriate.
  No flakiness conclusion is drawn from inspection alone.
- The scheduled/manual reliability workflow runs the existing flaky-test detector and a narrow
  cargo-mutants pilot for selected domain/state files. It does not mutate the workspace broadly.

## Mutation-testing proposal

The focused pilot in `scripts/internal/run_mutants.sh` now includes the durable keys, pins, retention,
KV patch, and incident state modules. The clean incident-only run tested 54 mutants in 5 minutes:
49 were caught, 5 were unviable, and none survived or were unjustified. A broad application of
`cargo-mutants` to all workspace packages remains out of scope because compilation and integration
dependencies dominate.

## Existing RFC overlap

DEV-01 already records that source-sharing domain/ports modules can be missed by affected selection
and instructs maintainers to pass flektor-host-api for affected validation and direct tests. TQ-01
re-verifies the behavior; it is not a request to create a duplicate RFC. DEV-03 and DEV-04 discuss
validation tiers and reporting. This review does not reopen their planned workflow changes.

Reference: [docs/RFC/RFC-DEV-01-selector-source-sharing.md](../RFC/RFC-DEV-01-selector-source-sharing.md).

## Open owner decisions

- Should one or more coverage thresholds become blocking after a stable baseline is demonstrated?
- Should additional fuzz targets be scheduled beyond the current matrix, based on their owner and
  input contract?
- Which external Linux runner owns the ignored cgroups/Landlock tests if they are intentionally
  outside normal CI?
- Should CI reject a selected owner-package test command when it reports zero tests for a
  source-sharing package?

## Evidence and limitations

Source and workflow review included .github/workflows/rust-quality.yml,
.github/workflows/test-reliability.yml, .github/workflows/fuzz.yml, scripts/check.sh,
scripts/internal/run_mutants.sh, the domain/ports/Host API manifests, fuzz/Cargo.toml, and the
sensitive-area owners named above. Executed commands were
`CARGO_TARGET_DIR=/private/tmp/flektor-audit-target cargo test -p flektor-domain --lib --locked --offline`
(compiled successfully; 0 tests) and
`CARGO_TARGET_DIR=/private/tmp/flektor-audit-target ./scripts/check.sh loom` (6 tests passed in 8
seconds). Docker-backed recovery suites, full stable validation, coverage, mutation, fuzzing,
Miri, sanitizers, and foreign-language ABI tests were not run. No quantitative coverage percentages
or flakiness rates were collected.
