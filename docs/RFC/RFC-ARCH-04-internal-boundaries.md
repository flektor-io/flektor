# RFC ARCH-04 · Retire unnecessary internal bridges and dependencies

**Implemented · P1 · Rust API and dependency owners**

## Context and problem

The Rust facade exposes a curated API over multiple packages. Rust visibility needed
between packages can exceed the surface intended for consumers. The generated
[hidden bridge inventory](../architecture/hidden-bridges.md) tracks internal modules,
hidden exports and retirement conditions. [Package ownership](../architecture/adr-0001-real-cargo-package-owners.md)
preserves one Rust identity per contract. A hidden item may still be essential to a
different crate, feature, benchmark or generated binding.

## Starting point and prerequisites

**First task** — Classify one hidden bridge and its consumers.

- Use the verified package ownership and dependency map from [ARCH-01](RFC-ARCH-01-ownership-map.md).

Discovery can start immediately. Before dependent changes, verify the listed inputs
exist in the working revision or record the missing decision explicitly.

## Proposed work

1. Pick one inventory row. Check direct users, renamed imports, test-only features,
   macros, FFI, generated code and external consumer fixtures. Record why the boundary
   exists, which package owns the behavior and whether an approved replacement exists.
2. Classify it as necessary cross-package contract, public facade, test support,
   transitional shim or unused candidate. Inspect feature-specific dependency trees
   before claiming that removing a re-export removes a dependency.
3. Migrate internal callers to the owning module where dependency direction permits.
   Preserve necessary neutral contracts and avoid facade chains. Remove a bridge only
   after checking published API baselines and complying with deprecation policy.
4. Regenerate the inventory through [its source tool](../../scripts/internal/hidden_bridges.py).
   Measure clean consumer build cost and package surface when changing feature edges.

## Acceptance criteria

Test minimal and maximal relevant profiles, downstream compilation and the specific
benchmark or binding that motivated the bridge. Compare public APIs, type identity,
dependency direction and enabled features. Record why retained rows remain necessary.
A source search with zero matches is insufficient removal evidence.

## Scope and rollback

Restore the original path if a supported consumer loses access. Keep proven seams even
if they increase inventory counts. Exclude speculative trait removal, blanket changes
to dynamic dispatch and dependency additions made only to shorten imports.

## Verification and handoff

For Rust edits run `bash ./scripts/check.sh fast <package>` and focused owner tests
with a positive test count. Select packages from manifests. Check affected consumers
and run API, contract and generated checks when those boundaries change.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Check permanent Markdown with `bash ./scripts/check.sh docs`. Follow
[contract policy](../features/24-versioning-compatibility-and-contracts.md) for public changes.
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.

## Implementation record

The pilot is the `internal` module of `flektor-runtime`, the widest row of the inventory. It is a
necessary cross-package contract for the Host, SDK, applications, and benchmarks, so the module stays.
Each name in it was classified separately.

| Class | Names | Result |
| --- | --- | --- |
| Named by a file outside `engine/runtime/src` | the rest of the module | kept |
| Used only inside Runtime, which reaches them through the owning module | 90 re-exports (72 in `lib.rs`, 18 in `composition_internal.rs`) | removed |
| Not used by any production code | the items below, which the re-exports hide from the compiler | removed later |

A name search only proposed the candidates. The compiler decided: Clippy with warnings denied passes
for `flektor-runtime` with all features and targets, and `flektor-host` and `flektor-sdk` compile with
all features and targets. No package changed its features or dependencies. The module is hidden and is
not part of the published API.

### Dormant items

Removing their re-exports makes the compiler report these items as never used:

- `batch.rs`: `RowStatus`, `TransitionError`, `BulkRunStatus`, `BulkRunSource`, `BulkRunLimits`, and
  `DEFAULT_BULK_RUN_MODE`.
- `placement/selector.rs`: `NamedQueue`, `LimitSource`, `QueueLimitDecision`, and
  `combine_concurrency`.
- `results.rs`: `AggregateStatus`, `DestinationOutcome`, `compute_aggregate_status`, and
  `aggregate_status`.
- `scheduling.rs`: `ScheduleState`. `simulation.rs`: the suite runner and its result types.
- `sinks.rs`: the sink catalog and its helpers. `budget.rs`: two `DecisionBudget` methods.

They describe whole features rather than leftovers of a rename, so the first change kept them. By decision
of the repository owner (2026-12-24), they were removed with their tests, about 800 lines. `batch.rs` and
`sinks.rs` no longer exist. `DecisionBudget` stays inside Runtime and left the bridge. The published simulation types (`SimulationSuiteV2`, `SimulationCaseV2`,
`WorkflowPin`) stay. The compiler reports no unused item in Runtime with all features.

### Inventory correction

The inventory reported no consumer for the `internal` modules of the HTTP and S3 connector contracts.
Their providers use them through the aliases `provider_http::connector` and
`provider_aws_s3::connector`. The scanner now recognizes both paths.

### Compile evidence

On Linux, `cargo clippy -- -D warnings` passed for every target and feature of the playground, loopback,
and CLI packages, which are the largest consumers of the bridges. The benchmark package had one redundant
binding in a Unix-only path of `ipc_benchmark`; it was removed.
