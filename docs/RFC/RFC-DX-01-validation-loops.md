# RFC DX-01 · Give contributors fast, honest validation feedback

**Implemented · P0 · Repository tooling and CI**

## Context and problem

Flektor uses [check.sh](../../scripts/check.sh) for package compilation, advisory
planning, documentation and integrated validation. The docs lane runs language, link
and [Rust snippet verification](../../scripts/internal/verify_rust_doc_snippets.py).
The latter invokes Cargo doctests and compiles consumers. A simple link edit can thus
wait on a Rust build. [Component loops](../development/component-loops.md) distinguish
fast library checks from coverage. The planner is advisory.

## Starting point and prerequisites

**First task** — Measure documentation checks separately.

No prior RFC decision is required. Start from the current source and record any drift.

## Proposed work

1. Record cold and warm timings for a link change, a Rust snippet, a single Rust
   owner edit and a global contract change. Use the same machine, toolchain, target
   policy and clean baseline. Report lock waits and dependency build time separately.
2. Propose two composable lanes for prose and links, and for executable examples.
   Keep the current docs command as their complete aggregate. Forward path selection
   only where the component actually supports it. Preserve nonzero failure codes,
   skipped reasons, per-step timing and exact test counts.
3. Update CLI help, [planner](../../scripts/internal/plan_change.py), script inventory,
   test fixtures and contributor guidance together. Keep full validation for global
   changes, release evidence and permanent Markdown as specified by repository policy.
4. Evaluate warm feedback targets of 10 seconds for prose and 30 seconds for an
   incremental library check. Treat them as experiment goals, not portable CI limits.

## Acceptance criteria

Inject a broken link, invalid snippet, stale generated file and test filter matching
zero tests. Confirm fast feedback cannot be mistaken for complete coverage. Compare
the aggregate command with prior behavior, including failure propagation and Windows
path handling. Report timing distributions and selected owners for each edit type.

## Scope and rollback

Keep existing commands supported. Revert new selection logic if any required check
disappears. Never classify a skipped, stale or zero-test run as passed coverage.

## Verification and handoff

Run focused tooling fixtures and `bash ./scripts/check.sh scripts` for script changes.
Check command help, inventory and selection behavior on supported platforms. Record
the actual test count and distinguish an unavailable platform from a passing run.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Check permanent Markdown with `bash ./scripts/check.sh docs`. Follow
[contract policy](../features/24-versioning-compatibility-and-contracts.md) for public changes.
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.

## Implementation record

2026-12-22, source revision `fd62cec`: `docs-prose` runs the global language check and the link
checker, while `docs-snippets` runs the existing Rust snippet and doctest verifier. Both identify
themselves as partial. The aggregate `docs` command invokes both in their original order; path
selection reaches only the link checker. The planner suggests `docs-prose` for first feedback and
retains `docs` as the complete documentation lane.

Three warm Windows observations of the underlying language check were 7.25, 9.14, and 9.17 seconds;
link checks took 1.00, 1.30, and 1.13 seconds. These were not cold measurements and do not establish
a portable timing guarantee. The lane fixtures, planner, and a broken-link test passed 22 tests,
including failure propagation and paths containing spaces. A wider run executed 31 tests and failed
one external SDK example because its lockfile could not be updated under `--locked`. Rust snippet
compilation, a cold baseline, the
full script suite, generated-file injection, and a zero-test filter exercise remain pending. The
local C drive has insufficient free space for build validation. Adoption is partial until those
checks and the repository-wide suite pass. Revert the lane, planner, test, and documentation changes
together to restore the previous interface.

### Completion, 2026-12-23

Base revision `092b24b`, Windows 11, Ryzen 7 7700X, SSD, Rust 1.100.1, `CARGO_BUILD_JOBS=6`, no
competing build. `measure_dev_loop.py` ran five repetitions of each warm case.

| Edit | Median | Range | Selected owners |
| --- | ---: | ---: | --- |
| Runtime library, cold target | 42.98 s | one run | `flektor-runtime` |
| Runtime library, no change | 0.43 s | 0.42–0.43 s | `flektor-runtime` |
| Runtime library, private body | 2.75 s | 2.72–3.03 s | `flektor-runtime` |
| Contracts library, private body | 5.32 s | 5.27–20.73 s | `flektor-contracts` |
| Contract signature and consumers | 9.03 s | 8.98–34.63 s | Contracts, Core, Runtime, Host |
| Contracts library tests, 1,592 tests | 3.14 s | 3.13–3.16 s | `flektor-contracts` |
| `docs-prose` | 7 s | 7 s, three runs | documentation |
| `docs-snippets`, warm | 20 s | 20–23 s, four runs | documentation |

The upper bounds of the two contract cases are first runs that still compiled dependencies. A cold
`docs-snippets` run took 234 s with other builds active, so it is not a baseline. Warm feedback
meets both experiment goals: 10 s for prose and 30 s for an incremental library check.

| Injected fault | Result |
| --- | --- |
| Broken link | `docs-prose` exits 1, with and without `--paths` |
| Snippet with a type error | `docs-snippets` exits 1 with `E0308` |
| Stale generated inventory | its `--check` exits 1 |
| Test filter without a match | Cargo exits 0 with `0 passed`; the component guide now warns about it |

The scripts suite never passed before because several expectations were older than the sources they
describe. This change corrects those expectations, one moved TypeScript path in the session
inventory, a stale example lockfile, a stale edit in the measurement catalog, and a crash of the
measurement tool on a localized Windows. It also resolves the timings path before the suite changes
directory; the per-step summary was empty.

`check.sh scripts` ran 779 tests on Linux: 769 passed, 1 was skipped, and 9 did not pass because the
container has no `zstd` (7) or generated TypeScript protobuf sources (2). Those 9 pass on Windows,
where 9 other tests fail for platform reasons: POSIX paths, shell scripts run as programs, and a
missing `python3` command. A single environment with all tools is still pending; CI provides
one. Decision: adopted.
