# RFC REF-07 · Measure SDK complexity through consumer tasks

**Implemented · P2 · M · Rust and TypeScript SDKs**

[Refactoring roadmap](README.md#refactoring-roadmap) · Source review `f61b5da`

## Problem and current behavior

A working quickstart demonstrates the happy path. It gives little evidence about how many
choices a consumer must make to recover from failure or move from a local session to a remote
one. Counting exported symbols also mixes essential domain types with competing entry points.

In the [Rust example](../../examples/quickstart/rust/src/main.rs), the program saves the
registration and run result, awaits close and then propagates the saved error. The
[TypeScript example](../../examples/quickstart/typescript/src/main.ts) closes in a finally
block. If both execution and cleanup fail, a shorter example could accidentally change which
error the caller observes. This is a useful test of any claimed simplification.

## Decision and boundaries

Evaluate the paths already provided by [SDK-13](RFC-SDK-13-consumer-profiles.md),
[SDK-14](RFC-SDK-14-public-control-api.md) and [SDK-15](RFC-SDK-15-remote-clients-workers.md).
[IMP-05](RFC-IMP-05-candidate-quickstarts.md) owns installation from release candidates.
Reuse its environment and evidence. [REF-03](RFC-REF-03-effective-configuration.md) owns
internal normalization. Here the question is whether users can select and operate the right
API using only public documentation. Keep the two languages idiomatic.

## Implementation sequence

1. **First task** — Make a table with a row per language and task. Parse a workflow without
   a Host, run the same fixture locally, connect to a remote Host, cancel a run and close.
   Record prerequisites, feature flags, required imports, user choices, cleanup obligations
   and the first documented route that works. Mark unsupported combinations explicitly.
2. Start outside the workspace with only published entry points or a recorded candidate.
   Remove unrelated boilerplate before comparing alternatives. Separate a required decision
   such as scope or credentials from duplicate configuration of the same fact.
3. Exercise invalid YAML, registration failure, cancellation and simultaneous run and
   close failures with controlled fixtures. Record observable classifications, retained
   resources and whether another attempt is safe. Keep real credentials out of evidence.
4. Test one documentation or example change against the hardest reproducible task. Prefer
   an existing public route. If the gap requires a new method, file a separate proposal
   with alternatives, compatibility costs and migration examples.

## Acceptance and evidence

Publish the fixture versions and before/after table with executable consumer checks.
Compile the Rust examples and typecheck and run the TypeScript examples. A second implementer
must reproduce the path without private imports. Require fewer redundant decisions or a
previously missing recovery example with unchanged results and shutdown behavior. If no
such gap exists, close with the table alone.

## Compatibility and rollback

Preserve [Rust API baselines](../../api/public-api/), TypeScript exports, error precedence,
feature defaults and transport contracts. Revert example changes independently. Follow
[feature 24](../features/24-versioning-compatibility-and-contracts.md) for any future API proposal.

## Implementation record

Recorded on 2026-12-27 from `main` at `d63e080`. Every case used local artifacts, because no registry
package exists yet. The change adds consumer checks, a recovery example for each language and the
[consumer task guide](../guides/consumer-tasks.md). No SDK code, export, feature default or contract
changed.

### Fixtures

| Item | Version |
| --- | --- |
| Packaged SDKs | `flektor-sdk` and `@flektor-io/sdk` 0.1.0, built by the [external verifier](../../scripts/internal/verify_quickstarts.py) |
| Workflows | `workflow.yaml` and `testing-delay-workflow.yaml` of the quickstarts, `apiVersion` 1.0.0 |
| Host | Ubuntu, x86-64, glibc, Rust 1.100.1, Node.js 22.24, Bun 1.4.5 |
| Checks | [`consumer_tasks.rs`](../../examples/quickstart/rust/tests/consumer_tasks.rs), six tests. [`consumer-tasks.test.ts`](../../examples/quickstart/typescript/src/consumer-tasks.test.ts), six tests |

The verifier runs both files outside the repository. The TypeScript files also passed
`tsc --noEmit --strict` against the packaged declarations. No CI job runs that typecheck.

### Tasks before and after

| Task | Before | After | Required choices of the consumer |
| --- | --- | --- | --- |
| Parse without a Host | Documented by SDK-13 | Executable check in both languages | None |
| Run the fixture locally | Quickstart | Unchanged | Scope, and the `runtime` feature or runtime package |
| Connect to a remote Host | Linked from the end of each guide | Guide row and executable check | Endpoint, token and scope. Rust needs a loopback listener on the managed side |
| Cancel a run | No consumer example | Guide row and executable check | A reason is optional in TypeScript |
| Close | Quickstart | Unchanged | None |
| Run and close both fail | No example. Both quickstarts lose the run error | `settle` in Rust and `runThenClose` in TypeScript | Which error wins |

No configuration states the same fact twice, so no decision was removed. The gap was the missing
recovery example. The quickstarts, their results and the shutdown behavior did not change.

### Observed failures

| Case | Classification | Retained resources | Another attempt |
| --- | --- | --- | --- |
| Invalid YAML | Rust `invalid_document`. TypeScript `Invalid workflow YAML` | None | Safe after a fix |
| Unknown operation at registration | `OPERATOR_UNAVAILABLE`, not retryable | None. The session still runs the order | Safe, with the same result |
| Cancellation | Status `cancelled` | None | A new start is a new execution |
| Run and close fail, TypeScript | Run error `OPERATOR_UNAVAILABLE`. The close misses a 1 ms deadline with process isolation | No Host process remained | A second `close` returns the same failure and does not retry |
| Run and close fail, Rust | Run error `OPERATOR_UNAVAILABLE`. The close error is injected as a value | None | `close` consumes the session |

No real credential was used. The loopback token of a managed session stays in memory.

### Second implementer

A separate agent wrote its own Rust and TypeScript programs from the guides, the quickstart folders and
the public types of the packages, outside the checkout and without reading SDK source or the checks.
All tasks passed with public imports only. It reported that the guide omitted the loopback transport,
the result read after `cancel` and an import path. The guide now states them.

### Findings for separate work

These behaviors were observed and not changed. A change to one needs its own proposal.

- A managed Rust session returns `Ok` from `close` when the `shutdown` of a Host resource fails. The
  worker drain calls `shutdown` first and drops the error. The second call returns `Ok`.
- `Flektor.create` in TypeScript reports the error of an adapter's `close` instead of the startup error.
- A missed close deadline with process isolation has the code `HOST_START_FAILED`.
- A rejected registration in TypeScript has the message `RPC transport failed; delivery outcome is
  unknown`, although the Host answered with `OPERATOR_UNAVAILABLE`.
