# RFC REF-07 · Measure SDK complexity through consumer tasks

**Proposed · P2 · M · Rust and TypeScript SDKs**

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
