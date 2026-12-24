# RFC DEPLOY-04 · Separate execution location, persistence and isolation

**Implemented · P0 · Runtime configuration, SDKs and user guides**

## Context and problem

Flektor uses stateless for process-local execution. It still holds jobs, claims, timers
and retained results. Durable execution uses PostgreSQL and explicit migrations.
Embedded describes who manages the Host. Remote workers describe where operations run.
Process isolation and Wasm describe execution boundaries. These choices are independent
concepts but not every combination is supported.

Start with [configuration](../features/21-configuration-and-deployment.md),
[production requirements](../guides/production.md), [SDK differences](../reference/sdk-differences.md)
and [the Host-free kernel API](../../sdk/typescript/README.md). The kernel is a separate
limited interpreter surface with its own capability set.

## Starting point and prerequisites

**First task** — Trace two supported configurations end to end.

No prior RFC decision is required. Start from the current source and record any drift.

## Proposed work

1. Trace one local in-memory order and one PostgreSQL execution from public creation
   options through resolved Host configuration and storage. Record defaults separately
   for Rust and TypeScript. Follow existing inventory ownership for generated output.
2. Build a matrix with Host lifecycle, backend, operation placement, isolation, supported
   targets, required features, credentials, recovery scope, result routing and evidence.
   Include remote connection to an existing Host. Distinguish tested, documented only,
   unsupported and unknown. Never infer support by multiplying independent options.
3. Write a short selection guide. Contrast disposable synchronous calls with long waits
   requiring recovery. Show what happens when another replica receives a result query.
   Explain that durable state does not guarantee exactly-once external effects.
4. Map terms to current public names and errors. Do not rename stateless APIs or add
   aliases, storage engines or unsupported combinations in this work.

## Acceptance criteria

Each supported row needs a runnable example or test path and an owner. Check invalid
combinations fail clearly. Verify a reader can choose a profile for local evaluation,
a long approval, a remote API client and a worker fleet. Check generated references
against source configuration and mark missing operational evidence explicitly.

## Scope and rollback

Correct or withdraw unsupported claims without changing runtime defaults. Publish
the matrix as a documentation decision before server and protocol work depends on it.

## Verification and handoff

Run `bash ./scripts/check.sh docs` for permanent Markdown. Verify every live source
reference and any command or availability claim against the selected revision.
Start with [repository instructions](../../AGENTS.md) and [validation commands](../../scripts/README.md).
Record the revision, changed owners, commands, results, unresolved risks and adoption
decision in this RFC. [Series index](RFC-product-roadmap.md) · Source review `e863040`.

## Implementation record

2026-12-22, source revision `2050c659c590f252d2b1b79e299f3fa404afaade`: the
[production guide](../guides/production.md#choose-an-execution-profile) links an
[execution profile matrix](../operations/execution-profiles.md) comparing managed stateless and
PostgreSQL Hosts, process isolation, remote sessions, and the host-free kernel. The matrix
links the SDK defaults, storage composition, service-dependent recovery fixtures, target inventory,
and rejection paths. The guide describes the Host-local result reservation and distinguishes the
existing cross-Host execution test from a cross-replica subscription claim. No runtime default,
protocol, or configuration contract changed; revert the guide change to roll it back.

The documentation lane passed with 11 compiled snippets, one explicitly ignored snippet, and five
doctests. With the `runtime` feature, the focused SDK tests for incomplete in-process durable
adapters and invalid durability options each passed one test. The PostgreSQL service fixtures and
cross-replica result subscription behavior remain pending operational evidence. Docker was
unavailable in the local environment. The stable run passed the architecture and contract ownership
checks and 21 configuration tests, then stopped at the first-party license check because this
Windows checkout has a CRLF root license and an LF SDK copy. The guide's test references identify repository coverage,
not a claim that those tests were executed locally. Adoption remains partial until the required
validation and evidence are complete.

The matrix was moved out of the production guide after the guide-length check failed. The focused
guide test passed one test after the move; the full suite remains blocked as recorded above.

### Service evidence

2026-12-23, on the commit that follows `a79670c` and its parent fix of the event wake. The checks
ran in a Linux x86_64 container on Windows 11 with all features and `FLEKTOR_TEST_SERVICES=1`.

| Question | Evidence |
| --- | --- |
| Does a PostgreSQL Host migrate, run, and recover a wait after a restart? | `configured_postgres_host_migrates_and_recovers_interrupted_work` passes, five of five repetitions. It failed before: a buffered event that reached its step during the suspension was lost, so the wait timed out. The runtime now keeps that wake in the queue. |
| What happens when another replica receives a result query? | `only_the_starting_host_delivers_a_result` is new. Another Host accepts the subscription of a running execution and never completes it. For a finished execution it returns `NotFound` after the reservation window. The [profile guide](../operations/execution-profiles.md#result-subscriptions-and-replicas) now states this and names the alternatives. |
| Do invalid combinations fail? | The durability option tests of the SDK pass, as recorded above. |

Suites: PostgreSQL tests of the Host 110 passed and 9 ignored measurements; Host library 1,066 passed
and one failed; Runtime library 1,250 passed; SDK Host composition 11 passed. The Host failure is
`synchronous_local_workflow_call_wakes_within_five_milliseconds`, which measured 7.8 ms while the
machine was busy. Alone it passed two of three repetitions, so its limit is too tight for this
container.

Three service tests failed because of the tests themselves and are corrected: two compared
nanoseconds with the microseconds that PostgreSQL stores, and one sent a token that its own identity
verifier rejects.

Not covered: the TypeScript recovery fixture needs staged native assets and stays pending. An event
published between the registration of a wait and the commit of its suspension is buffered, and no
later step matches it with the wait; this narrow window is a separate defect.
