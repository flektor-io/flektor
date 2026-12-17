# Competitive capability gaps review

Reviewed against `25c65d03` on 2026-11-16. This is a capability comparison, not a benchmark or a
market study. Priorities are reviewer estimates of what a library user will expect.

## Scope and method

Flektor is compared with Temporal, Restate, DBOS, Inngest, AWS Step Functions, Argo Workflows, and
Windmill across authoring, composition, messaging, versioning, testing, visibility, scheduling,
long waits, human tasks, compensation, tenancy, deployment, languages, and license.

- **Read (Flektor):** features 07, 09, 16, 24, 26, 28, 29, and 31, the
  [SDK capability matrix](../../contracts/1.0.0/sdk-capability-matrix.json), the protobuf service
  definitions, and the sources cited in
  [workflow evolution and upgrades](workflow-evolution-and-upgrades.md). Flektor cells describe what
  the code and feature guides show, not positioning text.
- **Executed:** nothing.
- **Web research:** vendor documentation and vendor-owned repositories, consulted on 2026-11-16.
  Every competitor statement carries a source number from [Sources](#sources). A cell marked
  "not researched" means no primary source was read; it is not a claim of absence. No competitor
  product was installed or run, and vendor documentation describes intent, not measured behavior.

## Capability matrix

### Authoring and composition

| Product | Authoring model | Child workflows | Signals, queries, updates |
| --- | --- | --- | --- |
| Flektor | Graph document in JSON or YAML, SDK builders, and an optional Code extension in Rust and TypeScript | `WORKFLOW_CALL` by version or tag, sync or async; terminal `defers`; Code `Call`/`Send` | Signals, snapshot queries, and updates with result lookup (`SendSignal`, `QueryExecution`, `SubmitUpdate`) |
| Temporal | Code | Child Workflows with their own ID and history [T3] | Signals (async write), Queries (read), Updates (sync write with result) [T4] |
| Restate | Code: services, Virtual Objects, Workflows [R1] | Service-to-service calls; not researched further | Workflow promises and shared handlers; awakeables resolved externally [R1] |
| DBOS | Code (library) [D1] | Parent starts child workflows, shown with queues [D3] | `send`/`recv` messages and published events [D3] |
| Inngest | Code (step functions) [I1] | `step.invoke` starts another function and waits [I1] | `step.waitForEvent` [I1]; queries and updates not researched |
| Step Functions | Document (Amazon States Language) [S1] | Nested executions from a Task state [S3] | Task-token callback in Standard workflows [S1]; no signal or query primitive found in the pages read |
| Argo Workflows | Document (Kubernetes resource) [A1] | Templates invoked from steps and DAGs [A2] | Not researched |
| Windmill | Scripts chained in flows; workflows as code [W1] | Not researched | Flow suspends until resume events arrive [W2] |

### Versioning and testing

| Product | Versioning of running workflows | Testing tools |
| --- | --- | --- |
| Flektor | Immutable `(id, version)` with digest, tags, version disable, execution pins, and per-execution Graph migration with a declarative map. No Code versioning primitive (EVO-04) | Node tests and an optional in-memory simulation runtime in the capability matrix; details in the user testing toolkit review |
| Temporal | Worker Versioning (pinned or auto-upgrade) and in-code patching (`patched`, `GetVersion`) [T1][T2] | In-memory test server with time skipping, activity mocking, and history replay [T5] |
| Restate | Immutable deployments; invocations stay on the deployment they started on; pause and resume onto a compatible fix [R3] | Not researched |
| DBOS | Application version set at launch [D3]; `fork_workflow` restarts from a chosen step [D2] | Not researched |
| Inngest | Guidance only: create a function with a new ID for a major rewrite [I2] | Not researched |
| Step Functions | Immutable versions and weighted aliases [S1] | `TestState` runs one state with mocked errors [S3] |
| Argo Workflows | Not researched | Not researched |
| Windmill | Dependencies locked at deploy [W1]; flow version history not researched | Test from the flow editor; restart a failed run from any step [W1] |

### Operations

| Product | Visibility and search | Schedules | Long timers | Human tasks | Compensation |
| --- | --- | --- | --- | --- | --- |
| Flektor | Typed execution search with keyset pagination and counts, timelines, traces; no UI in 1.0 (Console unsupported, feature 28) | Cron, interval, calendar; overlap policies; trigger and bounded backfill | Durable `DELAY` capped at 24 hours (`MAX_DELAY_MS`); `WAIT_CALLBACK` TTL up to 24 hours | `HUMAN_TASK` with a port; no UI | `Try`/`OnFailure`/compensation in the document; saga resume control |
| Temporal | List Filter over search attributes [T6] | Schedules [T4] | Not researched | Built from signals or updates; no dedicated primitive found | Saga pattern in code [T3] |
| Restate | SQL introspection API listed in docs index [R3] | Durable timers and delayed calls [R3] | Not researched | Awakeables [R1] | Not researched |
| DBOS | Workflow state in Postgres tables [D1] | Cron schedules with backfill [D2] | Not researched | `recv` as durable wait for a human [D3] | Not researched |
| Inngest | Not researched | Not researched | `step.sleep` releases compute while waiting [I1] | `step.waitForEvent` with timeout [I1] | Not researched |
| Step Functions | History retrievable 90 days after completion [S1] | Not researched | Standard executions up to one year [S1] | Task token [S1] | `Retry` then `Catch` on Task, Parallel, Map [S3] |
| Argo Workflows | Workflow archive in Postgres, MySQL, or MariaDB [A4] | `CronWorkflow` [A1] | Suspend template with duration [A1] | Suspend until resumed from CLI, API, or UI [A1] | `onExit` handler [A1]; `retryStrategy` [A3] |
| Windmill | Per-step logs, inputs, and outputs in the editor [W1] | Cron with timezones [W2] | Sleep step re-queues without holding a worker [W1] | Approval steps [W2] | Retries then error handler [W2] |

### Tenancy, deployment, and license

| Product | Quotas and multi-tenancy | Deployment model | Languages | Browser or edge | License |
| --- | --- | --- | --- | --- | --- |
| Flektor | Tenant-scoped registry, profiles, admission selectors, and audit; no per-tenant quotas, plugin activation, or egress policy (feature 28) | In-process managed local Host, or a Host binary with remote workers; PostgreSQL is the only durable store; no hosted service | Rust, TypeScript | No: Node.js 22.13+ or Bun, native library for managed local creation | MIT |
| Temporal | Namespaces (isolation semantics not researched) | Self-hosted server or Temporal Cloud | Go, Python, .NET, PHP, Ruby repos seen [T7]; Java and TypeScript guides seen [T1][T5] | Not researched | MIT server and SDKs [T7] |
| Restate | Not researched | Single self-contained binary, cluster, Restate Cloud, or BYOC [R2] | TypeScript, Java, Go, Python [R1] | Not researched | BSL server, MIT SDKs [R2] |
| DBOS | Queue concurrency and rate limits [D1] | Library inside the application, Postgres system database [D1] | Python, TypeScript, Go, Java [D1] | Not researched | MIT (Python package) [D4] |
| Inngest | Concurrency limits keyed on event fields such as an account ID [I3] | Hosted service or self-hosted server with SQLite by default [I4] | TypeScript, Python, Go [I4] | README title mentions serverless, servers, or the edge [I4] | SSPL with delayed Apache 2.0; SDKs Apache 2.0 [I4] |
| Step Functions | Service quotas per account [S2] | AWS managed service only | Language-neutral document | Not applicable | Proprietary service |
| Argo Workflows | `namespaceParallelism`, semaphores, and mutexes [A3] | Kubernetes controller | Any container | Not applicable | Not confirmed from a primary source |
| Windmill | Isolated workspaces; three on the free self-hosted edition [W1] | Self-hosted or cloud [W1] | TypeScript, Python, Go, PHP, Bash, SQL, and more [W2] | Not researched | AGPLv3 core; Apache 2.0 API clients [W1] |

## Findings

### CMP-01 — Flektor is the only reviewed engine with both a validated document and a code model

**Evidence:** Graph registration and Code registration share one registry and scheduler
([ARCHITECTURE.md](../../ARCHITECTURE.md), "durable workflow registry"); Graph→Code and Code→Graph
calls are exercised by the local Host suites (feature 31). Competitors in the matrix are either
document engines (Step Functions, Argo) or code engines (Temporal, Restate, DBOS, Inngest) [S1][A1]
[T3][R1][D1][I1].

**Confidence:** verified for Flektor; external for competitors.

**Impact:** Differentiator for teams that want reviewable, diffable definitions and an escape hatch.

**Proposal:** Keep it, and make the boundary explicit; see the language expressiveness review.
Effort S (documentation).

### CMP-02 — Graph migration is ahead of the field; Code evolution is behind it

**Evidence:** `MigrationPlan::build_until` produces a per-node plan with blockers and a digest
([engine/domain/src/workflow/migration.rs](../../engine/host-api/src/domain/workflow/migration.rs)). Temporal
documents patching and Worker Versioning [T1][T2]; Restate documents pause-and-resume onto a
compatible deployment [R3]; Inngest documents a new function ID [I2]. Flektor has no Code
equivalent (EVO-04).

**Confidence:** verified and external.

**Impact:** Code workflow authors coming from Temporal will look for `patched` and not find it.

**Proposal:** As in EVO-04. Effort L. Code command contract.

### CMP-03 — No time-skipping test environment is documented

**Evidence:** Temporal documents an in-memory server that skips time, mocks activities, and replays
histories in five SDKs [T5]. The Flektor capability matrix lists `simulation-runtime` as optional
and `workflow-lifecycle` node tests as required; whether simulation advances timers is examined in
the user testing toolkit review.

**Confidence:** external for Temporal; inferred for the Flektor gap until that review.

**Impact:** Every user who writes a workflow with a delay, timeout, or schedule.

**Proposal:** Tracked in the user testing toolkit review. Effort M.

### CMP-04 — No user interface for executions or human tasks

**Evidence:** Feature 28 lists Console as unsupported for 1.0; feature 26 says no productized UI is
included for approvals. Argo, Windmill, and Step Functions document a UI or editor [A1][W1][S1].

**Confidence:** verified and external.

**Impact:** Evaluators comparing a first-run experience; operators debugging one execution.

**Proposal:** Do not build a product UI in the library. Ship a read-only execution inspector over
the existing control API as a separate optional package. Effort L. No contract change.

### CMP-05 — Two SDK languages against four to seven

**Evidence:** `sdk/README.md` states that Flektor 1.0 publishes Rust and TypeScript. Restate, DBOS,
and Temporal list four or more [R1][D1][T7].

**Confidence:** verified and external.

**Impact:** Python and Go teams cannot adopt Flektor as a library; they can call a Host remotely
only by generating a client from the protobuf contracts.

**Proposal:** Product decision. If a third language is added, a remote-only Python client over the
Connect JSON protocol is the smallest step. Effort L. New public API surface under feature 24.

### CMP-06 — Per-tenant flow control is a common expectation

**Evidence:** Inngest keys concurrency on an account field [I3]; Argo has `namespaceParallelism`
[A3]; DBOS queues have concurrency and rate limits [D1]. Feature 28 states that Flektor has no
tenant quotas or per-tenant worker concurrency limits. Workflow authors can declare keyed
`flowControl` policies per node, but the Host enforces no quota per scope (MT-03).

**Confidence:** verified and external.

**Impact:** SaaS builders. Detailed in the multi-tenancy requirements review.

**Proposal:** See the multi-tenancy requirements review.

### CMP-07 — License is a strength that is not stated next to the comparison

**Evidence:** `LICENSE` is MIT. Restate's server is BSL [R2], Inngest's is SSPL with delayed Apache
[I4], Windmill's core is AGPLv3 [W1].

**Confidence:** verified and external.

**Impact:** Teams embedding an engine in a commercial product.

**Proposal:** State the license and the "no server required" embedded mode in the introduction
guide. Effort S.

## Three lists

**Where Flektor differs.** One registry for a validated document and for code (CMP-01). Declarative
per-execution migration with a plan digest (CMP-02). Embedded in-process Host with an MIT license
and PostgreSQL as the only dependency (CMP-07). Stable error codes and versioned contracts as a
checked surface (feature 24). First-party operators for data validation, decision tables, and
reconciliation inside the document.

**What users will expect and is missing today.** A time-skipping test environment (CMP-03). An
execution inspector (CMP-04). A third SDK language (CMP-05). Per-tenant concurrency keys (CMP-06).
In-code versioning for Code workflows (CMP-02). Bulk operations on running executions (EVO-03). A
hosted offering, which every code-first competitor except DBOS's library mode documents [R2][I4].

**What not to copy, and why.**

- Temporal's replay of arbitrary user code as the only model. It makes every code change a
  determinism question [T2]; Flektor's Graph path avoids that class of error by construction.
- A proprietary document dialect tied to one cloud's integrations (Step Functions [S1]).
- Kubernetes as a required substrate (Argo [A1]); it contradicts the embedded mode.
- A bundled low-code application builder (Windmill [W1]); it is a different product.
- A restrictive server license [R2][I4]; it would remove CMP-07.

## Not established

- Any competitor behavior beyond what the cited pages state. Cells marked "not researched" are open.
- Argo Workflows' license; no primary source was retrieved.
- Temporal namespace isolation guarantees and Temporal Cloud limits.
- Maximum timer durations for most competitors. Flektor `DELAY` is capped at 24 hours; see the
  workflow language expressiveness review (LANG-01).
- Whether the Flektor TypeScript remote client runs in a browser or an edge runtime.
- Pricing, performance, and adoption; none were researched.
- Open product question: is Flektor positioned as a library first (compare with DBOS) or as a
  platform (compare with Temporal)? The missing-feature list changes with the answer.

## Prioritized proposals

| Priority | Proposal | Findings | Effort | Feature 24 surface | Blocks 1.0 | RFC |
| --- | --- | --- | --- | --- | --- | --- |
| P1 | Time-skipping user test environment | CMP-03 | M | SDK API (additive) | No | Yes, with the testing review |
| P1 | Code workflow versioning primitive | CMP-02 | L | Code command contract | No | Yes, with EVO-04 |
| P2 | Read-only execution inspector package | CMP-04 | L | None | No | Yes |
| P2 | Per-tenant concurrency keys | CMP-06 | M | Runtime config, persisted flow control | No | With the tenancy review |
| P2 | State license and embedded mode in the introduction | CMP-07 | S | None | No | No |
| P3 | Remote-only client in a third language | CMP-05 | L | New public API | No | Product decision first |

## Sources

All pages were consulted on 2026-11-16.

- [T1] Temporal, [Worker Versioning](https://docs.temporal.io/production-deployment/worker-deployments/worker-versioning)
- [T2] Temporal, [Versioning - Python SDK](https://docs.temporal.io/develop/python/workflows/versioning)
- [T3] Temporal, [Child Workflows pattern](https://docs.temporal.io/design-patterns/child-workflows)
  and [Saga pattern](https://docs.temporal.io/design-patterns/saga-pattern)
- [T4] Temporal, [Workflow message passing](https://docs.temporal.io/evaluate/features/workflow-message-passing)
- [T5] Temporal, [Testing - TypeScript SDK](https://docs.temporal.io/develop/typescript/best-practices/testing-suite)
  and [Testing - Python SDK](https://docs.temporal.io/develop/python/best-practices/testing-suite)
- [T6] Temporal, [Visibility](https://docs.temporal.io/visibility)
- [T7] Temporal, [temporalio/temporal repository](https://github.com/temporalio/temporal)
- [R1] Restate, [Services](https://docs.restate.dev/foundations/services)
- [R2] Restate, [product page and FAQ](https://restate.dev/) and
  [Restate vs Temporal](https://restate.dev/vs/temporal)
- [R3] Restate, [Versioning](https://docs.restate.dev/services/versioning)
- [D1] DBOS, [DBOS Transact](https://www.dbos.dev/dbos-transact)
- [D2] DBOS, [Product enhancements, April 2026](https://www.dbos.dev/blog/dbos-new-features-april-2026)
- [D3] DBOS, [Migrating from Temporal](https://docs.dbos.dev/explanations/migrating-from-temporal) and
  [Queues and concurrency](https://docs.dbos.dev/java/tutorials/queue-tutorial)
- [D4] DBOS, [dbos-transact-py repository](https://github.com/dbos-inc/dbos-transact-py)
- [I1] Inngest, [Steps and primitives](https://www.inngest.com/docs/learn/inngest-steps)
- [I2] Inngest, [Best practices](https://www.inngest.com/docs/durable-execution/best-practices)
- [I3] Inngest, [Concurrency control](https://www.inngest.com/docs/guides/concurrency)
- [I4] Inngest, [LICENSE](https://github.com/inngest/inngest/blob/main/LICENSE.md),
  [README](https://github.com/inngest/inngest/blob/main/README.md), and
  [Self-hosting](https://www.inngest.com/docs/self-hosting)
- [S1] AWS, [Choosing workflow type](https://docs.aws.amazon.com/step-functions/latest/dg/choosing-workflow-type.html)
  and [State machines](https://docs.aws.amazon.com/step-functions/latest/dg/concepts-statemachines.html)
- [S2] AWS, [Service quotas](https://docs.aws.amazon.com/step-functions/latest/dg/service-quotas.html)
- [S3] AWS, [Handling errors](https://docs.aws.amazon.com/step-functions/latest/dg/concepts-error-handling.html),
  [Nested workflows](https://docs.aws.amazon.com/step-functions/latest/dg/concepts-nested-workflows.html),
  and [TestState](https://docs.aws.amazon.com/step-functions/latest/dg/test-state-isolation.html)
- [A1] Argo Workflows, [Cron Workflows](https://argo-workflows.readthedocs.io/en/latest/cron-workflows/)
  and [Field reference](https://argo-workflows.readthedocs.io/en/latest/fields/)
- [A2] Argo Workflows, [Core concepts](https://argo-workflows.readthedocs.io/en/latest/workflow-concepts/)
- [A3] Argo Workflows, [Synchronization](https://argo-workflows.readthedocs.io/en/latest/synchronization/)
  and [Retries](https://github.com/argoproj/argo-workflows/blob/main/docs/retries.md)
- [A4] Argo Workflows, [Workflow archive](https://argo-workflows.readthedocs.io/en/latest/workflow-archive/)
- [W1] Windmill, [repository](https://github.com/windmill-labs/windmill) and
  [Workflows use case](https://www.windmill.dev/use-cases/workflows)
- [W2] Windmill, [Error handling in flows](https://www.windmill.dev/docs/flows/error_handling),
  [Approval steps guide](https://www.windmill.dev/docs/misc/guides/job_scheduler_approval_steps), and
  [OpenFlow](https://www.windmill.dev/docs/openflow)
