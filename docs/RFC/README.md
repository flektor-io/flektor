# Flektor RFC index

## Contributor workflow

[DX-04 · Simplify contributions and protect human authorship](RFC-DX-04-contribution-workflow.md)
proposes a shorter path for contributors and common attribution rules for human and assisted work.
Both can start independently of the improvement roadmap.

## Workflow performance roadmap

See the [campaign results](../analysis/workflow-performance-campaign.md) for measured
limits, rejected experiments and outstanding validation for each proposal.
The [Host experiments](../analysis/workflow-performance-integrated.md) add paired
measurements and recovery checks for the same eight proposals.

Eight proposed experiments target large latency or resource improvements. Rank indicates
suggested implementation order. P0 identifies the first engineering investigations in
this series only. P1 identifies a workload-specific or dependent investigation. Neither
changes release gates. M means a bounded coordinated experiment and L spans multiple
layers or requires a storage design.

| Rank | Proposal | Priority | Effort | Mode | First outcome |
| ---: | --- | --- | --- | --- | --- |
| 1 | [PERF-29 · Build one authoritative delta per graph completion](RFC-PERF-29-incremental-deltas.md) | P0 | L | Both | Remove the intermediate view round trip, then measure sparse updates. |
| 2 | [PERF-30 · Persist a durable chain with one working view](RFC-PERF-30-chain-persistence.md) | P0 | L | Durable | Reduce full reads and writes inside an atomic chain. |
| 3 | [PERF-31 · Bound runnable work per execution](RFC-PERF-31-execution-window.md) | P0 | M | Both | Find a fair concurrency window before adapting it. |
| 4 | [PERF-32 · Run eligible pure segments in the volatile Host](RFC-PERF-32-volatile-segments.md) | P0 | L | Stateless | Eliminate internal dispatch while preserving visible transitions. |
| 5 | [PERF-33 · Separate coordination reads from historical state](RFC-PERF-33-operational-projection.md) | P1 | L | Durable | Serve claim and delivery predicates from a bounded projection. |
| 6 | [PERF-34 · Store immutable node outputs once](RFC-PERF-34-output-ownership.md) | P1 | L | Both | Avoid carrying large unreferenced values through each revision. |
| 7 | [PERF-35 · Account for HTTP destination budgets on the critical path](RFC-PERF-35-destination-budgets.md) | P1 | M | Both | Measure permit waits and reduce calls within the real quota. |
| 8 | [PERF-36 · Bound recovery with partial checkpoints and compaction](RFC-PERF-36-partial-checkpoints.md) | P1 | L | Durable | Limit replay work without repeatedly rewriting unchanged state. |

Start with the [50 measured cells and reproduction protocol](workflow-performance-measurements.md).
Run PERF-29 and PERF-30 independently before combining them. Hold PERF-31 settings fixed
when testing PERF-32. Use PERF-35 early as a diagnostic for HTTP-heavy graphs. Establish
the remaining storage cost before PERF-33 and PERF-34, then evaluate PERF-36. Each study
can close with a negative result. Keep [PERF-28](RFC-PERF-28-maximum-throughput-baseline.md)
last, after candidate changes have been accepted, rejected or explicitly excluded.

## Improvement roadmap

**16 proposals · 21 findings · 2026-12-26 · Source `e70a1ece145cf127f998b358b176e6a2ef254a36`**

The original review is supplemented by [IMP-17](RFC-IMP-17-ci-contention.md), which measures
PR validation contention against actual Actions runs.

Start with [IMP-01](RFC-IMP-01-control-cadence.md) to reconcile advertised checks with actual execution.
[IMP-02](RFC-IMP-02-postgres-service-evidence.md) is the first engineering change to pursue if a PostgreSQL builder is available.
The [analysis overview](../analysis/improvement-overview.md) records the evidence and the 26 reviewed aspects.
The proposals below are open for review. They confer no release approval and change no supported behavior.

### Order of work

Rank indicates suggested implementation order within this series. Independent items can proceed together.
P1 means important, P2 useful and P3 minor. No new P0 release blocker was demonstrated.
Existing release gates and P0 decisions retain precedence. Effort is relative to the proposed work, including
verification. S is a focused change, M a coordinated experiment or change, and L a cross-layer investigation.
A combined proposal carries its highest finding priority. Lower-priority steps can ship separately.

| Rank | RFC | Priority | Effort | Source findings | First outcome |
|---:|---|---|---|---|---|
| 1 | [IMP-01 · Make validation frequency visible and verifiable](RFC-IMP-01-control-cadence.md) | P1 | S | CI-A01 | Agreed cadence and current receipts |
| 2 | [IMP-02 · Require a working database when service tests are requested](RFC-IMP-02-postgres-service-evidence.md) | P1 | S | TEST-A01 | Positive database execution evidence |
| 3 | [IMP-03 · Prove that the selected connector tests ran](RFC-IMP-03-promotion-selection.md) | P1 | S | PLUG-A01 | Exact promotion counts |
| 4 | [IMP-04 · Align worker rollout with the deployed compatibility bundle](RFC-IMP-04-worker-rollout.md) | P1 | S | API-A01 | Correct rollout instructions |
| 5 | [IMP-05 · Connect both quickstarts to local candidate artifacts](RFC-IMP-05-candidate-quickstarts.md) | P1 | S | DX-A01 | Two isolated consumers |
| 6 | [IMP-06 · Explain dependency exceptions across the three audit tools](RFC-IMP-06-dependency-exceptions.md) | P1 | S | SUP-A01, SUP-A02 | Reviewed exception differences |
| 7 | [IMP-07 · Alert on the backlog used for admission decisions](RFC-IMP-07-backlog-alerts.md) | P1 | S | OPS-A01 | Verified alert inputs |
| 8 | [IMP-08 · Account for partial sweeps and size PostgreSQL cleanup](RFC-IMP-08-postgres-cleanup.md) | P1 | S | DATA-A01, DATA-A02, CI-A02 | Reliable cleanup accounting |
| 9 | [IMP-09 · Observe dispatcher completion and propagate failed joins](RFC-IMP-09-shutdown-ownership.md) | P1 | M | CON-A01, CON-A02 | Reproduction or refutation |
| 10 | [IMP-10 · Measure the cost of detaching shared execution state](RFC-IMP-10-snapshot-attribution.md) | P1 | M | PERF-A01 | Memory attribution |
| 11 | [IMP-11 · Protect reverse compensation order before sharing selection logic](RFC-IMP-11-compensation-order.md) | P2 | S | COR-A01, ARCH-A01 | Order-sensitive regression test |
| 12 | [IMP-12 · Make external coverage path assertions portable](RFC-IMP-12-portable-coverage.md) | P2 | S | TEST-A02 | Portable coverage fixture |
| 13 | [IMP-13 · Explain requested and effective resource limits](RFC-IMP-13-effective-limits.md) | P2 | S | PROD-A01 | Verified limit examples |
| 14 | [IMP-14 · Rehearse contention and backpressure before the throughput baseline](RFC-IMP-14-concurrency-rehearsal.md) | P2 | M | PERF-A02 | Contention measurements |
| 15 | [IMP-15 · Decide whether customer-managed payload protection fits the Host trust model](RFC-IMP-15-payload-protection.md) | P2 | L | SEC-A01 | Trust boundary decision |
| 16 | [IMP-16 · Choose one review trigger for large source files](RFC-IMP-16-review-policy.md) | P3 | S | PROD-A02 | One review policy |
| 17 | [IMP-17 · Reduce CI contention without losing validation evidence](RFC-IMP-17-ci-contention.md) | P1 | M | Actions run and job history | Baseline and budget-neutral pilot |

### Milestones and dependencies

1. **Candidate review, IMP-01 through IMP-06.** Prioritize the two guide fixes and both test-selection checks
   while the release owner reviews cadence and exceptions. Keep missing audit, platform and consumer results
   visibly pending. Use [the release checklist](../releasing/README.md) for the actual publication decision.
2. **Durable operation, IMP-07 through IMP-09.** Use IMP-02 for the database cases in IMP-08.
   Verify observer availability before enabling alerts. Credit partial cleanup before estimating capacity
   from removal counters. Reproduce late work before changing dispatcher ownership. Join failure reporting
   can proceed independently.
3. **Scaling and maintenance, IMP-10 through IMP-14.** Measure first. In IMP-11 land the reverse-order
   tests before the private extraction. IMP-12 and IMP-13 can move earlier as small independent changes.
   IMP-14 is a larger effort than the small experiment suggested in PERF-A02 because it includes instrumentation
   and repeat runs. Feed it into [PERF-28](RFC-PERF-28-maximum-throughput-baseline.md), which remains the
   final official campaign.
4. **Owner choices, IMP-15 and IMP-16.** Require an explicit customer trust requirement before funding
   payload protection. Choose calendar reviews only if somebody uses the result.

### Scope decisions and handoff

Keep Core, PostgreSQL, the SDKs and the HTTP and SQL connectors as the proposed maintenance focus.
The [product analysis](../analysis/product-scope-and-complexity.md) recommends pausing additional
promotions while improving evidence. That choice remains with the owner. Keep Console outside 0.1.0.
Reuse [ARCH-05](RFC-ARCH-05-repository-boundaries.md) for repository boundaries and
[PLUGIN-02](RFC-PLUGIN-02-independent-releases.md) for independent publication.

When closing a proposal, record the decision, commit, tested environment, commands, case counts,
remaining gaps and rollback outcome in that RFC. A negative experiment can close an investigation.
A skipped job or zero selected cases cannot establish coverage. Retain the actual upgrade pair under
[DEPLOY-05](RFC-DEPLOY-05-recovery-upgrades.md) until two real versions exist.

## Refactoring roadmap

Eight proposals reviewed against `f61b5da`. Rank orders work within this series. P1 covers
lifecycle and scaling risks, P2 covers targeted maintenance work and P3 is exploratory.
M means a bounded investigation with focused fixtures. L also needs a benchmark campaign.
Priority does not imply release approval or a commitment to ship an extraction.

| Rank | Proposal | Priority | Effort | First decision |
| --- | --- | --- | --- | --- |
| 1 | [REF-02 · Make dispatcher ownership explicit through Host shutdown](RFC-REF-02-host-task-ownership.md) | P1 | M | Follow IMP-09 shutdown evidence. Preserve its deadline behavior. |
| 2 | [REF-01 · Reduce snapshot copying on graph completion](RFC-REF-01-incremental-snapshots.md) | P1 | L | Collect IMP-10 profiles before prototyping. Stop if copying is not dominant. |
| 3 | [REF-03 · Keep normalized limits explicit at runtime construction](RFC-REF-03-effective-configuration.md) | P2 | M | Reuse IMP-13 examples to trace each effective value. |
| 4 | [REF-04 · Share backlog selection while preserving admission policy](RFC-REF-04-backlog-assessment.md) | P2 | M | Compare readiness and admission on identical inputs. IMP-07 owns alerts. |
| 5 | [REF-05 · Test PortBridge equivalence before sharing conversions](RFC-REF-05-port-bridge-conversions.md) | P2 | M | Revisit the CQ-3 exception only for equivalent decoded values. |
| 6 | [REF-06 · Unify commit parsing across contribution checks](RFC-REF-06-contribution-tooling.md) | P2 | M | Compare DCO and lint histories before extracting a parser. |
| 7 | [REF-07 · Measure SDK complexity through consumer tasks](RFC-REF-07-sdk-consumer-complexity.md) | P2 | M | Use SDK-13 through SDK-15 and IMP-05 as the consumer baseline. |
| 8 | [REF-08 · Identify reusable provider behavior with deadline fixtures](RFC-REF-08-provider-reuse.md) | P3 | M | Test HTTP and SQL separately. Keep divergent behavior local. |

Start the Host lifecycle trace while collecting snapshot profiles. If those inputs are
unavailable, REF-06 can proceed independently. REF-03 and REF-04 can share configuration
fixtures, but keep the admission decision separate from normalization. Leave cleanup and
compensation changes with IMP-08 and IMP-11. Complete snapshot experiments before PERF-28.

For each proposal, recheck the linked owners on current main and record the base SHA,
reproduction commands, before/after observations, remaining risks and adoption decision
in its own review. Link existing evidence instead of repeating an earlier RFC's work.
A documented decision to keep the current design can close an investigation. Split behavioral
changes and public contract decisions into separate reviews.

## Earlier roadmaps

- [Architecture, product and contributor roadmap](RFC-product-roadmap.md)
- [Open source and release roadmap](RFC-release-roadmap.md)
- [Stateless performance](RFC-PERF-00-stateless.md)
- [Second performance round](RFC-PERF-second-round.md)
