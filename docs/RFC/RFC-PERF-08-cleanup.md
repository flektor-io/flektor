# RFC PERF-08 · Make volatile cleanup local to the execution and root

**Root index measured and not adopted · Runtime and Host · Sustained stateless throughput**

## Why a completed request still matters

[The monitor](../../hosting/src/embedded_host/terminal_monitor.rs) processes evicted keys,
waits for expiry and calls cleanup for a matching generation. Its `release_bookkeeping`
also retains only unrelated receipts. [TerminalCleanup::resolve](../../hosting/src/embedded_host/terminal_cleanup.rs)
chooses the volatile coordinator where compiled and bound, otherwise the store path.
Only the former justifies the following coordinator cost model. Exhausted retries can gate
starts through [Control](../../hosting/src/embedded_host/control/execution.rs). A benchmark
ending before the first eviction misses part of this work.

[cleanup_execution](../../engine/runtime/src/local/volatile_cleanup.rs) admits scope and
terminal status, handles pending delivery policy, purges storage, removes execution state,
checks root consumers, removes promises and cancels timers. In
[has_active_root_consumers](../../engine/runtime/src/local/volatile/execution.rs) the boolean
accumulates over every view. [EntryMap::for_each](../../engine/runtime/src/local/volatile/execution/entry_map.rs)
collects cloned entry handles across shards and locks individual entries. It does not clone
all view payloads here. [Promise removal](../../engine/runtime/src/local/volatile/promise.rs)
also scans both promises and awakeable escrow under their locks. Escrow can match through
either the key or the embedded promise. [Store purge](../../engine/runtime/src/local/volatile/execution/retention.rs)
also filters wakes by execution.

For M cleanups with Vᵢ resident entries the root check alone visits ΣVᵢ handles. Draining
an isolated population of M retained views one at a time can visit M(M−1)/2 survivors.
Unrelated promises, escrow, wakes and receipts add independent scan costs. Most can be
empty in a simple mapping workload. Measure their cardinalities before indexing them.

## Proposed sequence

1. Count shard visits, entry locks, temporary handles and unrelated records inspected per
   cleanup. Split root-state checks from store purge, promise removal and Host bookkeeping.
2. Prototype root membership keyed by the same full execution references as the current
   predicate. Include the root itself and children. Check only those entries for nonterminal
   state. Maintain membership on insert, restore, root change, replacement and removal.
   Prefer membership over a bare counter until retry and replacement semantics are proven.
   If indexing is unavailable or rebuilding, retain the scan.
3. Define the synchronization point for last-consumer removal versus new child admission
   before enabling the index. Use the existing store lock order, release index guards before
   waiting on entry locks and revalidate membership before deleting shared state. Require a
   race test proving that a newly admitted child cannot lose live root state. Reject a global
   lock spanning asynchronous purge or external calls.
4. Only for measured backlogs, group promises and receipts by execution. Index escrow under
   both execution identities and unlink both on removal, charging a single removal. Preserve
   retained obligations, fencing, retries and broker release. Avoid indexing empty classes.

## Verification

Extend the coordinator's root-sharing, wrong-scope, running-execution, repeated-cleanup and
obligation-drain tests. Randomize parent-first and child-first termination, concurrent starts,
restores, injected purge failures and repeated cleanup. Compare purge reports, root values,
pending gates and final memory counts against the scan implementation.

At fixed family size vary unrelated live executions by two orders of magnitude. Require root
checks independent of unrelated entries on indexed hits. Include the cost of maintaining the
index at admission and commit, report post-drain memory and p99 start latency across multiple
retention windows. Revert independently of [retention](RFC-PERF-07-terminal-delivery.md)
if synchronization or memory costs exceed savings.

## Measurements

### Root membership index: not adopted

A prototype kept executions grouped by root, updated membership under each entry lock, and checked
only the root and its members instead of locking every stored view. Tests compared each lookup with
the full scan and passed. The public Host `stateless_load` lane did not show a benefit: 10 nodes,
1 KiB per node, saturated for 8 seconds, five alternating rounds against commit `c492f64ac`.

| Clients | Scan | Index | Change |
| ---: | ---: | ---: | ---: |
| 1 | 281 per second | 283 per second | +0.5 % |
| 4 | 961 per second | 941 per second | −2.1 % |
| 16 | 1,016 per second | 1,041 per second | +2.5 % |
| 64 | 936 per second | 924 per second | −1.4 % |

The changes have no consistent direction, so the scan stays. The scan locks each entry, so its cost
also depends on how long commits hold those locks, which PERF-03 shortened for large payloads. These
cells keep few executions resident; reopen the index with a workload that retains thousands.
