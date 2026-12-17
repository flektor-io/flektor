# Measurement: PERF-12 WP12 allocated bytes with and without the transition-base drop

**Status:** Diagnostic. The CPU effect of dropping `transition_base` before the store commit could
not be separated from noise (see the
[attribution record](2026-12-06-perf-12-wp11-wp12-attribution-and-base-drop.md)). A counting
allocator shows the effect directly: the change lowers bytes allocated per execution by 2.5% at 40
nodes and 6.0% at 120 nodes, the gap grows with node count, and repeats differ by under 0.5%.

## Source and environment

- Source commit: `695892c2c` (`dirty: false`). The baseline binary is the same tree with
  `engine/runtime/src/engine/commit.rs` restored from `577228d14`.
- Native `aarch64-apple-darwin`, release profile, features
  `decision-workflow,stage-metrics,alloc-count`, system allocator behind the counting allocator.
- Lane `decision_stages` (sequential, one execution at a time), seed 39, 10,240-byte responses,
  external latency 1 ms, 5 warmup and 50 measured executions per cell.
- Order per round: baseline 40, baseline 120, candidate 40, candidate 120; two rounds.

## Results

| Nodes | Revision | Bytes per execution, round 1 | Round 2 | Blocks per execution (mean) | Peak live bytes (mean) |
|---:|---|---:|---:|---:|---:|
| 40 | without the change | 158,835,274 | 159,275,320 | 993,941 | 83.7 MB |
| 40 | with the change | 155,115,034 | 155,004,009 | 975,008 | 83.2 MB |
| 120 | without the change | 824,816,421 | 828,230,327 | 5,483,777 | 233.5 MB |
| 120 | with the change | 778,282,872 | 776,151,200 | 5,226,416 | 231.5 MB |

Means: 40 nodes, 159.06 MB against 155.06 MB (-2.5%); 120 nodes, 826.52 MB against 777.22 MB
(-6.0%), about 49 MB less per execution. Blocks fall 1.9% and 4.7%. Peak live bytes differ by under
1%. Each pair of rounds agrees within 0.5%, far below the gap.

## Reading

- The change removes a copy by construction, and this counter confirms it at the allocator: the
  saved bytes grow faster than node count (4.0 MB at 40 nodes, 49 MB at 120), as expected from a
  timeline copy that is quadratic in entries per execution.
- Counts are process-wide and include the in-process fault server and the client. The change does
  not touch either, so the difference is attributable to the commit path.
- A 6% cut in allocated bytes did not show as CPU in the container cells. Copies of this size are
  memcpy-bound and cheap per byte next to the rest of an activation, so the CPU effect may be under
  the 3% to 7% run-to-run spread. This record does not claim a CPU gain.

## Limits

- Sequential executions on macOS with a counting allocator; no concurrency, no container, no CPU
  or latency figure.
- Two rounds per cell. No Linux or jemalloc cell.
- The remaining first copy (the working view's first append) is not separated from other
  allocations; it needs call-site attribution (`alloc-profile`) to size.

## Failed attempt: DHAT call-site attribution

A DHAT run (`decision_load_alloc`, 120 nodes, 10,240-byte responses, 1 ms external latency, release
with line tables, features `decision-workflow,alloc-profile`) was meant to size the remaining first
copy. The process exited with `HttpStatus { status: 500 }` after DHAT saved its profile, so the cell
is recorded as failed. The profile also totals 7.34 GB for one execution, against 0.78 GB per
execution from the counting allocator in the `decision_stages` lane at the same node count and
response size. The two figures are not reconciled, so the profile is not used as evidence and no
shares from it are reported. The attribution of the first timeline copy stays open until the
`decision_load_alloc` lane runs cleanly and its total agrees with the counting allocator.

## DHAT call sites at 40 nodes (one cold execution)

A second DHAT run (`decision_load_alloc`, 40 nodes, 10,240-byte responses, 1 ms external latency,
candidate revision, `dirty: true` because the SDK assembly step rewrote tracked files in the
worktree; the 40-node run before it had been stopped by hand after more than five minutes and is
not reproduced: this run finished in under 45 seconds) succeeded with one execution and 6 HTTP
calls. Its profile totals 260.8 MB, against 155 MB per execution from the counting allocator in the
warm `decision_stages` lane. The profile covers a cold first execution, so it is not expected to
match; use it for shares, not for totals.

| Allocation group (stack contains) | MB | Share of total |
|---|---:|---:|
| `TimelineEntry` (every path through the timeline vector) | 19.9 | 7.6% |
| of which `Arc::make_mut` copying the vector (`to_vec`) | 11.2 | 4.3% |
| `BTreeMap<String, OperatorPin>` clone | 50.9 | 19.5% |

Reading:

- With the base drop in place, the timeline vector copies that remain in `make_mut` are 4.3% of
  allocated bytes in a cold 40-node execution. This is the "first copy" the RFC left unmeasured; it
  is small at 40 nodes and expected to grow with node count (the 120-node profile did not finish,
  see above).
- Copying the operator pin map is a larger share (19.5%, 50.9 MB) than the timeline copies. It is
  not part of WP12. Resolving the same profile further up the stack attributes it to cloning the
  whole `ExecutionView`: `ExecutionPins` (`durable.rs:781`), its `operators` map (`:1231`) and the
  `config_schema` and `output_schema` JSON maps inside each `OperatorPin` (`:1338`), which are
  deep-copied. Of the 50.9 MB, 8.3 MB is under the `with_entry` closure of `ExecutionEntryMap::get`
  (`entry_map.rs:79`); the rest has frames that stop at the view clone or in allocator code, so
  the other callers (journal and claim paths also clone views) are not separated by this profile.
  It is recorded here as a candidate for its own work package, not addressed.

Limits: one execution, one run, 40 nodes only, macOS, DHAT frames not resolved to a single owning
function. The 120-node cell still failed (the earlier 500), so growth with node count is inferred,
not measured.

## DHAT at 80 and 120 nodes: failed cells

The same lane and configuration, run in a clean worktree at the revision of the previous section
(binary built with `alloc-profile`, `dirty: false`), gave these results:

| Nodes | Outcome | DHAT total allocated | Wall time |
|---:|---|---:|---:|
| 40 | succeeded | 0.26 GB | 16 s |
| 80 | `HttpStatus 500` at the end | 10.1 GB | 474 s |
| 120 | `HttpStatus 500` at the end | 21.5 GB | 1,048 s |

Both larger cells are failures and their profiles are not used. The totals are not consistent with
the counting allocator, which gives 0.16, about 0.4 and 0.78 GB per execution at 40, 80 (not
measured; interpolated only to show scale) and 120 nodes. From 40 to 80 nodes the DHAT total grows
39 times. That pattern fits an execution that fails or retries after the Host reaches a time limit
while DHAT slows every allocation, but no limit, retry or deadline was identified in this work, so
the cause is a hypothesis. The attribution of the first timeline copy therefore stands at the 40-node
profile only. Raising the Host execution limits for a profiled run, or profiling a bounded number of
allocations instead of a whole execution, would be the next step and is not done.

### Body of the 500 at 80 nodes

A temporary dump of the response body in the SDK client (not committed, reverted after the build;
the worktree was clean afterwards) showed, for the 80-node cell, status 500 with the untruncated
body `{"code":"internal","message":"transport error"}`. The body names a transport failure, not a
deadline, retry or limit, so the time-limit hypothesis above is neither confirmed nor ruled out. The
transport error is an observation on the profiled lane only; whether the same error occurs without
DHAT was not tested. The cells stay recorded as failures.

### Why the pin clone is not changed here

Removing the copy means sharing the pins instead of cloning them, for example by holding the
operator pins or their schema maps behind `Arc`. `ExecutionPins` and `OperatorPin` are public,
serialized domain types, so changing their field types touches the public API baseline and the
compatibility rules of feature 24. That is an owner decision and no code was changed for it. No
CPU effect of the copy has been measured, only its share of allocated bytes.
