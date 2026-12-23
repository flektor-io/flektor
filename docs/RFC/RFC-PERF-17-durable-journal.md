# RFC PERF-17 · Reduce PostgreSQL journal write amplification

**Implemented · Steps 1, 2 and 4 adopted, step 3 not adopted · Host PostgreSQL · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

## Evidence and cost model

[commit_delta_on and append_event](../../hosting/src/storage_postgres_implementation/execution.rs)
materialize the next view, update `view_json` and serialize an [ExecutionEvent](../../engine/host-api/src/ports/execution/models.rs)
whose `after` contains the view. [ExecutionView](../../engine/host-api/src/domain/state/snapshot/durable.rs)
skips the definition when serialized. The event history retains versions until compaction.
A small Runtime delta does not imply a small PostgreSQL write.

If each of n commits retains another b bytes inline, these two representations contain
2b × Σi = bn(n+1) output bytes cumulatively. With 100 commits of 64 KiB, that is
631.25 MiB for 6.25 MiB of final outputs. Exclude metadata, compression, external blobs,
indexes and WAL from this estimate. Count real commits separately from nodes.

## Proposed work

1. Measure view, event, outbox and WAL bytes per committed mutation. Separate current-row
   rewrite cost from retained history. Test PERF-27 first to isolate conversion CPU.
2. Prototype a private versioned event encoding on disposable data. Keep the current
   view for point reads. Reconstruct each historical event from a verified base and
   ordered patches. This still writes full current views. Prove random page access,
   duplicate receipts and recovery costs before changing any persisted format.
3. Evaluate checkpointed current state separately. At interval 25 the example needs
   6.25 MiB of patches plus 15.625 MiB of checkpoints if full current rewrites disappear.
   Fixed intervals still produce quadratic cumulative checkpoint bytes. Bound recovery
   by both bytes and patch count. Compaction must retain a reconstructible base.
4. Before production adoption follow [architecture](../../ARCHITECTURE.md) and
   [compatibility rules](../features/24-versioning-compatibility-and-contracts.md).
   Specify mixed-version readers, backfill, crash recovery and the last reversible write.
   Do not enable a new writer while an active reader cannot decode its records.

## Acceptance and rollback

Compare every historical event and current view across legacy and candidate stores.
Cover duplicate commits, gaps, safe points, migration boundaries, archive, concurrent
reads and process restart between transactions. Measure recovery p99, random page latency,
write amplification and retained storage after compaction. Stop at measurement if a
downgrade cannot read committed history or if fencing, replay or atomicity diverges.

## Implementation record

| Field | Record |
| --- | --- |
| Decision | The repository owner approved a single format change before the first publication (2026-12-23). A transition stores its changes instead of the complete view. Step 3 is not adopted, see below |
| Reproduction | `FLEKTOR_TEST_SERVICES=1 FLEKTOR_BENCH_LANE=storage_growth FLEKTOR_BENCH_SIZE=160 cargo test -p flektor-host --all-features --locked --test postgres -- postgres_measurement_lanes --ignored --nocapture`, with sizes 10, 40, and 160; Linux x86_64 container on Windows 11, PostgreSQL 11. Byte counts do not depend on the build profile |
| Correctness | Unit tests round-trip every pair of 12 JSON shapes and reject patches of another document. Service tests compare every event and every page against the committed views, repeat transitions, compact at successive cuts with commits in between and at the same time, append to events of an earlier version, and damage or remove the base of a patch |
| Performance | See the tables. The first table is the previous format, one run per case because the lane counts bytes. The second compares both formats |
| Deployment | Migration 52 adds the column `patched_bytes` with the default zero, which marks a complete event. Existing databases therefore stay readable without a backfill. An earlier build refuses the new schema version |

Each transition adds one variable of the given size with data that does not compress. "Envelope" is the
event text without `after`, that is, what a patch journal would keep besides the changed values.

| Transitions | Bytes changed per transition | Journal | Envelope | Final view | WAL | WAL per changed byte |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 2 KiB | 142 KB | 2.8 KB | 23 KB | 314 KB | 15 |
| 40 | 2 KiB | 1.80 MB | 10.5 KB | 85 KB | 3.94 MB | 48 |
| 160 | 256 B | 3.92 MB | 41.4 KB | 46 KB | 8.60 MB | 210 |
| 160 | 2 KiB | 27.0 MB | 41.6 KB | 333 KB | 58.7 MB | 179 |
| 160 | 16 KiB | 211.7 MB | 41.8 KB | 2.63 MB | 459 MB | 175 |

Repetitive data compresses well: the 16 KiB case then stores 2.9 MB of journal and writes 6.3 MB of
WAL. Real workloads lie between both cases.

Two conclusions follow for the case of 160 transitions of 2 KiB:

- Patches would reduce the journal from 27.0 MB to about 0.37 MB (envelope plus changed values).
- The WAL would fall only by about 46 %. The other half rewrites `view_json` in `flektor_executions`
  on each commit, and that part stays quadratic. Step 2 alone fixes the retained storage; the write
  volume also needs step 3.

### Adopted encoding

An event row holds either the complete event or the event without `after`, plus a `patch` with the
values to set and remove against the view of the previous event. `patched_bytes` adds up the stored
text since the last complete event and is zero for a complete one.

- A new event is complete when that sum would exceed the text of its own view. This replaces the
  proposed interval of 25 events. Checkpoints at a fixed interval still grow quadratically; with this
  rule they grow with the changes, and a reader decodes at most one view of patches before a page.
- An event is also complete when the journal is empty or its last revision is not the one that the
  transition replaces.
- Replay, pages, and the receipt of a repeated transition start at the last complete event before the
  first one they need. The visibility rebuild reads the current view, which the same statement stores
  with the event.
- Compaction locks the execution, stores the first remaining event complete, and removes the rest.

The implementation is in [journal.rs](../../hosting/src/storage_postgres_implementation/journal.rs).

### Comparison

Commit `3d094d0` against the candidate, Release without LTO, Linux x86_64 container on Windows 11,
PostgreSQL 11, five pairs in alternating order; medians. Data that does not compress, added by
`storage_growth` transitions as above:

| Transitions | Bytes changed | Journal | WAL | Commit p50 | Full replay p50 | Last event p50 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 10 | 2 KiB | 142 → 41 KB (−71 %) | 315 → 207 KB (−34 %) | 2.1 → 2.0 ms (overlap) | 1.5 → 0.7 ms | 0.53 → 0.54 ms |
| 40 | 2 KiB | 1.80 → 0.12 MB (−94 %) | 3.94 → 2.13 MB (−46 %) | 4.0 → 3.1 ms (−23 %) | 12.6 → 1.3 ms | 1.00 → 1.00 ms |
| 160 | 256 B | 3.92 → 0.17 MB (−96 %) | 8.60 → 4.56 MB (−47 %) | 2.8 → 2.3 ms (−16 %) | 28.1 → 4.1 ms | 0.80 → 0.92 ms (+15 %) |
| 160 | 2 KiB | 27.0 → 0.54 MB (−98 %) | 58.7 → 30.4 MB (−48 %) | 11.4 → 8.5 ms (−25 %) | 169 → 6.8 ms | 2.8 → 3.1 ms (+9 %) |
| 160 | 16 KiB | 211.7 → 2.8 MB (−99 %) | 459 → 236 MB (−49 %) | 83.9 → 57.2 ms (−32 %) | 1,250 → 25 ms | 16.2 → 18.3 ms (+13 %) |

With data that compresses, the journal falls by 48 to 96 % and commits by 0 to 17 %. Replay is 14 to
98 % faster in every case. Reading a single event from the end of a long journal is up to 15 %
slower, because the reader applies the patches before it. The lane checks the payload size of every
replayed event.

Limits: one client on a local database, and transitions that only add a variable. A transition that
rewrites most of the view stores a complete event, as before.

### Step 3

The current view is still rewritten by each commit. That is now almost all of the remaining WAL, and
it stays quadratic. Removing it is not adopted: the claim, delivery, schedule, visibility, and
deployment queries read fields of `view_json` in SQL, so each of them would need a reconstructed view
or its own columns. That is a new design with a new recovery model, not an extension of this one.
