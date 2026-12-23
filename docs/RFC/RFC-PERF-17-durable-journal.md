# RFC PERF-17 · Reduce PostgreSQL journal write amplification

**Step 1 measured · Steps 2 to 4 need a decision about the persisted format · Host PostgreSQL · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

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
| Decision | Pending. The measured amplification justifies a new event encoding, but steps 2 to 4 change a persisted format, which [PERF-00](RFC-PERF-00-stateless.md) does not authorize. The repository owner has to approve that change first |
| Reproduction | `FLEKTOR_TEST_SERVICES=1 FLEKTOR_BENCH_LANE=storage_growth FLEKTOR_BENCH_SIZE=160 cargo test -p flektor-host --all-features --locked --test postgres -- postgres_measurement_lanes --ignored --nocapture`, with sizes 10, 40, and 160; Linux x86_64 container on Windows 11, PostgreSQL 11. Byte counts do not depend on the build profile |
| Correctness | No production code changed |
| Performance | See the tables. One run per case: the lane counts bytes, not time |
| Deployment | Nothing to deploy |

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

### Proposed encoding for the decision

1. Add an `encoding` column to `flektor_execution_events`. Existing rows keep the full event. New
   rows hold the event without `after`, plus the ordered changes against the previous revision. Every
   25th event, or earlier when the patches exceed the size of the last full event, stays complete.
2. Three readers need the reconstruction: replay in `replay_event_values`, the duplicate-transition
   receipt, and the visibility rebuild, which reads `event_json -> 'after'` in SQL. Compaction must
   keep the last full event before its cut.
3. A page starts at the last full event before its cursor, so a random page decodes at most 24 extra
   events.
4. Release the readers in one version and enable the writer in the next one. Until the writer is
   enabled, a downgrade can still read every row. After that, a downgrade needs a backfill.

The decision is whether to accept that two-version rollout before the first publication, or to break
the stored format once while no published version exists. The second option needs no `encoding`
column and no backfill, but existing development databases must be recreated.
