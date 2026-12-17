# Measurement: PERF-25 WP1 (partial), bytes per execution of the B39 workflow on PostgreSQL

- Commit: `1eeb2811` (dirty: false).
- Toolchain: rustc 1.100.1, release profile, native run; PostgreSQL 16 in a Docker Desktop container,
  default settings, schema recreated before every case.
- Features: `decision-workflow,campaign-metrics,postgres-state`.
- Workload: the B39 `decision_load` lane composes a durable Host (`FLEKTOR_BENCH_STORE=postgres`) and
  admits one execution (`RATE=1`, `CLIENTS=1`, no warm-up, 1 to 4 s window; the lane admitted exactly one
  execution in every case). After the Host closed, the sizes were read from PostgreSQL.
- Phase: baseline measurement. This is **not** the lane WP1 specifies in `postgres_measurements.rs`: it
  covers one workflow shape (the B39 graph), one execution per cell, no repetitions, no per-index sizes,
  no `VACUUM` comparison, and no fan-out, wait, or retry shapes. It gives the first real-Host numbers for the
  journal-to-view ratio that WP2 needs.

## Results (one execution per cell)

| Nodes | Response | Transitions (events) | Final `view_json` stored | Final view as JSON text | Journal stored | Journal ÷ final view | `flektor_execution_events` table | `flektor_executions` table | `definition_json` | WAL |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 40 | 10 KiB | 41 | 19.6 KB | 160 KB | 546 KB (13.3 KB mean) | 28× | 762 KB | 737 KB | 2.5 KB | 4.29 MB |
| 40 | 50 KiB | 41 | 22.4 KB | 406 KB | 604 KB (14.7 KB mean) | 27× | 836 KB | 786 KB | 2.5 KB | 4.45 MB |
| 120 | 10 KiB | 121 | 43.0 KB | n/a | 2.98 MB (24.6 KB mean) | 69× | 3.54 MB | 3.31 MB | 4.9 KB | 11.1 MB |
| 120 | 50 KiB | 121 | 51.5 KB | 1.23 MB | 3.64 MB (30.0 KB mean) | 71× | 4.25 MB | 2.33 MB | 4.9 KB | 12.4 MB |

"Stored" is `pg_column_size`, that is after TOAST compression. "Table" is `pg_total_relation_size` (heap,
TOAST, and indexes). WAL is the difference of `pg_current_wal_lsn()` over the whole case, so it includes the
migration of the schema (not separated) and the Host's membership, queue, and timer writes.

## Reading

- The journal holds one full `after` view per transition, so its size is about `0.7 × transitions` final views
  (28× at 41 transitions, 69 to 71× at 121): total journal bytes grow with the square of the node count for a
  graph whose view grows with it. This is the sizing evidence PERF-18 WP5 requires (WP2), for this shape.
- At 120 nodes the events table holds 3.5 to 4.3 MB per execution, against 2.3 to 3.3 MB for the execution
  row's table, which also holds the dead versions of its rewrites. At 40 nodes the two tables are about equal
  (0.74 to 0.84 MB each).
- The benchmark payloads compress well: the 406 KB text view of the 40-node, 50 KiB case is stored in 22 KB,
  18 to 1. Real, less repetitive outputs store much more; the PERF-25 evidence 8 incompressible run (415 KB
  view, 42 MB journal at 200 transitions) bounds the other end. The compression ratio of real payloads is the
  largest unknown.
- `definition_json` is 2.5 to 4.9 KB per execution, 0.1% to 0.5% of the bytes of an execution: WP6 is not
  material for this shape.
- Every other table stayed below 300 KB per execution, except `flektor_internal_job_outbox` at 120 nodes
  (303 KB, 191 dead tuples).

## Limits

- One execution per cell: no spread; the 10 KiB and 50 KiB cells at 40 nodes differ by 8% in journal bytes, which
  is the size of one run's noise for compressed JSON.
- A first attempt of the 120-node, 50 KiB cell with a 1 s window reported "Host close failed" and a partly
  written execution; the cell above is the 3 s rerun that finished cleanly.
- WAL includes schema creation and is therefore an upper bound per execution.

## Addendum: three repetitions at 40 and 160 nodes (10 KiB responses)

Same lane and Host, schema recreated before each run, the window admitted a whole number of executions
(`RATE=1`, 4 s window at 40 nodes, 10 s at 160). Sizes are per run, divided by the executions it admitted.

| Nodes | Run | Executions | Events | Final `view_json` stored (max) | Journal stored per execution | Events table per execution | Execution table per execution |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 40 | 1 | 4 | 164 | 19,645 B | 512 KB | 639 KB | 563 KB |
| 40 | 2 | 4 | 164 | 19,743 B | 504 KB | 631 KB | 569 KB |
| 40 | 3 | 4 | 164 | 19,729 B | 502 KB | 629 KB | 551 KB |
| 160 | 1 | 3 | 483 | 53,556 B | 4.46 MB | 4.92 MB | 4.66 MB |
| 160 | 2 | 3 | 483 | 53,664 B | 4.49 MB | 4.94 MB | 4.68 MB |
| 160 | 3 | 3 | 483 | 53,466 B | 4.51 MB | 4.98 MB | 4.69 MB |

- The spread between the three runs is under 2% at both sizes, so the single-execution cells above are
  representative for this shape.
- Journal over final view: 26 times at 40 nodes and 83 times at 160 nodes, on the same curve as the 28 and
  70 times of the first table (the journal grows with the square of the nodes).
- At 160 nodes one execution costs about 9.6 MB across the events and execution tables; the execution table
  carries dead versions of every rewrite, which a `VACUUM` comparison (not run) would separate.
- Still not covered: 10-node chain, fan-out with a join, chains with waits and retries, 256 B and 16 KiB
  outputs, incompressible variants, per-index sizes, and the `VACUUM` comparison. The B39 lane has no knob for
  them, so the specified `postgres_measurements.rs` lane remains open.
