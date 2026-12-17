# Measurement: PERF-25 WP1, bytes of a fan-out with a join on PostgreSQL

- Commit: `fd14c7b9` plus the measurement lane `storage_bytes_of_a_fan_out_with_a_join` in
  `apps/playground/tests/postgres_inline_chain.rs` (run with `--ignored`).
- Toolchain: rustc 1.100.1, Apple M5 Pro, debug test profile, PostgreSQL 16 in a Docker Desktop container
  (`testcontainers`), one fresh container per run.
- Shape: one `mapping` head, `width` parallel `mapping` leaves that read the head output, one `end` join.
  Leaves carry a 3-byte payload, so the numbers are dominated by structure, not by node outputs. Inline
  chain limit 0, so every node is its own activation.
- Measured per execution: `count(*)` and `sum(pg_column_size(event_json))` of `flektor_execution_events`, and
  `pg_column_size(view_json)` of the final view.
- Phase: baseline.

| Width | Revisions and events | Journal bytes | Final view bytes | Journal to view |
| ---: | ---: | ---: | ---: | ---: |
| 8 | 11 | 52,732 to 52,993 | 5,372 to 5,439 | 9.8 |
| 32 | 35 | 241,426 to 243,666 | 7,902 to 7,949 | 30.6 |

Three repetitions agree within 1% on journal bytes and within 1.3% on view bytes.

## Reading

- The journal grows with the square of the transitions, as in the B39 chain: about 4.8 KB per event at 11
  events and 6.9 KB per event at 35, while the final view grows by 2.5 KB for 24 more nodes.
- A fan-out of 32 stores about 30 times its final view in the journal with payloads of three bytes, so the
  ratio comes from the per-event snapshot structure, not from node output size. It is in line with the
  28 to 70 times measured for B39 and does not change the WP2 sizing evidence.
- Not measured: per-table and per-index sizes, dead tuples, and WAL for this shape, and the chain with 2
  waits and 2 retries, which needs timers and a failing operator. Those stay open in WP1.
