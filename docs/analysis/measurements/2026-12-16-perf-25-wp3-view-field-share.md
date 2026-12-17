# Measurement: PERF-25 WP3, share of the duplicated view fields

- Commit: `4af0d05f` (no source change under test).
- Toolchain: rustc 1.100.1, release, native; PostgreSQL 16 in a Docker Desktop container, default settings.
- Workload: B39 `decision_load`, 40 nodes, 10 KiB responses, durable Host, one 3 s window that admitted 2
  executions (82 journal events, 41 per execution).
- Phase: sizing for a go/no-go decision, not a before/after.

## Method

The candidates are (a) stop persisting `state.statuses` and (b) skip the default-valued `TimelineEntry`
fields (`error_message`, `matched_trigger`, `terminal_status`, `event_schema_version`,
`scheduling_batch_index`, `matched_trigger_rule_index`). Neither is implemented. The stored rows were rewritten
in SQL without those keys and re-stored in a temporary table, so that the TOAST compression applies as it does
to a real row; sizes are `pg_column_size`.

## Results

| Row | Stored as written | Stored without the fields | Saving |
| --- | ---: | ---: | ---: |
| Final `view_json` (82 timeline entries) | 22,356 B | 17,185 B | 23% |
| One journal event (sequence 20) | 16,210 B | 15,744 B | 2.9% |
| All 82 journal events | 1,187,064 B | 1,087,044 B | 8.4% |

In the uncompressed text of the final view, `state.statuses` is 1,011 B of 406,038 B (0.25%) and the timeline is
67,042 B (16.5%).

## Reading

- The journal holds 27 times the final view at this shape, so the saving that matters is the 8.4% of the
  journal, about 4 to 5% of the bytes of one execution once the events table, the execution row, and indexes are
  counted (WP1 record).
- Candidate (a) alone is under 0.3% of the text of a view and is not worth a format change.
- Candidate (b) removes about 8% of the journal. It changes a persisted format that the expressions, replay,
  visibility rebuild, exports, contract fixtures, the TypeScript SDK, and every canonical view digest read.

## Decision

Not adopted. A gain of about 4 to 5% of an execution's bytes does not justify a persisted-format change across
those readers; the retention and sweep work (WP4, WP5) removes whole rows and a purge window removes the journal.
The owner said on 2026-12-16 that backward compatibility is not required for this first version and to make the
change only if it really saves; this measurement is the basis for deciding that it does not.

## Limits

- One shape, two executions, 10 KiB responses. Less compressible payloads shift the share toward the payloads and
  make the field saving smaller still.
