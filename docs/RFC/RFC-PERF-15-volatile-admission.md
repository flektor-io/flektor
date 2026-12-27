# RFC PERF-15 · Shorten volatile start admission under contention

**Implemented · Runtime volatile store · Stateless · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

## Evidence and cost model

[Journal start](../../engine/runtime/src/local/volatile/execution/journal.rs) checks whether
creation is possible, reserves queue space outside the lock and checks again under the
idempotency mutex. The early existence probes call [EntryMap::get](../../engine/runtime/src/local/volatile/execution/entry_map.rs),
which clones a present view. The creation branch measures the view, reserves payload budget
and installs the entry under the second guard. Job sizes are already prepared separately.

If a shared section takes t seconds per creation, at most 1/t such sections fit per second.
At 250 µs this is 4,000 per second. No lock duration has been established. The preliminary
clone affects hits, while the serialized sizing path affects new creations.

## Implementation record

The initial probes now use `contains_key`; the second check still retrieves the complete
view for duplicate responses. Likely new starts serialize the immutable request view after
queue reservation and before acquiring the idempotency mutex. If a view that existed at the
first check is purged before the second, the creation path measures it under the mutex as an
exact fallback. Test builds count bytes serialized by premeasurements that lose a race.

Receipt and fingerprint checks, retained-payload admission, reverse indexes and publication
remain in the guarded section. The winning request stores one clone and moves its view into
the receipt, removing the extra response clone. The existing reservation drop path releases
queue capacity when payload admission rejects a start.

The volatile-store tests cover same-execution duplicate races, different fingerprints for a
shared idempotency key, payload-budget rejection and key reuse after purge. An ignored
diagnostic test records separate wait and hold histograms for keyed, keyless, same-key burst
and unrelated starts at 1, 16, 64 and 256 clients, with 1 KiB and 64 KiB events and zero or
one initial job.

One local baseline/candidate pass used the test profile on Windows with a four-worker Tokio
runtime. The client setting controls a simultaneous request burst (two requests per client,
with a minimum of 16 tasks). At 256 clients and 64 KiB, the p95 hold bucket was above 1 ms
for keyed, keyless and unrelated baseline starts; candidate p95 buckets were at or below 25 µs
for keyed and unrelated starts and at or below 10 µs for keyless starts. Same-key bursts were
at or below 10 µs in the baseline and at or below 5 µs in the candidate. For keyless and
unrelated starts, the p95 wait bucket moved from above 1 ms to at or below 1 µs. These are
single-pass diagnostic buckets, not release throughput results or a capacity claim.

There is no asynchronous suspension point between obtaining a queue reservation and leaving
the admission section. Cancellation while waiting is handled by `reserve_start_jobs`; an early
return after reservation drops the reservation. The retained-payload rejection test exercises
that drop path and verifies that a later start can use the released capacity. A cancellation
injection exactly after reservation would require adding a test-only suspension point to this
synchronous section, which would change the behavior being measured.

## Acceptance and rollback

Measure mutex wait and hold distributions separately for keyed, keyless, same-key burst
and unrelated starts at 1, 16, 64 and 256 clients. Vary input and initial jobs. Inject
cancellation after queue reservation, same-key different fingerprints, purge races and
budget rejection. Require one winner, identical receipts, zero leaked credits or charges,
no preliminary view clones and shorter hold time for large new starts. Revert speculative
sizing if duplicate-heavy CPU or admission latency regresses.

Reproduce the internal distributions with:

```sh
cargo test --locked --jobs 1 -p flektor-runtime --features testing --lib \
  report_volatile_start_admission_lock_distributions -- --ignored --nocapture
```

The local comparison ran one pass per variant in the test profile; repeat paired release
measurements on the managed performance host before making throughput or deployment claims.
