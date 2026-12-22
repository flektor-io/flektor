# RFC PERF-15 · Shorten volatile start admission under contention

**Proposed · Runtime volatile store · Stateless · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

## Evidence and cost model

[Journal start](../../engine/runtime/src/local/volatile/execution/journal.rs) checks whether
creation is possible, reserves queue space outside the lock and checks again under the
idempotency mutex. The early existence probes call [EntryMap::get](../../engine/runtime/src/local/volatile/execution/entry_map.rs),
which clones a present view. The creation branch measures the view, reserves payload budget
and installs the entry under the second guard. Job sizes are already prepared separately.

If a shared section takes t seconds per creation, at most 1/t such sections fit per second.
At 250 µs this is 4,000 per second. No lock duration has been established. The preliminary
clone affects hits, while the serialized sizing path affects new creations.

## Proposed work

1. Replace only presence probes with the existing `contains_key` after checking removal
   races. Keep the second check and the complete view needed for a deduplicated response.
2. For likely new starts, measure the immutable request view after queue reservation and
   before reacquiring the mutex. Use the result only if creation still wins. Keep an exact
   fallback when the initial prediction changes. Count wasted work on losing races.
3. Keep receipt checks, fingerprint conflicts, payload admission, reverse indexes and
   publication atomic. Inspect whether the winning request can move one view after its
   final use. Defer sharding until remaining contention is measured.

## Acceptance and rollback

Measure mutex wait and hold distributions separately for keyed, keyless, same-key burst
and unrelated starts at 1, 16, 64 and 256 clients. Vary input and initial jobs. Inject
cancellation after queue reservation, same-key different fingerprints, purge races and
budget rejection. Require one winner, identical receipts, zero leaked credits or charges,
no preliminary view clones and shorter hold time for large new starts. Revert speculative
sizing if duplicate-heavy CPU or admission latency regresses.
