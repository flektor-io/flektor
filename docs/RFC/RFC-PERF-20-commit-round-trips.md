# RFC PERF-20 · Reduce serialized SQL exchanges during commit

**Proposed · Host PostgreSQL · Durable transitions · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

## Evidence and cost model

[commit_delta_on](../../hosting/src/storage_postgres_implementation/execution.rs) checks
duplicates before and after a locked load, optionally verifies membership, fences and
claims, updates the view, reads the next event sequence, inserts the event, appends effects
and invokes visibility handling. `commit_delta_chain` shares one transaction but invokes
the per-step routine repeatedly. [Outbox publication](../../hosting/src/storage_postgres_implementation/job_outbox.rs)
also queries scope for nonempty jobs.

With n transitions, q serialized exchanges and RTT r, the network component is approximately
nqr. At n = 100 and r = 1 ms, reducing q from 12 to 5 would save 700 ms of serialized
waiting. These are illustrative exchange counts. Measure driver traffic and server
execution separately. A SQL statement need not correspond to exactly one network exchange.

## Proposed work

1. Trace statement families and transaction boundaries for ordinary, claimed, fenced,
   duplicate, inline and migration paths. Record pool wait separately. Establish a
   baseline before PERF-21 and repeat afterward to avoid double counting.
2. Return authoritative scope from the locked row or update and pass it to outbox code.
   Evaluate folding sequence lookup into insertion while preserving sequence behavior
   after compaction. Avoid inferring sequence from revision without proof.
3. Prototype reuse of the just-committed view inside a validated same-run chain only
   where intervening writes cannot change it. Preserve per-step history and effects.
   Keep both duplicate checks until a race-equivalence test demonstrates a replacement.
   Maintain lock order, epoch, fence and claim expiry checks at their required points.

## Acceptance and rollback

Compare two competing writers, duplicate transition IDs, expired claims, migrations,
failure after each statement and chain rollback. Require identical receipts, sequence,
effects and retry classification. At fixed work vary database RTT and chain length.
Report exchanges per committed step, transaction duration, lock waits, server CPU and
p99. Revert individual fusions that lengthen contention or obscure conflict handling.
