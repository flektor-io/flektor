# RFC PERF-20 · Reduce serialized SQL exchanges during commit

**Implemented · Host PostgreSQL · Durable transitions · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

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

## Implementation record

A commit of an ordinary step sent 11 serialized exchanges, including `BEGIN` and `COMMIT`, and one
more when it published jobs. It now sends eight:

1. The duplicate check before the lock is gone. The transaction locks the execution row first. The
   check after the lock already covered every case, because an event cannot exist without its
   execution.
2. That check and the next sequence are read by one statement. It starts after the lock, so it sees
   the events of the writers it waited for. The sequence still comes from the stored events.
3. The view update and the event insert are one statement. The view travels once, inside the event,
   and the server copies it to `view_json`. Stored documents did not change. A migration sends its
   definition in the same statement.

A repeated commit takes the definition from the locked row instead of a separate query. It now waits
for the execution row when another writer holds it, up to the lock timeout. Before, it could answer
without the lock.

Membership, lock fences, and claims are still checked one by one after the lock, in the same order.
Visibility still runs last.

Reuse of the committed view inside a chain was not adopted. Inline chains are opt-in, and the view in
memory is not the same as the stored one: it keeps fields that are not serialized. Each chained step
still reads its view.

| Field | Record |
| --- | --- |
| Decision | Adopted |
| Correctness | Six PostgreSQL tests passed on the previous code and pass on this one: two concurrent writers of one transition, two of one revision, a repeated transition after later commits, the sequence after compaction, a failure while the event is written, and a missing execution. The existing tests of chains, migrations, fences, claims, and stored documents also pass |
| Performance | See the table |
| Deployment | No migration or format change. Mixed versions can share a database |

Durable B39 workflow, release build, PostgreSQL 11 in Docker on the same Mac, mean of two rounds in
alternating order. The rounds have 10 executions with 40 nodes and 4 in the other columns. The slow
network is a TCP proxy that delays each direction by 1 ms:

| Measure | 40 nodes | 160 nodes | 40 nodes, slow network |
| --- | ---: | ---: | ---: |
| Duration, p50 | 482 → 413 ms (−14 %) | 3,878 → 3,216 ms (−17 %) | 2,550 → 2,197 ms (−14 %) |
| One commit, mean | 7.2 → 5.8 ms (−20 %) | 16.7 → 12.6 ms (−25 %) | 40.0 → 30.9 ms (−23 %) |
| Host CPU | 152 → 143 ms (−6 %) | 1,127 → 961 ms (−15 %) | 286 → 255 ms (−11 %) |
| Allocated memory | 226 → 212 MB (−6 %) | 2,214 → 2,059 MB (−7 %) | 226 → 211 MB (−7 %) |

The new write statement costs the server the same as the two it replaces: 393 and 402 ms per
execution with 160 nodes. Total statement time rose by 5 %, and by 29 % on the slow network. The
increase is in the statement that locks the shared row of `flektor_state_scopes`, whose time includes
the wait for that lock. With 160 nodes it adds up to 3.6 to 4.3 s per execution. The next section
removes it.

Transaction p99, chain length, server CPU, and lock waits were not measured on their own.

### State writes

A write to workflow state sent nine exchanges, and seven of them ran while the transaction held the
row of its scope in `flektor_state_scopes`. All writers of one scope wait for that row. A write now
sends four: `BEGIN`, the lock, one statement, and `COMMIT`. A patch sends one more, to read the value
that it changes.

The statement checks the expected revision, advances the scope and the key, stores the value, and
returns it. It starts after the lock, so it sees the last committed revision. `apply_touched` returns
those entries instead of reading them again. Clearing a key or a namespace is also one statement.

| Field | Record |
| --- | --- |
| Decision | Adopted |
| Correctness | Three PostgreSQL tests passed on the previous code and pass on this one: concurrent writers get consecutive revisions and one guarded write wins, one mutation applies its operations in order and returns what it stored, and a rejected operation undoes the mutation. The shared state conformance also passes |
| Reproduction | `FLEKTOR_TEST_SERVICES=1 cargo test -p flektor-host --all-features --test postgres -- --ignored --nocapture measure_concurrent_writes` |
| Deployment | No migration or format change. Mixed versions can share a database |

Writes to one scope, development build, PostgreSQL 11 in Docker on the same Mac, mean of three rounds
of 640 writes for the previous code and of six for the new one:

| Writers | Writes per second | p50 | p99 |
| ---: | ---: | ---: | ---: |
| 1 | 876 → 1,631 (1.9 times) | 1.1 → 0.6 ms | 1.4 → 0.9 ms |
| 8 | 1,075 → 2,844 (2.6 times) | 5.2 → 2.0 ms | 30.5 → 11.1 ms |
| 32 | 913 → 2,050 (2.2 times) | 22.2 → 7.8 ms | 117.4 → 73.0 ms |

In the durable B39 workflow, the wait for the scope row fell from 4,330 to 16 ms per execution with
160 nodes, and total statement time fell by 56 %. One execution at a time did not finish sooner: p50
went from 404 to 403 ms with 40 nodes and from 3,057 to 3,039 ms with 160. The removed waits
overlapped each other: before the change, total statement time was more than twice the p50. On the
slow network, p50 with 40 nodes went from 2,276 to 2,168 ms (−5 %) in two rounds.
