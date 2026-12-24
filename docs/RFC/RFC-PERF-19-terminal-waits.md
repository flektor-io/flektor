# RFC PERF-19 · Wake durable result waiters without frequent full reads

**Implemented · Embedded Host and PostgreSQL · Collected results · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

## Evidence and cost model

[Host construction](../../hosting/src/embedded_host.rs) installs terminal callbacks for
in-memory execution. The [monitor](../../hosting/src/embedded_host/terminal_monitor.rs)
without a signal uses the 10 ms polling interval. [The read handle](../../hosting/src/host/product/read_handle.rs)
checks status and then loads the terminal result. [Worker status](../../engine/runtime/src/worker/loop.rs)
uses delivery facts, which can trigger a full PostgreSQL read under PERF-18. Count active
monitors, since durable starts without a collected or activated result can avoid this path.

For C waiting monitors, interval d and average lookup time t, the steady rate is roughly
C/(d+t). At C = 1,000, d = 10 ms and t = 2 ms the model gives 83,333 checks/s before
pool and scheduling constraints. A five-second fallback would average about 200 periodic
checks/s plus actual wakeups, at the cost of slower recovery from a missed signal.

## Proposed work

1. Measure the current lookup rate and implement the narrowest equivalent read first.
   Separate idle waiting, initial lookup and terminal retrieval.
2. Prototype a shared listener per bounded connection domain. Register interest before
   the authoritative recheck. Signal after successful terminal commit across processes.
   Use opaque wake identifiers, route by scoped execution and run, and reauthorize reads.
   Never put payloads or credentials in notifications. Bound registrations and fan-out.
3. Treat notifications as hints. On reconnect recheck registered waiters, coalesce
   duplicates and use jittered fallback with a latency budget. Preserve cancellation,
   deadlines, result reservation, audit, shutdown and cleanup. Keep ordinary polling
   available when notifications are unsupported.

## Acceptance and rollback

Exercise 1, 100 and 1,000 waiters, immediate completion, a 30-second wait and a writer
in a second process. Drop, duplicate and reorder signals, disconnect the listener and
roll back a terminal write. Require no lost results, cross-scope delivery or leaked
waiters. Compare queries per idle second, pool utilization, CPU and commit-to-result p99
including degraded operation. Revert to bounded polling if recovery misses deadlines.

## Implementation record

A store that shares executions between processes can now send hints when one ends.
`ExecutionJournalStore::terminal_wakeups` returns them as a stream, and PostgreSQL implements it with
`LISTEN` and `NOTIFY` on the channel `flektor_execution_terminal`.

- **Sender.** The storage sends the hint after the terminal commit, not inside it. Inside the
  transaction, `NOTIFY` holds a database-wide lock until the commit reaches the disk, so executions
  would end one at a time. The payload is a SHA-256 digest of the execution and run ids.
- **Listener.** Each Host opens one connection outside the storage pool when the first caller waits.
  It sends itself a probe through the pool before it reports that hints arrive. A proxy that pools
  by transaction accepts `LISTEN` but never delivers, so waiters there keep polling every 10 ms.
  After a lost connection the listener retries with a delay from 250 ms to 30 s.
- **Waiter.** The monitor registers before it reads the execution and reads it again after every
  hint. While hints arrive it also checks once per second. When the connection is lost or restored,
  every waiter checks at once. Dropping a waiter removes its registration.

Authorization, result reservation, audit, and cleanup did not change: a hint only starts a read.

| Field | Record |
| --- | --- |
| Decision | Adopted |
| Reproduction | `FLEKTOR_TEST_SERVICES=1 cargo test -p flektor-host --all-features --test postgres -- --ignored --nocapture measure_idle`; two Hosts, PostgreSQL 11 in Docker on the same Mac, development build. The baseline is the same build with the stream disabled |
| Correctness | A test drops the listening connection and checks that hints resume, and ignores foreign payloads. Two Hosts share one database and every result arrives. Unit tests cover an early hint, a lost connection, and leaked registrations |
| Performance | One run per cell; see the table |
| Deployment | No migration. A Host that runs an earlier version sends no hint, so during a rolling upgrade a result that it produces can arrive up to one second later instead of 10 ms. Each Host uses one more connection |

| Callers waiting | Transactions per second | Commit to result, p50 | p99 |
| ---: | ---: | ---: | ---: |
| 1 | 137 → 68 | 26 → 19 ms | — |
| 100 | 7,875 → 179 (−98 %) | 32 → 23 ms | 69 → 33 ms |
| 500 | 16,002 → 572 (−96 %) | 54 → 28 ms | 137 → 33 ms |

The delay starts at the transition time, before its commit, so it includes the commit itself. About
68 transactions per second remain with a single waiter and do not come from the monitor; their
source is not identified. A run with 1,000 callers was not completed: unbounded concurrent starts
were rejected with revision conflicts on the quota row of the organization.
