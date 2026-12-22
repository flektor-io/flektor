# RFC PERF-19 · Wake durable result waiters without frequent full reads

**Proposed · Embedded Host and PostgreSQL · Collected results · [Shared measurement and rollout plan](RFC-PERF-second-round.md)**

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
