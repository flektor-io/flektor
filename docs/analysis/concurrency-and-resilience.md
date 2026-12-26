# Concurrency and resilience (3)

Baseline `e70a1ece145cf127f998b358b176e6a2ef254a36` · 2026-12-26 · Clean initial tree.

## Summary

The Host cancels background work and reports a join timeout. The remaining uncertainty is whether slow dispatchers actually exit after the caller loses their handles. A separate shutdown path can silently treat a failed join as success.

## Scope and method

Traced dispatch startup, cancellation, locks and shutdown with rg and Get-Content. Compared service loss with [DEPLOY-05](../RFC/RFC-DEPLOY-05-recovery-upgrades.md). No cluster, injected delay or outage reproduced.

## What works well

The recovery loop skips missed ticks, selects cancellation against listing, retries listing failures on later ticks and checks cancellation before each candidate (`hosting/src/embedded_host/batch_recovery_dispatch.rs:36`–70). Transport rejects nonpositive credit increments (`hosting/src/transport_impl/engine_service/conversion.rs:304`–307). This protects input validity, without proving throughput under a slow consumer.

DEPLOY-05 reports takeover before and after an effect, clock skew and dependency restarts. A surviving Host disconnected solely from PostgreSQL can retain Kafka partitions. Follow the existing [runbook](../operations/runbooks.md) for that optional topology. Restarting a durable owner and retrying an external effect still require independent fencing and idempotency.

## Findings

### CON-A01 Deadline expiry can leave dispatcher completion unobserved

P1 · Probable · M · Shutdown behavior risk.

`hosting/src/embedded_host.rs:1133`–1157 stores two JoinHandles and shares cancellation. Lines 737–785 cancel first, take the handles out of their mutexes and time out the combined join. On timeout the owned waits are dropped. A subsequent shutdown cannot rejoin those handles. Batch dispatch selects cancellation during listing but awaits reauthorization directly at batch_recovery_dispatch.rs 73–79 and `hosting/src/embedded_host/visibility.rs:214`–228. A slow authority could outlive the caller. Independent provider deadlines or prompt cancellation could bound that interval. No leaked task observed.

The terminal monitor lock spans join_next. Runtime write acquisition and shutdown or drain span awaits at embedded_host.rs 795–820, outside the earlier timeout. Exclusive lifecycle access may be necessary. Test elapsed time including lock acquisition before changing lock ownership.

Use a delayed test authority, signal shutdown after entry and track task exit, repeated shutdown and new work. If exit is late, retain ownership for supervised cleanup and budget lock acquisition against the same deadline. Avoid aborting an in-flight external effect without recovery evidence.

### CON-A02 A finished sweep task can hide a join failure at shutdown

P2 · Confirmed branch behavior · S · Changes shutdown error reporting.

`hosting/src/storage_postgres_implementation/processed_rows.rs:348`–380 checks task liveness in health, takes the task outside the lock, signals cancellation and aborts and joins on timeout. The outer timeout check accepts an inner JoinError as success. A task panic before shutdown can therefore disappear from this result even though health could have caught it earlier. Ordinary sweep errors have independent retry counters. See [DATA-A01](persistence-and-data-lifecycle.md).

Match both result layers and preserve a typed failure. Test normal stop, already failed task, timeout and repeated shutdown with a test handle.

## Already decided or rejected

DEPLOY-05 explicitly leaves automatic Kafka group departure undecided because brief outages would cause rebalances. The reported takeover fixes are prior work.

## Open questions

What grace period is allowed for supervised cleanup after a drain caller receives a timeout?
