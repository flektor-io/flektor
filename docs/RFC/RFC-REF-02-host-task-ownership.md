# RFC REF-02 · Make dispatcher ownership explicit through Host shutdown

**Closed without extraction · P1 · M · Embedded Host**

[Refactoring roadmap](README.md#refactoring-roadmap) · Source review `f61b5da`

## Problem and current behavior

The [embedded Host](../../hosting/src/embedded_host.rs) starts schedule and batch recovery
dispatchers with weak Host references and cancellation. Their handles occupy separate mutex
slots. prepare_shutdown cancels background work, takes those handles, then waits concurrently
with the terminal monitors under a timeout. A dropped wait can leave a spawned task running.
[Batch recovery](../../hosting/src/embedded_host/batch_recovery_dispatch.rs) races cancellation
against listing but can be awaiting reauthorization when shutdown starts.

The two joins also turn a poisoned slot lock into an absent handle via lock().ok(). A missing
optional dispatcher and a failed attempt to retrieve its handle have different meanings.
The practical lifetime of late work remains unproven until a controlled test measures it.

## Decision and boundaries

[IMP-09](RFC-IMP-09-shutdown-ownership.md) owns deadline reproduction, the first behavior fix
and the separate sweep JoinError case. Reuse its barriers and measured exit trace. If that work
already gives both dispatchers a single clear owner, close this proposal with the evidence.
Otherwise consolidate the two single-task slots inside Hosting. Preserve the terminal JoinSet,
the resource lifecycle, native process supervisors and the runtime scheduling platform.
[ARCH-03](RFC-ARCH-03-module-cohesion.md) already evaluated larger module splits.

## Implementation sequence

1. **First task** — Diagram startup, quiesce, shutdown, drain, repeated calls and Host drop.
   Include a startup failure after only one dispatcher has started. Identify who can signal,
   who owns each handle and who reports a failed join at every transition.
2. Write characterization tests for absent, running, joining, finished and failed outcomes.
   Specify what a second caller sees while the first is joining. Use a barrier to cancel the
   first wait from the outside. Dropping the future must not silently discard the last owner.
3. Extract the smallest private operation that removes duplicated slot access. Keep one
   cancellation authority. Release synchronous locks before await. Distinguish lock errors
   from an unconfigured task and map errors at the existing Host boundary. If retaining a
   handle across a timeout requires new shared state, justify its lifetime against the trace.
4. Pass one absolute deadline through background joins and runtime lock acquisition.
   Keep parallel joins. Never give each task the original timeout again. Recheck cancellation
   before starting fresh work after slow authorization. For an issued effect, preserve its
   receipt, fencing and recovery path rather than assuming abort reverses the effect.

## Acceptance and evidence

For each dispatcher, exercise normal exit, unavailable dependency, delayed authority, panic,
concurrent drain/shutdown, caller cancellation and a second stop. Use controlled time and
task-exit signals instead of sleeps. Assert one join outcome per started task, no new work after
quiesce, bounded caller return and observable late cleanup. A timeout must remain distinguishable
from success. Verify the monitors and result reservations still close as before.

Run focused flektor-host tests with each dispatcher disabled and both enabled. Attach the
before/after event sequence and elapsed budget from IMP-09. Reject a helper that serializes
independent joins, hides failures or needs a second unsupervised task to watch the first.

## Compatibility and rollback

Keep shutdown and drain signatures stable. Any change in caller-visible timeout classification
belongs to the behavior decision in IMP-09. Roll back the private extraction while keeping its
tests and the proven lifecycle fixes. Do not reverse lease recovery from
[DEPLOY-05](RFC-DEPLOY-05-recovery-upgrades.md).

## Closing record

### Decision

[IMP-09](RFC-IMP-09-shutdown-ownership.md) already gives both dispatchers a single clear owner, so
this proposal closes without the extraction. Each handle lives in its own `DispatcherSlot`, and
both slots share one `install` and one `join`. The slot lock is asynchronous and cannot be
poisoned, so a lock failure no longer reads as an unconfigured task. `background_cancel` stays the
only cancellation authority. The production code is unchanged.

The problem section above describes `f61b5da`. IMP-09 changed that behavior.

### Lifecycle

| Transition | Who signals | Who owns the handles | Who reports a failed join |
| --- | --- | --- | --- |
| Startup, schedule dispatcher and then batch recovery | None | Each slot, `Running` | None |
| `shutdown` or `drain` (quiesce) | The caller, through `shutting_down` and `background_cancel` | The slots | The same call |
| Deadline expires, or the caller drops the future | Already signaled | The slot, still `Running` | A later call |
| Task exits | None | Slot becomes `Idle`, or `Failed` after a panic | Every call reports `Failed` |
| Concurrent or repeated call | Cancels again, with no effect | One caller joins a slot at a time | Each caller that observes the slot |
| Host drop | `Drop` cancels `background_cancel` | Handles are dropped and tasks exit on their own | None |

A startup failure after only the schedule dispatcher started returns an error from the constructor.
The Host is then dropped, which cancels that task. A new Host has free slots, and both spawns need
the same Tokio runtime, so this path has no test.

With a 50 ms deadline and a gated authority, IMP-09 changed this sequence:

| Step | Before IMP-09 | Current |
| --- | --- | --- |
| First `shutdown` | Times out | Times out |
| Second `shutdown` | Succeeds while the task still runs | Times out, and the task stays owned |
| Authority released | The dispatcher continues | The task exits with no batch load or claim |
| Next `shutdown` | Not applicable | Succeeds |

### Evidence

- Base commit: `3f259e4`. Environment: Linux x86_64, Rust 1.100.1, in-memory runtime, fake stores,
  and paused Tokio time.
- Command: `cargo test -p flektor-host --features protocol --lib shutdown_tests`. 18 tests passed,
  9 of them added with this record, in six consecutive runs.
- Each dispatcher runs alone, with the other one not configured, through normal exit, an
  unavailable store, panic, a repeated stop, and Host drop.
- Both run together through delayed authority or a delayed store, one shared deadline, a caller
  that gives up, a second caller while the first joins, and concurrent `drain` and `shutdown`.
- With both blocked, the caller returns in less than twice the deadline, and no new schedule start
  or batch claim follows.
- Terminal monitor failure and lock contention keep the tests that IMP-09 added.

### Remaining gaps

- `drain` waits for the runtime before it reports the background join. After an expired join, the
  runtime drain has no time left and its error is returned instead of the background timeout. The
  test observes this on an unstarted runtime only. The classification belongs to IMP-09.
- A dispatcher blocked in a store or authority call exits only when that call returns. A later stop
  observes it. Nothing aborts it.
- No durable store or cluster was exercised.

### Rollback

Nothing to roll back. The added tests characterize the behavior that IMP-09 introduced.
