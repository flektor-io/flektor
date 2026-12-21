# RFC PERF-11 · Measure and reduce TypeScript worker FIFO overhead

**Proposed · TypeScript client · Worker and port streams**

## Scope and cost hypothesis

[Graph worker](../../sdk/typescript/packages/client/src/graph-worker.ts) creates a
[WorkerFrameQueue](../../sdk/typescript/packages/client/src/worker-frame-queue.ts).
Push shifts a waiting resolver or appends a frame. Next shifts a value or parks a resolver.
Close splices the waiters and resolves them. The queue is
[exported](../../sdk/typescript/packages/client/src/index.ts). The private
[port bridge CommandQueue](../../sdk/typescript/packages/client/src/port-bridge.ts)
also shifts items and waiters, including a close loop. These are conditional costs of
worker traffic. An embedded Rust mapping chain cannot establish their importance.

Draining N queued items calls shift N times. An implementation moving the remaining
elements on each removal would move N(N−1)/2 references. JavaScript engines can optimize
this operation. Treat quadratic copying as a hypothesis requiring runtime measurements.
At depth one a direct handoff already avoids a buffered frame.

## Decision

Measure observed depth, outstanding waiters and time spent in queue operations without
logging frame contents. Prototype a private array with a read cursor. Clear consumed slots
immediately to release payloads, reset on empty and compact after a minimum threshold
when at least half the backing array is dead. Charge compaction to preceding removals
for amortized constant-time dequeue. Track backing capacity after a single large burst.

Share only storage mechanics if the two users have equivalent needs. Preserve their
distinct iteration and shutdown behavior. The port generator drains before entering its
wait loop. Test a producer pushing while the generator is suspended at yield, then closing.
If that exposes a delivery defect, address semantics in a separate change. Preserve the
public queue's current undefined-value behavior pending an explicit contract decision.
Do not change worker credits, buffering policy, deadlines or cancellation.

## Acceptance

Replay identical operation traces against both versions, including multiple pending reads,
out-of-order producer timing, close with queued data, repeated close, return and pushes
after close. Compare frame order, push results and settlement of every promise.
Exercise real bridge traffic and synthetic depths 1, 16, 256 and 4096 on supported runtimes.
Measure CPU per delivered frame, p99 delay, heap after drain and retained payload references.
Keep the existing arrays if production depths stay small or the runtime optimizes shifts
enough to erase the gain. Reject any API declaration or stream-credit change.
