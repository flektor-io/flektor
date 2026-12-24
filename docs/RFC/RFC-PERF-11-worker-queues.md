# RFC PERF-11 · Measure and reduce TypeScript worker FIFO overhead

**Measured; no implementation adopted · TypeScript client · Worker and port streams**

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

## Measurement record

`sdk/typescript/scripts/bench-worker-queues.ts` compares the current queue with a cursor
prototype at synthetic depths 1, 16, 256 and 4,096. It replays buffered-frame and pending-reader
traces, checks FIFO results, close and return behavior, rejected pushes, and the existing
`undefined` behavior. Each cell has eight warm-ups and 51 alternating samples; each frame carries
1 KiB. The report includes median batch time, p99 batch time, p99 frame delay and heap after drain.

On Node 24.24.0, the cursor prototype's median batch time was slower at every measured depth.
For buffered frames, shift/cursor medians were 0.0038/0.0078 ms at depth 1, 0.0091/0.0150 ms at
16, 0.0520/0.0628 ms at 256, and 0.8612/1.0051 ms at 4,096. For pending readers, they were
0.0101/0.0144 ms, 0.0225/0.0285 ms, 0.1799/0.1899 ms, and 2.7021/2.8245 ms. Forced-GC heap
after drain stayed within 0.2 KiB between implementations for each cell.

On Bun 1.5.0, buffered medians were 0.0006/0.0006 ms at depth 1, 0.0033/0.0038 ms at 16,
0.0359/0.0264 ms at 256, and 0.3616/0.2461 ms at 4,096. Pending-reader medians were
0.0008/0.0010 ms, 0.0053/0.0058 ms, 0.0721/0.0596 ms, and 1.3366/1.1972 ms. Bun did not expose
forced GC in this run, so its heap samples are not comparable evidence. The p99 results were
noisy and did not show a consistent cross-runtime improvement.

The synthetic results do not justify replacing the current arrays: Node regressed at every depth,
and Bun's gains appear only at depths 256 and above. The normal `GraphNodeWorker` serializes frame
sends through `sendTail`, but neither the worker nor the port bridge has a production depth
histogram or a real-bridge benchmark that measures queue depth, retained references and p99 delay.
That production evidence remains blocked; keep the current implementation until it is available.
