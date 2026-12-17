import type {
  Clock,
  ExecutionStore,
  ExecutionView,
  JobQueue,
  JsonObject,
  PortCallContext,
} from '@flektor-io/contracts';
import { isJsonObject } from '@flektor-io/types';
import type {
  BufferedEvent,
  RegisteredWait,
  RustEventIngressRequest,
  RustEventWaitRequest,
  StoredWake,
} from './event-port-helpers.js';
import {
  CANCEL_ON_MARKER,
  deliveryIdFor,
  eventKey,
  matchingWakes,
  rustView,
  viewScope,
  waitKey,
  wakeJob,
} from './event-port-helpers.js';

export class LocalEventPort {
  private readonly events = new Map<string, BufferedEvent>();
  private readonly wakes = new Map<string, StoredWake>();
  private readonly waits = new Map<string, RegisteredWait>();
  private operationTail: Promise<void> = Promise.resolve();
  private waitCounter = 0;

  constructor(
    private readonly store: Pick<ExecutionStore, 'listExecutions'>,
    private readonly queue: JobQueue | undefined,
    private readonly clock: Clock = { now: () => Date.now() },
  ) {}

  async wait(): Promise<JsonObject> {
    throw new Error('durable event ingress uses registerWait');
  }

  async registerWait(
    context: PortCallContext,
    _resource: unknown,
    value: unknown,
  ): Promise<string> {
    return this.serialized(async () => {
      const request = value as RustEventWaitRequest;
      const waitId = `event-wait-${++this.waitCounter}`;
      this.waits.set(waitKey(request.executionId, request.invocationId), {
        ...request,
        waitId,
      });
      const now = this.clock.now();
      this.expire(now);
      const views = await this.listViews(context);
      const view = views.find(
        (candidate) => candidate.execution.executionId === request.executionId,
      );
      if (!view) return waitId;
      const buffered = [...this.events.values()].filter(
        (event) =>
          event.buffered &&
          event.expiresAt > now &&
          event.request.scope.namespace === viewScope(view).namespace &&
          event.request.scope.environment === viewScope(view).environment &&
          event.request.event.eventType === request.eventName &&
          (isCancelOnNode(request.node) ||
            event.request.event.correlationKey === request.correlationKey),
      );
      for (const event of buffered) {
        const deliveryId = deliveryIdFor(
          event.request,
          request.executionId,
          request.invocationId,
          waitId,
        );
        this.wakes.set(deliveryId, {
          job: wakeJob(
            event.request,
            view,
            request.node,
            request.invocationId,
            deliveryId,
            now,
            isCancelOnNode(request.node),
          ),
          state: 'pending',
        });
        const stored = this.events.get(eventKey(event.request));
        if (stored) stored.buffered = false;
      }
      await this.enqueuePending(context, now);
      return waitId;
    });
  }

  async cancelWait(
    _context: PortCallContext,
    _resource: unknown,
    waitId: unknown,
  ): Promise<void> {
    return this.serialized(async () => {
      for (const [key, wait] of this.waits) {
        if (wait.waitId === String(waitId)) this.waits.delete(key);
      }
    });
  }

  async publish(context: PortCallContext, value: unknown): Promise<JsonObject> {
    return this.serialized(async () => {
      const request = value as RustEventIngressRequest;
      const now = this.clock.now();
      this.expire(now);
      const key = eventKey(request);
      if (this.events.has(key))
        return {
          eventId: request.event.eventId,
          deliveredWaits: 0,
          duplicate: true,
        };
      const views = await this.listViews(context);
      const matched = views
        .flatMap((view) => matchingWakes(view, request, now, this.waits))
        .map((candidate) => ({ ...candidate, request }));
      this.events.set(key, {
        request,
        expiresAt: now + 30_000,
        buffered: matched.length === 0,
      });
      for (const candidate of matched) {
        const deliveryId = deliveryIdFor(
          request,
          candidate.view.execution.executionId,
          candidate.invocationId,
          candidate.waitId,
        );
        this.wakes.set(deliveryId, {
          job: wakeJob(
            request,
            candidate.view,
            candidate.node,
            candidate.invocationId,
            deliveryId,
            now,
            isCancelOnNode(candidate.node),
          ),
          state: 'pending',
        });
      }
      const deliveredWaits = await this.enqueuePending(context, now);
      return {
        eventId: request.event.eventId,
        deliveredWaits,
        duplicate: false,
      };
    });
  }

  async recover(context: PortCallContext): Promise<number> {
    return this.serialized(async () => {
      const now = this.clock.now();
      this.expire(now);
      return this.enqueuePending(context, now);
    });
  }

  private async listViews(
    context: PortCallContext,
  ): Promise<readonly ExecutionView[]> {
    return (
      (await this.store.listExecutions?.(
        context,
        undefined,
        [],
        Number.MAX_SAFE_INTEGER,
      )) ?? []
    );
  }

  private async enqueuePending(
    context: PortCallContext,
    now: number,
  ): Promise<number> {
    if (!this.queue)
      throw new Error('durable event ingress requires a job queue');
    let delivered = 0;
    for (const wake of this.wakes.values()) {
      if (
        wake.state === 'delivered' ||
        (wake.state === 'leased' && (wake.leasedUntil ?? 0) > now)
      )
        continue;
      wake.state = 'leased';
      wake.leasedUntil = now + 30_000;
      await this.queue.enqueue(context, wake.job);
      wake.state = 'delivered';
      delivered += 1;
    }
    return delivered;
  }

  private expire(now: number): void {
    for (const event of this.events.values()) {
      if (event.buffered && event.expiresAt <= now) event.buffered = false;
    }
  }

  private serialized<T>(operation: () => Promise<T>): Promise<T> {
    const previous = this.operationTail;
    let release!: () => void;
    this.operationTail = new Promise<void>((resolve) => {
      release = resolve;
    });
    return previous.then(operation).finally(release);
  }
}

function isCancelOnNode(node: JsonObject): boolean {
  const input = node.input;
  return (
    input !== undefined &&
    input !== null &&
    isJsonObject(input) &&
    input[CANCEL_ON_MARKER] === true
  );
}
