import type {
  DurationMs,
  JsonObject,
  JsonValue,
  MaybePromise,
  PortCallContext,
  TimestampMs,
} from './common.js';
import type { FlektorPortError } from './errors.js';

export type Job = {
  readonly id: string;
  readonly queue: string;
  readonly payload: JsonValue;
  readonly scheduledAt?: TimestampMs;
  readonly metadata?: JsonObject;
};

export type QueueControlAction =
  | { readonly kind: 'dequeue' }
  | { readonly kind: 'reschedule'; readonly runAt: TimestampMs };

export type QueueControlRequest = {
  readonly itemId: string;
  readonly expectedRevision: number;
  readonly reason: string;
  readonly actor: string;
  readonly idempotencyKey: string;
  readonly action: QueueControlAction;
};

export type QueueControlReceipt = {
  readonly itemId: string;
  readonly revision: number;
  readonly duplicate: boolean;
};

export type JobControlContext = PortCallContext & {
  readonly deliveryId: string;
  readonly leaseToken?: string;
  readonly fencingToken?: string;
};

export interface JobControl {
  ack(context: JobControlContext): MaybePromise<void>;
  retry(
    context: JobControlContext,
    error: FlektorPortError | Error,
    delayMs: DurationMs,
  ): MaybePromise<void>;
}

export type JobDelivery = {
  readonly deliveryId: string;
  readonly job: Job;
  readonly control: JobControl;
};

export interface JobQueue {
  enqueue(context: PortCallContext, job: Job): MaybePromise<void>;
  enqueueAfter(
    context: PortCallContext,
    job: Job,
    delayMs: DurationMs,
  ): MaybePromise<void>;
  control?(
    context: PortCallContext,
    request: QueueControlRequest,
  ): MaybePromise<QueueControlReceipt>;
}

export interface JobConsumer {
  receiveBatch(
    context: PortCallContext,
    limit: number,
  ): MaybePromise<readonly JobDelivery[]>;
}
