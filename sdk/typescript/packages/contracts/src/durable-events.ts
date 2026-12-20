import type { JsonObject, TimestampMs } from './common.js';

export type EventEnvelope = {
  readonly eventType: string;
  readonly payload: JsonObject;
  readonly eventId?: string;
  readonly correlationKey?: string;
  readonly occurredAt?: TimestampMs;
};

export type StateMutationSummary = {
  readonly scope: string;
  readonly operations: readonly JsonObject[];
};

export type ExecutionEvent = {
  readonly sequence: number;
  readonly event: EventEnvelope;
};

export type ExecutionEventPage = {
  readonly events: readonly ExecutionEvent[];
  readonly nextSequence?: number;
};
