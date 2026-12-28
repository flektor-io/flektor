import type { JsonObject } from '@flektor-io/types';

export type {
  JsonArray,
  JsonObject,
  JsonPrimitive,
  JsonValue,
} from '@flektor-io/types';

export type MaybePromise<T> = T | PromiseLike<T>;

export type DurationMs = number;

export type TimestampMs = number;

export type PortCallContext = {
  readonly requestId: string;
  readonly correlationId?: string;
  readonly idempotencyKey?: string;
  readonly attempt: number;
  readonly now?: TimestampMs;
  readonly deadlineAt?: TimestampMs;
  readonly signal: AbortSignal;
  readonly traceContext?: TraceContext;
  readonly principal?: PrincipalContext;
  readonly baggage?: Readonly<Record<string, string>>;
  readonly metadata?: JsonObject;
};

export type TraceContext = {
  readonly traceId?: string;
  readonly spanId?: string;
  readonly traceparent?: string;
  readonly tracestate?: string;
};

export type PrincipalContext = {
  readonly subject?: string;
  readonly kind?: string;
  readonly onBehalfOf?: string;
};

export type LifecycleContext = {
  readonly signal: AbortSignal;
  readonly deadlineAt?: TimestampMs;
};

export type HealthContext = LifecycleContext;
