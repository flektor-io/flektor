import type { JsonObject, JsonValue } from './json.js';
import type { TriggerValueExpression } from './trigger-value.js';

export type CancelOn = {
  event: string;
  match?: JsonObject | null;
  timeoutMs: number;
};

export type CancelPrevious = {
  scope?: string | null;
  graceMs?: number;
};

export type ConcurrencyScope = 'workflow' | 'trigger' | 'execution';

export type ConcurrencyControl = {
  key: JsonValue;
  limit: number;
  scope?: ConcurrencyScope;
};

export type ThrottleControl = {
  limit: number;
  periodMs: number;
  burst?: number;
  key: JsonValue;
};

export type RateLimitControl = {
  limit: number;
  periodMs: number;
  key: JsonValue;
};

export type DebounceControl = {
  periodMs: number;
  timeoutMs: number;
};

export type SingletonControl = {
  key: JsonValue;
  mode: 'skip' | 'cancel';
  reason?: string | null;
};

export type FlowControl = {
  concurrency?: ConcurrencyControl;
  throttle?: ThrottleControl;
  rateLimit?: RateLimitControl;
  debounce?: DebounceControl;
  singleton?: SingletonControl;
};

export type BreakpointMode = 'failure' | 'exhausted';

export type Breakpoint = {
  on?: BreakpointMode | null;
};

export type BatchControl = {
  maxSize: number;
  timeoutMs: number;
  key?: TriggerValueExpression | null;
  if?: JsonObject | null;
};

export type InvocationTriggerSource =
  | {
      source: 'event';
      name: string;
      predicate?: JsonObject | null;
    }
  | { source: 'schedule'; scheduleId: string }
  | { source: 'workflow_completed'; workflow: string };

export type InvocationTrigger = {
  id: string;
  source: InvocationTriggerSource;
  target: JsonObject;
  key?: TriggerValueExpression | null;
  input: TriggerValueExpression;
  idempotency: TriggerValueExpression;
  cancelOn?: CancelOn | null;
  cancelPrevious?: CancelPrevious | null;
  flowControl?: FlowControl | null;
  batch?: BatchControl | null;
};
