import type {
  DurationMs,
  JsonObject,
  MaybePromise,
  PortCallContext,
} from './common.js';

export type EventWaitRequest = {
  readonly executionId: string;
  readonly invocationId: string;
  readonly nodeId: string;
  readonly eventName: string;
  readonly correlationKey: string;
  readonly timeoutMs: DurationMs;
  readonly payload: JsonObject;
};

export interface EventPort {
  wait(
    context: PortCallContext,
    resource: string | undefined,
    name: string,
    correlationId: string,
    timeoutMs: DurationMs,
  ): MaybePromise<JsonObject>;
  registerWait(
    context: PortCallContext,
    resource: string | undefined,
    request: EventWaitRequest,
  ): MaybePromise<string>;
  cancelWait(
    context: PortCallContext,
    resource: string | undefined,
    waitId: string,
  ): MaybePromise<void>;
}
