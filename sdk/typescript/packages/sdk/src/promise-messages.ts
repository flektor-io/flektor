import { promiseContentDigest } from '@flektor-io/client';
import type {
  CallOptions,
  FlektorControlClient,
  GetPromiseRequest,
  PromiseStatus as WirePromiseStatus,
  PromiseError as WirePromiseError,
  PromiseReference,
  Scope,
  SettlePromiseRequest,
} from '@flektor-io/client';
import { FlektorError } from '@flektor-io/core';
import type { JsonValue } from '@flektor-io/types';

import type { MessageOptions, QueryOptions } from './messages.js';
import { MessageCodec } from './message-codec.js';

export type PromiseStatus = WirePromiseStatus;
export type PromiseError = WirePromiseError;
export type PromiseRef = PromiseReference;
export type PromiseOptions = MessageOptions;
export type PromiseReceipt = {
  readonly promise: PromiseRef;
  readonly idempotencyKey: string;
  readonly duplicate: boolean;
  readonly state: PromiseStatus;
  readonly waiterCount: number;
};
export type PromiseView<T extends JsonValue = JsonValue> = {
  readonly promise: PromiseRef;
  readonly state: PromiseStatus;
  readonly createdAt: string;
  readonly expiresAt?: string;
  readonly value?: T;
  readonly error?: PromiseError;
};

export class PromiseMessageOperations {
  constructor(
    private readonly client: FlektorControlClient,
    private readonly scope: Scope,
    private readonly defaultTimeoutMs: number | undefined,
  ) {}

  async settlePromise(
    token: string,
    outcome: { readonly value: JsonValue } | { readonly error: PromiseError },
    options: MessageOptions = {},
  ): Promise<PromiseReceipt> {
    const idempotencyKey =
      options.idempotencyKey?.trim() || uniqueId('promise');
    const resolving = 'value' in outcome;
    const digestOutcome = resolving
      ? { value: outcome.value }
      : { error: outcome.error };
    const request: SettlePromiseRequest = {
      scope: this.scope,
      token,
      idempotencyKey,
      ...(resolving
        ? { valueJson: MessageCodec.encode(outcome.value) }
        : { error: outcome.error }),
      contentDigest: promiseContentDigest(
        resolving ? 'resolve' : 'reject',
        digestOutcome,
      ),
      ...(options.deadlineMs === undefined
        ? {}
        : { deadlineMs: options.deadlineMs }),
    };
    const response = await this.client.settlePromise(
      request,
      this.callOptions(options),
    );
    if (!response.promise)
      throw new FlektorError(
        'ENGINE_INVALID_RESPONSE',
        'Engine response omitted promise reference',
      );
    return {
      promise: response.promise,
      idempotencyKey,
      duplicate: response.duplicate === true,
      state: MessageCodec.promiseStatus(response.state),
      waiterCount: Number(response.waiterCount ?? 0),
    };
  }

  async getPromise<T extends JsonValue = JsonValue>(
    promise: PromiseRef,
    options: QueryOptions = {},
  ): Promise<PromiseView<T>> {
    const request: GetPromiseRequest = {
      scope: this.scope,
      execution: promise.execution,
      name: promise.name,
      ...(options.deadlineMs === undefined
        ? {}
        : { deadlineMs: options.deadlineMs }),
    };
    const response = await this.client.getPromise(
      request,
      this.callOptions(options),
    );
    const value = response.valueJson
      ? MessageCodec.decode<T>(response.valueJson)
      : undefined;
    return {
      promise: response.promise ?? promise,
      state: MessageCodec.promiseStatus(response.state),
      createdAt: response.createdAt,
      ...(response.expiresAt ? { expiresAt: response.expiresAt } : {}),
      ...(value === undefined ? {} : { value }),
      ...(response.error ? { error: response.error } : {}),
    };
  }

  private callOptions(options: MessageOptions | QueryOptions): CallOptions {
    const timeoutMs =
      options.deadlineMs && options.deadlineMs > 0
        ? options.deadlineMs
        : this.defaultTimeoutMs;
    return {
      ...(timeoutMs === undefined ? {} : { timeoutMs }),
      ...(options.signal === undefined ? {} : { signal: options.signal }),
    };
  }
}

function uniqueId(prefix: string): string {
  const random = globalThis.crypto?.randomUUID?.();
  return `${prefix}-${random ?? `${Date.now().toString(36)}-${Math.random().toString(36).slice(2)}`}`;
}
