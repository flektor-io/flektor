import type {
  CallOptions,
  ControlExecutionRef,
  FlektorControlClient,
  GetUpdateResultRequest,
  QueryExecutionRequest,
  Scope,
  SendSignalRequest,
  SubmitUpdateRequest,
  UpdateResultResponse,
} from '@flektor-io/client';
import type { JsonValue } from '@flektor-io/types';
import { MessageCodec } from './message-codec.js';
import {
  PromiseMessageOperations,
  type PromiseError,
  type PromiseReceipt,
  type PromiseRef,
  type PromiseView,
} from './promise-messages.js';

export type MessageOptions = {
  readonly idempotencyKey?: string;
  readonly deadlineMs?: number;
  readonly signal?: AbortSignal;
};

export type QueryOptions = Omit<MessageOptions, 'idempotencyKey'>;

export type SignalReceipt = {
  readonly idempotencyKey: string;
  readonly signalId: string;
  readonly accepted: boolean;
  readonly duplicate: boolean;
  readonly sequence: bigint;
  readonly acceptedAt: string;
  readonly revision: bigint;
};

export type QueryConsistency = 'unspecified' | 'snapshot_committed';

export type QueryResult<T extends JsonValue = JsonValue> = {
  readonly payload: T;
  readonly observedRevision: bigint;
  readonly consistency: QueryConsistency;
};

export type UpdateState =
  | 'unspecified'
  | 'accepted'
  | 'completed'
  | 'failed'
  | 'rejected';

export type UpdateReceipt = {
  readonly idempotencyKey: string;
  readonly updateId: string;
  readonly state: UpdateState;
  readonly duplicate: boolean;
  readonly acceptedAt: string;
  readonly revision: bigint;
};

export type UpdateResult<T extends JsonValue = JsonValue> = {
  readonly updateId: string;
  readonly state: UpdateState;
  readonly output?: T;
  readonly error?: string;
};

export class MessageOperations {
  private readonly promises: PromiseMessageOperations;

  constructor(
    private readonly client: FlektorControlClient,
    private readonly scope: Scope,
    private readonly defaultTimeoutMs: number | undefined,
    private readonly execution?: ControlExecutionRef,
  ) {
    this.promises = new PromiseMessageOperations(
      client,
      scope,
      defaultTimeoutMs,
    );
  }

  async signal<T extends JsonValue>(
    execution: ControlExecutionRef,
    name: string,
    payload: T,
    options: MessageOptions = {},
  ): Promise<SignalReceipt> {
    const idempotencyKey = options.idempotencyKey?.trim() || uniqueId('signal');
    const request: SendSignalRequest = {
      scope: this.scope,
      execution,
      idempotencyKey,
      name,
      payload: MessageCodec.encode(payload),
      contentType: 'application/json',
      ...(options.deadlineMs === undefined
        ? {}
        : { deadlineMs: options.deadlineMs }),
    };
    const response = await this.client.sendSignal(
      request,
      this.callOptions(options),
    );
    return {
      ...response,
      idempotencyKey,
      sequence: BigInt(response.sequence),
      revision: BigInt(response.revision),
    };
  }

  async query<T extends JsonValue, R extends JsonValue>(
    execution: ControlExecutionRef,
    name: string,
    payload: T,
    options: QueryOptions = {},
  ): Promise<QueryResult<R>> {
    const request = {
      scope: this.scope,
      execution,
      operation: name,
      payload: MessageCodec.encode(payload),
      contentType: 'application/json',
      ...(options.deadlineMs === undefined
        ? {}
        : { deadlineMs: options.deadlineMs }),
    } satisfies QueryExecutionRequest;
    const response = await this.client.queryExecution(
      request,
      this.callOptions(options),
    );
    return {
      payload: MessageCodec.decode<R>(response.payload ?? ''),
      observedRevision: BigInt(response.observedRevision),
      consistency: MessageCodec.queryConsistency(response.consistency),
    };
  }

  async update<T extends JsonValue>(
    execution: ControlExecutionRef,
    name: string,
    payload: T,
    options: MessageOptions = {},
  ): Promise<UpdateReceipt> {
    const idempotencyKey = options.idempotencyKey?.trim() || uniqueId('update');
    const request: SubmitUpdateRequest = {
      scope: this.scope,
      execution,
      idempotencyKey,
      operation: name,
      payload: MessageCodec.encode(payload),
      contentType: 'application/json',
      ...(options.deadlineMs === undefined
        ? {}
        : { deadlineMs: options.deadlineMs }),
    };
    const response = await this.client.submitUpdate(
      request,
      this.callOptions(options),
    );
    return {
      ...response,
      idempotencyKey,
      state: MessageCodec.updateState(response.state),
      revision: BigInt(response.revision),
    };
  }

  async updateResult<R extends JsonValue>(
    execution: ControlExecutionRef,
    updateId: string,
    options: QueryOptions = {},
  ): Promise<UpdateResult<R>> {
    const request: GetUpdateResultRequest = {
      scope: this.scope,
      execution,
      updateId,
      ...(options.deadlineMs === undefined
        ? {}
        : { deadlineMs: options.deadlineMs }),
    };
    const response: UpdateResultResponse = await this.client.getUpdateResult(
      request,
      this.callOptions(options),
    );
    const encodedPayload = response.payload ?? '';
    const output =
      encodedPayload.length === 0
        ? undefined
        : MessageCodec.decode<R>(encodedPayload);
    const error = response.error ? response.error : undefined;
    return {
      updateId: response.updateId,
      state: MessageCodec.updateState(response.state),
      ...(output === undefined ? {} : { output }),
      ...(error === undefined ? {} : { error }),
    };
  }

  async settlePromise(
    token: string,
    outcome: { readonly value: JsonValue } | { readonly error: PromiseError },
    options: MessageOptions = {},
  ): Promise<PromiseReceipt> {
    return this.promises.settlePromise(token, outcome, options);
  }

  async getPromise<T extends JsonValue = JsonValue>(
    promise: PromiseRef,
    options: QueryOptions = {},
  ): Promise<PromiseView<T>> {
    return this.promises.getPromise<T>(promise, options);
  }

  signalForHandle<T extends JsonValue>(
    name: string,
    payload: T,
    options?: MessageOptions,
  ): Promise<SignalReceipt> {
    return this.signal(this.requiredExecution(), name, payload, options);
  }

  queryForHandle<T extends JsonValue, R extends JsonValue>(
    name: string,
    payload: T,
    options?: QueryOptions,
  ): Promise<QueryResult<R>> {
    return this.query(this.requiredExecution(), name, payload, options);
  }

  updateForHandle<T extends JsonValue>(
    name: string,
    payload: T,
    options?: MessageOptions,
  ): Promise<UpdateReceipt> {
    return this.update(this.requiredExecution(), name, payload, options);
  }

  private requiredExecution(): ControlExecutionRef {
    if (!this.execution) throw new Error('Execution handle is required');
    return this.execution;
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
