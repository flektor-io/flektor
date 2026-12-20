import type { JsonValue } from '@flektor-io/types';
import { FlektorError, type FlektorErrorOrigin } from '@flektor-io/core';

export type CallOptions = {
  metadata?: HeadersInit;
  deadline?: Date;
  signal?: AbortSignal;
  timeoutMs?: number;
};

export type DeliveryState = 'not_sent' | 'outcome_unknown';

export type RpcTransport = {
  unary<TRequest extends JsonValue, TResponse extends JsonValue>(
    path: string,
    request: TRequest,
    options?: CallOptions,
  ): Promise<TResponse>;
  stream<TResponse extends JsonValue>(
    path: string,
    request: JsonValue | AsyncIterable<JsonValue>,
    options?: CallOptions,
  ): AsyncIterable<TResponse>;
};

export class RpcClientError extends FlektorError {
  readonly metadata: Headers;

  constructor(
    code: string,
    message: string,
    details?: unknown,
    metadata?: HeadersInit,
    deliveryState?: DeliveryState,
    context: {
      scope?: string;
      contractVersion?: string;
      phase?: string;
      node?: string;
      correlationId?: string;
      origin?: FlektorErrorOrigin;
      transportStatus?: number;
      cause?: unknown;
    } = {},
  ) {
    super(code, message, details, {
      ...context,
      scope: context.scope ?? 'sdk',
      ...(deliveryState !== undefined ? { deliveryState } : {}),
      ...(context.cause !== undefined ? { cause: context.cause } : {}),
    });
    this.name = 'RpcClientError';
    const safeMetadata = new Headers();
    for (const [key, value] of new Headers(metadata)) {
      if (
        ['content-type', 'grpc-status', 'x-request-id', 'traceparent'].includes(
          key.toLowerCase(),
        )
      )
        safeMetadata.set(key, value);
    }
    this.metadata = safeMetadata;
  }
}

export class MemoryTransport implements RpcTransport {
  readonly calls: Array<{
    path: string;
    request: JsonValue | AsyncIterable<JsonValue>;
  }> = [];
  private readonly unaryHandlers = new Map<
    string,
    (request: JsonValue) => JsonValue | Promise<JsonValue>
  >();
  private readonly streamHandlers = new Map<
    string,
    (
      request: JsonValue | AsyncIterable<JsonValue>,
    ) => AsyncIterable<JsonValue> | Promise<AsyncIterable<JsonValue>>
  >();

  handle(
    path: string,
    handler: (request: JsonValue) => JsonValue | Promise<JsonValue>,
  ): this {
    this.unaryHandlers.set(path, handler);
    return this;
  }

  handleStream(
    path: string,
    handler: (
      request: JsonValue | AsyncIterable<JsonValue>,
    ) => AsyncIterable<JsonValue> | Promise<AsyncIterable<JsonValue>>,
  ): this {
    this.streamHandlers.set(path, handler);
    return this;
  }

  async unary<TRequest extends JsonValue, TResponse extends JsonValue>(
    path: string,
    request: TRequest,
  ): Promise<TResponse> {
    this.calls.push({ path, request });
    const handler = this.unaryHandlers.get(path);
    if (!handler)
      throw new RpcClientError('UNIMPLEMENTED', `No handler for ${path}`);
    return (await handler(request)) as TResponse;
  }

  stream<TResponse extends JsonValue>(
    path: string,
    request: JsonValue | AsyncIterable<JsonValue>,
  ): AsyncIterable<TResponse> {
    this.calls.push({ path, request });
    const handler = this.streamHandlers.get(path);
    if (!handler)
      throw new RpcClientError('UNIMPLEMENTED', `No handler for ${path}`);
    return this.readStream<TResponse>(handler(request));
  }

  private async *readStream<TResponse extends JsonValue>(
    result: AsyncIterable<JsonValue> | Promise<AsyncIterable<JsonValue>>,
  ): AsyncIterable<TResponse> {
    for await (const value of await result) yield value as TResponse;
  }
}
