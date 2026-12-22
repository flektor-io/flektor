import {
  type DescMessage,
  type DescMethod,
  type DescMethodStreaming,
  type DescMethodUnary,
  type MessageInitShape,
  toJson,
} from '@bufbuild/protobuf';
import type { Transport } from '@connectrpc/connect';
import type { JsonValue } from '@flektor-io/types';
import type { AuthProvider } from './auth.js';
import { inputMessage, isIterable, methods } from './connect-codec.js';
import {
  connectError,
  isUnauthorized,
  notSentError,
} from './connect-errors.js';
import { RetryingRpcTransport, type RetryPolicyOptions } from './retry.js';
import {
  createNodeTransport,
  DEFAULT_RESPONSE_MAX_BYTES,
  MAX_STREAM_MESSAGE_BYTES,
  ResponseLimits,
  type NodeConnectTransportOptions,
} from './response-limits.js';
import {
  type CallOptions,
  RpcClientError,
  type RpcInput,
  type RpcTransport,
} from './transport.js';

export { ResponseLimits } from './response-limits.js';
export type { NodeConnectTransportOptions } from './response-limits.js';

export type ConnectRpcTransportOptions = {
  readonly retry?: RetryPolicyOptions;
  readonly authProvider?: AuthProvider;
};

function methodFor(path: string): DescMethod {
  const method = methods.get(path);
  if (!method)
    throw new RpcClientError(
      'UNIMPLEMENTED',
      `Unknown RPC path: ${path}`,
      undefined,
      undefined,
      'not_sent',
    );
  return method;
}

function timeout(options?: CallOptions): number | undefined {
  if (options?.timeoutMs !== undefined) return options.timeoutMs;
  if (!options?.deadline) return undefined;
  return Math.max(1, options.deadline.getTime() - Date.now());
}

export class ConnectRpcTransport implements RpcTransport {
  private readonly transport: Transport;
  private readonly responseMaxBytes: number;
  private readonly authorizationToken: string | undefined;
  private readonly authProvider: AuthProvider | undefined;
  private readonly retryTransport: RetryingRpcTransport | undefined;

  constructor(
    options: NodeConnectTransportOptions | Transport,
    extras: ConnectRpcTransportOptions = {},
  ) {
    this.responseMaxBytes =
      'unary' in options
        ? DEFAULT_RESPONSE_MAX_BYTES
        : new ResponseLimits(
            options.responseMaxBytes,
            options.errorResponseMaxBytes,
          ).responseMaxBytes;
    this.transport =
      'unary' in options ? options : createNodeTransport(options);
    this.authorizationToken =
      'unary' in options ? undefined : options.authorizationToken;
    this.authProvider =
      'unary' in options ? extras.authProvider : options.authProvider;
    const retry = 'unary' in options ? extras.retry : options.retry;
    this.retryTransport =
      retry === undefined
        ? undefined
        : new RetryingRpcTransport(
            {
              unary: (path, request, callOptions) =>
                this.unaryWithAuth(path, request, callOptions),
              stream: (path, request, callOptions) =>
                this.streamOnce(path, request, callOptions),
            },
            { policy: retry },
          );
  }

  async unary<TRequest extends JsonValue, TResponse extends JsonValue>(
    path: string,
    request: TRequest,
    options?: CallOptions,
  ): Promise<TResponse> {
    if (this.retryTransport)
      return this.retryTransport.unary(path, request, options);
    return this.unaryWithAuth(path, request, options);
  }

  private async unaryWithAuth<
    TRequest extends JsonValue,
    TResponse extends JsonValue,
  >(
    path: string,
    request: TRequest,
    options?: CallOptions,
  ): Promise<TResponse> {
    let unauthorizedRetry = false;
    for (;;) {
      try {
        return await this.unaryOnce<TRequest, TResponse>(
          path,
          request,
          options,
        );
      } catch (error) {
        const normalized = connectError(error, request, this.responseMaxBytes);
        if (
          !this.authProvider ||
          unauthorizedRetry ||
          !isUnauthorized(normalized)
        )
          throw normalized;
        unauthorizedRetry = true;
        await this.authProvider.onUnauthorized();
      }
    }
  }

  private async unaryOnce<
    TRequest extends JsonValue,
    TResponse extends JsonValue,
  >(
    path: string,
    request: TRequest,
    options?: CallOptions,
  ): Promise<TResponse> {
    const method = methodFor(path);
    if (method.methodKind !== 'unary')
      throw new RpcClientError(
        'INVALID_ARGUMENT',
        `RPC is not unary: ${path}`,
        undefined,
        undefined,
        'not_sent',
      );
    let metadata: HeadersInit | undefined;
    let input: MessageInitShape<DescMessage>;
    try {
      metadata = await this.metadata(options?.metadata);
      input = inputMessage(
        request,
        method.input,
      ) as MessageInitShape<DescMessage>;
    } catch (error) {
      throw notSentError(error, request);
    }
    try {
      const response = await this.transport.unary(
        method as DescMethodUnary,
        options?.signal,
        timeout(options),
        metadata,
        input,
      );
      return toJson(method.output, response.message) as TResponse;
    } catch (error) {
      throw connectError(error, request, this.responseMaxBytes);
    }
  }

  stream<TResponse extends JsonValue>(
    path: string,
    request: RpcInput | AsyncIterable<RpcInput>,
    options?: CallOptions,
  ): AsyncIterable<TResponse> {
    if (this.retryTransport)
      return this.retryTransport.stream(path, request, options);
    return this.streamOnce(path, request, options);
  }

  private streamOnce<TResponse extends JsonValue>(
    path: string,
    request: RpcInput | AsyncIterable<RpcInput>,
    options?: CallOptions,
  ): AsyncIterable<TResponse> {
    const method = methodFor(path);
    if (method.methodKind === 'unary')
      throw new RpcClientError(
        'INVALID_ARGUMENT',
        `RPC is not streaming: ${path}`,
        undefined,
        undefined,
        'not_sent',
      );
    const input = isIterable(request)
      ? request
      : {
          async *[Symbol.asyncIterator]() {
            yield request;
          },
        };
    return this.readStream<TResponse>(
      method as DescMethodStreaming,
      input,
      options,
    );
  }

  private async *readStream<TResponse extends JsonValue>(
    method: DescMethodStreaming,
    input: AsyncIterable<RpcInput>,
    options: CallOptions | undefined,
  ): AsyncIterable<TResponse> {
    try {
      const response = await this.transport.stream(
        method,
        options?.signal,
        timeout(options),
        await this.metadata(options?.metadata),
        this.mapInput(input, method.input),
      );
      for await (const message of response.message)
        yield toJson(method.output, message) as TResponse;
    } catch (error) {
      throw connectError(error, undefined, MAX_STREAM_MESSAGE_BYTES, true);
    }
  }

  private async metadata(
    metadata?: HeadersInit,
  ): Promise<HeadersInit | undefined> {
    if (this.authProvider) {
      const headers = new Headers(metadata);
      const token = await this.authProvider.getToken();
      headers.set(
        'authorization',
        `${this.authProvider.authorizationScheme ?? 'Bearer'} ${token}`,
      );
      return headers;
    }
    if (!this.authorizationToken) return metadata;
    const headers = new Headers(metadata);
    if (!headers.has('authorization'))
      headers.set('authorization', `Bearer ${this.authorizationToken}`);
    return headers;
  }

  private async *mapInput(
    input: AsyncIterable<RpcInput>,
    descriptor: DescMessage,
  ): AsyncIterable<Record<string, unknown>> {
    for await (const value of input) yield inputMessage(value, descriptor);
  }
}
