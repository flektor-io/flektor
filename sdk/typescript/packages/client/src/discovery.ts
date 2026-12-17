import type { JsonValue } from '@flektor-io/types';
import type { CallOptions, RpcTransport } from './transport.js';
import { RpcClientError } from './transport.js';

export type RpcEndpointProvider = () =>
  | readonly RpcTransport[]
  | Promise<readonly RpcTransport[]>;

export type DiscoveredRpcTransportOptions = {
  readonly refreshIntervalMs?: number;
  readonly now?: () => number;
};

export class DiscoveredRpcTransport implements RpcTransport {
  private readonly refreshIntervalMs: number;
  private readonly now: () => number;
  private endpoints: RpcTransport[] = [];
  private lastRefreshAt = Number.NEGATIVE_INFINITY;
  private nextEndpoint = 0;
  private refreshInFlight: Promise<void> | undefined;

  constructor(
    private readonly provider: RpcEndpointProvider,
    options: DiscoveredRpcTransportOptions = {},
  ) {
    this.refreshIntervalMs = options.refreshIntervalMs ?? 1_000;
    this.now = options.now ?? Date.now;
    if (this.refreshIntervalMs < 0)
      throw new RpcClientError(
        'INVALID_ARGUMENT',
        'discovery refresh interval must not be negative',
      );
  }

  async refresh(): Promise<void> {
    if (this.refreshInFlight) return this.refreshInFlight;
    const refresh = (async () => {
      const endpoints = [...(await this.provider())];
      if (endpoints.length === 0)
        throw new RpcClientError(
          'UNAVAILABLE',
          'engine discovery returned no ready endpoints',
        );
      this.endpoints = endpoints;
      this.nextEndpoint %= endpoints.length;
      this.lastRefreshAt = this.now();
    })();
    this.refreshInFlight = refresh;
    try {
      await refresh;
    } finally {
      if (this.refreshInFlight === refresh) this.refreshInFlight = undefined;
    }
  }

  private async select(): Promise<RpcTransport> {
    if (
      this.endpoints.length === 0 ||
      this.now() - this.lastRefreshAt >= this.refreshIntervalMs
    )
      await this.refresh();
    const endpoint = this.endpoints[this.nextEndpoint % this.endpoints.length];
    this.nextEndpoint = (this.nextEndpoint + 1) % this.endpoints.length;
    if (!endpoint)
      throw new RpcClientError(
        'UNAVAILABLE',
        'engine discovery has no selectable endpoint',
      );
    return endpoint;
  }

  async unary<TRequest extends JsonValue, TResponse extends JsonValue>(
    path: string,
    request: TRequest,
    options?: CallOptions,
  ): Promise<TResponse> {
    const endpoint = await this.select();
    try {
      return await endpoint.unary<TRequest, TResponse>(path, request, options);
    } catch (error) {
      await this.refresh().catch(() => undefined);
      throw error;
    }
  }

  stream<TResponse extends JsonValue>(
    path: string,
    request: JsonValue | AsyncIterable<JsonValue>,
    options?: CallOptions,
  ): AsyncIterable<TResponse> {
    return this.readPinnedStream<TResponse>(path, request, options);
  }

  private async *readPinnedStream<TResponse extends JsonValue>(
    path: string,
    request: JsonValue | AsyncIterable<JsonValue>,
    options?: CallOptions,
  ): AsyncIterable<TResponse> {
    const endpoint = await this.select();
    try {
      for await (const item of endpoint.stream<TResponse>(
        path,
        request,
        options,
      ))
        yield item;
    } catch (error) {
      await this.refresh().catch(() => undefined);
      throw error;
    }
  }
}
