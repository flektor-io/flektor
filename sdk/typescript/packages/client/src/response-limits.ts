import { Code, ConnectError, type Transport } from '@connectrpc/connect';
import {
  compressionBrotli,
  compressionGzip,
  createNodeHttpClient,
  Http2SessionManager,
} from '@connectrpc/connect-node';
import { createTransport as createConnectProtocolTransport } from '@connectrpc/connect/protocol-connect';
import { createTransport as createGrpcProtocolTransport } from '@connectrpc/connect/protocol-grpc';
import type {
  CommonTransportOptions,
  UniversalClientFn,
  UniversalClientRequest,
  UniversalClientResponse,
} from '@connectrpc/connect/protocol';
import { Buffer } from 'node:buffer';
import type { AuthProvider } from './auth.js';
import type { RetryPolicyOptions } from './retry.js';
import { RpcClientError } from './transport.js';

export type NodeConnectTransportOptions = {
  baseUrl: string;
  httpVersion?: '1.1' | '2';
  useBinaryFormat?: boolean;
  defaultTimeoutMs?: number;
  authorizationToken?: string;
  retry?: RetryPolicyOptions;
  authProvider?: AuthProvider;
  responseMaxBytes?: number;
  errorResponseMaxBytes?: number;
};

const DEFAULT_ERROR_RESPONSE_MAX_BYTES = 64 * 1024;
const MIN_RESPONSE_MAX_BYTES = 1024 * 1024;
const MAX_RESPONSE_MAX_BYTES = 64 * 1024 * 1024;
const MIN_ERROR_RESPONSE_MAX_BYTES = 4 * 1024;
const MAX_ERROR_RESPONSE_MAX_BYTES = 256 * 1024;
export const DEFAULT_RESPONSE_MAX_BYTES = 8 * 1024 * 1024;
export const MAX_STREAM_MESSAGE_BYTES = 1024 * 1024;
const MAX_CONNECT_MESSAGE_BYTES = 0xffffffff;

/** Validates the unary response and retained error diagnostic budgets. */
export class ResponseLimits {
  readonly responseMaxBytes: number;
  readonly errorResponseMaxBytes: number;

  constructor(responseMaxBytes?: number, errorResponseMaxBytes?: number) {
    this.responseMaxBytes = ResponseLimits.validate(
      'responseMaxBytes',
      responseMaxBytes,
      DEFAULT_RESPONSE_MAX_BYTES,
      MIN_RESPONSE_MAX_BYTES,
      MAX_RESPONSE_MAX_BYTES,
    );
    this.errorResponseMaxBytes = ResponseLimits.validate(
      'errorResponseMaxBytes',
      errorResponseMaxBytes,
      DEFAULT_ERROR_RESPONSE_MAX_BYTES,
      MIN_ERROR_RESPONSE_MAX_BYTES,
      MAX_ERROR_RESPONSE_MAX_BYTES,
    );
  }

  private static validate(
    field: string,
    value: number | undefined,
    defaultValue: number,
    minimum: number,
    maximum: number,
  ): number {
    if (value === undefined) return defaultValue;
    if (!Number.isSafeInteger(value) || value < minimum || value > maximum)
      throw new RpcClientError(
        'INVALID_INPUT',
        `${field} must be between ${minimum} and ${maximum} bytes`,
        { field, minimum, maximum },
        undefined,
        undefined,
        { scope: 'engine' },
      );
    return value;
  }
}

class BoundedNodeHttpClient {
  private readonly client: UniversalClientFn;

  constructor(
    httpVersion: '1.1' | '2',
    baseUrl: string,
    private readonly errorMaxBytes: number,
  ) {
    if (httpVersion === '2') {
      const sessionManager = new Http2SessionManager(baseUrl);
      this.client = createNodeHttpClient({
        httpVersion,
        sessionProvider: () => sessionManager,
      });
    } else {
      this.client = createNodeHttpClient({ httpVersion });
    }
  }

  asClient(): UniversalClientFn {
    return (request) => this.execute(request);
  }

  private async execute(
    request: UniversalClientRequest,
  ): Promise<UniversalClientResponse> {
    const response = await this.client(request);
    if (response.status < 300) return response;
    const header = new Headers(response.header);
    header.delete('x-flektor-response-truncated');
    header.delete('x-flektor-response-diagnostic');
    header.delete('x-flektor-response-status');
    header.set('x-flektor-response-status', String(response.status));
    const chunks: Uint8Array[] = [];
    let totalBytes = 0;
    let truncated = false;
    for await (const chunk of response.body) {
      const remaining = this.errorMaxBytes - totalBytes;
      if (chunk.byteLength > remaining) {
        if (remaining > 0) {
          chunks.push(chunk.subarray(0, remaining));
          totalBytes += remaining;
        }
        truncated = true;
        break;
      }
      chunks.push(chunk);
      totalBytes += chunk.byteLength;
    }
    let body = BoundedNodeHttpClient.join(chunks, totalBytes);
    let diagnostic: Uint8Array | undefined;
    const contentEncoding = header.get('content-encoding')?.toLowerCase();
    if (!truncated && contentEncoding !== undefined) {
      const compression = [compressionGzip, compressionBrotli].find(
        (candidate) => candidate.name === contentEncoding,
      );
      if (compression !== undefined) {
        try {
          body = await compression.decompress(body, this.errorMaxBytes);
          header.delete('content-encoding');
          header.delete('content-length');
        } catch (error) {
          if (
            !(error instanceof ConnectError) ||
            error.code !== Code.ResourceExhausted
          )
            return {
              ...response,
              header,
              body: BoundedNodeHttpClient.fromBytes(body),
            };
          truncated = true;
          diagnostic = Buffer.from(
            'compressed error response exceeded the diagnostic limit',
          );
        }
      }
    }
    if (truncated && contentEncoding !== undefined)
      diagnostic ??= Buffer.from(
        'compressed error response exceeded the diagnostic limit',
      );
    if (!truncated)
      return {
        ...response,
        header,
        body: BoundedNodeHttpClient.fromBytes(body),
      };
    diagnostic ??= body.subarray(0, 512);
    header.set('x-flektor-response-truncated', '1');
    header.set(
      'x-flektor-response-diagnostic',
      Buffer.from(diagnostic).toString('base64'),
    );
    return {
      ...response,
      header,
      body: BoundedNodeHttpClient.fromBytes(new Uint8Array()),
    };
  }

  private static join(chunks: readonly Uint8Array[], size: number): Uint8Array {
    const body = new Uint8Array(size);
    let offset = 0;
    for (const chunk of chunks) {
      body.set(chunk, offset);
      offset += chunk.byteLength;
    }
    return body;
  }

  private static async *fromBytes(
    bytes: Uint8Array,
  ): AsyncIterable<Uint8Array> {
    if (bytes.byteLength > 0) yield bytes;
  }
}

export function createNodeTransport(
  options: NodeConnectTransportOptions,
): Transport {
  const limits = new ResponseLimits(
    options.responseMaxBytes,
    options.errorResponseMaxBytes,
  );
  const httpVersion = options.httpVersion ?? '1.1';
  const httpClient = new BoundedNodeHttpClient(
    httpVersion,
    options.baseUrl,
    limits.errorResponseMaxBytes,
  ).asClient();
  const base = {
    httpClient,
    baseUrl: options.baseUrl,
    interceptors: [],
    acceptCompression: [compressionGzip, compressionBrotli],
    sendCompression: null,
    compressMinBytes: 1024,
    writeMaxBytes: MAX_CONNECT_MESSAGE_BYTES,
    useBinaryFormat:
      httpVersion === '2' ? true : (options.useBinaryFormat ?? false),
    ...(options.defaultTimeoutMs === undefined
      ? {}
      : { defaultTimeoutMs: options.defaultTimeoutMs }),
  };
  const unaryOptions = {
    ...base,
    readMaxBytes: limits.responseMaxBytes,
  } as CommonTransportOptions;
  const streamOptions = {
    ...base,
    readMaxBytes: MAX_STREAM_MESSAGE_BYTES,
  } as CommonTransportOptions;
  const createProtocolTransport =
    httpVersion === '2'
      ? createGrpcProtocolTransport
      : createConnectProtocolTransport;
  const unaryTransport = createProtocolTransport(unaryOptions);
  const streamTransport = createProtocolTransport(streamOptions);
  return new ResponseLimitedTransport(unaryTransport, streamTransport);
}

class ResponseLimitedTransport implements Transport {
  constructor(
    private readonly unaryTransport: Transport,
    private readonly streamTransport: Transport,
  ) {}

  unary: Transport['unary'] = (...args) => this.unaryTransport.unary(...args);
  stream: Transport['stream'] = (...args) =>
    this.streamTransport.stream(...args);
}
