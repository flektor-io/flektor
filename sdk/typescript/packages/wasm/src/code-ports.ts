import type { CodePortCallContext } from '@flektor-io/code';
import { isJsonValue, type JsonValue } from '@flektor-io/types';
import type { WasmVmSession } from './vm.js';
import { WasmCodePortStreamRouter } from './code-port-streams.js';
import type { WasmPortCallback, WasmPortStreamCommand } from './types.js';

export type WasmCodePortActivationContext = Omit<
  CodePortCallContext,
  'requestId' | 'signal'
>;

export type WasmCodePortRequest = {
  readonly version: '1';
  readonly callId: string;
  readonly port: string;
  readonly operation: string;
  readonly args: readonly JsonValue[];
  readonly context: Omit<CodePortCallContext, 'signal'>;
};

export type WasmCodePortBridge = {
  invoke(request: WasmCodePortRequest, signal: AbortSignal): Promise<JsonValue>;
  openStream(
    request: WasmCodePortRequest,
    signal: AbortSignal,
  ): AsyncIterable<JsonValue>;
};

type PortCall = {
  readonly port: string;
  readonly operation: string;
  readonly args: readonly JsonValue[];
};

export class WasmCodePortRouter {
  private sequence = 0;
  private readonly encoder = new TextEncoder();

  constructor(
    readonly session: WasmVmSession,
    private readonly bridge: WasmCodePortBridge | undefined,
    private readonly activation: WasmCodePortActivationContext,
    private readonly signal: AbortSignal,
    private readonly maxPayloadBytes: number,
  ) {}

  install(): void {
    const streams = new WasmCodePortStreamRouter(
      this.bridge,
      this.signal,
      this.maxPayloadBytes,
      (call) => this.request(call),
    );
    const callback: WasmPortCallback = async (bytes) => {
      if (bytes.byteLength > this.maxPayloadBytes)
        return this.failure(
          'PORT_PAYLOAD_TOO_LARGE',
          'Port request exceeds its payload limit',
        );
      let request: unknown;
      try {
        request = JSON.parse(new TextDecoder().decode(bytes)) as unknown;
      } catch {
        return this.failure('PORT_REQUEST_INVALID', 'Port request is invalid');
      }
      if (isRecord(request) && typeof request.type === 'string')
        return streams.handle(request as unknown as WasmPortStreamCommand);
      return this.invoke(request);
    };
    this.session.setPortCallback(callback);
    this.signal.addEventListener(
      'abort',
      () => void streams.close().catch(() => undefined),
      { once: true },
    );
  }

  private async invoke(value: unknown): Promise<Uint8Array> {
    const call = parsePortCall(value);
    if (call === undefined)
      return this.failure('PORT_REQUEST_INVALID', 'Port request is invalid');
    const request = this.request(call);
    if (this.bridge === undefined) return this.portFailure(request.port);
    try {
      const payload = await this.bridge.invoke(request, this.signal);
      if (!isJsonValue(payload))
        return this.failure('PORT_REPLY_INVALID', 'Port reply is invalid');
      const encoded = this.encode({ ok: true, payload });
      if (encoded.byteLength > this.maxPayloadBytes)
        return this.failure(
          'PORT_PAYLOAD_TOO_LARGE',
          'Port reply exceeds its payload limit',
        );
      return encoded;
    } catch (error) {
      return this.portError(error, request.port);
    }
  }

  private request(call: PortCall): WasmCodePortRequest {
    const sequence = this.sequence;
    this.sequence += 1;
    const callId = `${this.activation.activationId}:port:${sequence}`;
    return {
      version: '1',
      callId,
      port: call.port,
      operation: call.operation,
      args: call.args,
      context: {
        ...this.activation,
        requestId: callId,
        idempotencyKey: `${this.activation.idempotencyKey}:port:${sequence}`,
      },
    };
  }

  private portFailure(port: string): Uint8Array {
    return this.encode({
      ok: false,
      error: {
        code: 'PORT_NOT_CONFIGURED',
        message: `Port is not configured: ${port}`,
        details: { port },
        retryable: false,
        terminal: true,
      },
    });
  }

  private portError(error: unknown, port: string): Uint8Array {
    const value = isRecord(error) ? error : {};
    const code = typeof value.code === 'string' ? value.code : 'PORT_FAILED';
    return this.encode({
      ok: false,
      error: {
        code,
        message:
          code === 'PORT_NOT_CONFIGURED'
            ? `Port is not configured: ${port}`
            : `Port operation failed: ${port}`,
        details: { port },
        retryable: value.retryable === true,
        terminal: value.terminal !== false,
      },
    });
  }

  private failure(code: string, message: string): Uint8Array {
    return this.encode({
      ok: false,
      error: { code, message, terminal: true, retryable: false },
    });
  }

  private encode(value: unknown): Uint8Array {
    return this.encoder.encode(JSON.stringify(value));
  }
}

function parsePortCall(value: unknown): PortCall | undefined {
  if (
    !isRecord(value) ||
    typeof value.port !== 'string' ||
    typeof value.operation !== 'string' ||
    !Array.isArray(value.args) ||
    !value.args.every(isJsonValue)
  )
    return undefined;
  return {
    port: value.port,
    operation: value.operation,
    args: value.args,
  };
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
