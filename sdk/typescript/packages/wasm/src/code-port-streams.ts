import { isJsonValue, type JsonValue } from '@flektor-io/types';
import type { WasmCodePortBridge, WasmCodePortRequest } from './code-ports.js';
import type {
  WasmError,
  WasmPortControlReply,
  WasmPortStreamCommand,
  WasmPortStreamEvent,
} from './types.js';

type PortCall = {
  readonly port: string;
  readonly operation: string;
  readonly args: readonly JsonValue[];
};

type PortStream = {
  readonly iterator: AsyncIterator<JsonValue>;
  readonly call: WasmCodePortRequest;
  credit: number;
  sequence: number;
  acknowledged: number;
  items: number;
  bytes: number;
  closed: boolean;
};

type RequestFactory = (call: PortCall) => WasmCodePortRequest;

const MAX_STREAM_CREDIT = 16;
const MAX_STREAM_ITEMS = 64;

export class WasmCodePortStreamRouter {
  private readonly streams = new Map<string, PortStream>();
  private readonly encoder = new TextEncoder();

  constructor(
    private readonly bridge: WasmCodePortBridge | undefined,
    private readonly signal: AbortSignal,
    private readonly maxPayloadBytes: number,
    private readonly request: RequestFactory,
  ) {}

  async handle(value: WasmPortStreamCommand): Promise<Uint8Array> {
    if (!isRecord(value) || typeof value.type !== 'string')
      return this.failure(
        'PORT_STREAM_COMMAND_INVALID',
        'Port stream command is invalid',
      );
    if (value.type === 'open') return this.open(value);
    const stream = this.streams.get(value.streamId);
    if (stream === undefined)
      return this.streamError(
        'PORT_STREAM_NOT_FOUND',
        'Port stream is unavailable',
      );
    if (value.type === 'next') return this.next(stream);
    if (value.type === 'credit') return this.addCredit(stream, value.amount);
    if (value.type === 'ack') return this.acknowledge(stream, value.sequence);
    if (value.type === 'cancel' || value.type === 'close') {
      await this.closeStream(value.streamId, stream);
      return this.encode({ ok: true } satisfies WasmPortControlReply);
    }
    return this.streamError(
      'PORT_STREAM_OPERATION_UNSUPPORTED',
      'Port stream operation is unsupported',
    );
  }

  async close(): Promise<void> {
    for (const [id, stream] of this.streams) await this.closeStream(id, stream);
  }

  private async open(
    command: Extract<WasmPortStreamCommand, { type: 'open' }>,
  ): Promise<Uint8Array> {
    const call = parsePortCall(command.request);
    if (
      call === undefined ||
      !isInteger(command.initialCredit) ||
      command.initialCredit < 1 ||
      command.initialCredit > MAX_STREAM_CREDIT ||
      !isInteger(command.afterSequence) ||
      command.afterSequence !== 0
    )
      return this.streamError(
        'PORT_STREAM_COMMAND_INVALID',
        'Port stream request is invalid',
      );
    if (this.bridge === undefined)
      return this.streamError('PORT_NOT_CONFIGURED', 'Port is not configured', {
        port: call.port,
      });
    if (this.streams.size >= MAX_STREAM_CREDIT)
      return this.streamError(
        'PORT_STREAM_LIMIT_EXCEEDED',
        'Port stream limit exceeded',
      );
    const request = this.request(call);
    try {
      const iterator = this.bridge
        .openStream(request, this.signal)
        [Symbol.asyncIterator]();
      const streamId = `${request.callId}:stream`;
      this.streams.set(streamId, {
        iterator,
        call: request,
        credit: command.initialCredit,
        sequence: 0,
        acknowledged: -1,
        items: 0,
        bytes: 0,
        closed: false,
      });
      return this.encode({
        type: 'opened',
        streamId,
      } satisfies WasmPortStreamEvent);
    } catch (_error) {
      return this.streamError(
        'PORT_FAILED',
        'Port stream could not be opened',
        {
          port: call.port,
        },
      );
    }
  }

  private async next(stream: PortStream): Promise<Uint8Array> {
    if (this.signal.aborted)
      return this.streamError('PORT_CANCELLED', 'Port stream was cancelled');
    if (
      stream.credit <= 0 ||
      (stream.sequence > 0 && stream.acknowledged < stream.sequence - 1)
    )
      return this.streamError(
        'PORT_STREAM_BACKPRESSURE',
        'Port stream requires credit and acknowledgement',
      );
    try {
      const item = await stream.iterator.next();
      if (item.done) {
        await this.closeStream(`${stream.call.callId}:stream`, stream);
        return this.encode({
          type: 'completed',
          sequence: stream.sequence,
        } satisfies WasmPortStreamEvent);
      }
      if (!isJsonValue(item.value))
        return this.failStream(
          'PORT_REPLY_INVALID',
          'Port stream item is invalid',
          stream,
        );
      const bytes = this.encoder.encode(JSON.stringify(item.value)).byteLength;
      if (
        bytes > this.maxPayloadBytes ||
        stream.bytes + bytes > this.maxPayloadBytes ||
        stream.items >= MAX_STREAM_ITEMS
      )
        return this.failStream(
          'PORT_STREAM_LIMIT_EXCEEDED',
          'Port stream exceeded its configured limit',
          stream,
        );
      stream.credit -= 1;
      stream.items += 1;
      stream.bytes += bytes;
      const sequence = stream.sequence;
      stream.sequence += 1;
      const encoded = this.encode({
        type: 'item',
        sequence,
        payload: item.value,
      } satisfies WasmPortStreamEvent);
      if (encoded.byteLength > this.maxPayloadBytes)
        return this.failStream(
          'PORT_PAYLOAD_TOO_LARGE',
          'Port stream item exceeds its payload limit',
          stream,
        );
      return encoded;
    } catch (error) {
      return this.failStreamFrom(error, stream);
    }
  }

  private addCredit(stream: PortStream, amount: number): Uint8Array {
    if (
      !isInteger(amount) ||
      amount < 1 ||
      stream.credit + amount > MAX_STREAM_CREDIT
    )
      return this.streamError(
        'PORT_STREAM_BACKPRESSURE',
        'Port stream credit exceeds its limit',
      );
    stream.credit += amount;
    return this.encode({ ok: true } satisfies WasmPortControlReply);
  }

  private acknowledge(stream: PortStream, sequence: number): Uint8Array {
    if (
      !isInteger(sequence) ||
      sequence < stream.acknowledged + 1 ||
      sequence >= stream.sequence
    )
      return this.streamError(
        'PORT_STREAM_ACK_INVALID',
        'Port stream acknowledgement is invalid',
      );
    stream.acknowledged = sequence;
    return this.encode({ ok: true } satisfies WasmPortControlReply);
  }

  private async failStream(
    code: string,
    message: string,
    stream: PortStream,
  ): Promise<Uint8Array> {
    await this.closeStream(`${stream.call.callId}:stream`, stream);
    return this.streamError(code, message);
  }

  private async failStreamFrom(
    _error: unknown,
    stream: PortStream,
  ): Promise<Uint8Array> {
    await this.closeStream(`${stream.call.callId}:stream`, stream);
    return this.streamError('PORT_FAILED', 'Port stream failed', {
      port: stream.call.port,
    });
  }

  private async closeStream(id: string, stream: PortStream): Promise<void> {
    if (stream.closed) return;
    stream.closed = true;
    this.streams.delete(id);
    try {
      await stream.iterator.return?.();
    } catch {}
  }

  private streamError(
    code: string,
    message: string,
    details?: JsonValue,
  ): Uint8Array {
    return this.encode({
      type: 'error',
      error: {
        code,
        message,
        ...(details === undefined ? {} : { details }),
        terminal: code !== 'PORT_CANCELLED',
        retryable: code === 'PORT_CANCELLED',
      } satisfies WasmError,
    } satisfies WasmPortStreamEvent);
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

function isInteger(value: unknown): value is number {
  return Number.isSafeInteger(value) && (value as number) >= 0;
}
