import type { JsonValue } from '@flektor-io/types';
import { WasmVmError } from './errors.js';
import type {
  WasmPortControlReply,
  WasmPortStreamCommand,
  WasmPortStreamEvent,
} from './types.js';

export type WasmPortCommandInvoker = <T extends JsonValue>(
  command: WasmPortStreamCommand,
) => Promise<T>;

export class WasmPortStreamSession<T extends JsonValue = JsonValue>
  implements AsyncIterable<T>
{
  private closed = false;

  constructor(
    private readonly invoke: WasmPortCommandInvoker,
    readonly streamId: string,
  ) {}

  async next(): Promise<WasmPortStreamEvent<T>> {
    this.ensureOpen();
    const event = await this.invoke<WasmPortStreamEvent<T>>({
      type: 'next',
      streamId: this.streamId,
    });
    if (event.type === 'item') {
      assertSafeInteger(event.sequence, 'stream sequence', false);
      return event;
    }
    if (event.type === 'completed') {
      assertSafeInteger(event.sequence, 'completion sequence', false);
      this.closed = true;
      return event;
    }
    if (event.type === 'error') {
      this.closed = true;
      return event;
    }
    throw invalidEvent();
  }

  async credit(amount = 1): Promise<void> {
    this.ensureOpen();
    assertSafeInteger(amount, 'stream credit', true);
    await this.control({ type: 'credit', streamId: this.streamId, amount });
  }

  async ack(sequence: number): Promise<void> {
    this.ensureOpen();
    assertSafeInteger(sequence, 'acknowledged sequence', false);
    await this.control({ type: 'ack', streamId: this.streamId, sequence });
  }

  async send(payload: JsonValue): Promise<void> {
    this.ensureOpen();
    await this.control({ type: 'send', streamId: this.streamId, payload });
  }

  async closeInput(): Promise<void> {
    this.ensureOpen();
    await this.control({ type: 'closeInput', streamId: this.streamId });
  }

  async cancel(reason = 'cancelled'): Promise<void> {
    if (this.closed) return;
    await this.control({ type: 'cancel', streamId: this.streamId, reason });
    this.closed = true;
  }

  async close(): Promise<void> {
    if (this.closed) return;
    await this.control({ type: 'close', streamId: this.streamId });
    this.closed = true;
  }

  async *[Symbol.asyncIterator](): AsyncIterator<T> {
    while (!this.closed) {
      const event = await this.next();
      if (event.type === 'item') {
        yield event.payload;
        continue;
      }
      if (event.type === 'completed') return;
      if (event.type === 'error') throw new WasmVmError(event.error);
      throw invalidEvent();
    }
  }

  private async control(command: WasmPortStreamCommand): Promise<void> {
    const reply = await this.invoke<WasmPortControlReply>(command);
    if ('type' in reply) {
      if (reply.type === 'error') throw new WasmVmError(reply.error);
      throw invalidReply();
    }
    if (reply.ok === false) throw new WasmVmError(reply.error);
    if (reply.ok !== true) throw invalidReply();
  }

  private ensureOpen(): void {
    if (this.closed)
      throw new WasmVmError({
        code: 'PORT_STREAM_CLOSED',
        message: 'WASM port stream is closed',
      });
  }
}

export function assertSafeInteger(
  value: number,
  name: string,
  positive: boolean,
): void {
  if (!Number.isSafeInteger(value) || (positive ? value <= 0 : value < 0))
    throw new WasmVmError({
      code: 'INVALID_INTEGER',
      message: `${name} must be a ${positive ? 'positive' : 'non-negative'} safe integer`,
    });
}

function invalidEvent(): WasmVmError {
  return new WasmVmError({
    code: 'PORT_STREAM_INVALID_EVENT',
    message: 'WASM port callback returned an invalid stream event',
  });
}

function invalidReply(): WasmVmError {
  return new WasmVmError({
    code: 'PORT_STREAM_INVALID_REPLY',
    message: 'WASM port callback returned an invalid control reply',
  });
}
