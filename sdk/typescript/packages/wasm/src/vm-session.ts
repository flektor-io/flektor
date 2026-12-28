import type { JsonValue } from '@flektor-io/types';
import { FlektorError, redactErrorText } from '@flektor-io/core';
import { decodeJson, encodeJson, errorFromUnknown } from './encoding.js';
import { WasmVmError } from './errors.js';
import {
  assertSafeInteger,
  type WasmPortCommandInvoker,
  WasmPortStreamSession,
} from './port-stream.js';
import type {
  WasmBinding,
  WasmError,
  WasmInstance,
  WasmPortCallback,
  WasmPortStreamCommand,
  WasmPortStreamEvent,
} from './types.js';

function wrap(error: unknown): WasmVmError {
  if (error instanceof WasmVmError) return error;
  const cause = errorFromUnknown(error);
  try {
    const parsed = JSON.parse(cause.message) as WasmError;
    if (parsed.code && parsed.message) {
      const envelope =
        parsed.scope && parsed.contractVersion
          ? FlektorError.fromEnvelope(parsed, { cause }).toJSON()
          : parsed;
      return new WasmVmError(envelope, cause);
    }
  } catch {}
  return new WasmVmError(
    { code: 'WASM_ERROR', message: redactErrorText(cause.message) },
    error,
  );
}
export class WasmVmSession {
  private readonly instance: WasmInstance;

  constructor(
    private readonly binding: WasmBinding,
    start: JsonValue,
    journal: JsonValue[] = [],
    seed?: number,
  ) {
    try {
      const startBytes = encodeJson(start);
      const journalBytes = encodeJson(journal);
      this.instance =
        seed !== undefined && binding.WasmVm.new_with_seed
          ? binding.WasmVm.new_with_seed(
              startBytes,
              journalBytes,
              toWasmU64(seed),
            )
          : new binding.WasmVm(startBytes, journalBytes);
    } catch (error) {
      throw wrap(error);
    }
  }

  memory(): WebAssembly.Memory | undefined {
    return this.binding.wasm_memory?.();
  }

  phase(): string {
    return this.instance.phase();
  }
  journal<T extends JsonValue = JsonValue>(): T[] {
    try {
      const value = this.instance.journal();
      return value.length === 0 ? [] : decodeJson<T[]>(value);
    } catch (error) {
      throw wrap(error);
    }
  }

  completion<T extends JsonValue = JsonValue>(handle: number): T | undefined {
    try {
      const value = this.instance.completion(handle);
      if (value.length === 0) return undefined;
      const parsed = decodeJson<T | null>(value);
      return parsed === null ? undefined : parsed;
    } catch (error) {
      throw wrap(error);
    }
  }
  takeOutputBytes(): Uint8Array | undefined {
    const output = this.instance.take_output();
    return output.length === 0 ? undefined : output;
  }

  notifyInput(value: JsonValue): void {
    try {
      this.instance.notify_input(encodeJson(value));
    } catch (error) {
      throw wrap(error);
    }
  }
  notifyInputBytes(value: Uint8Array): void {
    try {
      this.instance.notify_input(value);
    } catch (error) {
      throw wrap(error);
    }
  }
  closeInput(): void {
    try {
      this.instance.close_input();
    } catch (error) {
      throw wrap(error);
    }
  }
  takeOutput<T extends JsonValue>(): T | undefined {
    const output = this.instance.take_output();
    return output.length === 0 ? undefined : decodeJson<T>(output);
  }
  invokeBytes(primitive: number, envelope: Uint8Array): number | undefined {
    try {
      const bytes = this.instance.invoke(primitive, envelope);
      return bytes.length === 0
        ? undefined
        : new DataView(
            bytes.buffer,
            bytes.byteOffset,
            bytes.byteLength,
          ).getUint32(0, true);
    } catch (error) {
      throw wrap(error);
    }
  }
  notifyBytes(handle: number, envelope: Uint8Array): void {
    try {
      this.instance.notify(handle, envelope);
    } catch (error) {
      throw wrap(error);
    }
  }

  progress<T extends JsonValue>(awaiting?: JsonValue): T {
    try {
      const bytes =
        awaiting === undefined ? new Uint8Array() : encodeJson(awaiting);
      return decodeJson<T>(this.instance.progress(bytes));
    } catch (error) {
      throw wrap(error);
    }
  }

  portCallbackAbiVersion(): string | undefined {
    return this.instance.port_callback_abi_version?.();
  }

  setPortCallback(callback: WasmPortCallback | undefined): void {
    if (!this.instance.set_port_callback)
      throw new WasmVmError({
        code: 'PORT_CALLBACK_UNAVAILABLE',
        message: 'WASM module does not expose the port callback ABI',
      });
    this.instance.set_port_callback(callback);
  }

  async invokePort<T extends JsonValue>(request: JsonValue): Promise<T> {
    try {
      const response = await this.instance.invoke_port(encodeJson(request));
      return decodeJson<T>(response);
    } catch (error) {
      throw wrap(error);
    }
  }

  async invokePortCommand<T extends JsonValue>(
    command: WasmPortStreamCommand,
  ): Promise<T> {
    try {
      const response = await this.instance.port_stream_command(
        encodeJson(command),
      );
      return decodeJson<T>(response);
    } catch (error) {
      throw wrap(error);
    }
  }

  async openPortStream(
    request: JsonValue,
    options: {
      readonly initialCredit?: number;
      readonly afterSequence?: number;
    } = {},
  ): Promise<WasmPortStreamSession> {
    const initialCredit = options.initialCredit ?? 1;
    const afterSequence = options.afterSequence ?? 0;
    assertSafeInteger(initialCredit, 'initial credit', true);
    assertSafeInteger(afterSequence, 'stream cursor', false);
    const opened = await this.invokePortCommand<WasmPortStreamEvent>({
      type: 'open',
      request,
      initialCredit,
      afterSequence,
    });
    if (opened.type !== 'opened' || !opened.streamId)
      throw new WasmVmError({
        code: 'PORT_STREAM_INVALID_OPEN',
        message: 'WASM port callback did not return a stream handle',
      });
    return new WasmPortStreamSession(
      ((command) => this.invokePortCommand(command)) as WasmPortCommandInvoker,
      opened.streamId,
    );
  }
}

function toWasmU64(value: number): bigint {
  if (!Number.isSafeInteger(value) || value < 0)
    throw new WasmVmError({
      code: 'INVALID_INTEGER',
      message: 'WASM u64 values must be non-negative safe integers',
    });
  return BigInt(value);
}
export class CoreVm extends WasmVmSession {}
