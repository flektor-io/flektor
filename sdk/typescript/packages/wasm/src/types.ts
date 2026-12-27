import type { JsonValue, RustEngineUtilities } from '@flektor-io/types';

export type WasmError = {
  code: string;
  message: string;
  scope?: string;
  category?: string;
  retryable?: boolean;
  terminal?: boolean;
  pausable?: boolean;
  contractVersion?: string;
  phase?: string;
  node?: string;
  correlationId?: string;
  origin?: { readonly namespace: string; readonly code: string };
  details?: JsonValue;
};

export type WasmPortCallback = (
  request: Uint8Array,
) => Uint8Array | PromiseLike<Uint8Array>;

export type WasmPortStreamCommand =
  | {
      readonly type: 'open';
      readonly request: JsonValue;
      readonly initialCredit: number;
      readonly afterSequence: number;
    }
  | {
      readonly type: 'next';
      readonly streamId: string;
    }
  | {
      readonly type: 'credit';
      readonly streamId: string;
      readonly amount: number;
    }
  | {
      readonly type: 'ack';
      readonly streamId: string;
      readonly sequence: number;
    }
  | {
      readonly type: 'send';
      readonly streamId: string;
      readonly payload: JsonValue;
    }
  | { readonly type: 'closeInput'; readonly streamId: string }
  | {
      readonly type: 'cancel';
      readonly streamId: string;
      readonly reason: string;
    }
  | { readonly type: 'close'; readonly streamId: string };

export type WasmPortStreamEvent<T extends JsonValue = JsonValue> =
  | { readonly type: 'opened'; readonly streamId: string }
  | {
      readonly type: 'item';
      readonly sequence: number;
      readonly payload: T;
    }
  | { readonly type: 'completed'; readonly sequence: number }
  | { readonly type: 'error'; readonly error: WasmError };

export type WasmPortControlReply =
  | { readonly ok: true }
  | { readonly ok: false; readonly error: WasmError }
  | { readonly type: 'error'; readonly error: WasmError };

export type WasmBinding = {
  WasmVm: WasmVmConstructor;
  wasm_memory?: () => WebAssembly.Memory;
  abi_version?: () => string;
  abi_descriptor?: () => string;
  port_callback_abi_version?: () => string;
} & Partial<RustEngineUtilities>;

export type WasmVmConstructor = {
  new (start: Uint8Array, journal: Uint8Array): WasmInstance;
  new_with_seed?: (
    start: Uint8Array,
    journal: Uint8Array,
    seed: bigint,
  ) => WasmInstance;
  abi_version?: () => string;
  abi_descriptor?: () => string;
  port_callback_abi_version?: () => string;
};

export type WasmModule = WasmBinding & {
  default?: (...args: never[]) => unknown | Promise<unknown>;
};

export type WasmInstance = {
  notify_input(bytes: Uint8Array): void;
  close_input(): void;
  take_output(): Uint8Array;
  journal(): Uint8Array;
  completion(handle: number): Uint8Array;
  phase(): string;
  invoke(primitive: number, envelope: Uint8Array): Uint8Array;
  notify(handle: number, envelope: Uint8Array): void;
  progress(awaiting: Uint8Array): Uint8Array;
  port_callback_abi_version?(): string;
  set_port_callback?(callback: WasmPortCallback | undefined): void;
  invoke_port(request: Uint8Array): Promise<Uint8Array>;
  port_stream_command(command: Uint8Array): Promise<Uint8Array>;
};

export type AbiDescriptor = JsonValue & {
  abiVersion: string;
};
