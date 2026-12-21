import koffi, { type LibraryHandle, type TypeObject } from 'koffi';
import {
  BRIDGE_STATUS_INVALID_ARGUMENT,
  BRIDGE_STATUS_OK,
  BRIDGE_STATUS_PANIC,
  BRIDGE_STATUS_START_FAILED,
  BRIDGE_STATUS_STOP_FAILED,
  BRIDGE_STATUS_TIMEOUT,
} from '@flektor-io/contracts';
import { bridgeFailure } from './native-host-package.js';

export {
  BRIDGE_STATUS_INVALID_ARGUMENT,
  BRIDGE_STATUS_OK,
  BRIDGE_STATUS_PANIC,
  BRIDGE_STATUS_START_FAILED,
  BRIDGE_STATUS_STOP_FAILED,
  BRIDGE_STATUS_TIMEOUT,
};

export type BridgeInfo = {
  readonly bridge: string;
  readonly abiVersion: number;
  readonly abiMinor: number;
  readonly contractVersion: string;
  readonly sdkVersion: string;
  readonly hostVersion: string;
  readonly sourceRevision: string;
  readonly targetTriple: string;
  readonly profile: string;
  readonly capabilities: readonly string[];
  readonly maxOptionsBytes: number;
};

export type BridgeHandle = object;
export type TestSessionBridgeHandle = object;

export class NativeBridgeStatusError extends Error {
  readonly status: number;

  constructor(status: number, message: string) {
    super(message);
    this.name = 'NativeBridgeStatusError';
    this.status = status;
  }
}

export interface NativeBridge {
  info(): BridgeInfo;
  supportsTestSessions(): boolean;
  start(options: Uint8Array): Promise<BridgeHandle>;
  cancelStart(startupId: string): void;
  read(
    kind: 'endpoint' | 'token' | 'admin_endpoint' | 'admin_token',
    handle: BridgeHandle,
  ): string;
  supportsWorkflowCircuitBreakerControl?(): boolean;
  workflowCircuitBreakerControl?(
    handle: BridgeHandle,
    request: Uint8Array,
  ): Promise<unknown>;
  stop(handle: BridgeHandle, deadlineMs: number): Promise<void>;
  free(handle: BridgeHandle): void;
  createTestSession(options: Uint8Array): TestSessionBridgeHandle;
  dispatchTestSession(
    handle: TestSessionBridgeHandle,
    request: Uint8Array,
  ): unknown;
  dispatchTestSessionAsync(
    handle: TestSessionBridgeHandle,
    request: Uint8Array,
  ): Promise<unknown>;
  freeTestSession(handle: TestSessionBridgeHandle): void;
}

type OutBuffer = { data: unknown; len: number | bigint };
type Callable = ((...args: unknown[]) => number) & {
  async(...args: unknown[]): void;
};

const loaded = new Map<string, NativeBridge>();
let sharedTypes: { buffer: TypeObject; host: TypeObject } | undefined;

function bridgeTypes(): { buffer: TypeObject; host: TypeObject } {
  sharedTypes ??= {
    buffer: koffi.struct({ data: 'void *', len: 'size_t' }),
    host: koffi.opaque(),
  };
  return sharedTypes;
}

export function loadNativeBridge(path: string): NativeBridge {
  const cached = loaded.get(path);
  if (cached !== undefined) return cached;
  let library: LibraryHandle;
  try {
    library = koffi.load(path);
  } catch (cause) {
    throw bridgeFailure(
      'NATIVE_BRIDGE_LIBRARY_MISSING',
      `could not load the Flektor bridge library: ${cause instanceof Error ? cause.message : String(cause)}`,
      cause,
      'asset_missing',
    );
  }
  const bridge = bindLibrary(library);
  loaded.set(path, bridge);
  return bridge;
}

function bindLibrary(library: LibraryHandle): NativeBridge {
  const { buffer, host } = bridgeTypes();
  const out = koffi.out(koffi.pointer(buffer));
  const hostPointer = koffi.pointer(host);
  const declare = (
    name: string,
    result: string,
    parameters: unknown[],
  ): Callable =>
    library.func(
      `flektor_loopback_host_${name}`,
      result,
      parameters as never[],
    ) as unknown as Callable;
  const optional = (
    name: string,
    result: string,
    parameters: unknown[],
  ): Callable | undefined => {
    try {
      return library.func(
        name,
        result,
        parameters as never[],
      ) as unknown as Callable;
    } catch {
      return undefined;
    }
  };
  const functions = (() => {
    try {
      return {
        info: declare('info', 'int32_t', [out, out]),
        start: declare('start', 'int32_t', [
          'uint8_t *',
          'size_t',
          koffi.out(koffi.pointer(hostPointer)),
          out,
        ]),
        cancelStart: declare('cancel_start', 'int32_t', [
          'uint8_t *',
          'size_t',
          out,
        ]),
        endpoint: declare('endpoint', 'int32_t', [hostPointer, out, out]),
        token: declare('token', 'int32_t', [hostPointer, out, out]),
        admin_endpoint: declare('admin_endpoint', 'int32_t', [
          hostPointer,
          out,
          out,
        ]),
        admin_token: declare('admin_token', 'int32_t', [hostPointer, out, out]),
        workflow_circuit_breaker: optional(
          'flektor_loopback_host_workflow_circuit_breaker',
          'int32_t',
          [hostPointer, 'uint8_t *', 'size_t', out, out],
        ),
        test_session_create: optional(
          'flektor_loopback_test_session_create',
          'int32_t',
          ['uint8_t *', 'size_t', koffi.out(koffi.pointer(hostPointer)), out],
        ),
        test_session_dispatch: optional(
          'flektor_loopback_test_session_dispatch',
          'int32_t',
          [hostPointer, 'uint8_t *', 'size_t', out, out],
        ),
        test_session_free: optional(
          'flektor_loopback_test_session_free',
          'void',
          [hostPointer],
        ),
        stop: declare('stop', 'int32_t', [hostPointer, 'uint64_t', out]),
        free: library.func('flektor_loopback_host_free', 'void', [
          hostPointer,
        ]) as unknown as (handle: unknown) => void,
        bufferFree: library.func('flektor_loopback_host_buffer_free', 'void', [
          koffi.pointer(buffer),
        ]) as unknown as (value: OutBuffer) => void,
      };
    } catch (cause) {
      throw bridgeFailure(
        'NATIVE_BRIDGE_ABI_INCOMPATIBLE',
        'Flektor bridge library does not export the expected C ABI',
        cause,
      );
    }
  })();

  const take = (value: OutBuffer): string => {
    try {
      if (
        value.data === null ||
        value.data === undefined ||
        Number(value.len) === 0
      )
        return '';
      return Buffer.from(
        koffi.view(value.data as never, Number(value.len)),
      ).toString('utf8');
    } finally {
      functions.bufferFree(value);
    }
  };
  const fail = (status: number, error: OutBuffer): never => {
    throw new NativeBridgeStatusError(
      status,
      take(error) || `bridge call failed with status ${status}`,
    );
  };
  const run = (fn: Callable, args: unknown[]): Promise<number> =>
    new Promise((resolve, reject) => {
      fn.async(...args, (error: Error | null, status: number) =>
        error === null ? resolve(status) : reject(error),
      );
    });
  const dispatchTestSession = (
    handle: TestSessionBridgeHandle,
    request: Uint8Array,
  ): unknown => {
    const dispatch = functions.test_session_dispatch;
    if (dispatch === undefined)
      throw bridgeFailure(
        'NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE',
        'Flektor bridge library does not support testing sessions',
      );
    const response: OutBuffer = { data: null, len: 0 };
    const error: OutBuffer = { data: null, len: 0 };
    const status = dispatch(
      handle,
      request,
      request.byteLength,
      response,
      error,
    );
    if (status !== BRIDGE_STATUS_OK) {
      take(response);
      return fail(status, error);
    }
    take(error);
    return JSON.parse(take(response)) as unknown;
  };

  return {
    supportsTestSessions() {
      return (
        functions.test_session_create !== undefined &&
        functions.test_session_dispatch !== undefined &&
        functions.test_session_free !== undefined
      );
    },
    info() {
      const output: OutBuffer = { data: null, len: 0 };
      const error: OutBuffer = { data: null, len: 0 };
      const status = functions.info(output, error);
      if (status !== BRIDGE_STATUS_OK) {
        take(output);
        return fail(status, error);
      }
      take(error);
      return JSON.parse(take(output)) as BridgeInfo;
    },
    async start(options) {
      const handle: unknown[] = [null];
      const error: OutBuffer = { data: null, len: 0 };
      const status = await run(functions.start, [
        options,
        options.byteLength,
        handle,
        error,
      ]);
      if (status !== BRIDGE_STATUS_OK) return fail(status, error);
      take(error);
      if (handle[0] === null || handle[0] === undefined)
        throw new NativeBridgeStatusError(
          BRIDGE_STATUS_START_FAILED,
          'bridge returned a null host handle',
        );
      return handle[0] as BridgeHandle;
    },
    cancelStart(startupId) {
      const bytes = Buffer.from(startupId, 'utf8');
      const error: OutBuffer = { data: null, len: 0 };
      const status = functions.cancelStart(bytes, bytes.byteLength, error);
      if (status !== BRIDGE_STATUS_OK) fail(status, error);
      else take(error);
    },
    read(kind, handle) {
      const output: OutBuffer = { data: null, len: 0 };
      const error: OutBuffer = { data: null, len: 0 };
      const status = functions[kind](handle, output, error);
      if (status !== BRIDGE_STATUS_OK) {
        take(output);
        return fail(status, error);
      }
      take(error);
      return take(output);
    },
    supportsWorkflowCircuitBreakerControl() {
      return functions.workflow_circuit_breaker !== undefined;
    },
    async workflowCircuitBreakerControl(handle, request) {
      const dispatch = functions.workflow_circuit_breaker;
      if (dispatch === undefined)
        throw bridgeFailure(
          'NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE',
          'Flektor bridge library does not support workflow circuit-breaker control',
        );
      const response: OutBuffer = { data: null, len: 0 };
      const error: OutBuffer = { data: null, len: 0 };
      const status = await run(dispatch, [
        handle,
        request,
        request.byteLength,
        response,
        error,
      ]);
      if (status !== BRIDGE_STATUS_OK) {
        take(response);
        return fail(status, error);
      }
      take(error);
      return JSON.parse(take(response)) as unknown;
    },
    async stop(handle, deadlineMs) {
      const error: OutBuffer = { data: null, len: 0 };
      const status = await run(functions.stop, [handle, deadlineMs, error]);
      if (status !== BRIDGE_STATUS_OK) fail(status, error);
      else take(error);
    },
    free(handle) {
      functions.free(handle);
    },
    createTestSession(options) {
      const create = functions.test_session_create;
      if (create === undefined)
        throw bridgeFailure(
          'NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE',
          'Flektor bridge library does not support testing sessions',
        );
      const handle: unknown[] = [null];
      const error: OutBuffer = { data: null, len: 0 };
      const status = create(options, options.byteLength, handle, error);
      if (status !== BRIDGE_STATUS_OK) return fail(status, error);
      take(error);
      if (handle[0] === null || handle[0] === undefined)
        throw new NativeBridgeStatusError(
          BRIDGE_STATUS_START_FAILED,
          'bridge returned a null test session handle',
        );
      return handle[0] as TestSessionBridgeHandle;
    },
    dispatchTestSession,
    async dispatchTestSessionAsync(handle, request) {
      const started = dispatchTestSession(
        handle,
        Buffer.from(
          JSON.stringify({
            method: 'dispatchAsyncStart',
            request: JSON.parse(new TextDecoder().decode(request)) as unknown,
          }),
          'utf8',
        ),
      ) as { ok?: boolean; value?: { dispatchId?: string } };
      if (started.ok !== true) return started;
      const dispatchId = started.value?.dispatchId;
      if (typeof dispatchId !== 'string')
        throw new NativeBridgeStatusError(
          BRIDGE_STATUS_PANIC,
          'native test session returned an invalid dispatch handle',
        );
      while (true) {
        await new Promise<void>((resolve) => setImmediate(resolve));
        const polled = dispatchTestSession(
          handle,
          Buffer.from(
            JSON.stringify({ method: 'dispatchAsyncPoll', dispatchId }),
            'utf8',
          ),
        ) as {
          ok?: boolean;
          value?: { pending?: boolean; response?: unknown };
        };
        if (polled.ok !== true) return polled;
        if (polled.value?.pending === true) continue;
        return polled.value?.response;
      }
    },
    freeTestSession(handle) {
      const free = functions.test_session_free;
      if (free === undefined)
        throw bridgeFailure(
          'NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE',
          'Flektor bridge library does not support testing sessions',
        );
      free(handle);
    },
  };
}
