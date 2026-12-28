import { FlektorError } from '@flektor-io/core';
import { BRIDGE_ABI_MAJOR, BRIDGE_ABI_MINOR } from '@flektor-io/contracts';
import type { LoopbackHost } from './host.js';
import {
  BRIDGE_STATUS_INVALID_ARGUMENT,
  BRIDGE_STATUS_TIMEOUT,
  NativeBridgeStatusError,
  type BridgeHandle,
  type BridgeInfo,
  type NativeBridge,
} from './native-bridge.js';
import {
  bridgeFailure,
  NATIVE_BRIDGE_CONTRACT_VERSION,
  NATIVE_BRIDGE_ID,
  type NativeBridgeAsset,
} from './native-host-package.js';

export async function waitForSignal<T>(
  operation: Promise<T>,
  signal: AbortSignal,
): Promise<T> {
  if (signal.aborted)
    throw signal.reason ?? new Error('Flektor startup was cancelled');
  return new Promise<T>((resolve, reject) => {
    const onAbort = (): void => {
      cleanup();
      reject(signal.reason ?? new Error('Flektor startup was cancelled'));
    };
    const cleanup = (): void => signal.removeEventListener('abort', onAbort);
    signal.addEventListener('abort', onAbort, { once: true });
    operation.then(
      (value) => {
        cleanup();
        resolve(value);
      },
      (error: unknown) => {
        cleanup();
        reject(error);
      },
    );
  });
}

export function throwIfStartupStopped(
  callerSignal: AbortSignal | undefined,
  deadlineSignal: AbortSignal,
  deadlineAt: number,
): void {
  if (callerSignal?.aborted) throw startCancelled(callerSignal.reason);
  if (deadlineSignal.aborted || globalThis.performance.now() >= deadlineAt)
    throw startupTimeout();
}

export function startupStopError(
  error: unknown,
  callerSignal: AbortSignal | undefined,
  deadlineSignal: AbortSignal,
  deadlineAt: number,
): unknown {
  if (callerSignal?.aborted) return startCancelled(error);
  if (deadlineSignal.aborted || globalThis.performance.now() >= deadlineAt)
    return startupTimeout(error);
  return startFailure(error);
}

function startupTimeout(cause?: unknown): FlektorError {
  return new FlektorError(
    'HOST_START_TIMEOUT',
    'local Host startup exceeded its configured deadline',
    undefined,
    cause === undefined ? undefined : { cause },
  );
}

export async function releaseHandle(
  bridge: NativeBridge,
  handle: BridgeHandle,
  stopDeadlineMs: number,
): Promise<void> {
  try {
    await bridge.stop(handle, stopDeadlineMs);
  } catch {}
  try {
    bridge.free(handle);
  } catch {}
}

export function createHost(
  bridge: NativeBridge,
  handle: BridgeHandle,
  endpoint: string,
  token: string,
  adminEndpoint: string | undefined,
  adminToken: string | undefined,
  stopDeadlineMs: number,
): LoopbackHost {
  let stopping: Promise<void> | undefined;
  return {
    endpoint,
    token,
    ...(adminEndpoint === undefined ? {} : { adminEndpoint }),
    ...(adminToken === undefined ? {} : { adminToken }),
    connection: { endpoint, token },
    async workflowCircuitBreakerControl(request) {
      const dispatch = bridge.workflowCircuitBreakerControl;
      if (dispatch === undefined)
        throw bridgeFailure(
          'NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE',
          'Flektor bridge library does not support workflow circuit-breaker control',
        );
      try {
        return await dispatch(
          handle,
          new TextEncoder().encode(JSON.stringify(request)),
        );
      } catch (error) {
        if (error instanceof NativeBridgeStatusError) {
          try {
            const envelope = JSON.parse(error.message);
            if (envelope?.scope === 'engine')
              throw FlektorError.fromEnvelope(envelope, { cause: error });
          } catch (cause) {
            if (cause instanceof FlektorError) throw cause;
          }
        }
        throw error;
      }
    },
    stop() {
      stopping ??= (async () => {
        try {
          await bridge.stop(handle, stopDeadlineMs);
        } catch (error) {
          throw stopFailure(error);
        } finally {
          bridge.free(handle);
        }
      })();
      return stopping;
    },
  };
}

export function verifyInfo(
  info: BridgeInfo,
  entry: NativeBridgeAsset,
  target: string,
): void {
  if (
    info.bridge !== NATIVE_BRIDGE_ID ||
    info.abiVersion !== BRIDGE_ABI_MAJOR ||
    !Number.isInteger(info.abiMinor) ||
    info.abiMinor < BRIDGE_ABI_MINOR
  )
    throw bridgeFailure(
      'NATIVE_BRIDGE_ABI_INCOMPATIBLE',
      'Flektor bridge library ABI does not match the packaged SDK',
    );
  if (
    info.contractVersion !== NATIVE_BRIDGE_CONTRACT_VERSION ||
    info.sdkVersion !== entry.runtimeVersion ||
    info.sourceRevision !== entry.sourceRevision ||
    info.profile !== entry.artifactProfile ||
    !sameCapabilities(info.capabilities, entry.artifactCapabilities)
  )
    throw bridgeFailure(
      'NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE',
      'Flektor bridge library version, contract, profile, or capabilities do not match the selected runtime',
    );
  if (info.targetTriple !== target)
    throw bridgeFailure(
      'NATIVE_BRIDGE_TARGET_UNSUPPORTED',
      'Flektor bridge library was built for a different target',
    );
}

function sameCapabilities(
  actual: readonly string[],
  expected: readonly string[],
): boolean {
  if (!Array.isArray(actual) || !Array.isArray(expected)) return false;
  const actualSet = new Set(actual);
  const expectedSet = new Set(expected);
  return (
    actualSet.size === actual.length &&
    actualSet.size === expectedSet.size &&
    [...actualSet].every((capability) => expectedSet.has(capability))
  );
}

function startCancelled(cause?: unknown): FlektorError {
  return new FlektorError(
    'HOST_START_CANCELLED',
    'local Host startup was cancelled',
    undefined,
    cause === undefined ? undefined : { cause },
  );
}

function startFailure(error: unknown): FlektorError {
  if (error instanceof FlektorError) return error;
  const message = error instanceof Error ? error.message : String(error);
  if (error instanceof NativeBridgeStatusError && message.length <= 64 * 1024) {
    try {
      const envelope = JSON.parse(message);
      if (envelope?.scope === 'engine')
        return FlektorError.fromEnvelope(envelope, { cause: error });
    } catch {}
  }
  const code =
    error instanceof NativeBridgeStatusError &&
    error.status === BRIDGE_STATUS_INVALID_ARGUMENT
      ? 'HOST_START_FAILED'
      : /timeout|exceeded/i.test(message)
        ? 'HOST_START_TIMEOUT'
        : 'HOST_START_FAILED';
  return new FlektorError(code, message, undefined, { cause: error });
}

function stopFailure(error: unknown): FlektorError {
  const message = error instanceof Error ? error.message : String(error);
  const timedOut =
    error instanceof NativeBridgeStatusError &&
    error.status === BRIDGE_STATUS_TIMEOUT;
  return new FlektorError(
    timedOut ? 'EMBEDDED_SHUTDOWN_TIMEOUT' : 'EMBEDDED_SHUTDOWN_FAILED',
    message,
    undefined,
    { cause: error },
  );
}
