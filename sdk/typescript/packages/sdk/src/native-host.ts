import { randomBytes } from 'node:crypto';
import { existsSync, readFileSync } from 'node:fs';
import { isIP } from 'node:net';
import { dirname, resolve } from 'node:path';
import {
  LOOPBACK_DEFAULT_STARTUP_TIMEOUT_MS,
  LOOPBACK_DEFAULT_STOP_DEADLINE_MS,
  LOOPBACK_MAX_OPTIONS_BYTES,
  LOOPBACK_MAX_STARTUP_TIMEOUT_MS,
} from '@flektor-io/contracts';
import type { LoopbackHost, LoopbackHostOptions } from './host.js';
import {
  loadNativeBridge,
  type BridgeHandle,
  type NativeBridge,
} from './native-bridge.js';
import {
  hostStartFailure,
  targetTripleForCurrentProcess,
  selectBridgeLibrary,
  bridgeFailure,
  NATIVE_BRIDGE_TEST_PROFILE,
  type PreparedBridge,
  type NativeBridgeProfile,
} from './native-host-package.js';
import {
  prepareBridgeLibrary,
  type ComponentBootstrap,
} from './native-runtime.js';
import {
  createHost,
  releaseHandle,
  startupStopError,
  throwIfStartupStopped,
  verifyInfo,
  waitForSignal,
} from './native-host-lifecycle.js';

export type NativeBridgeDependencies = {
  readonly assetRoot: string;
  readonly target: string;
  readonly sdkVersion: string;
  readonly loadBridge: (library: string) => NativeBridge;
  readonly prepareRuntime?: (
    bootstrap?: ComponentBootstrap,
    signal?: AbortSignal,
    profile?: NativeBridgeProfile,
  ) => Promise<PreparedBridge>;
};

export function defaultBridgeDependencies(): NativeBridgeDependencies {
  return {
    assetRoot: packagedAssetRoot(),
    target: targetTripleForCurrentProcess(),
    sdkVersion: findSdkVersion(),
    loadBridge: loadNativeBridge,
  };
}

export async function prepareProcessHost(
  bootstrap?: ComponentBootstrap,
  signal?: AbortSignal,
): Promise<string> {
  const override = process.env.FLEKTOR_ENGINE_HOST_BIN;
  if (override !== undefined) return resolve(override);
  const selected = await prepareBridgeLibrary(
    defaultBridgeDependencies(),
    bootstrap,
    signal,
  );
  if (selected.processHost === undefined)
    throw bridgeFailure(
      'NATIVE_BRIDGE_LIBRARY_MISSING',
      'the verified Flektor runtime asset does not include its process Host executable',
      undefined,
      'asset_missing',
    );
  return selected.processHost;
}

export async function startNativeTestSession(
  configuration: unknown,
  bootstrap?: ComponentBootstrap,
  signal?: AbortSignal,
  dependencies: NativeBridgeDependencies = defaultBridgeDependencies(),
): Promise<{
  dispatch(request: unknown): unknown;
  dispatchAsync(request: unknown): Promise<unknown>;
  close(): void;
}> {
  const packaged = selectBridgeLibrary(
    dependencies.assetRoot,
    dependencies.target,
    dependencies.sdkVersion,
    NATIVE_BRIDGE_TEST_PROFILE,
  );
  if (!packaged.entry.capabilities.includes('testing-session'))
    throw bridgeFailure(
      'NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE',
      'packaged Flektor runtime does not include engine-backed testing sessions',
    );
  const selected = await (dependencies.prepareRuntime === undefined
    ? prepareBridgeLibrary(
        dependencies,
        bootstrap,
        signal,
        NATIVE_BRIDGE_TEST_PROFILE,
      )
    : dependencies.prepareRuntime(
        bootstrap,
        signal,
        NATIVE_BRIDGE_TEST_PROFILE,
      ));
  const bridge = dependencies.loadBridge(selected.library);
  verifyInfo(bridge.info(), selected.entry, dependencies.target);
  if (!bridge.supportsTestSessions())
    throw bridgeFailure(
      'NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE',
      'packaged Flektor runtime does not include engine-backed testing sessions',
    );
  const handle = bridge.createTestSession(
    Buffer.from(JSON.stringify(configuration), 'utf8'),
  );
  let closed = false;
  return {
    dispatch(request) {
      if (closed)
        throw bridgeFailure(
          'NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE',
          'Flektor test session is closed',
        );
      return bridge.dispatchTestSession(
        handle,
        Buffer.from(JSON.stringify(request), 'utf8'),
      );
    },
    dispatchAsync(request) {
      if (closed)
        throw bridgeFailure(
          'NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE',
          'Flektor test session is closed',
        );
      return bridge.dispatchTestSessionAsync(
        handle,
        Buffer.from(JSON.stringify(request), 'utf8'),
      );
    },
    close() {
      if (closed) return;
      closed = true;
      try {
        bridge.dispatchTestSession(
          handle,
          Buffer.from('{"method":"close"}', 'utf8'),
        );
      } finally {
        bridge.freeTestSession(handle);
      }
    },
  };
}

export async function startNativeBridgeHost(
  options: LoopbackHostOptions = {},
  signal?: AbortSignal,
  dependencies: NativeBridgeDependencies = defaultBridgeDependencies(),
): Promise<LoopbackHost> {
  validateNativeLoopbackListeners(options.hostConfig);
  const timeoutMs =
    options.startupTimeoutMs ?? LOOPBACK_DEFAULT_STARTUP_TIMEOUT_MS;
  if (
    !Number.isInteger(timeoutMs) ||
    timeoutMs < 1 ||
    timeoutMs > LOOPBACK_MAX_STARTUP_TIMEOUT_MS
  )
    throw hostStartFailure(
      `Flektor local Host startup timeout must be 1-${LOOPBACK_MAX_STARTUP_TIMEOUT_MS} ms`,
    );
  const deadlineAt = globalThis.performance.now() + timeoutMs;
  const deadlineController = new AbortController();
  const deadlineTimer = setTimeout(() => deadlineController.abort(), timeoutMs);
  const startupSignal =
    signal === undefined
      ? deadlineController.signal
      : AbortSignal.any([signal, deadlineController.signal]);
  const { target } = dependencies;
  const startupId = options.startupId ?? randomBytes(16).toString('hex');
  if (startupId.length === 0 || startupId.length > 128) {
    clearTimeout(deadlineTimer);
    throw hostStartFailure(
      'Flektor local Host startup id must contain 1 to 128 characters',
    );
  }
  const token = options.token || randomBytes(64).toString('hex');
  const stopDeadlineMs =
    options.closeTimeoutMs ?? LOOPBACK_DEFAULT_STOP_DEADLINE_MS;

  try {
    const selected = await waitForSignal(
      Promise.resolve().then(() =>
        dependencies.prepareRuntime === undefined
          ? prepareBridgeLibrary(dependencies, options.bootstrap, startupSignal)
          : dependencies.prepareRuntime(options.bootstrap, startupSignal),
      ),
      startupSignal,
    ).catch((error: unknown) => {
      throw startupStopError(
        error,
        signal,
        deadlineController.signal,
        deadlineAt,
      );
    });
    throwIfStartupStopped(signal, deadlineController.signal, deadlineAt);

    const bridgeOptions: LoopbackHostOptions = { ...options };
    if (options.bootstrap !== undefined) {
      const { profile: _profile, ...nativeBootstrap } = options.bootstrap;
      bridgeOptions.bootstrap = nativeBootstrap;
    }
    const payload = Buffer.from(
      JSON.stringify({
        ...bridgeOptions,
        nativeProfile: options.bootstrap?.profile ?? 'runtime',
        startupId,
        token,
      }),
      'utf8',
    );
    if (payload.byteLength > LOOPBACK_MAX_OPTIONS_BYTES)
      throw hostStartFailure('Flektor local Host options are too large');
    const bridge = dependencies.loadBridge(selected.library);
    const info = bridge.info();
    verifyInfo(info, selected.entry, target);
    throwIfStartupStopped(signal, deadlineController.signal, deadlineAt);

    let cancellationSent = false;
    const cancel = (): void => {
      if (cancellationSent) return;
      cancellationSent = true;
      try {
        bridge.cancelStart(startupId);
      } catch {}
    };
    startupSignal.addEventListener('abort', cancel, { once: true });
    let startPromise: Promise<BridgeHandle>;
    try {
      startPromise = bridge.start(payload);
    } catch (error) {
      cancel();
      startupSignal.removeEventListener('abort', cancel);
      throw startupStopError(
        error,
        signal,
        deadlineController.signal,
        deadlineAt,
      );
    }
    let handle: BridgeHandle;
    try {
      handle = await waitForSignal(startPromise, startupSignal);
    } catch (error) {
      cancel();
      void startPromise.then(
        (lateHandle) => releaseHandle(bridge, lateHandle, stopDeadlineMs),
        () => undefined,
      );
      throw startupStopError(
        error,
        signal,
        deadlineController.signal,
        deadlineAt,
      );
    } finally {
      startupSignal.removeEventListener('abort', cancel);
    }
    if (startupSignal.aborted) {
      await releaseHandle(bridge, handle, stopDeadlineMs);
      throw startupStopError(
        startupSignal.reason,
        signal,
        deadlineController.signal,
        deadlineAt,
      );
    }
    try {
      const endpoint = bridge.read('endpoint', handle);
      const hostToken = bridge.read('token', handle);
      const adminEnabled =
        typeof options.hostConfig?.admin === 'object' &&
        options.hostConfig.admin !== null &&
        !Array.isArray(options.hostConfig.admin) &&
        options.hostConfig.admin.enabled === true;
      const adminEndpoint = adminEnabled
        ? bridge.read('admin_endpoint', handle)
        : undefined;
      const adminToken = adminEnabled
        ? bridge.read('admin_token', handle)
        : undefined;
      if (hostToken !== token || !endpoint.startsWith('http://127.0.0.1:'))
        throw hostStartFailure(
          'Flektor bridge returned an unexpected endpoint or token',
        );
      if (
        adminEnabled &&
        (!adminEndpoint?.startsWith('http://127.0.0.1:') ||
          adminToken === undefined ||
          adminToken === hostToken)
      )
        throw hostStartFailure(
          'Flektor bridge returned an unexpected admin endpoint or token',
        );
      throwIfStartupStopped(signal, deadlineController.signal, deadlineAt);
      return createHost(
        bridge,
        handle,
        endpoint,
        hostToken,
        adminEndpoint,
        adminToken,
        stopDeadlineMs,
      );
    } catch (error) {
      await releaseHandle(bridge, handle, stopDeadlineMs);
      throw startupStopError(
        error,
        signal,
        deadlineController.signal,
        deadlineAt,
      );
    }
  } finally {
    clearTimeout(deadlineTimer);
  }
}

function validateNativeLoopbackListeners(
  hostConfig: LoopbackHostOptions['hostConfig'],
): void {
  if (hostConfig === undefined) return;
  const listener = objectRecord(hostConfig.listener);
  if (listener !== undefined) {
    if (listener.allowNonLoopback === true)
      throw hostStartFailure(
        'Flektor native bridge listeners must remain loopback-only',
      );
    for (const field of ['grpcBind', 'httpBind'] as const) {
      const address = listener[field];
      if (address !== undefined && !isLoopbackSocketAddress(address))
        throw hostStartFailure(
          'Flektor native bridge listeners must remain loopback-only',
        );
    }
  }
  const admin = objectRecord(hostConfig.admin);
  if (
    admin?.enabled === true &&
    admin.listen !== undefined &&
    !isLoopbackSocketAddress(admin.listen)
  )
    throw hostStartFailure(
      'Flektor native bridge listeners must remain loopback-only',
    );
}

function objectRecord(value: unknown): Record<string, unknown> | undefined {
  if (typeof value !== 'object' || value === null || Array.isArray(value))
    return undefined;
  return value as Record<string, unknown>;
}

function isLoopbackSocketAddress(value: unknown): boolean {
  if (typeof value !== 'string') return false;
  const match = /^(?:\[([^\]]+)\]|([^:]+)):(\d+)$/.exec(value);
  if (match === null) return false;
  const host = match[1] ?? match[2];
  if (host === undefined) return false;
  if (isIP(host) === 4) return Number(host.split('.', 1)[0]) === 127;
  return isIP(host) === 6 && host === '::1';
}

function packagedAssetRoot(): string {
  const candidates = [
    resolve(import.meta.dirname, 'bin'),
    resolve(import.meta.dirname, '../dist/bin'),
  ];
  const found = candidates.find((candidate) =>
    existsSync(resolve(candidate, 'manifest.json')),
  );
  const fallback = candidates[0];
  if (fallback === undefined)
    throw new Error('Native bridge asset search has no candidate roots');
  return found ?? fallback;
}

function findSdkVersion(): string {
  let directory = resolve(import.meta.dirname);
  while (true) {
    const packageFile = resolve(directory, 'package.json');
    if (existsSync(packageFile)) {
      try {
        const packageJson = JSON.parse(readFileSync(packageFile, 'utf8')) as {
          name?: string;
          version?: string;
        };
        if (packageJson.name === '@flektor-io/sdk' && packageJson.version)
          return packageJson.version;
      } catch {}
    }
    const parent = dirname(directory);
    if (parent === directory) break;
    directory = parent;
  }
  throw hostStartFailure(
    'could not determine the installed @flektor-io/sdk package version',
  );
}
