import { existsSync } from 'node:fs';
import { resolve } from 'node:path';
import { afterEach, expect, test } from 'bun:test';
import { FlektorError } from '@flektor-io/core';
import {
  BRIDGE_STATUS_INVALID_ARGUMENT,
  NativeBridgeStatusError,
  loadNativeBridge,
} from './native-bridge.js';
import {
  defaultBridgeDependencies,
  startNativeTestSession,
  startNativeBridgeHost,
} from './native-host.js';
import { prepareBridgeLibrary } from './native-runtime.js';
import {
  cleanupRoots,
  createPackage as trackedCreatePackage,
  dependencies as trackedDependencies,
} from './native-bridge-test-support.js';
import {
  codeOf,
  fakeBridge,
  matchingInfo,
} from './native-bridge-fake-test-support.js';

const testRoots: string[] = [];
const createPackage = (
  overrides?: Parameters<typeof trackedCreatePackage>[0],
) => trackedCreatePackage(overrides, testRoots);
const dependencies = (
  bridge: Parameters<typeof trackedDependencies>[0],
  root?: string,
) => trackedDependencies(bridge, testRoots, root);

test('a missing library file is reported as library missing', () => {
  expect(
    codeOf(() =>
      loadNativeBridge('/nonexistent/libflektor_host_loopback.dylib'),
    ),
  ).toBe('NATIVE_BRIDGE_LIBRARY_MISSING');
});

const systemLibrary =
  process.platform === 'darwin'
    ? '/usr/lib/libSystem.B.dylib'
    : process.platform === 'win32'
      ? 'kernel32.dll'
      : 'libc.so.6';

test('a library without the bridge exports is reported as ABI incompatible', () => {
  expect(codeOf(() => loadNativeBridge(systemLibrary))).toBe(
    'NATIVE_BRIDGE_ABI_INCOMPATIBLE',
  );
});

const packaged = (() => {
  try {
    const bridgeDependencies = defaultBridgeDependencies();
    return existsSync(resolve(bridgeDependencies.assetRoot, 'manifest.json'))
      ? bridgeDependencies
      : undefined;
  } catch {
    return undefined;
  }
})();

afterEach(() => cleanupRoots(testRoots));

test('native test session selects the testing row from the shared artifact and frees its handle once', async () => {
  // Arrange
  const bridge = fakeBridge(matchingInfo());
  const selectedProfiles: string[] = [];
  const base = dependencies(bridge);
  const prepareRuntime = base.prepareRuntime;
  if (prepareRuntime === undefined)
    throw new Error('Native runtime preparation is required for this test');
  const dependenciesWithProfileCapture: typeof base = {
    ...base,
    prepareRuntime: async (bootstrap, signal, profile) => {
      selectedProfiles.push(profile ?? 'runtime');
      return await prepareRuntime(bootstrap, signal, profile);
    },
  };
  const session = await startNativeTestSession(
    { seed: 12 },
    undefined,
    undefined,
    dependenciesWithProfileCapture,
  );

  // Act
  const response = session.dispatch({ method: 'clock' });
  session.close();
  session.close();

  // Assert
  expect(bridge.events).toEqual([
    'test-session-create',
    'test-session-dispatch',
    'test-session-dispatch',
    'test-session-free',
  ]);
  expect(selectedProfiles).toEqual(['testing']);
  expect(bridge.testSessionRequests).toEqual([
    { method: 'clock' },
    { method: 'close' },
  ]);
  expect(response).toEqual({ ok: true, value: { method: 'clock' } });
});

test('startup timeout bounds native runtime preparation', async () => {
  const bridge = fakeBridge();
  const base = dependencies(bridge, createPackage());
  const slow = {
    ...base,
    prepareRuntime: async () => await new Promise<never>(() => {}),
  };

  const outcome = await startNativeBridgeHost(
    { startupTimeoutMs: 15 },
    undefined,
    slow,
  ).then(
    () => 'no error',
    (error: unknown) => error,
  );

  expect(outcome).toBeInstanceOf(FlektorError);
  expect((outcome as FlektorError).code).toBe('HOST_START_TIMEOUT');
  expect(bridge.events).toEqual([]);
});

test('loaded bridge source revision must match the selected package entry', async () => {
  const bridge = fakeBridge(
    matchingInfo({ sourceRevision: 'fedcba9876543210' }),
  );
  const packageRoot = createPackage();

  const outcome = await startNativeBridgeHost(
    {},
    undefined,
    dependencies(bridge, packageRoot),
  ).then(
    () => 'no error',
    (error: unknown) => error,
  );

  expect(outcome).toBeInstanceOf(FlektorError);
  expect((outcome as FlektorError).code).toBe(
    'NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE',
  );
  expect(bridge.events).toEqual([]);
});

test('rejects remote native listener options before preparing or binding', async () => {
  const bridge = fakeBridge();
  const base = dependencies(bridge, createPackage());
  const prepareRuntime = base.prepareRuntime;
  if (prepareRuntime === undefined)
    throw new Error('Native runtime preparation is required for this test');
  let prepared = false;
  const dependenciesWithSpy = {
    ...base,
    prepareRuntime: async () => {
      prepared = true;
      return await prepareRuntime();
    },
  };

  const outcome = await startNativeBridgeHost(
    { hostConfig: { listener: { grpcBind: '0.0.0.0:4321' } } },
    undefined,
    dependenciesWithSpy,
  ).then(
    () => 'no error',
    (error: unknown) => error,
  );

  expect(outcome).toBeInstanceOf(FlektorError);
  expect((outcome as FlektorError).code).toBe('HOST_START_FAILED');
  expect(prepared).toBe(false);
  expect(bridge.events).toEqual([]);
});

test('rejects a non-loopback admin endpoint returned by the native bridge', async () => {
  const bridge = fakeBridge();
  bridge.adminEndpoint = 'http://0.0.0.0:4243';

  const outcome = await startNativeBridgeHost(
    { hostConfig: { admin: { enabled: true } } },
    undefined,
    dependencies(bridge, createPackage()),
  ).then(
    () => 'no error',
    (error: unknown) => error,
  );

  expect(outcome).toBeInstanceOf(FlektorError);
  expect((outcome as FlektorError).code).toBe('HOST_START_FAILED');
  expect(bridge.events).toEqual(['start', 'stop', 'free']);
});

const nativeTest = packaged === undefined ? test.skip : test;

async function reachable(endpoint: string): Promise<boolean> {
  try {
    await fetch(endpoint, { signal: AbortSignal.timeout(1000) });
    return true;
  } catch {
    return false;
  }
}

nativeTest(
  'the packaged library starts an in-process Host and stops it repeatably',
  async () => {
    const host = await startNativeBridgeHost({}, undefined, packaged);
    const reachableWhileRunning = await reachable(host.endpoint);

    await Promise.all([host.stop(), host.stop()]);
    await host.stop();

    expect(reachableWhileRunning).toBe(true);
    expect(await reachable(host.endpoint)).toBe(false);
  },
);

nativeTest('hosts started concurrently are independent', async () => {
  const hosts = await Promise.all(
    [1, 2, 3].map(() => startNativeBridgeHost({}, undefined, packaged)),
  );

  const endpoints = new Set(hosts.map((host) => host.endpoint));
  await Promise.all(hosts.map((host) => host.stop()));

  expect(endpoints.size).toBe(3);
});

nativeTest(
  'the native bridge rejects malformed options with a typed status',
  async () => {
    if (packaged === undefined)
      throw new Error(
        'Native bridge package assets are required for this test',
      );
    const prepared = await prepareBridgeLibrary(packaged);
    const bridge = loadNativeBridge(prepared.library);

    const start = bridge.start(Buffer.from('not json'));

    await expect(start).rejects.toBeInstanceOf(NativeBridgeStatusError);
    await expect(start).rejects.toMatchObject({
      status: BRIDGE_STATUS_INVALID_ARGUMENT,
    });
    expect(() => bridge.cancelStart('never-started')).not.toThrow();
    expect(() => bridge.cancelStart('')).toThrow(NativeBridgeStatusError);
  },
);

nativeTest(
  'cancelling a real pending startup frees its id and fails the start',
  async () => {
    const controller = new AbortController();

    const pending = startNativeBridgeHost(
      { startupId: 'ts-real-cancel' },
      controller.signal,
      packaged,
    );
    controller.abort();
    const outcome = await pending.then(
      (host) => host,
      (error: unknown) => error,
    );

    if (outcome instanceof FlektorError)
      expect(outcome.code).toBe('HOST_START_CANCELLED');
    else await (outcome as { stop(): Promise<void> }).stop();
    const again = await startNativeBridgeHost(
      { startupId: 'ts-real-cancel' },
      undefined,
      packaged,
    );
    await again.stop();
  },
);
