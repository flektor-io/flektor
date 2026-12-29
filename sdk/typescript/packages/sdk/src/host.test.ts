import { mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { resolve } from 'node:path';
import { afterEach, expect, test } from 'bun:test';
import { FlektorError } from '@flektor-io/core';
import {
  BRIDGE_STATUS_INVALID_ARGUMENT,
  BRIDGE_STATUS_START_FAILED,
  BRIDGE_STATUS_TIMEOUT,
  NativeBridgeStatusError,
  type BridgeInfo,
} from './native-bridge.js';
import { startNativeBridgeHost } from './native-host.js';
import {
  NATIVE_BRIDGE_SUPPORTED_TARGETS,
  libraryFileName,
  processHostFileName,
  selectBridgeLibrary,
  targetTripleForCurrentProcess,
  type ProcessIdentity,
} from './native-host-package.js';
import {
  TARGET,
  cleanupRoots,
  createPackage as trackedCreatePackage,
  dependencies as trackedDependencies,
} from './native-bridge-test-support.js';
import {
  codeOf,
  fakeBridge,
  matchingInfo,
  rejectionCode,
} from './native-bridge-fake-test-support.js';

const testRoots: string[] = [];
const createPackage = (
  overrides?: Parameters<typeof trackedCreatePackage>[0],
) => trackedCreatePackage(overrides, testRoots);
const dependencies = (
  bridge: Parameters<typeof trackedDependencies>[0],
  root?: string,
) => trackedDependencies(bridge, testRoots, root);

afterEach(() => cleanupRoots(testRoots));

test('selects and verifies the exact packaged target', () => {
  const root = createPackage();

  const selected = selectBridgeLibrary(root, TARGET, '1.0.0');

  expect(selected.payloadRoot).toBe(resolve(root, '..', 'native-host'));
  expect(
    selected.manifest.entries.filter(
      (entry) => entry.target === TARGET && entry.profile === 'runtime',
    ),
  ).toHaveLength(1);
});

test('reports missing or malformed runtime asset metadata as library missing', () => {
  const corrupt = createPackage({ checksum: 'short' });
  const absent = createPackage({ skipLibrary: true });
  const wrongTarget = createPackage({
    target: NATIVE_BRIDGE_SUPPORTED_TARGETS[1],
  });
  const noManifest = mkdtempSync(resolve(tmpdir(), 'flektor-bridge-empty-'));
  testRoots.push(noManifest);

  const codes = [corrupt, absent, wrongTarget, noManifest].map((root) =>
    codeOf(() => selectBridgeLibrary(root, TARGET, '1.0.0')),
  );

  expect(codes).toEqual(Array(4).fill('NATIVE_BRIDGE_LIBRARY_MISSING'));
});

test('distinguishes ABI, contract, and unsupported target failures', () => {
  const cases: Array<[Record<string, unknown>, string]> = [
    [{ abiVersion: 1 }, 'NATIVE_BRIDGE_ABI_INCOMPATIBLE'],
    [{ bridge: 'other' }, 'NATIVE_BRIDGE_ABI_INCOMPATIBLE'],
    [{ schemaVersion: 1 }, 'NATIVE_BRIDGE_ABI_INCOMPATIBLE'],
    [{ sdkVersion: '0.9.0' }, 'NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE'],
    [{ contractVersion: '2.0.0' }, 'NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE'],
    [{ compatibleSdkMajor: 9 }, 'NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE'],
  ];

  for (const [manifest, expected] of cases) {
    const root = createPackage({ manifest });
    expect(codeOf(() => selectBridgeLibrary(root, TARGET, '1.0.0'))).toBe(
      expected,
    );
  }
  expect(
    codeOf(() =>
      selectBridgeLibrary(
        createPackage(),
        'x86_64-unknown-linux-uclibc',
        '1.0.0',
      ),
    ),
  ).toBe('NATIVE_BRIDGE_TARGET_UNSUPPORTED');
  const muslTarget = 'x86_64-unknown-linux-musl';
  const muslPackage = createPackage({ target: muslTarget });
  expect(
    selectBridgeLibrary(muslPackage, muslTarget, '1.0.0').payloadRoot,
  ).toBe(resolve(muslPackage, '..', 'native-host'));
});

test('rejects invalid target matrices and unsafe asset paths', () => {
  const base = createPackage();
  const entry = JSON.parse(readFileSync(resolve(base, 'manifest.json'), 'utf8'))
    .entries[0] as Record<string, unknown>;
  const payload = entry.payload as Record<string, Record<string, unknown>>;
  const manifests: Array<Record<string, unknown>> = [
    { supportedTargets: ['unknown'] },
    { supportedTargets: [TARGET, TARGET] },
    { profiles: ['runtime', 'testing'] },
    { entries: 'not-a-list' },
    { entries: [entry, entry] },
    {
      entries: [
        {
          ...entry,
          payload: { ...payload, library: { ...payload.library, bytes: 0 } },
        },
      ],
    },
    {
      entries: [
        {
          ...entry,
          payload: {
            ...payload,
            library: { ...payload.library, sha256: 'short' },
          },
        },
      ],
    },
    {
      entries: [
        {
          ...entry,
          payload: {
            ...payload,
            library: { ...payload.library, file: '../escape.br' },
          },
        },
      ],
    },
    {
      entries: [
        {
          ...entry,
          payload: {
            ...payload,
            library: { ...payload.library, file: '/absolute.br' },
          },
        },
      ],
    },
    {
      entries: [
        {
          ...entry,
          payload: {
            ...payload,
            library: { ...payload.library, file: `payload/${TARGET}/other.br` },
          },
        },
      ],
    },
    {
      entries: [
        {
          ...entry,
          payload: {
            ...payload,
            library: {
              ...payload.library,
              file: `payload/${TARGET}/../escape.br`,
            },
          },
        },
      ],
    },
    { entries: [null] },
  ];

  const codes = manifests.map((manifest) =>
    codeOf(() =>
      selectBridgeLibrary(createPackage({ manifest }), TARGET, '1.0.0'),
    ),
  );

  expect(codes).toEqual(
    Array(manifests.length).fill('NATIVE_BRIDGE_LIBRARY_MISSING'),
  );
});

test('requires logical profiles to share the same universal artifact identity', () => {
  const root = createPackage();
  const manifestPath = resolve(root, 'manifest.json');
  const manifest = JSON.parse(readFileSync(manifestPath, 'utf8')) as {
    entries: Array<Record<string, unknown>>;
    [key: string]: unknown;
  };
  const entries = manifest.entries.map((entry) =>
    entry.profile === 'testing'
      ? { ...entry, librarySha256: 'd'.repeat(64) }
      : entry,
  );
  writeFileSync(manifestPath, JSON.stringify({ ...manifest, entries }));

  expect(codeOf(() => selectBridgeLibrary(root, TARGET, '1.0.0'))).toBe(
    'NATIVE_BRIDGE_LIBRARY_MISSING',
  );
});

test('selects profile capabilities over one shared target payload', () => {
  const root = createPackage();

  const runtime = selectBridgeLibrary(root, TARGET, '1.0.0', 'runtime');
  const service = selectBridgeLibrary(root, TARGET, '1.0.0', 'service');

  expect(runtime.entry.payload.library.file).toBe(
    service.entry.payload.library.file,
  );
  expect(runtime.entry.capabilities).not.toContain('decimal');
  expect(runtime.entry.capabilities).not.toContain('telemetry-otlp');
  expect(service.entry.capabilities).toContain('decimal');
  expect(service.entry.capabilities).toContain('telemetry-otlp');
});

test('rejects service capabilities declared for the runtime profile', () => {
  const root = createPackage();
  const manifestPath = resolve(root, 'manifest.json');
  const manifest = JSON.parse(readFileSync(manifestPath, 'utf8')) as {
    entries: Array<Record<string, unknown>>;
    [key: string]: unknown;
  };
  const entries = manifest.entries.map((entry) =>
    entry.profile === 'runtime'
      ? {
          ...entry,
          capabilities: [...(entry.capabilities as string[]), 'decimal'],
        }
      : entry,
  );
  writeFileSync(manifestPath, JSON.stringify({ ...manifest, entries }));

  expect(codeOf(() => selectBridgeLibrary(root, TARGET, '1.0.0'))).toBe(
    'NATIVE_BRIDGE_LIBRARY_MISSING',
  );
});

test('maps process identity to an exact target and rejects unsupported platforms', () => {
  const mapped = [
    targetTripleForCurrentProcess({
      platform: 'darwin',
      arch: 'arm64',
      macosKernelVersion: '24.0.0',
    }),
    targetTripleForCurrentProcess({ platform: 'win32', arch: 'x64' }),
    targetTripleForCurrentProcess({
      platform: 'linux',
      arch: 'x64',
      libc: 'glibc',
      glibcVersion: '2.28',
    }),
    targetTripleForCurrentProcess({
      platform: 'linux',
      arch: 'arm64',
      libc: 'glibc',
      glibcVersion: '2.28',
    }),
    targetTripleForCurrentProcess({
      platform: 'linux',
      arch: 'x64',
      libc: 'musl',
    }),
    targetTripleForCurrentProcess({
      platform: 'linux',
      arch: 'arm64',
      libc: 'musl',
    }),
  ];

  expect(mapped).toEqual([
    'aarch64-apple-darwin',
    'x86_64-pc-windows-msvc',
    'x86_64-unknown-linux-gnu',
    'aarch64-unknown-linux-gnu',
    'x86_64-unknown-linux-musl',
    'aarch64-unknown-linux-musl',
  ]);
  for (const [identity, reason] of [
    [
      { platform: 'linux', arch: 'x64', libc: 'glibc', glibcVersion: '2.27' },
      'glibc_version',
    ],
    [
      { platform: 'darwin', arch: 'arm64', macosKernelVersion: '23.6.0' },
      'macos_version',
    ],
  ] as const) {
    try {
      targetTripleForCurrentProcess(identity);
      throw new Error('expected an unsupported platform error');
    } catch (error) {
      expect(error).toMatchObject({
        code: 'NATIVE_BRIDGE_UNSUPPORTED_PLATFORM',
        details: { reason },
      });
    }
  }
  expect(
    targetTripleForCurrentProcess({
      platform: 'linux',
      arch: 'x64',
      libc: 'glibc',
      glibcVersion: '2.39',
    }),
  ).toBe('x86_64-unknown-linux-gnu');
  const unsupportedIdentities: ProcessIdentity[] = [
    { platform: 'linux', arch: 'x64' },
    { platform: 'linux', arch: 'ia32', libc: 'glibc' },
    { platform: 'darwin', arch: 'x64', macosKernelVersion: '24.0.0' },
    { platform: 'win32', arch: 'arm64' },
    { platform: 'freebsd', arch: 'x64' },
  ];
  for (const identity of unsupportedIdentities)
    expect(codeOf(() => targetTripleForCurrentProcess(identity))).toBe(
      'NATIVE_BRIDGE_TARGET_UNSUPPORTED',
    );
  expect(libraryFileName('x86_64-unknown-linux-musl')).toBe(
    'libflektor_host_loopback.so',
  );
  expect(processHostFileName('aarch64-unknown-linux-musl')).toBe(
    'flektor-process-host',
  );
  expect(libraryFileName('aarch64-pc-windows-msvc')).toBe(
    'flektor_host_loopback.dll',
  );
  expect(libraryFileName('x86_64-unknown-linux-gnu')).toBe(
    'libflektor_host_loopback.so',
  );
});

test('starts after verifying the library identity and exposes endpoint and token', async () => {
  const bridge = fakeBridge();

  const host = await startNativeBridgeHost(
    { startupId: 'startup-1' },
    undefined,
    dependencies(bridge),
  );

  expect(host.endpoint).toBe('http://127.0.0.1:4242');
  expect(host.token).toHaveLength(128);
  expect(host.connection).toEqual({
    endpoint: host.endpoint,
    token: host.token,
  });
  expect(bridge.options?.startupId).toBe('startup-1');
});

test('delegates signed component bootstrap to Rust, not npm connector metadata', async () => {
  const bridge = fakeBridge();
  const assetRoot = createPackage();
  writeFileSync(
    resolve(assetRoot, 'package.json'),
    JSON.stringify({
      name: '@flektor-io/sdk',
      version: '1.0.0',
      flektor: {
        connectorInventory: {
          registry: 'official',
          signature: 'untrusted npm metadata',
        },
      },
    }),
  );
  const bootstrap = {
    project: 'flektor.json',
    componentCache: '.flektor/components',
    offline: true,
  };

  const host = await startNativeBridgeHost(
    { bootstrap },
    undefined,
    dependencies(bridge, assetRoot),
  );

  expect(bridge.options?.bootstrap).toEqual(bootstrap);
  expect(bridge.options?.hostConfig).toBeUndefined();
  expect(bridge.options?.bootstrap).not.toHaveProperty('signature');
  expect(bridge.options?.bootstrap).not.toHaveProperty('connectorInventory');
  expect(
    selectBridgeLibrary(assetRoot, TARGET, '1.0.0').manifest,
  ).not.toHaveProperty('connectorInventory');
  expect(bridge.events).toEqual(['start']);
  await host.stop();
});

test('exposes separate admin endpoint and token when enabled', async () => {
  const bridge = fakeBridge();
  const host = await startNativeBridgeHost(
    { hostConfig: { admin: { enabled: true } } },
    undefined,
    dependencies(bridge),
  );

  expect(host.adminEndpoint).toBe('http://127.0.0.1:4243');
  expect(host.adminToken).toBe('admin-test-token');
  expect(host.adminToken).not.toBe(host.token);
  expect(bridge.options?.hostConfig).toEqual({ admin: { enabled: true } });
});

test('refuses a library whose identity does not match the manifest', async () => {
  const cases: Array<[Partial<BridgeInfo>, string]> = [
    [{ abiVersion: 9 }, 'NATIVE_BRIDGE_ABI_INCOMPATIBLE'],
    [{ bridge: 'other' }, 'NATIVE_BRIDGE_ABI_INCOMPATIBLE'],
    [{ abiMinor: 1.5 }, 'NATIVE_BRIDGE_ABI_INCOMPATIBLE'],
    [{ contractVersion: '9.9.9' }, 'NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE'],
    [{ sdkVersion: '9.9.9' }, 'NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE'],
    [{ sourceRevision: 'not-hex' }, 'NATIVE_BRIDGE_CONTRACT_INCOMPATIBLE'],
    [
      { targetTriple: 'x86_64-apple-darwin' },
      'NATIVE_BRIDGE_TARGET_UNSUPPORTED',
    ],
  ];

  for (const [overrides, expected] of cases) {
    const bridge = fakeBridge(matchingInfo(overrides));
    expect(
      await rejectionCode(
        startNativeBridgeHost({}, undefined, dependencies(bridge)),
      ),
    ).toBe(expected);
    expect(bridge.events).toEqual([]);
  }
});

test('rejects a runtime whose source revision differs from its signed manifest', async () => {
  const bridge = fakeBridge(
    matchingInfo({ sourceRevision: '0123456789abcdef' }),
  );
  const outcome = await startNativeBridgeHost(
    {},
    undefined,
    dependencies(bridge),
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

test('validates options before starting the Host', async () => {
  const invalid: Array<Record<string, unknown>> = [
    { startupTimeoutMs: 0 },
    { startupTimeoutMs: 300_001 },
    { startupTimeoutMs: 1.5 },
    { startupId: 'x'.repeat(129) },
    { startupId: '' },
    { egressOrigins: ['x'.repeat(70_000)] },
  ];

  for (const options of invalid) {
    const bridge = fakeBridge();
    expect(
      await rejectionCode(
        startNativeBridgeHost(options, undefined, dependencies(bridge)),
      ),
    ).toBe('HOST_START_FAILED');
    expect(bridge.events).toEqual([]);
  }
});

test('maps native start failures and timeouts to typed Host errors', async () => {
  const timeout = fakeBridge();
  timeout.startError = new NativeBridgeStatusError(
    BRIDGE_STATUS_START_FAILED,
    'loopback host startup exceeded 5 ms',
  );
  const failed = fakeBridge();
  failed.startError = new NativeBridgeStatusError(
    BRIDGE_STATUS_INVALID_ARGUMENT,
    'invalid options',
  );
  const unexpected = fakeBridge();
  unexpected.startError = new Error('boom');

  const codes = await Promise.all(
    [timeout, failed, unexpected].map((bridge) =>
      rejectionCode(startNativeBridgeHost({}, undefined, dependencies(bridge))),
    ),
  );

  expect(codes).toEqual([
    'HOST_START_TIMEOUT',
    'HOST_START_FAILED',
    'HOST_START_FAILED',
  ]);
});

test('releases the handle when the bridge returns an unexpected token or endpoint', async () => {
  const wrongToken = fakeBridge();
  wrongToken.token = 'wrong';
  const wrongEndpoint = fakeBridge();
  wrongEndpoint.endpoint = 'http://example.com';

  const codes = await Promise.all(
    [wrongToken, wrongEndpoint].map((bridge) =>
      rejectionCode(startNativeBridgeHost({}, undefined, dependencies(bridge))),
    ),
  );

  expect(codes).toEqual(['HOST_START_FAILED', 'HOST_START_FAILED']);
  expect(wrongToken.events).toEqual(['start', 'stop', 'free']);
  expect(wrongEndpoint.events).toEqual(['start', 'stop', 'free']);
});

test('cancels a pending startup through the abort signal', async () => {
  const bridge = fakeBridge();
  bridge.release = () => {};
  const controller = new AbortController();

  const pending = startNativeBridgeHost(
    { startupId: 'startup-cancel' },
    controller.signal,
    dependencies(bridge),
  );
  await Bun.sleep(5);
  controller.abort();

  expect(await rejectionCode(pending)).toBe('HOST_START_CANCELLED');
  expect(bridge.events).toContain('cancel:startup-cancel');
});

test('does not start when the signal is already aborted', async () => {
  const bridge = fakeBridge();
  const controller = new AbortController();
  controller.abort();

  const code = await rejectionCode(
    startNativeBridgeHost({}, controller.signal, dependencies(bridge)),
  );

  expect(code).toBe('HOST_START_CANCELLED');
  expect(bridge.events).toEqual([]);
});

test('stop is idempotent, releases the handle once, and reports a shutdown timeout', async () => {
  const bridge = fakeBridge();
  const host = await startNativeBridgeHost({}, undefined, dependencies(bridge));

  await Promise.all([host.stop(), host.stop()]);
  await host.stop();

  expect(bridge.events.filter((event) => event === 'stop')).toHaveLength(1);
  expect(bridge.events.filter((event) => event === 'free')).toHaveLength(1);

  const stuck = fakeBridge();
  stuck.stopError = new NativeBridgeStatusError(
    BRIDGE_STATUS_TIMEOUT,
    'still stopping',
  );
  const stuckHost = await startNativeBridgeHost(
    {},
    undefined,
    dependencies(stuck),
  );
  expect(await rejectionCode(stuckHost.stop())).toBe(
    'EMBEDDED_SHUTDOWN_TIMEOUT',
  );
  expect(stuck.events.at(-1)).toBe('free');

  const broken = fakeBridge();
  broken.stopError = new Error('broken');
  const brokenHost = await startNativeBridgeHost(
    {},
    undefined,
    dependencies(broken),
  );
  expect(await rejectionCode(brokenHost.stop())).toBe(
    'EMBEDDED_SHUTDOWN_FAILED',
  );
});
