import { createHash } from 'node:crypto';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { resolve } from 'node:path';
import { FlektorError } from '@flektor-io/core';
import {
  BRIDGE_STATUS_START_FAILED,
  NativeBridgeStatusError,
  type BridgeHandle,
  type BridgeInfo,
  type NativeBridge,
} from './native-bridge.js';
import type { NativeBridgeDependencies } from './native-host.js';
import {
  NATIVE_BRIDGE_ABI_VERSION,
  NATIVE_BRIDGE_ABI_MINOR,
  NATIVE_BRIDGE_ARTIFACT_CAPABILITIES,
  NATIVE_BRIDGE_ARTIFACT_PROFILE,
  NATIVE_BRIDGE_CONTRACT_VERSION,
  NATIVE_BRIDGE_ID,
  NATIVE_BRIDGE_MANIFEST_SCHEMA_VERSION,
  NATIVE_BRIDGE_PROFILES,
  NATIVE_BRIDGE_SUPPORTED_TARGETS,
  libraryFileName,
  processHostFileName,
  selectBridgeLibrary,
} from './native-host-package.js';

export const TARGET = NATIVE_BRIDGE_SUPPORTED_TARGETS[0];
export const REVISION = 'abcdef0123456789';

export function cleanupRoots(roots: string[]): void {
  for (const root of roots.splice(0))
    rmSync(root, { recursive: true, force: true });
}

export type PackageOverrides = {
  target?: string;
  checksum?: string;
  manifest?: Record<string, unknown>;
  asset?: string;
  skipLibrary?: boolean;
};

export function createPackage(
  overrides: PackageOverrides = {},
  roots: string[],
): string {
  const root = mkdtempSync(resolve(tmpdir(), 'flektor-bridge-test-'));
  roots.push(root);
  const target = overrides.target ?? TARGET;
  const profiles = NATIVE_BRIDGE_PROFILES;
  const bytes = Buffer.from('bridge-library-test-binary');
  const processHost = Buffer.from('process-host-test-binary');
  const libraryHash = createHash('sha256').update(bytes).digest('hex');
  const processHostHash = createHash('sha256').update(processHost).digest('hex');
  const asset = overrides.asset ?? `flektor-native-host-${target}-${NATIVE_BRIDGE_ARTIFACT_PROFILE}.zip`;
  void overrides.skipLibrary;
  const assetRoot = resolve(root, 'bin');
  mkdirSync(assetRoot, { recursive: true });
  writeFileSync(
    resolve(assetRoot, 'manifest.json'),
    JSON.stringify({
      schemaVersion: NATIVE_BRIDGE_MANIFEST_SCHEMA_VERSION,
      bridge: NATIVE_BRIDGE_ID,
      sdkVersion: '1.0.0',
      compatibleSdkMajor: 1,
      contractVersion: NATIVE_BRIDGE_CONTRACT_VERSION,
      abiVersion: NATIVE_BRIDGE_ABI_VERSION,
      abiMinor: NATIVE_BRIDGE_ABI_MINOR,
      supportedTargets: [target],
      profiles,
      entries:
        overrides.skipLibrary === true
          ? []
          : profiles.map((profile) => ({
              target,
              profile,
              artifactProfile: NATIVE_BRIDGE_ARTIFACT_PROFILE,
              asset,
              packagePath: `native-host/${asset}`,
              bytes: bytes.byteLength,
              sha256:
                overrides.checksum ??
                libraryHash,
              sourceRevision: REVISION,
              runtimeVersion: '1.0.0',
              library: libraryFileName(target),
              libraryBytes: bytes.byteLength,
              librarySha256: libraryHash,
              artifactCapabilities: NATIVE_BRIDGE_ARTIFACT_CAPABILITIES,
              artifactProcessHost: processHostFileName(target),
              artifactProcessHostBytes: processHost.byteLength,
              artifactProcessHostSha256: processHostHash,
              artifactProcessHostProtocol: 'flektor.loopback-host.v1',
              artifactProcessHostVersion: '1',
              ...(profile === 'runtime' || profile === 'service'
                ? {
                    processHost: processHostFileName(target),
                    processHostBytes: processHost.byteLength,
                    processHostSha256: processHostHash,
                    processHostProtocol: 'flektor.loopback-host.v1',
                    processHostVersion: '1',
                  }
                : {}),
              capabilities:
                profile === 'testing'
                  ? [
                      'graph',
                      'code',
                      'component-manager',
                      'postgres',
                      'workflow-circuit-breaker-control',
                      'testing-session',
                    ]
                  : profile === 'service'
                    ? [
                        'graph',
                        'code',
                        'component-manager',
                        'postgres',
                        'workflow-circuit-breaker-control',
                        'http',
                        'cache-redis',
                        'data-validation',
                        'decision-table',
                        'decimal',
                        'telemetry-otlp',
                      ]
                    : [
                        'graph',
                        'code',
                        'component-manager',
                        'postgres',
                        'workflow-circuit-breaker-control',
                      ],
            })),
      ...overrides.manifest,
    }),
  );
  return assetRoot;
}

export function codeOf(action: () => unknown): string {
  try {
    action();
  } catch (error) {
    if (error instanceof FlektorError) return error.code;
    throw error;
  }
  return 'no error';
}

export async function rejectionCode(action: Promise<unknown>): Promise<string> {
  try {
    await action;
  } catch (error) {
    if (error instanceof FlektorError) return error.code;
    throw error;
  }
  return 'no error';
}

export function matchingInfo(overrides: Partial<BridgeInfo> = {}): BridgeInfo {
  return {
    bridge: NATIVE_BRIDGE_ID,
    abiVersion: NATIVE_BRIDGE_ABI_VERSION,
    abiMinor: NATIVE_BRIDGE_ABI_MINOR,
    contractVersion: NATIVE_BRIDGE_CONTRACT_VERSION,
    sdkVersion: '1.0.0',
    hostVersion: '1.0.0',
    sourceRevision: REVISION,
    targetTriple: TARGET,
    profile: NATIVE_BRIDGE_ARTIFACT_PROFILE,
    capabilities: [...NATIVE_BRIDGE_ARTIFACT_CAPABILITIES],
    maxOptionsBytes: 65536,
    ...overrides,
  };
}

export type FakeBridge = NativeBridge & {
  readonly events: string[];
  readonly testSessionRequests: unknown[];
  options: Record<string, unknown> | undefined;
  startError: Error | undefined;
  stopError: Error | undefined;
  token: string | undefined;
  endpoint: string;
  adminEndpoint: string;
  adminToken: string;
  release: (() => void) | undefined;
};

export function fakeBridge(info: BridgeInfo = matchingInfo()): FakeBridge {
  const handle: BridgeHandle = {};
  const bridge: FakeBridge = {
    events: [],
    testSessionRequests: [],
    options: undefined,
    startError: undefined,
    stopError: undefined,
    token: undefined,
    endpoint: 'http://127.0.0.1:4242',
    adminEndpoint: 'http://127.0.0.1:4243',
    adminToken: 'admin-test-token',
    release: undefined,
    info: () => info,
    supportsTestSessions: () => true,
    async start(options) {
      bridge.options = JSON.parse(
        Buffer.from(options).toString('utf8'),
      ) as Record<string, unknown>;
      bridge.events.push('start');
      if (bridge.release !== undefined)
        await new Promise<void>((resolveStart) => {
          bridge.release = resolveStart;
        });
      if (bridge.startError !== undefined) throw bridge.startError;
      return handle;
    },
    cancelStart(startupId) {
      bridge.events.push(`cancel:${startupId}`);
      bridge.release?.();
      bridge.startError ??= new NativeBridgeStatusError(
        BRIDGE_STATUS_START_FAILED,
        'startup cancelled',
      );
    },
    read(kind) {
      return {
        endpoint: bridge.endpoint,
        token: bridge.token ?? String(bridge.options?.token),
        admin_endpoint: bridge.adminEndpoint,
        admin_token: bridge.adminToken,
      }[kind];
    },
    async stop() {
      bridge.events.push('stop');
      if (bridge.stopError !== undefined) throw bridge.stopError;
    },
    createTestSession(options) {
      bridge.events.push('test-session-create');
      bridge.options = JSON.parse(
        Buffer.from(options).toString('utf8'),
      ) as Record<string, unknown>;
      return {};
    },
    dispatchTestSession(_handle, request) {
      bridge.events.push('test-session-dispatch');
      const payload = JSON.parse(
        Buffer.from(request).toString('utf8'),
      ) as unknown;
      bridge.testSessionRequests.push(payload);
      return {
        ok: true,
        value: payload,
      };
    },
    async dispatchTestSessionAsync(_handle, request) {
      bridge.events.push('test-session-dispatch-async');
      const payload = JSON.parse(
        Buffer.from(request).toString('utf8'),
      ) as unknown;
      bridge.testSessionRequests.push(payload);
      return {
        ok: true,
        value: payload,
      };
    },
    freeTestSession() {
      bridge.events.push('test-session-free');
    },
    free() {
      bridge.events.push('free');
    },
  };
  return bridge;
}

export function dependencies(
  bridge: NativeBridge,
  roots: string[],
  root?: string,
): NativeBridgeDependencies {
  const packageRoot = root ?? createPackage({}, roots);
  return {
    assetRoot: packageRoot,
    target: TARGET,
    sdkVersion: '1.0.0',
    loadBridge: () => bridge,
    prepareRuntime: async (_bootstrap, _signal, profile = 'runtime') =>
      ({
        ...selectBridgeLibrary(packageRoot, TARGET, '1.0.0', profile),
        library: resolve(packageRoot, 'fake-native-bridge'),
      }),
  };
}
