import { FlektorError } from '@flektor-io/core';
import {
  BRIDGE_STATUS_START_FAILED,
  NativeBridgeStatusError,
  type BridgeHandle,
  type BridgeInfo,
  type NativeBridge,
} from './native-bridge.js';
import { REVISION, TARGET } from './native-bridge-test-support.js';
import {
  NATIVE_BRIDGE_ABI_MINOR,
  NATIVE_BRIDGE_ABI_VERSION,
  NATIVE_BRIDGE_ARTIFACT_CAPABILITIES,
  NATIVE_BRIDGE_ARTIFACT_PROFILE,
  NATIVE_BRIDGE_CONTRACT_VERSION,
  NATIVE_BRIDGE_ID,
} from './native-host-package.js';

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
