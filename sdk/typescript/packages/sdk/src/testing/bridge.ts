import { FlektorError } from '@flektor-io/core';
import type { JsonObject } from '@flektor-io/types';
import type { startNativeTestSession } from '../native-host.js';

export type TestBridge = Awaited<ReturnType<typeof startNativeTestSession>>;

type BridgeEnvelope = {
  readonly ok: boolean;
  readonly value?: unknown;
  readonly error?: { readonly code?: string; readonly message?: string };
};

export type TestCodeActivation = {
  readonly kind: 'activation';
  readonly activationId: string;
  readonly intent: {
    readonly task: readonly number[];
    readonly manifestDigest: string;
  };
};

export type TestCodeMessage =
  TestCodeActivation | { readonly kind: 'pending' | 'quiescent' | 'closed' };

function requireEnvelope(value: unknown): BridgeEnvelope {
  if (
    typeof value !== 'object' ||
    value === null ||
    !('ok' in value) ||
    typeof value.ok !== 'boolean'
  )
    throw new FlektorError(
      'ENGINE_INVALID_RESPONSE',
      'native test session returned an invalid response',
    );
  return value as BridgeEnvelope;
}

export function payload<T>(bridge: TestBridge, request: JsonObject): T {
  return unwrap<T>(bridge.dispatch(request));
}

export function unwrap<T>(value: unknown): T {
  const envelope = requireEnvelope(value);
  if (!envelope.ok) {
    const code = envelope.error?.code ?? 'INTERNAL';
    const message = envelope.error?.message ?? 'native test session failed';
    throw new FlektorError(code, message, undefined, { scope: 'engine' });
  }
  return envelope.value as T;
}
