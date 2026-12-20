import type { KernelJsonValue } from './types.js';
import { KernelError } from './types.js';

export function encodeJsonDocument(document: unknown): string {
  return typeof document === 'string' ? document : encodeJson(document);
}

export function encodeJson(value: unknown): string {
  const encoded = JSON.stringify(value);
  if (encoded === undefined)
    throw new TypeError('Value is not JSON serializable');
  return encoded;
}

export function decodeJson<T>(encoded: string): T {
  try {
    return JSON.parse(encoded) as T;
  } catch {
    throw new KernelError('FLEKTOR.KERNEL.INVALID_OUTPUT');
  }
}

export function decodeEnvelope<T>(encoded: string): T {
  const envelope = decodeJson<{
    ok: boolean;
    value?: T;
    error?: { code?: string };
  }>(encoded);
  if (!envelope.ok)
    throw new KernelError(
      envelope.error?.code ?? 'FLEKTOR.KERNEL.TRANSITION_FAILED',
    );
  return envelope.value as T;
}

export function callBinding<T>(call: () => T): T {
  try {
    return call();
  } catch (error) {
    throw bindingError(error);
  }
}

export function constructBinding<T>(construct: () => T): T {
  try {
    return construct();
  } catch (error) {
    throw bindingError(error);
  }
}

export function bindingError(error: unknown): KernelError {
  const message = error instanceof Error ? error.message : String(error);
  try {
    const envelope = JSON.parse(message) as { error?: { code?: string } };
    return new KernelError(
      envelope.error?.code ?? 'FLEKTOR.KERNEL.TRANSITION_FAILED',
    );
  } catch {
    return new KernelError('FLEKTOR.KERNEL.TRANSITION_FAILED');
  }
}

export function jsonByteLength(value: KernelJsonValue): number {
  return new TextEncoder().encode(encodeJson(value)).byteLength;
}

export function isJsonValue(value: unknown): value is KernelJsonValue {
  if (value === null || typeof value === 'string' || typeof value === 'boolean')
    return true;
  if (typeof value === 'number') return Number.isFinite(value);
  if (Array.isArray(value)) return value.every(isJsonValue);
  return isRecord(value) && Object.values(value).every(isJsonValue);
}

export function isRecord(
  value: unknown,
): value is Record<string, KernelJsonValue> {
  if (typeof value !== 'object' || value === null || Array.isArray(value))
    return false;
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

export function toIsoTime(value: Date): string {
  if (!Number.isFinite(value.getTime()))
    throw new KernelError('FLEKTOR.KERNEL.INVALID_TIME');
  return value.toISOString();
}
