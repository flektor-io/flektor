import type { JsonValue } from '@flektor-io/types';

const encoder = new TextEncoder();
const decoder = new TextDecoder();

export function encodeJson(value: JsonValue): Uint8Array {
  return encoder.encode(JSON.stringify(value));
}

export function decodeJson<T extends JsonValue>(bytes: Uint8Array): T {
  return JSON.parse(decoder.decode(bytes)) as T;
}

export function errorFromUnknown(error: unknown): Error {
  if (error instanceof Error) return error;
  return new Error(String(error));
}
