import type { JsonValue } from './types/json.js';

function compareUtf8(left: string, right: string): number {
  const leftBytes = new TextEncoder().encode(left);
  const rightBytes = new TextEncoder().encode(right);
  const length = Math.min(leftBytes.length, rightBytes.length);
  for (let index = 0; index < length; index += 1) {
    const difference = (leftBytes[index] ?? 0) - (rightBytes[index] ?? 0);
    if (difference !== 0) return difference;
  }
  return leftBytes.length - rightBytes.length;
}

function encode(value: JsonValue): string {
  if (value === null || typeof value !== 'object') return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map(encode).join(',')}]`;
  const entries = Object.entries(value).sort(([left], [right]) =>
    compareUtf8(left, right),
  );
  return `{${entries
    .map(([key, entry]) => `${JSON.stringify(key)}:${encode(entry)}`)
    .join(',')}}`;
}

export function canonicalize(value: JsonValue): string {
  return encode(value);
}

export function canonicalBytes(value: JsonValue): Uint8Array {
  return new TextEncoder().encode(canonicalize(value));
}
