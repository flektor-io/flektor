import {
  canonicalBytes,
  digestBytes as neutralDigestBytes,
  digestJson as neutralDigestJson,
  sha256Hex,
} from '@flektor-io/types';
import type { JsonValue } from './types/json.js';

export { sha256Hex };

export function digestBytes(bytes: Uint8Array, prefix = ''): string {
  return neutralDigestBytes(bytes, prefix);
}

export function digestJson(value: JsonValue): string {
  return neutralDigestJson(value);
}

export function digestJsonWithPrefix(value: JsonValue, prefix: string): string {
  return digestBytes(canonicalBytes(value), prefix);
}

export function digestAuthoringDocument(value: JsonValue): string {
  return digestJsonWithPrefix(value, 'flektor.authoring.v1\0');
}
