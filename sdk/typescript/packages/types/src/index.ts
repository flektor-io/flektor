import { engineValue, rustEngineUtilities } from './engine.js';

export {
  engineValue,
  installRustEngineUtilities,
  RustEngineUtilityError,
  rustAuthoringDiagnostics,
  rustAuthoringSemanticDiagnostics,
  rustEmitYaml,
  rustEngineUtilities,
  rustParseYaml,
  rustSchemaDiagnostics,
} from './engine.js';
export type { RustEngineUtilities } from './engine.js';

export type JsonPrimitive = string | number | boolean | null;
export type JsonArray = JsonValue[];
export type JsonObject = { [key: string]: JsonValue };
export type JsonValue = JsonPrimitive | JsonArray | JsonObject;

export function isJsonObject(value: JsonValue): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

export function isJsonValue(value: unknown): value is JsonValue {
  if (value === null) return true;
  if (typeof value === 'string' || typeof value === 'boolean') return true;
  if (typeof value === 'number') return Number.isFinite(value);
  if (Array.isArray(value)) return value.every(isJsonValue);
  if (typeof value === 'object') return Object.values(value).every(isJsonValue);
  return false;
}

export function cloneJson<T extends JsonValue>(value: T): T {
  return JSON.parse(JSON.stringify(value)) as T;
}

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

export function canonicalize(value: JsonValue): string {
  if (typeof value === 'number') {
    if (!Number.isFinite(value)) {
      throw new TypeError('Canonical JSON numbers must be finite');
    }
    if (Number.isInteger(value) && !Number.isSafeInteger(value)) {
      throw new TypeError(
        'Canonical JSON integer exceeds the shared safe-integer range',
      );
    }
    return JSON.stringify(value);
  }
  if (value === null || typeof value !== 'object') return JSON.stringify(value);
  if (Array.isArray(value)) return `[${value.map(canonicalize).join(',')}]`;
  const entries = Object.entries(value).sort(([left], [right]) =>
    compareUtf8(left, right),
  );
  return `{${entries
    .map(([key, entry]) => `${JSON.stringify(key)}:${canonicalize(entry)}`)
    .join(',')}}`;
}

export function canonicalBytes(value: JsonValue): Uint8Array {
  return new TextEncoder().encode(canonicalize(value));
}

export function sha256Hex(bytes: Uint8Array): string {
  const digest = engineValue<string>(rustEngineUtilities().sha256_hex(bytes));
  if (!/^[a-f0-9]{64}$/u.test(digest))
    throw new TypeError('Rust Wasm returned an invalid SHA-256 digest');
  return digest;
}

export function digestBytes(bytes: Uint8Array, prefix = ''): string {
  const prefixBytes = new TextEncoder().encode(prefix);
  const payload = new Uint8Array(prefixBytes.length + bytes.length);
  payload.set(prefixBytes);
  payload.set(bytes, prefixBytes.length);
  return `sha256:${sha256Hex(payload)}`;
}

export function digestJson(value: JsonValue): string {
  return digestBytes(canonicalBytes(value));
}

export function digestJsonWithPrefix(value: JsonValue, prefix: string): string {
  return digestBytes(canonicalBytes(value), prefix);
}
