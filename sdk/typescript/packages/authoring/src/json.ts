import type { JsonValue } from './types.js';

export function isJsonValue(value: unknown): value is JsonValue {
  return inspectJsonValue(value, new WeakSet<object>(), 0);
}

function inspectJsonValue(
  value: unknown,
  seen: WeakSet<object>,
  depth: number,
): value is JsonValue {
  if (depth > 64) return false;
  if (value === null || typeof value === 'string' || typeof value === 'boolean')
    return true;
  if (typeof value === 'number') return Number.isFinite(value);
  if (value === null || typeof value !== 'object') return false;
  if (seen.has(value)) return false;
  seen.add(value);
  if (Array.isArray(value))
    return (
      value.length <= 10_000 &&
      value.every((item) => inspectJsonValue(item, seen, depth + 1))
    );
  const prototype = Object.getPrototypeOf(value);
  return (
    (prototype === Object.prototype || prototype === null) &&
    Object.entries(value).length <= 10_000 &&
    Object.values(value).every((item) =>
      inspectJsonValue(item, seen, depth + 1),
    )
  );
}

export function jsonValue(value: unknown): JsonValue {
  if (isJsonValue(value)) return value;
  try {
    const serialized = JSON.stringify(value);
    if (serialized !== undefined) {
      const parsed: unknown = JSON.parse(serialized);
      if (isJsonValue(parsed)) return parsed;
    }
  } catch {
    /** Invalid adapter output gets a stable marker and cannot escape the harness. */
  }
  return { error: 'non_json_model_output' };
}
