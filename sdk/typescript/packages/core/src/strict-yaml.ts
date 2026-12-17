import { rustEmitYaml, rustParseYaml } from '@flektor-io/types';
import type { JsonValue } from './types/json.js';

export function parseStrictYaml(value: string): JsonValue {
  const parsed = rustParseYaml(value);
  if (!isJsonValue(parsed))
    throw new TypeError('YAML document must contain only JSON values');
  return parsed;
}

export function emitStrictYaml(value: JsonValue): string {
  const json = JSON.stringify(value);
  if (json === undefined)
    throw new TypeError('Workflow document is not JSON serializable');
  return rustEmitYaml(json);
}

function isJsonValue(value: unknown): value is JsonValue {
  if (
    value === null ||
    typeof value === 'string' ||
    typeof value === 'boolean'
  ) {
    return true;
  }
  if (typeof value === 'number') return Number.isFinite(value);
  if (Array.isArray(value)) return value.every(isJsonValue);
  if (typeof value !== 'object') return false;
  return Object.values(value).every(isJsonValue);
}
