import { isReference } from '../references.js';
import type { JsonValue } from '../types/json.js';

export function collectReferences(value: JsonValue, output: string[]): void {
  if (typeof value === 'string') {
    if (isReference(value)) output.push(value);
    return;
  }
  if (Array.isArray(value)) {
    for (const item of value) collectReferences(item, output);
    return;
  }
  if (value !== null)
    for (const item of Object.values(value)) collectReferences(item, output);
}
