import type { JsonValue } from './json.js';

export type TriggerValueExpression =
  | { expression: 'literal'; value: JsonValue }
  | { expression: 'path'; value: string };
