import type { JsonValue } from './types/json.js';
import type { EdgeOutcome } from './types/document.js';

export { expr, operatorCatalog } from './expressions.generated.js';
export type { Expression, ValueExpr } from './expressions.generated.js';

export type Condition =
  | { node: string; on: EdgeOutcome; when?: Record<string, JsonValue> }
  | { all: Condition[] }
  | { any: Condition[] };

export const condition = {
  all: (...conditions: Condition[]): Condition => ({ all: conditions }),
  any: (...conditions: Condition[]): Condition => ({ any: conditions }),
  status: (
    node: string | { id: string },
    value: 'succeeded' | 'failed' | 'skipped',
  ): Condition => ({
    node: typeof node === 'string' ? node : node.id,
    on: value,
  }),
};
