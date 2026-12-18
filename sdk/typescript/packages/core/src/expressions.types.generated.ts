import type { JsonValue } from './types/json.js';

export type ValueExpr = JsonValue;
export type Expression = { [operator: `$${string}`]: ValueExpr };
