import type { JsonValue } from './json.js';

/** Built-in metric families available to workflow nodes. */
export type BuiltInFamily =
  | 'node.duration'
  | 'node.queueWait'
  | 'node.attemptDuration'
  | 'node.attempts'
  | 'node.retries';

export type MetricDimension = { from: JsonValue } & (
  | { values: string[]; buckets?: never; open?: never }
  | { buckets: number[]; values?: never; open?: never }
  | { open: { max: number }; values?: never; buckets?: never }
);

export type CustomMetric = {
  kind: 'counter' | 'histogram';
  unit: string;
  value?: JsonValue;
  buckets?: number[];
  dimensions?: Record<string, MetricDimension>;
  description?: string;
};

export type MetricsPolicy = {
  enabled?: boolean;
  builtIn?: Partial<Record<BuiltInFamily, boolean>>;
  metrics?: Record<string, CustomMetric>;
};

export type NodeMetricsPolicy = {
  enabled?: boolean;
  label?: string;
  builtIn?: Partial<Record<BuiltInFamily, boolean>>;
  use?: string[];
  metrics?: Record<string, CustomMetric>;
};
