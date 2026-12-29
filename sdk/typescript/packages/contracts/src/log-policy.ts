import type { JsonObject, JsonValue } from './common.js';
import type { LogLevel, LogRecord } from './observability.js';

export type LogPolicyInput = LogRecord & {
  readonly category?: string;
  readonly origin?: string;
  readonly environment?: string;
  readonly workflowId?: string;
  readonly eventType?: string;
  readonly attributes?: JsonObject;
};

export type LogPolicyContext = {
  readonly environment?: string;
  readonly sample?: (rate: number, record: LogPolicyInput) => boolean;
};

export type LogPolicy = {
  readonly minLevel?: LogLevel;
  readonly categories?: readonly string[];
  readonly origins?: readonly string[];
  readonly environments?: readonly string[];
  readonly workflows?: readonly string[];
  readonly eventTypes?: readonly string[];
  readonly attributes?: Readonly<Record<string, JsonValue>>;
  readonly sampleRate?: number;
  readonly redactFields?: readonly string[];
  readonly maxMessageBytes?: number;
  readonly maxPayloadBytes?: number;
  readonly decide?: (
    record: LogPolicyInput,
    context: LogPolicyContext,
  ) => boolean;
};

export function applyLogPolicy(
  record: LogPolicyInput,
  policy: LogPolicy = {},
  context: LogPolicyContext = {},
): LogRecord | undefined {
  if (policy.minLevel && levelValue(record.level) < levelValue(policy.minLevel))
    return undefined;
  if (!matches(policy.categories, record.category)) return undefined;
  if (!matches(policy.origins, record.origin)) return undefined;
  if (!matches(policy.environments, record.environment ?? context.environment))
    return undefined;
  if (!matches(policy.workflows, record.workflowId)) return undefined;
  if (!matches(policy.eventTypes, record.eventType)) return undefined;
  if (!matchesAttributes(policy.attributes, record.attributes))
    return undefined;
  if (policy.sampleRate !== undefined) {
    if (policy.sampleRate <= 0) return undefined;
    if (
      policy.sampleRate < 1 &&
      !(context.sample ?? defaultSample)(policy.sampleRate, record)
    )
      return undefined;
  }
  if (policy.decide && !policy.decide(record, context)) return undefined;

  const message = truncate(record.message, policy.maxMessageBytes);
  const fields = redact(record.fields, policy.redactFields);
  const attributes = redact(record.attributes, policy.redactFields);
  const payloadTooLarge = exceedsPayloadLimit(
    fields,
    attributes,
    policy.maxPayloadBytes,
  );
  return {
    ...record,
    message,
    ...(fields === undefined
      ? {}
      : { fields: payloadTooLarge ? { truncated: true } : fields }),
    ...(attributes === undefined
      ? {}
      : { attributes: payloadTooLarge ? { truncated: true } : attributes }),
  };
}

function matches(
  values: readonly string[] | undefined,
  value: string | undefined,
): boolean {
  return (
    values === undefined || (value !== undefined && values.includes(value))
  );
}

function matchesAttributes(
  expected: Readonly<Record<string, JsonValue>> | undefined,
  actual: JsonObject | undefined,
): boolean {
  return (
    expected === undefined ||
    Object.entries(expected).every(([key, value]) => actual?.[key] === value)
  );
}

function redact(
  fields: JsonObject | undefined,
  names: readonly string[] | undefined,
): JsonObject | undefined {
  if (!fields) return fields;
  const result: Record<string, JsonValue> = { ...fields };
  for (const name of names ?? [])
    if (name in result) result[name] = '[REDACTED]';
  return result;
}

function truncate(value: string, maxBytes: number | undefined): string {
  if (maxBytes === undefined || byteLength(value) <= maxBytes) return value;
  let result = '';
  for (const character of value) {
    const candidate = result + character;
    if (byteLength(candidate) > Math.max(0, maxBytes)) break;
    result = candidate;
  }
  return result;
}

function exceedsPayloadLimit(
  fields: JsonObject | undefined,
  attributes: JsonObject | undefined,
  maxBytes: number | undefined,
): boolean {
  if (maxBytes === undefined) return false;
  return (
    byteLength(JSON.stringify({ fields, attributes })) > Math.max(0, maxBytes)
  );
}

function byteLength(value: string): number {
  return new TextEncoder().encode(value).byteLength;
}

function levelValue(level: LogLevel): number {
  return { debug: 10, info: 20, warn: 30, error: 40 }[level];
}

function defaultSample(rate: number): boolean {
  return Math.random() < rate;
}
