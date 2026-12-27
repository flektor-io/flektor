import { sha256Hex } from '@flektor-io/types';
import type { JsonObject, JsonValue, MaybePromise } from './common.js';
import { runtimeConfigSchema } from './runtime-config-schema.generated.js';

export const RUNTIME_CONFIG_SCHEMA_VERSION =
  runtimeConfigSchema.properties.schemaVersion.const;
export const DEFAULT_RUNTIME_CONFIG_POLL_INTERVAL_MS = 30_000;
export const RUNTIME_CONFIG_FINGERPRINT_ALGORITHM = 'sha256';

export type RuntimeConfigValues = JsonObject;

export function isRuntimeConfigProvider(
  value: RuntimeConfigValues | RuntimeConfigSnapshot | RuntimeConfigProvider,
): value is RuntimeConfigProvider {
  return typeof (value as { readonly load?: unknown }).load === 'function';
}

export function isRuntimeConfigSnapshot(
  value: RuntimeConfigValues | RuntimeConfigSnapshot | RuntimeConfigProvider,
): value is RuntimeConfigSnapshot {
  const candidate = value as Partial<RuntimeConfigSnapshot>;
  return (
    typeof candidate.schemaVersion === 'number' &&
    typeof candidate.revision === 'string' &&
    candidate.values !== undefined &&
    typeof candidate.values === 'object' &&
    candidate.values !== null &&
    !Array.isArray(candidate.values)
  );
}

export type RuntimeConfigContext = {
  readonly runtimeId?: string;
  readonly namespace?: string;
  readonly environment?: string;
};

export type RuntimeConfigSnapshot = {
  readonly schemaVersion: number;
  readonly revision: string;
  readonly values: RuntimeConfigValues;
  readonly fingerprint?: string;
  readonly loadedAt?: string;
};

export type RuntimeConfigSubscription = {
  readonly unsubscribe: () => void | Promise<void>;
};

export type RuntimeConfigProvider = {
  readonly load: (
    context: RuntimeConfigContext,
  ) => MaybePromise<RuntimeConfigSnapshot>;
  readonly watch?: (
    context: RuntimeConfigContext,
    onSnapshot: (snapshot: RuntimeConfigSnapshot) => void | Promise<void>,
    onError?: (error: unknown) => void | Promise<void>,
  ) => MaybePromise<RuntimeConfigSubscription | void>;
};

export type RuntimeConfigReloadOptions = {
  readonly enabled?: boolean;
  readonly pollIntervalMs?: number;
  readonly context?: RuntimeConfigContext;
};

/**
 * Reload counters and restart-pending state of a {@link RuntimeConfigManager}.
 *
 * `pendingRestart` lists the startup-only paths whose requested value differs
 * from the active one and `desiredRevision` names the snapshot that requested
 * them; both clear once a snapshot matches the active startup values again.
 */
export type RuntimeConfigStatus = {
  readonly successfulReloads: number;
  readonly rejectedReloads: number;
  readonly lastError?: string;
  readonly pendingRestart: readonly string[];
  readonly desiredRevision?: string;
};

export class RuntimeConfigError extends Error {
  readonly code: 'invalid_snapshot' | 'unsupported_schema' | 'provider_failure';
  readonly fields: readonly string[];

  constructor(
    message: string,
    code: RuntimeConfigError['code'] = 'invalid_snapshot',
    fields: readonly string[] = [],
  ) {
    super(message);
    this.name = 'RuntimeConfigError';
    this.code = code;
    this.fields = fields;
  }
}

const STARTUP_ONLY_FIELDS = collectStartupOnlyPaths(
  runtimeConfigSchema.properties.values as unknown as JsonSchemaNode,
);

export function createRuntimeConfigSnapshot(
  revision: string,
  values: RuntimeConfigValues,
): RuntimeConfigSnapshot {
  const snapshot = {
    schemaVersion: RUNTIME_CONFIG_SCHEMA_VERSION,
    revision,
    values,
  } satisfies RuntimeConfigSnapshot;
  return {
    ...snapshot,
    fingerprint: runtimeConfigFingerprint(values),
  };
}

export function runtimeConfigFingerprint(values: RuntimeConfigValues): string {
  const encoded = new TextEncoder().encode(canonicalJson(values));
  return `${RUNTIME_CONFIG_FINGERPRINT_ALGORITHM}:${sha256Hex(encoded)}`;
}

export function canonicalJson(value: JsonValue): string {
  if (value === null) return 'null';
  if (typeof value === 'string') return JSON.stringify(value);
  if (typeof value === 'boolean' || typeof value === 'number')
    return String(value);
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(',')}]`;
  const object = value as JsonObject;
  return `{${Object.keys(object)
    .sort()
    .map(
      (key) => `${JSON.stringify(key)}:${canonicalJson(object[key] ?? null)}`,
    )
    .join(',')}}`;
}

export class RuntimeConfigManager {
  private snapshotValue: RuntimeConfigSnapshot;
  private statusValue: RuntimeConfigStatus = {
    successfulReloads: 0,
    rejectedReloads: 0,
    pendingRestart: [],
  };
  private readonly provider: RuntimeConfigProvider | undefined;
  private readonly context: RuntimeConfigContext;
  private readonly options: Required<
    Pick<RuntimeConfigReloadOptions, 'enabled' | 'pollIntervalMs'>
  >;
  private subscription: RuntimeConfigSubscription | undefined;
  private pollTimer: ReturnType<typeof setInterval> | undefined;

  private constructor(
    snapshot: RuntimeConfigSnapshot,
    provider: RuntimeConfigProvider | undefined,
    options: RuntimeConfigReloadOptions,
  ) {
    this.snapshotValue = normalizeRuntimeConfigSnapshot(snapshot);
    this.provider = provider;
    this.context = options.context ?? {};
    this.options = {
      enabled: options.enabled ?? true,
      pollIntervalMs: Math.max(
        1,
        options.pollIntervalMs ?? DEFAULT_RUNTIME_CONFIG_POLL_INTERVAL_MS,
      ),
    };
  }

  static fromSnapshot(
    snapshot: RuntimeConfigSnapshot,
    options: RuntimeConfigReloadOptions = {},
  ): RuntimeConfigManager {
    return new RuntimeConfigManager(snapshot, undefined, {
      ...options,
      enabled: false,
    });
  }

  static fromValues(
    values: RuntimeConfigValues,
    revision = 'static',
  ): RuntimeConfigManager {
    return RuntimeConfigManager.fromSnapshot(
      createRuntimeConfigSnapshot(revision, values),
    );
  }

  static async fromProvider(
    provider: RuntimeConfigProvider,
    options: RuntimeConfigReloadOptions = {},
  ): Promise<RuntimeConfigManager> {
    let snapshot: RuntimeConfigSnapshot;
    try {
      snapshot = await provider.load(options.context ?? {});
    } catch (error) {
      throw new RuntimeConfigError(
        `runtime config load failed: ${error instanceof Error ? error.message : String(error)}`,
        'provider_failure',
      );
    }
    return new RuntimeConfigManager(snapshot, provider, options);
  }

  get snapshot(): RuntimeConfigSnapshot {
    return this.snapshotValue;
  }

  get values(): RuntimeConfigValues {
    return this.snapshotValue.values;
  }

  get status(): RuntimeConfigStatus {
    return this.statusValue;
  }

  async start(): Promise<void> {
    if (!this.provider || !this.options.enabled) return;
    if (this.provider.watch) {
      try {
        const subscription = await this.provider.watch(
          this.context,
          async (snapshot) => {
            try {
              await this.apply(snapshot);
            } catch {}
          },
          async (error) => this.recordError(error),
        );
        this.subscription = subscription ?? undefined;
        if (this.subscription) return;
      } catch (error) {
        this.recordError(error);
      }
    }
    this.pollTimer = setInterval(() => {
      void this.reload();
    }, this.options.pollIntervalMs);
  }

  async stop(): Promise<void> {
    if (this.pollTimer) clearInterval(this.pollTimer);
    this.pollTimer = undefined;
    await this.subscription?.unsubscribe();
    this.subscription = undefined;
  }

  async reload(): Promise<boolean> {
    if (!this.provider) return false;
    try {
      const snapshot = await this.provider.load(this.context);
      return await this.apply(snapshot);
    } catch (error) {
      this.recordError(error);
      return false;
    }
  }

  /**
   * Applies `snapshot` atomically and returns whether the effective values
   * changed.
   *
   * The whole snapshot is validated first and an invalid value rejects it
   * without applying anything. Startup-only fields keep their active values
   * and are reported in {@link RuntimeConfigStatus.pendingRestart} instead of
   * rejecting the snapshot.
   */
  apply(snapshot: RuntimeConfigSnapshot): boolean {
    let effective: RuntimeConfigSnapshot;
    let pendingRestart: string[];
    try {
      const normalized = normalizeRuntimeConfigSnapshot(snapshot);
      const active = this.snapshotValue.values;
      pendingRestart = STARTUP_ONLY_FIELDS.filter(
        (field) =>
          canonicalJson(readPath(active, field) ?? null) !==
          canonicalJson(readPath(normalized.values, field) ?? null),
      );
      const values = pendingRestart.reduce(
        (current, field) =>
          replacePath(current, field, readPath(active, field)),
        normalized.values,
      );
      effective =
        pendingRestart.length === 0
          ? normalized
          : {
              ...normalized,
              values,
              fingerprint: runtimeConfigFingerprint(values),
            };
    } catch (error) {
      this.recordError(error);
      throw error;
    }
    const changed = effective.fingerprint !== this.snapshotValue.fingerprint;
    const { lastError } = this.statusValue;
    if (changed) this.snapshotValue = effective;
    this.statusValue = {
      successfulReloads: this.statusValue.successfulReloads + (changed ? 1 : 0),
      rejectedReloads: this.statusValue.rejectedReloads,
      ...(changed || lastError === undefined ? {} : { lastError }),
      pendingRestart,
      ...(pendingRestart.length === 0
        ? {}
        : { desiredRevision: effective.revision }),
    };
    return changed;
  }

  private recordError(error: unknown): void {
    this.statusValue = {
      ...this.statusValue,
      rejectedReloads: this.statusValue.rejectedReloads + 1,
      lastError: error instanceof Error ? error.message : String(error),
    };
  }
}

export { runtimeConfigSchema };

function normalizeRuntimeConfigSnapshot(
  snapshot: RuntimeConfigSnapshot,
): RuntimeConfigSnapshot {
  if (
    typeof snapshot.schemaVersion === 'number' &&
    snapshot.schemaVersion !== RUNTIME_CONFIG_SCHEMA_VERSION
  )
    throw new RuntimeConfigError(
      `runtime config schema ${snapshot.schemaVersion} is unsupported`,
      'unsupported_schema',
    );
  if (typeof snapshot.revision === 'string' && !snapshot.revision.trim())
    throw new RuntimeConfigError('runtime config revision must not be empty');
  validateJsonSchema(
    snapshot as unknown as JsonValue,
    runtimeConfigSchema as unknown as JsonSchemaNode,
    '',
  );
  const sessions = snapshot.values.sessions;
  const terminalMonitor =
    sessions !== undefined && isObject(sessions)
      ? sessions.terminalMonitor
      : undefined;
  if (
    terminalMonitor !== undefined &&
    isObject(terminalMonitor) &&
    typeof terminalMonitor.retryInitialMs === 'number' &&
    typeof terminalMonitor.retryMaxMs === 'number' &&
    terminalMonitor.retryInitialMs > terminalMonitor.retryMaxMs
  )
    throw new RuntimeConfigError(
      'sessions.terminalMonitor.retryInitialMs must not exceed retryMaxMs',
    );
  const fingerprint = runtimeConfigFingerprint(snapshot.values);
  if (snapshot.fingerprint && snapshot.fingerprint !== fingerprint)
    throw new RuntimeConfigError(
      'runtime config fingerprint does not match values',
    );
  return {
    ...snapshot,
    fingerprint,
    loadedAt: snapshot.loadedAt ?? new Date().toISOString(),
  };
}

type JsonSchemaNode = {
  readonly type?: string | readonly string[];
  readonly const?: JsonValue;
  readonly enum?: readonly JsonValue[];
  readonly minimum?: number;
  readonly maximum?: number;
  readonly minLength?: number;
  readonly pattern?: string;
  readonly format?: string;
  readonly required?: readonly string[];
  readonly additionalProperties?: boolean;
  readonly properties?: Readonly<Record<string, JsonSchemaNode>>;
  readonly items?: JsonSchemaNode;
  readonly 'x-flektor-mutability'?: 'dynamic' | 'startupOnly';
};

function collectStartupOnlyPaths(
  schema: JsonSchemaNode,
  prefix = '',
): string[] {
  if (schema['x-flektor-mutability'] === 'startupOnly')
    return prefix ? [prefix] : [];
  return Object.entries(schema.properties ?? {}).flatMap(([key, child]) =>
    collectStartupOnlyPaths(child, prefix ? `${prefix}.${key}` : key),
  );
}

function validateJsonSchema(
  value: unknown,
  schema: JsonSchemaNode,
  path: string,
): void {
  const field = path || 'runtime config';
  if (schema.type !== undefined) {
    const acceptedTypes = Array.isArray(schema.type)
      ? schema.type
      : [schema.type];
    if (!acceptedTypes.some((type) => matchesJsonType(value, type))) {
      const expected = acceptedTypes.includes('integer')
        ? 'an integer'
        : acceptedTypes.join(' or ');
      throw new RuntimeConfigError(`${field} must be ${expected}`);
    }
  }
  if (Object.hasOwn(schema, 'const') && value !== schema.const)
    throw new RuntimeConfigError(`${field} must equal ${String(schema.const)}`);
  if (schema.enum && !schema.enum.some((candidate) => candidate === value))
    throw new RuntimeConfigError(`${field} has an unsupported value`);

  if (typeof value === 'number') {
    if (schema.minimum !== undefined && value < schema.minimum)
      throw new RuntimeConfigError(
        `${field} is below the minimum ${schema.minimum}`,
      );
    if (schema.maximum !== undefined && value > schema.maximum)
      throw new RuntimeConfigError(
        `${field} exceeds hard limit ${schema.maximum}`,
      );
  }
  if (typeof value === 'string') {
    if (schema.minLength !== undefined && value.length < schema.minLength)
      throw new RuntimeConfigError(`${field} must not be empty`);
    if (schema.pattern && !new RegExp(schema.pattern).test(value))
      throw new RuntimeConfigError(`${field} has an invalid format`);
    if (schema.format === 'date-time' && !isRfc3339DateTime(value))
      throw new RuntimeConfigError(`${field} must use an RFC3339 date-time`);
  }
  if (Array.isArray(value)) {
    const itemSchema = schema.items;
    if (itemSchema) {
      for (const [index, item] of value.entries())
        validateJsonSchema(item, itemSchema, `${path}[${index}]`);
    }
    return;
  }
  if (!isRecord(value)) return;

  for (const required of schema.required ?? []) {
    if (!Object.hasOwn(value, required))
      throw new RuntimeConfigError(
        `${path ? `${path}.` : ''}${required} is required`,
      );
  }
  const properties = schema.properties ?? {};
  if (schema.additionalProperties === false) {
    for (const key of Object.keys(value)) {
      if (!Object.hasOwn(properties, key))
        throw new RuntimeConfigError(
          `unknown runtime config field: ${path ? `${path}.` : ''}${key}`,
        );
    }
  }
  for (const [key, child] of Object.entries(properties)) {
    if (!Object.hasOwn(value, key)) continue;
    const childPath = path ? `${path}.${key}` : key === 'values' ? '' : key;
    validateJsonSchema(value[key], child, childPath);
  }
}

function matchesJsonType(value: unknown, type: string): boolean {
  switch (type) {
    case 'array':
      return Array.isArray(value);
    case 'boolean':
      return typeof value === 'boolean';
    case 'integer':
      return typeof value === 'number' && Number.isSafeInteger(value);
    case 'null':
      return value === null;
    case 'number':
      return typeof value === 'number' && Number.isFinite(value);
    case 'object':
      return isRecord(value);
    case 'string':
      return typeof value === 'string';
    default:
      return false;
  }
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function isRfc3339DateTime(value: string): boolean {
  const match =
    /^(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.\d+)?(Z|[+-]\d{2}:\d{2})$/.exec(
      value,
    );
  if (!match) return false;
  const [
    ,
    yearText,
    monthText,
    dayText,
    hourText,
    minuteText,
    secondText,
    zone,
  ] = match;
  const year = Number(yearText);
  const month = Number(monthText);
  const day = Number(dayText);
  const hour = Number(hourText);
  const minute = Number(minuteText);
  const second = Number(secondText);
  if (zone === undefined) return false;
  const daysInMonth = new Date(Date.UTC(year, month, 0)).getUTCDate();
  if (
    month < 1 ||
    month > 12 ||
    day < 1 ||
    day > daysInMonth ||
    hour > 23 ||
    minute > 59 ||
    second > 60
  )
    return false;
  if (zone !== 'Z') {
    const offset = /[+-](\d{2}):(\d{2})$/.exec(zone);
    if (!offset || Number(offset[1]) > 23 || Number(offset[2]) > 59)
      return false;
  }
  return true;
}

function replacePath(
  values: JsonObject,
  path: string,
  value: JsonValue | undefined,
): JsonObject {
  const separator = path.indexOf('.');
  const head = separator === -1 ? path : path.slice(0, separator);
  const copy: JsonObject = { ...values };
  if (separator === -1) {
    if (value === undefined) delete copy[head];
    else copy[head] = value;
    return copy;
  }
  const child = copy[head];
  copy[head] = replacePath(
    child !== undefined && isObject(child) ? child : {},
    path.slice(separator + 1),
    value,
  );
  return copy;
}

function isObject(value: JsonValue): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function readPath(value: JsonObject, path: string): JsonValue | undefined {
  return path
    .split('.')
    .reduce<JsonValue | undefined>(
      (current, segment) =>
        current !== undefined && isObject(current)
          ? current[segment]
          : undefined,
      value,
    );
}
