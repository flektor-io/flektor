import {
  isJsonValue,
  type JsonObject,
  type JsonValue,
} from '@flektor-io/types';
import type { HostOperatorFailure } from './host-operator-errors.js';

export type HostOperatorEffect =
  'idempotent' | 'idempotent_by_key' | 'at_least_once';

export type HostOperatorLogger = {
  debug(message: string, fields?: JsonObject): Promise<void>;
  info(message: string, fields?: JsonObject): Promise<void>;
  warn(message: string, fields?: JsonObject): Promise<void>;
  error(message: string, fields?: JsonObject): Promise<void>;
};

export type HostOperatorContext = {
  readonly executionId: string;
  readonly invocationId: string;
  readonly nodeId: string;
  readonly attempt: number;
  readonly effectKey: string;
  readonly deadlineAt?: number;
  readonly signal: AbortSignal;
  readonly secretHandles: readonly string[];
  resolveSecret(handle: string): Promise<Uint8Array | undefined>;
  /** Writes to the Host log sink. Without a sink the record is discarded. */
  readonly logger: HostOperatorLogger;
};

export type HostOperatorSecretResolver = (
  handle: string,
  context: Pick<HostOperatorContext, 'executionId' | 'invocationId' | 'signal'>,
) => Uint8Array | undefined | Promise<Uint8Array | undefined>;

export type HostOperatorDefinition<
  Input extends JsonValue = JsonValue,
  Output extends JsonValue = JsonValue,
> = {
  readonly kind: string;
  /** Contract version. Defaults to `1.0.0`. */
  readonly version?: string;
  /** Defaults to any JSON object. */
  readonly inputSchema?: JsonObject;
  /** Defaults to any JSON object. */
  readonly outputSchema?: JsonObject;
  /** What happens if the operation runs twice. Defaults to `at_least_once`. */
  readonly effect?: HostOperatorEffect;
  readonly timeoutMs?: number;
  readonly maxInputBytes?: number;
  readonly maxOutputBytes?: number;
  readonly concurrency?: number;
  readonly sensitiveInputPaths?: readonly string[];
  readonly sensitiveOutputPaths?: readonly string[];
  readonly summary?: string;
  readonly example?: JsonValue;
  run(input: Input, context: HostOperatorContext): Output | Promise<Output>;
};

export type HostOperatorDescriptor = {
  readonly kind: string;
  readonly example?: JsonValue;
  readonly sensitiveInputPaths?: readonly string[];
  readonly sensitiveOutputPaths?: readonly string[];
  readonly version: string;
  readonly inputSchema: JsonObject;
  readonly outputSchema: JsonObject;
  readonly effect: HostOperatorEffect;
  readonly summary: string;
  readonly timeoutMs: number;
  readonly maxInputBytes: number;
  readonly maxOutputBytes: number;
  readonly concurrency: number;
};

export type DefinedHostOperator<
  Input extends JsonValue = JsonValue,
  Output extends JsonValue = JsonValue,
> = HostOperatorDescriptor & Pick<HostOperatorDefinition<Input, Output>, 'run'>;

export type HostOperatorMetric = {
  readonly kind: string;
  readonly version: string;
  readonly effect: HostOperatorEffect;
  readonly timeoutMs: number;
  readonly concurrency: number;
  readonly invocations: number;
  readonly failures: number;
  readonly totalMs: number;
  readonly maxMs: number;
};

export type HostOperatorInvocation = {
  readonly kind: string;
  readonly input: JsonValue;
  readonly executionId: string;
  readonly invocationId: string;
  readonly nodeId: string;
  readonly attempt: number;
  readonly effectKey: string;
  readonly secretHandles: readonly string[];
  /** Level and redaction of the workflow, for records written by the operator. */
  readonly logPolicy?: HostOperatorLogPolicy | null;
};

export type HostOperatorLogPolicy = {
  readonly minimumLevel?: 'TRACE' | 'DEBUG' | 'INFO' | 'WARN' | 'ERROR';
  /** Lowercase field names that are redacted at any depth. */
  readonly redactedFields: readonly string[];
  /** Dotted paths that are redacted. */
  readonly redactedPaths: readonly string[];
};

export type HostOperatorReply =
  | { readonly ok: true; readonly output: JsonValue }
  | { readonly ok: false; readonly error: HostOperatorFailure };

const ANY_OBJECT: JsonObject = { type: 'object' };
const MAX_DESCRIPTOR_BYTES = 8 * 1024;
const MAX_TOTAL_DESCRIPTOR_BYTES = 32 * 1024;
const MAX_OPERATORS = 32;

export function defineHostOperator<
  Input extends JsonValue = JsonValue,
  Output extends JsonValue = JsonValue,
>(
  definition: HostOperatorDefinition<Input, Output>,
): DefinedHostOperator<Input, Output> {
  const version = definition.version ?? '1.0.0';
  const effect = definition.effect ?? 'at_least_once';
  const summary = definition.summary ?? '';
  if (!/^APP\.[A-Z0-9_]+(?:\.[A-Z0-9_]+)*:[A-Z0-9_]+$/.test(definition.kind))
    throw new TypeError(
      'host operator kind must use the APP.<area>:<operation> namespace',
    );
  if (definition.kind.length > 128)
    throw new TypeError('host operator kind exceeds 128 characters');
  const versionParts = version.split('.');
  if (
    versionParts.length !== 3 ||
    versionParts.some(
      (part) => !/^(0|[1-9]\d*)$/.test(part) || Number(part) > 999,
    ) ||
    versionParts.every((part) => Number(part) === 0)
  )
    throw new TypeError(
      'host operator version must use numeric major.minor.patch values below 1000',
    );
  if (!['idempotent', 'idempotent_by_key', 'at_least_once'].includes(effect))
    throw new TypeError(
      'host operator effect must be idempotent, idempotent_by_key, or at_least_once',
    );
  if (summary.length > 256)
    throw new TypeError(
      'host operator summary must contain at most 256 characters',
    );
  if (definition.example !== undefined && !isJsonValue(definition.example))
    throw new TypeError('host operator example must be a JSON value');
  if (typeof definition.run !== 'function')
    throw new TypeError('host operator run handler is required');

  const descriptor: DefinedHostOperator<Input, Output> = {
    ...definition,
    version,
    inputSchema: definition.inputSchema ?? ANY_OBJECT,
    outputSchema: definition.outputSchema ?? ANY_OBJECT,
    effect,
    summary,
    run: (input, context) => definition.run(input, context),
    timeoutMs: boundedInteger(
      definition.timeoutMs ?? 5_000,
      1,
      30_000,
      'timeoutMs',
    ),
    maxInputBytes: boundedInteger(
      definition.maxInputBytes ?? 65_536,
      1,
      1_048_576,
      'maxInputBytes',
    ),
    maxOutputBytes: boundedInteger(
      definition.maxOutputBytes ?? 65_536,
      1,
      1_048_576,
      'maxOutputBytes',
    ),
    concurrency: boundedInteger(
      definition.concurrency ?? 16,
      1,
      64,
      'concurrency',
    ),
    sensitiveInputPaths: validatePaths(definition.sensitiveInputPaths),
    sensitiveOutputPaths: validatePaths(definition.sensitiveOutputPaths),
  };
  return descriptor;
}

export function validateHostOperators(
  operators: readonly DefinedHostOperator[],
): readonly HostOperatorDescriptor[] {
  if (operators.length > MAX_OPERATORS)
    throw new TypeError(
      `a Host may register at most ${MAX_OPERATORS} host operators`,
    );
  const kinds = new Set<string>();
  const descriptors = operators.map(({ run: _run, ...descriptor }) => {
    const normalized = descriptor.kind.toUpperCase();
    if (kinds.has(normalized))
      throw new TypeError(
        `host operator ${descriptor.kind} is registered more than once`,
      );
    kinds.add(normalized);
    const size = new TextEncoder().encode(
      JSON.stringify(descriptor),
    ).byteLength;
    if (size > MAX_DESCRIPTOR_BYTES)
      throw new TypeError(
        `host operator ${descriptor.kind} descriptor exceeds 8 KiB`,
      );
    return descriptor;
  });
  const totalBytes = new TextEncoder().encode(
    JSON.stringify(descriptors),
  ).byteLength;
  if (totalBytes > MAX_TOTAL_DESCRIPTOR_BYTES)
    throw new TypeError('host operator descriptors exceed 32 KiB in total');
  return descriptors;
}

function boundedInteger(
  value: number,
  minimum: number,
  maximum: number,
  name: string,
): number {
  if (!Number.isSafeInteger(value) || value < minimum || value > maximum)
    throw new TypeError(
      `host operator ${name} must be between ${minimum} and ${maximum}`,
    );
  return value;
}

function validatePaths(
  paths: readonly string[] | undefined,
): readonly string[] {
  const values = paths ?? [];
  if (
    values.some((path) => {
      if (!path.startsWith('/') || path.length > 512) return true;
      return path
        .slice(1)
        .split('/')
        .some((part) => {
          const decoded = part.replaceAll('~1', '/').replaceAll('~0', '~');
          return part === '' || /~(?![01])/.test(part) || decoded.includes('.');
        });
    })
  )
    throw new TypeError(
      'host operator sensitive paths must be JSON pointers of at most 512 characters',
    );
  return [...new Set(values)];
}
