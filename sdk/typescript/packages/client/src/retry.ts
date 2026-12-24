import type { JsonValue } from '@flektor-io/types';
import errorRegistry from '../.generated/contracts/errors.json' with {
  type: 'json',
};
import { FlektorError } from '@flektor-io/core';
import { RETRY_CATALOG } from '../.generated/contracts/retry-catalog.js';
import {
  RpcClientError,
  type CallOptions,
  type RpcInput,
  type RpcTransport,
} from './transport.js';

export type RetryPolicy = {
  readonly maxAttempts: number;
  readonly baseDelayMs: number;
  readonly maxDelayMs: number;
  readonly jitter: 'full' | 'none';
  readonly respectRetryAfter: boolean;
};
export type RetryPolicyOptions = Partial<RetryPolicy>;
export type RetryClock = {
  now(): number;
  wait(delayMs: number, signal?: AbortSignal): Promise<void>;
};
export type RetryingRpcTransportOptions = {
  readonly policy?: RetryPolicyOptions;
  readonly clock?: RetryClock;
  readonly random?: () => number;
};
const defaultPolicy: RetryPolicy = {
  maxAttempts: 3,
  baseDelayMs: 100,
  maxDelayMs: 10_000,
  jitter: 'full',
  respectRetryAfter: true,
};
const defaultClock: RetryClock = {
  now: () => Date.now(),
  wait: (delayMs, signal) =>
    new Promise<void>((resolve, reject) => {
      if (signal?.aborted) {
        reject(new RpcClientError('CANCELLED', 'Retry was cancelled'));
        return;
      }
      const abort = () => {
        clearTimeout(timer);
        reject(new RpcClientError('CANCELLED', 'Retry was cancelled'));
      };
      const timer = setTimeout(() => {
        signal?.removeEventListener('abort', abort);
        resolve();
      }, delayMs);
      signal?.addEventListener('abort', abort, { once: true });
    }),
};
export class RetryingRpcTransport implements RpcTransport {
  private readonly policy: RetryPolicy;
  private readonly clock: RetryClock;
  private readonly random: () => number;

  constructor(
    private readonly base: RpcTransport,
    options: RetryingRpcTransportOptions = {},
  ) {
    this.policy = resolvePolicy(options.policy);
    this.clock = options.clock ?? defaultClock;
    this.random = options.random ?? Math.random;
  }

  async unary<TRequest extends JsonValue, TResponse extends JsonValue>(
    path: string,
    request: TRequest,
    options?: CallOptions,
  ): Promise<TResponse> {
    const catalog = catalogEntry(path);
    if (!catalog || !retryableOperation(catalog, request))
      return this.base.unary(path, request, options);
    const startedAt = this.clock.now();
    const deadlineAt = deadlineFor(options, startedAt);
    for (let attempt = 1; ; attempt += 1) {
      checkBudget(options?.signal, deadlineAt, this.clock);
      try {
        return await this.base.unary(
          path,
          request,
          attemptOptions(options, deadlineAt, this.clock),
        );
      } catch (error) {
        if (
          attempt >= this.policy.maxAttempts ||
          !isRetryableError(error) ||
          options?.signal?.aborted
        )
          throw error;
        const delayMs = retryDelayMs(
          error,
          attempt,
          this.policy,
          this.random,
          this.clock,
        );
        checkBudget(options?.signal, deadlineAt, this.clock);
        if (
          deadlineAt !== undefined &&
          deadlineAt - this.clock.now() <= delayMs
        )
          throw new RpcClientError(
            'DEADLINE_EXCEEDED',
            'Retry deadline exceeded',
          );
        await this.clock.wait(delayMs, options?.signal);
      }
    }
  }

  stream<TResponse extends JsonValue>(
    path: string,
    request: RpcInput | AsyncIterable<RpcInput>,
    options?: CallOptions,
  ): AsyncIterable<TResponse> {
    return this.base.stream(path, request, options);
  }
}
type CatalogEntry = (typeof RETRY_CATALOG)[keyof typeof RETRY_CATALOG];

function catalogEntry(path: string): CatalogEntry | undefined {
  const separator = path.lastIndexOf('/');
  if (separator <= 1 || separator === path.length - 1) return undefined;
  const key = `${path.slice(1, separator).replace('/', '.')}.${path.slice(separator + 1)}`;
  return key in RETRY_CATALOG
    ? RETRY_CATALOG[key as keyof typeof RETRY_CATALOG]
    : undefined;
}
function retryableOperation(entry: CatalogEntry, request: JsonValue): boolean {
  if (!entry.idempotent) return false;
  if (!entry.receipt) return true;
  if (!isRecord(request)) return false;
  return (entry.keyFields ?? []).some(
    (field) =>
      hasValue(request[field]) || hasValue(request[snakeToCamel(field)]),
  );
}
function hasValue(value: unknown): boolean {
  return typeof value === 'string'
    ? value.trim().length > 0
    : value !== undefined;
}
function resolvePolicy(options: RetryPolicyOptions = {}): RetryPolicy {
  const policy = { ...defaultPolicy, ...options };
  if (!Number.isSafeInteger(policy.maxAttempts) || policy.maxAttempts < 1)
    throw new RangeError('retry maxAttempts must be a positive integer');
  if (!Number.isFinite(policy.baseDelayMs) || policy.baseDelayMs < 0)
    throw new RangeError('retry baseDelayMs must be non-negative');
  if (
    !Number.isFinite(policy.maxDelayMs) ||
    policy.maxDelayMs < policy.baseDelayMs
  )
    throw new RangeError('retry maxDelayMs must be at least baseDelayMs');
  if (policy.jitter !== 'full' && policy.jitter !== 'none')
    throw new TypeError('retry jitter must be full or none');
  return policy;
}
function deadlineFor(
  options: CallOptions | undefined,
  startedAt: number,
): number | undefined {
  const deadline = options?.deadline?.getTime();
  const timeout =
    options?.timeoutMs === undefined
      ? undefined
      : startedAt + options.timeoutMs;
  if (deadline === undefined) return timeout;
  if (timeout === undefined) return deadline;
  return Math.min(deadline, timeout);
}
function attemptOptions(
  options: CallOptions | undefined,
  deadlineAt: number | undefined,
  clock: RetryClock,
): CallOptions | undefined {
  if (deadlineAt === undefined) return options;
  const remaining = deadlineAt - clock.now();
  if (remaining <= 0)
    throw new RpcClientError('DEADLINE_EXCEEDED', 'Retry deadline exceeded');
  return {
    ...options,
    timeoutMs:
      options?.timeoutMs === undefined
        ? remaining
        : Math.min(options.timeoutMs, remaining),
  };
}
function checkBudget(
  signal: AbortSignal | undefined,
  deadlineAt: number | undefined,
  clock: RetryClock,
): void {
  if (signal?.aborted)
    throw new RpcClientError('CANCELLED', 'Retry was cancelled');
  if (deadlineAt !== undefined && clock.now() >= deadlineAt)
    throw new RpcClientError('DEADLINE_EXCEEDED', 'Retry deadline exceeded');
}
function retryDelayMs(
  error: unknown,
  attempt: number,
  policy: RetryPolicy,
  random: () => number,
  clock: RetryClock,
): number {
  const retryAfter = policy.respectRetryAfter
    ? retryAfterMs(error, clock)
    : undefined;
  if (retryAfter !== undefined) return Math.min(policy.maxDelayMs, retryAfter);
  const exponential = Math.min(
    policy.maxDelayMs,
    policy.baseDelayMs * 2 ** Math.min(30, attempt - 1),
  );
  if (policy.jitter === 'none') return exponential;
  return exponential * Math.min(1, Math.max(0, random()));
}
function isRetryableError(error: unknown): boolean {
  if (
    !(error instanceof FlektorError) ||
    error.contractVersion !== errorRegistry.version
  )
    return false;
  const record = errorRecord(error);
  const code = stringValue(record?.code)?.toUpperCase();
  const scope = stringValue(record?.scope) ?? 'sdk';
  if (code === undefined) return false;
  return (
    errorRegistry.errors.find(
      (entry) => entry.scope === scope && entry.code === code,
    )?.retryable ?? false
  );
}
function retryAfterMs(error: unknown, clock: RetryClock): number | undefined {
  const details = detailRecord(error);
  const direct = numberValue(
    details?.retryAfterMs ?? details?.retry_after_ms ?? details?.retryAfter,
  );
  if (direct !== undefined) return Math.max(0, direct);
  const header = errorRecord(error)?.metadata;
  if (header instanceof Headers) {
    const value = header.get('retry-after');
    if (value) {
      const seconds = Number(value);
      if (Number.isFinite(seconds)) return Math.max(0, seconds * 1000);
      const date = Date.parse(value);
      if (Number.isFinite(date)) return Math.max(0, date - clock.now());
    }
  }
  return undefined;
}
function errorRecord(value: unknown): Record<string, unknown> | undefined {
  return isRecord(value) ? value : undefined;
}
function detailRecord(value: unknown): Record<string, unknown> | undefined {
  const details = errorRecord(value)?.details;
  if (isRecord(details)) return details;
  if (!Array.isArray(details)) return undefined;
  for (const detail of details) {
    if (isRecord(detail?.debug)) return detail.debug;
    if (isRecord(detail)) return detail;
  }
  return undefined;
}
function numberValue(value: unknown): number | undefined {
  const number = typeof value === 'number' ? value : Number(value);
  return Number.isFinite(number) && number >= 0 ? number : undefined;
}
function stringValue(value: unknown): string | undefined {
  return typeof value === 'string' && value.length > 0 ? value : undefined;
}
function snakeToCamel(value: string): string {
  return value.replace(/_([a-z])/g, (_, character: string) =>
    character.toUpperCase(),
  );
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}
