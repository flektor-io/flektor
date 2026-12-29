import { isJsonValue, type JsonValue } from '@flektor-io/types';
import type { CodePortLimits } from './code.js';

export const DEFAULT_CODE_PORT_LIMITS: CodePortLimits = {
  maxStreamItems: 32,
  maxStreamBytes: 2 * 1024 * 1024,
};

export class CodePortError extends Error {
  readonly code: string;
  readonly details: JsonValue | undefined;
  readonly retryable: boolean | undefined;
  readonly terminal: boolean | undefined;

  constructor(error: {
    readonly code: string;
    readonly message: string;
    readonly details?: JsonValue;
    readonly retryable?: boolean;
    readonly terminal?: boolean;
    readonly cause?: unknown;
  }) {
    super(
      error.message,
      error.cause === undefined ? undefined : { cause: error.cause },
    );
    this.name = 'CodePortError';
    this.code = error.code;
    this.details = error.details;
    this.retryable = error.retryable;
    this.terminal = error.terminal;
  }
}

export function validatePortCall(
  port: string,
  operation: string,
  args: readonly JsonValue[],
): void {
  if (!port.trim() || port.trim() !== port)
    throw new TypeError('port name must be non-empty and trimmed');
  if (!operation.trim() || operation.trim() !== operation)
    throw new TypeError('port operation must be non-empty and trimmed');
  if (!Array.isArray(args) || !args.every(isJsonValue))
    throw new TypeError('port arguments must be JSON values');
}

export async function* boundedPortStream<T extends JsonValue>(
  source: AsyncIterable<JsonValue>,
  limits: CodePortLimits,
): AsyncIterable<T> {
  const iterator = source[Symbol.asyncIterator]();
  let count = 0;
  let totalBytes = 0;
  try {
    while (true) {
      const next = await iterator.next();
      if (next.done) return;
      if (count >= limits.maxStreamItems)
        throw new RangeError('port stream exceeds its item limit');
      if (!isJsonValue(next.value))
        throw new TypeError('port stream item is not a JSON value');
      const itemBytes = new TextEncoder().encode(
        JSON.stringify(next.value),
      ).byteLength;
      totalBytes += itemBytes;
      if (totalBytes > limits.maxStreamBytes)
        throw new RangeError('port stream exceeds its byte limit');
      count += 1;
      yield next.value as T;
    }
  } finally {
    if (iterator.return !== undefined) await iterator.return();
  }
}
