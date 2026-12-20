import type { Clock } from './clock.js';
import type { MaybePromise, PortCallContext } from './common.js';
import { FlektorPortError } from './errors.js';

export function createPortCallContext(
  values: Partial<PortCallContext> = {},
): PortCallContext {
  return {
    requestId: values.requestId ?? 'test-request',
    attempt: values.attempt ?? 1,
    signal: values.signal ?? new AbortController().signal,
    ...(values.now === undefined ? {} : { now: values.now }),
    ...(values.correlationId === undefined
      ? {}
      : { correlationId: values.correlationId }),
    ...(values.idempotencyKey === undefined
      ? {}
      : { idempotencyKey: values.idempotencyKey }),
    ...(values.deadlineAt === undefined
      ? {}
      : { deadlineAt: values.deadlineAt }),
    ...(values.traceContext === undefined
      ? {}
      : { traceContext: values.traceContext }),
    ...(values.principal === undefined ? {} : { principal: values.principal }),
    ...(values.baggage === undefined ? {} : { baggage: values.baggage }),
    ...(values.metadata === undefined ? {} : { metadata: values.metadata }),
  };
}

export class FakeClock implements Clock {
  constructor(private currentTime = 0) {}

  now(): number {
    return this.currentTime;
  }

  advance(milliseconds: number): void {
    if (milliseconds < 0) throw new RangeError('Clock cannot move backwards');
    this.currentTime += milliseconds;
  }
}

export async function collectAsyncIterable<T>(
  source: AsyncIterable<T>,
): Promise<T[]> {
  const values: T[] = [];
  for await (const value of source) values.push(value);
  return values;
}

export async function assertIdempotent<T>(
  operation: (idempotencyKey: string) => MaybePromise<T>,
  idempotencyKey: string,
  equals: (first: T, second: T) => boolean = Object.is,
): Promise<T> {
  const first = await operation(idempotencyKey);
  const second = await operation(idempotencyKey);
  if (!equals(first, second))
    throw new Error('Operation did not return the same idempotent result');
  return first;
}

export function assertPortError(
  error: unknown,
  kind: FlektorPortError['kind'],
): FlektorPortError {
  if (!(error instanceof FlektorPortError) || error.kind !== kind)
    throw new Error(`Expected a ${kind} FlektorPortError`);
  return error;
}
