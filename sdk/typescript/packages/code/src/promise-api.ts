import {
  MAX_AWAKEABLE_TTL_MS,
  type CodeRuntimeAdapter,
  type ValueOrFailure,
} from './code.js';
import type { JsonValue } from '@flektor-io/types';

type RequiredOperation = <T>(name: string, value: T | undefined) => T;

export function createPromiseApi(
  adapter: CodeRuntimeAdapter,
  required: RequiredOperation,
) {
  return {
    get: <T extends JsonValue>(name: string) =>
      required('promise.get', adapter.promiseGet)<T>(name),
    createAwakeable: (name: string, ttlMs?: number) => {
      if (!name.trim()) throw new TypeError('awakeable name is required');
      if (
        ttlMs !== undefined &&
        (!Number.isSafeInteger(ttlMs) ||
          ttlMs < 1 ||
          ttlMs > MAX_AWAKEABLE_TTL_MS)
      )
        throw new RangeError(
          `awakeable ttl must be between 1 and ${MAX_AWAKEABLE_TTL_MS} milliseconds`,
        );
      return required(
        'promise.createAwakeable',
        adapter.promiseCreateAwakeable,
      )(name, ttlMs);
    },
    complete: (name: string, value: ValueOrFailure) =>
      required('promise.complete', adapter.promiseComplete)(name, value),
  };
}
