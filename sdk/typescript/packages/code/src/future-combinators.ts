import { CodeFuture, type DurableFutureTree } from './code.js';
import {
  CodeCombinatorError,
  type CodeFutureLimits,
  validateFutureTree,
} from './code-limits.js';
import type { JsonValue } from '@flektor-io/types';

export function combinator(
  kind: Extract<
    DurableFutureTree['kind'],
    'all' | 'firstSucceeded' | 'firstCompleted' | 'quorum'
  >,
  futures: readonly CodeFuture[],
  required: number | undefined,
  limits: CodeFutureLimits,
  waiter?: () => Promise<JsonValue>,
): CodeFuture {
  if (futures.length === 0)
    throw new CodeCombinatorError('empty_combinator', 'empty_combinator');
  const children = futures.map((future) => future.tree);
  const tree =
    kind === 'quorum'
      ? { kind, required: required ?? 1, children }
      : { kind, children };
  validateFutureTree(tree, limits);
  return new CodeFuture(
    tree,
    futures.flatMap((future) => future.deadlines),
    waiter,
  );
}

export async function firstSucceeded(
  futures: readonly CodeFuture[],
): Promise<JsonValue> {
  return new Promise<JsonValue>((resolve, reject) => {
    let failures = 0;
    let lastError: unknown;
    for (const future of futures)
      void future.wait().then(resolve, (error) => {
        failures += 1;
        lastError = error;
        if (failures === futures.length) reject(lastError);
      });
  });
}

export async function quorum(
  futures: readonly CodeFuture[],
  required: number,
): Promise<JsonValue> {
  const values: JsonValue[] = [];
  let failures = 0;
  return new Promise((resolve, reject) => {
    for (const future of futures)
      void future.wait().then(
        (value) => {
          values.push(value);
          if (values.length >= required) resolve(values);
        },
        (error) => {
          failures += 1;
          if (futures.length - failures < required) reject(error);
        },
      );
  });
}
