import type { CodeFuture } from './code.js';
import { CodeCombinatorError, type CodeFutureLimits } from './code-limits.js';
import { combinator, firstSucceeded, quorum } from './future-combinators.js';

export function allCodeFutures(
  futures: readonly CodeFuture[],
  limits: CodeFutureLimits,
): CodeFuture {
  return combinator('all', futures, undefined, limits, () =>
    Promise.all(futures.map((future) => future.wait())),
  );
}

export function anyCodeFuture(
  futures: readonly CodeFuture[],
  limits: CodeFutureLimits,
): CodeFuture {
  return combinator('firstSucceeded', futures, undefined, limits, () =>
    firstSucceeded(futures),
  );
}

export function raceCodeFutures(
  futures: readonly CodeFuture[],
  limits: CodeFutureLimits,
): CodeFuture {
  return combinator('firstCompleted', futures, undefined, limits, () =>
    Promise.race(futures.map((future) => future.wait())),
  );
}

export function quorumCodeFutures(
  required: number,
  futures: readonly CodeFuture[],
  limits: CodeFutureLimits,
): CodeFuture {
  if (
    !Number.isSafeInteger(required) ||
    required < 1 ||
    required > futures.length
  )
    throw new CodeCombinatorError(
      'invalid_quorum',
      `invalid_quorum required ${required} children ${futures.length}`,
    );
  return combinator('quorum', futures, required, limits, () =>
    quorum(futures, required),
  );
}

export function timeoutCodeFuture(
  future: CodeFuture,
  durationMs: number,
  limits: CodeFutureLimits,
  sleep: (duration: number) => CodeFuture | Promise<CodeFuture>,
): CodeFuture {
  if (!Number.isSafeInteger(durationMs) || durationMs < 0)
    throw new RangeError(
      'timeout duration must be a non-negative safe integer',
    );
  const timer = sleep(durationMs);
  if (timer instanceof Promise)
    throw new Error(
      'timeout requires an adapter with synchronous future creation',
    );
  return combinator('firstCompleted', [future, timer], undefined, limits);
}
