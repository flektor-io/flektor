import type { DurableFutureTree } from './code.js';
import type { JsonObject } from '@flektor-io/types';

export type CodeFutureLimits = {
  readonly maxDepth: number;
  readonly maxFanout: number;
};

export type WorkflowFutureLimits = CodeFutureLimits;

export const defaultCodeFutureLimits: CodeFutureLimits = {
  maxDepth: 64,
  maxFanout: 256,
};

export class CodeCombinatorError extends Error {
  readonly code:
    | 'empty_combinator'
    | 'future_depth_exceeded'
    | 'future_fanout_exceeded'
    | 'invalid_quorum';

  constructor(code: CodeCombinatorError['code'], message: string) {
    super(message);
    this.name = 'CodeCombinatorError';
    this.code = code;
  }
}

export function validateFutureTree(
  tree: DurableFutureTree,
  limits: CodeFutureLimits = defaultCodeFutureLimits,
  depth = 0,
): void {
  if (depth > limits.maxDepth)
    throw new CodeCombinatorError(
      'future_depth_exceeded',
      `future_depth_exceeded depth ${depth} max ${limits.maxDepth}`,
    );
  if (tree.kind === 'completion') return;
  if (tree.children.length > limits.maxFanout)
    throw new CodeCombinatorError(
      'future_fanout_exceeded',
      `future_fanout_exceeded fanout ${tree.children.length} max ${limits.maxFanout}`,
    );
  for (const child of tree.children)
    validateFutureTree(child, limits, depth + 1);
}

export function futureTreeToWire(tree: DurableFutureTree): JsonObject {
  if (tree.kind === 'completion') return { future: 'completion', id: tree.id };
  const children = tree.children.map((child) => futureTreeToWire(child));
  return tree.kind === 'quorum'
    ? { future: 'quorum', required: tree.required, children }
    : { future: wireKind(tree.kind), children };
}

function wireKind(kind: 'all' | 'firstSucceeded' | 'firstCompleted'): string {
  return kind === 'firstSucceeded'
    ? 'first_succeeded'
    : kind === 'firstCompleted'
      ? 'first_completed'
      : 'all';
}
