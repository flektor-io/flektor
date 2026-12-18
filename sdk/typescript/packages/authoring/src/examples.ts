import generatedPatterns from './generated/pattern-examples.json' with {
  type: 'json',
};
import type { AuthoringDocument } from './types.js';

const examples = generatedPatterns as unknown as readonly {
  pattern: string;
  document: AuthoringDocument;
}[];
const exampleByPattern = new Map(
  examples.map(({ pattern, document }) => [pattern, document]),
);

export function listExamplePatterns(): string[] {
  return examples.map(({ pattern }) => pattern);
}

export function exampleFor(pattern: string): AuthoringDocument | undefined {
  const example = exampleByPattern.get(pattern);
  return example === undefined ? undefined : structuredClone(example);
}
