import { readFileSync } from 'node:fs';
import { resolve } from 'node:path';
import { expect, test } from 'bun:test';
import * as contracts from '../index.js';
import * as limits from '../limits.js';

const LIMITS_PATH = resolve(
  import.meta.dirname,
  '../../../../../../contracts/1.0.0/limits.json',
);

function constantName(id: string): string {
  return id
    .replaceAll('.', '_')
    .replace(/([a-z0-9])([A-Z])/g, '$1_$2')
    .toUpperCase();
}

test('generated limits module matches limits json', () => {
  // Arrange
  const document = JSON.parse(readFileSync(LIMITS_PATH, 'utf8')) as {
    limits: Array<{ id: string; value: number }>;
  };
  const generated = limits as unknown as Record<string, number>;
  const published = contracts as unknown as Record<string, number>;

  // Act
  const values = document.limits.map((entry) => ({
    id: entry.id,
    generated: generated[constantName(entry.id)],
    published: published[constantName(entry.id)],
  }));

  // Assert
  expect(values).toEqual(
    document.limits.map((entry) => ({
      id: entry.id,
      generated: entry.value,
      published: entry.value,
    })),
  );
});
