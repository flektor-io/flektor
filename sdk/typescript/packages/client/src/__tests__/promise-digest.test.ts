import { expect, test } from 'bun:test';
import { readFile } from 'node:fs/promises';
import { canonicalBytes, type JsonValue } from '@flektor-io/types';
import { promiseContentDigest } from '../promise-digest.js';

type PromiseDigestFixture = {
  cases: Array<{
    name: string;
    kind: 'resolve' | 'reject';
    outcome: Record<string, JsonValue>;
    canonical?: string;
    digest?: string;
    error?: string;
  }>;
};

test('promise callback digests match the shared Rust and TypeScript corpus', async () => {
  const fixture = JSON.parse(
    await readFile(
      new URL(
        '../../../../../metadata/conformance/promise-content-digests.json',
        import.meta.url,
      ),
      'utf8',
    ),
  ) as PromiseDigestFixture;

  for (const item of fixture.cases) {
    const material = { kind: item.kind, ...item.outcome } as JsonValue;
    if (item.error === 'unsafe-integer') {
      expect(
        () => promiseContentDigest(item.kind, item.outcome),
        item.name,
      ).toThrow();
      continue;
    }
    if (item.canonical === undefined || item.digest === undefined) {
      throw new Error(
        `Promise digest case ${item.name} has no expected canonical output`,
      );
    }
    expect(new TextDecoder().decode(canonicalBytes(material)), item.name).toBe(
      item.canonical,
    );
    expect(promiseContentDigest(item.kind, item.outcome), item.name).toBe(
      item.digest,
    );
  }
});
