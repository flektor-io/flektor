import { describe, expect, it } from 'bun:test';
import { digestJson, isJsonValue, sha256Hex } from '../index.js';

describe('neutral JSON helpers', () => {
  it('accepts JSON values and rejects runtime objects', () => {
    expect(isJsonValue({ nested: [true, null, 1] })).toBe(true);
    expect(isJsonValue({ invalid: BigInt(1) })).toBe(false);
  });

  it('keeps canonical JSON digests independent of object insertion order', () => {
    expect(digestJson({ b: 2, a: 1 })).toBe(digestJson({ a: 1, b: 2 }));
    expect(sha256Hex(new TextEncoder().encode('flektor'))).toMatch(
      /^[0-9a-f]{64}$/,
    );
  });
});
