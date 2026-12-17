import { describe, expect, it } from 'bun:test';
import { canonicalize } from '../canonical.js';
import { digestJson } from '../digest.js';

describe('canonicalization', () => {
  it('sorts object keys by UTF-8 and preserves arrays', () => {
    expect(canonicalize({ z: 1, a: [true, null, 'x'] })).toBe(
      '{"a":[true,null,"x"],"z":1}',
    );
  });

  it('produces the same digest for equivalent object insertion order', () => {
    expect(digestJson({ b: 2, a: 1 })).toBe(digestJson({ a: 1, b: 2 }));
  });
});
