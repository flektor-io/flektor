import { describe, expect, it } from 'bun:test';
import type { JsonValue } from '../index.js';
import { canonicalize } from '../index.js';
import numberProfileFixture from '../../../../../../contracts/1.0.0/fixtures/canonical-json-number-profile.json' with {
  type: 'json',
};

type NumberCase = {
  name: string;
  input: string;
  canonical?: string;
  error?: string;
};

describe('shared canonical JSON number profile', () => {
  it('matches canonical bytes or rejects unsafe integers from the shared fixture', () => {
    const cases = numberProfileFixture.cases as NumberCase[];
    for (const testCase of cases) {
      const value = JSON.parse(testCase.input) as JsonValue;
      if (testCase.canonical !== undefined) {
        expect(canonicalize(value), testCase.name).toBe(testCase.canonical);
      } else {
        expect(() => canonicalize(value), testCase.name).toThrow(
          'shared safe-integer range',
        );
      }
    }
  });

  it('sorts object keys recursively while preserving array order', () => {
    expect(canonicalize({ z: [{ b: 2, a: 1 }], a: 0 })).toBe(
      '{"a":0,"z":[{"a":1,"b":2}]}',
    );
  });
});
