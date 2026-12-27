import { describe, expect, test } from 'bun:test';
import { engineValue, RustEngineUtilityError } from '../engine.js';

describe('Rust engine utility envelope', () => {
  test('returns synchronous values from the supported version', () => {
    const result = engineValue<string>(
      '{"contractVersion":"1.0.0","ok":true,"value":"digest"}',
    );

    expect(result).toBe('digest');
    expect(result).not.toBeInstanceOf(Promise);
  });

  test('preserves typed Rust utility errors', () => {
    let failure: unknown;
    try {
      engineValue(
        '{"contractVersion":"1.0.0","ok":false,"error":{"code":"INVALID_YAML","message":"unsupported YAML"}}',
      );
    } catch (error) {
      failure = error;
    }

    expect(failure).toBeInstanceOf(RustEngineUtilityError);
    expect((failure as RustEngineUtilityError).code).toBe('INVALID_YAML');
    expect((failure as Error).message).toBe('unsupported YAML');
  });

  test('rejects malformed and unsupported utility envelopes', () => {
    const malformed = () => engineValue('{}');
    const unsupported = () =>
      engineValue('{"contractVersion":"2.0.0","ok":true,"value":null}');

    expect(malformed).toThrow('Wasm utility response is invalid');
    expect(unsupported).toThrow('Wasm utility contract version is unsupported');
  });
});
