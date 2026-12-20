import { describe, expect, it } from 'bun:test';
import { readFileSync } from 'node:fs';
import { FlektorError } from '@flektor-io/core';
import { ABI_MAJOR, MAX_ENVELOPE_COUNT, encodeEnvelope } from '../envelope.js';
import { WasmVmError } from '../errors.js';

describe('shared envelope codec', () => {
  it('keeps the shared structured error fields on the Wasm Error surface', () => {
    // Arrange
    const fixture = JSON.parse(
      readFileSync(
        new URL(
          '../../../../../../contracts/1.0.0/fixtures/error-envelopes.json',
          import.meta.url,
        ),
        'utf8',
      ),
    ) as {
      cases: Array<{
        envelope: unknown;
        expected: {
          scope: string;
          code: string;
          category: string;
          retryable: boolean;
          terminal: boolean;
          pausable: boolean;
          contractVersion: string;
          phase?: string;
          node?: string;
          correlationId?: string;
          origin?: { namespace: string; code: string };
          deliveryState?: 'not_sent' | 'outcome_unknown';
        };
      }>;
    };
    // Act
    const projected = fixture.cases.map((testCase) => {
      const cause = new Error('local wasm decoder failed');
      const semantic = FlektorError.fromEnvelope(testCase.envelope, { cause });
      const error = new WasmVmError(semantic.toJSON(), cause);
      return {
        testCase,
        cause,
        error,
        serialized: JSON.stringify(error.error),
      };
    });

    // Assert
    expect(projected).toHaveLength(fixture.cases.length);
    for (const { testCase, cause, error, serialized } of projected) {
      expect(error.scope).toBe(testCase.expected.scope);
      expect(error.code).toBe(testCase.expected.code);
      expect(error.category).toBe(testCase.expected.category);
      expect(error.retryable).toBe(testCase.expected.retryable);
      expect(error.terminal).toBe(testCase.expected.terminal);
      expect(error.pausable).toBe(testCase.expected.pausable);
      expect(error.contractVersion).toBe(testCase.expected.contractVersion);
      expect(error.phase).toBe(testCase.expected.phase);
      expect(error.node).toBe(testCase.expected.node);
      expect(error.correlationId).toBe(testCase.expected.correlationId);
      expect(error.origin).toEqual(testCase.expected.origin);
      expect(
        (error.details as Record<string, unknown> | undefined)?.deliveryState,
      ).toBe(testCase.expected.deliveryState);
      expect(error.cause).toBe(cause);
      expect(serialized).not.toContain('fixture-message-secret');
      expect(serialized).not.toContain('fixture-detail-secret');
    }
  });

  it('matches the Rust end and sleep fixtures byte for byte', () => {
    expect(encodeEnvelope(13, [])).toEqual(new Uint8Array([1, 0, 13, 0, 0, 0]));
    expect(
      encodeEnvelope(2, [
        { tag: 1, kind: 'i64', value: 1000 },
        { tag: 2, kind: 'utf8', value: 'pause' },
      ]),
    ).toEqual(
      new Uint8Array([
        1, 0, 2, 0, 2, 0, 1, 0, 2, 8, 0, 0, 0, 232, 3, 0, 0, 0, 0, 0, 0, 2, 0,
        4, 5, 0, 0, 0, 112, 97, 117, 115, 101,
      ]),
    );
  });

  it('rejects non-canonical fields and total-size violations', () => {
    expect(() =>
      encodeEnvelope(1, [
        { tag: 2, kind: 'unit', value: null },
        { tag: 1, kind: 'unit', value: null },
      ]),
    ).toThrow();
    expect(() =>
      encodeEnvelope(1, [{ tag: 1, kind: 'utf8', value: 'x' }], 13),
    ).toThrow();
    expect(() =>
      encodeEnvelope(
        1,
        Array.from({ length: MAX_ENVELOPE_COUNT + 1 }, (_, tag) => ({
          tag,
          kind: 'unit' as const,
          value: null,
        })),
      ),
    ).toThrow();
    expect(ABI_MAJOR).toBe(1);
  });

  it('accepts an exact size limit and checks multibyte UTF-8 bytes after the lower bound', () => {
    // Arrange
    const exactLimit = 6 + 7 + 1;

    // Act
    const exact = encodeEnvelope(
      1,
      [{ tag: 1, kind: 'utf8', value: 'x' }],
      exactLimit,
    );

    // Assert
    expect(exact).toHaveLength(exactLimit);
    expect(() =>
      encodeEnvelope(1, [{ tag: 1, kind: 'utf8', value: '🔥' }], 16),
    ).toThrow(`envelope encoded size exceeds 16`);
  });

  it('rejects oversized UTF-8 and JSON text with the existing size error', () => {
    // Arrange
    const oversized = 'x'.repeat(16 * 1024 * 1024);

    // Act
    const utf8 = () =>
      encodeEnvelope(1, [{ tag: 1, kind: 'utf8', value: oversized }]);
    const json = () =>
      encodeEnvelope(1, [{ tag: 1, kind: 'json', value: { oversized } }]);

    // Assert
    expect(utf8).toThrow(`envelope encoded size exceeds 2097152`);
    expect(json).toThrow(`envelope encoded size exceeds 2097152`);
  });
});
