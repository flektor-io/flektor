import { describe, expect, it } from 'bun:test';
import { readFileSync } from 'node:fs';
import errorRegistry from '../../.generated/contracts/errors.json' with {
  type: 'json',
};
import { FlektorError, type FlektorErrorCategory } from '../errors.js';

describe('FlektorError', () => {
  it('projects description and recommended action for every catalog entry', () => {
    for (const entry of errorRegistry.errors) {
      const error = new FlektorError(
        entry.code,
        'catalog projection',
        undefined,
        {
          scope: entry.scope,
        },
      );
      expect(error.description).toBe(entry.description);
      expect(error.recommendedAction).toBe(entry.recommendedAction);
    }
  });

  it('projects the shared error corpus with catalog classification and redaction', () => {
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
      contractVersion: string;
      cases: Array<{
        id: string;
        status: number;
        envelope: unknown;
        expected: {
          scope: string;
          code: string;
          category: FlektorErrorCategory;
          retryable: boolean;
          terminal: boolean;
          pausable: boolean;
          contractVersion: string;
          phase?: string;
          node?: string;
          correlationId?: string;
          origin?: { namespace: string; code: string };
          deliveryState?: 'not_sent' | 'outcome_unknown';
          applicationCode?: string;
          redactedValue?: string;
        };
      }>;
      negativeCases: Array<{
        id: string;
        envelope: unknown;
        sdkProjection: string;
      }>;
    };

    // Act
    const projected = fixture.cases.map((testCase) => ({
      testCase,
      error: FlektorError.fromEnvelope(testCase.envelope, {
        transportStatus: testCase.status,
      }),
    }));

    // Assert
    expect(fixture.contractVersion).toBe('1.0.0');
    for (const { testCase, error } of projected) {
      const expected = testCase.expected;
      expect(error.scope).toBe(expected.scope);
      expect(error.code).toBe(expected.code);
      expect(error.category).toBe(expected.category);
      expect(error.retryable).toBe(expected.retryable);
      expect(error.terminal).toBe(expected.terminal);
      expect(error.pausable).toBe(expected.pausable);
      expect(error.contractVersion).toBe(expected.contractVersion);
      expect(error.phase).toBe(expected.phase ?? undefined);
      expect(error.node).toBe(expected.node ?? undefined);
      expect(error.correlationId).toBe(expected.correlationId);
      expect(error.origin).toEqual(expected.origin ?? undefined);
      expect(error.deliveryState).toBe(expected.deliveryState);
      if (expected.applicationCode !== undefined)
        expect(error.details?.applicationCode).toBe(expected.applicationCode);
      expect(error.transportStatus).toBe(testCase.status);
      expect(error.cause).toBeUndefined();
      const serialized = JSON.stringify(error.toJSON());
      expect(serialized).not.toContain('fixture-message-secret');
      expect(serialized).not.toContain('fixture-detail-secret');
      if (testCase.id === 'known-engine-error')
        expect(serialized).toContain('••••');
    }
    const negative = fixture.negativeCases
      .filter((testCase) => testCase.sdkProjection !== 'reject')
      .map((testCase) => FlektorError.fromEnvelope(testCase.envelope));
    expect(negative[0]?.code).toBe('NODE_TIMEOUT');
    expect(negative[0]?.category).toBe('unknown');
    expect(negative[0]?.retryable).toBe(false);
    expect(negative[1]?.category).toBe('timeout');
    expect(negative[1]?.retryable).toBe(true);
    expect(negative[1]?.terminal).toBe(false);
    expect(negative[1]?.pausable).toBe(false);
    const unsupportedScope = fixture.negativeCases.find(
      (testCase) => testCase.sdkProjection === 'reject',
    );
    expect(() => FlektorError.fromEnvelope(unsupportedScope?.envelope)).toThrow(
      expect.objectContaining({ code: 'ENGINE_INVALID_RESPONSE' }),
    );
  });

  it('keeps the local cause out of serialized error envelopes', () => {
    // Arrange
    const cause = new Error('local decoder password=local-secret');
    const error = new FlektorError('INTERNAL', 'request failed', undefined, {
      cause,
    });

    // Act
    const envelope = JSON.stringify(error.toJSON());

    // Assert
    expect(error.cause).toBe(cause);
    expect(envelope).not.toContain('local-secret');
  });

  it('does not infer an unknown error category from code or message text', () => {
    // Arrange
    const code = 'PROVIDER_TIMEOUT_CONFLICT';
    const message = 'authorization failed because the request timed out';

    // Act
    const error = new FlektorError(code, message);

    // Assert
    expect(error.category).toBe('unknown');
    expect(error.retryable).toBe(false);
  });

  it('uses the registered classification for a known error code', () => {
    // Arrange
    const code = 'DEADLINE_EXPIRED';
    const message = 'engine deadline expired';

    // Act
    const error = new FlektorError(code, message);

    // Assert
    expect(error.category).toBe('timeout');
    expect(error.retryable).toBe(true);
    expect(error.terminal).toBe(false);
    expect(error.pausable).toBe(false);
  });

  it('keeps classification and delivery state independent from message text', () => {
    // Arrange
    const envelope = {
      scope: 'engine',
      code: 'NODE_TIMEOUT',
      category: 'timeout',
      retryable: true,
      terminal: false,
      pausable: false,
      contractVersion: '1.0.0',
      details: { deliveryState: 'outcome_unknown' as const },
    };

    // Act
    const first = FlektorError.fromEnvelope({
      ...envelope,
      message: 'node timed out',
    });
    const second = FlektorError.fromEnvelope({
      ...envelope,
      message: 'the node exceeded its budget',
    });

    // Assert
    expect([
      first.scope,
      first.code,
      first.category,
      first.retryable,
      first.terminal,
      first.pausable,
      first.deliveryState,
    ]).toEqual([
      second.scope,
      second.code,
      second.category,
      second.retryable,
      second.terminal,
      second.pausable,
      second.deliveryState,
    ]);
    expect(first.message).not.toBe(second.message);
  });

  it('does not map a transport status into a semantic retryable code', () => {
    // Arrange
    const code = '14';
    const message = 'UNAVAILABLE';

    // Act
    const error = new FlektorError(code, message);

    // Assert
    expect(error.code).toBe(code);
    expect(error.category).toBe('unknown');
    expect(error.retryable).toBe(false);
  });

  it('looks up identical codes in their separate registered scopes', () => {
    // Arrange
    const code = 'INTERNAL';
    const message = 'internal failure';

    // Act
    const engineError = new FlektorError(code, message, undefined, {
      scope: 'engine',
    });
    const sdkError = new FlektorError(code, message);

    // Assert
    expect(engineError.scope).toBe('engine');
    expect(engineError.terminal).toBe(false);
    expect(sdkError.scope).toBe('sdk');
    expect(sdkError.terminal).toBe(true);
  });

  it('preserves envelope context while leaving future contract errors unknown', () => {
    // Arrange
    const origin = {
      namespace: 'connector.sql',
      code: 'FLEKTOR.SQL.CONNECTION_TIMEOUT',
    };
    const details = { deliveryState: 'outcome_unknown' as const };

    // Act
    const error = new FlektorError('INTERNAL', 'future failure', details, {
      scope: 'engine',
      contractVersion: '2.0.0',
      phase: 'dispatch',
      node: 'node-1',
      correlationId: 'corr-1',
      origin,
      transportStatus: 503,
    });

    // Assert
    expect(error.category).toBe('unknown');
    expect(error.retryable).toBe(false);
    expect(error.terminal).toBe(false);
    expect(error.pausable).toBe(false);
    expect(error.contractVersion).toBe('2.0.0');
    expect(error.phase).toBe('dispatch');
    expect(error.node).toBe('node-1');
    expect(error.correlationId).toBe('corr-1');
    expect(error.origin).toEqual(origin);
    expect(error.transportStatus).toBe(503);
    expect(error.deliveryState).toBe('outcome_unknown');
    expect(error.details).toEqual(details);

    // Arrange
    const unsafeOrigin = { namespace: 'token=secret', code: 'FUTURE_CODE' };

    // Act
    const redacted = new FlektorError(
      'FUTURE_CODE',
      'unsafe origin',
      undefined,
      {
        scope: 'engine',
        origin: unsafeOrigin,
      },
    );

    // Assert
    expect(redacted.origin).toBeUndefined();
  });

  it('projects every scoped catalog entry with its registered classification', () => {
    // Arrange
    const catalog = JSON.parse(
      readFileSync(
        new URL(
          '../../../../../../contracts/1.0.0/errors.json',
          import.meta.url,
        ),
        'utf8',
      ),
    ) as {
      version: string;
      errors: Array<{
        scope: string;
        code: string;
        category: FlektorErrorCategory;
        retryable: boolean;
        terminal: boolean;
        pausable: boolean;
      }>;
    };

    // Act
    const projected = catalog.errors.map((entry) => ({
      entry,
      error: FlektorError.fromEnvelope({
        ...entry,
        message: 'catalog parity',
        contractVersion: catalog.version,
      }),
    }));

    // Assert
    expect(projected).toHaveLength(catalog.errors.length);
    projected.forEach(({ entry, error }) => {
      expect(error.scope).toBe(entry.scope);
      expect(error.code).toBe(entry.code);
      expect(error.category).toBe(entry.category);
      expect(error.retryable).toBe(entry.retryable);
      expect(error.terminal).toBe(entry.terminal);
      expect(error.pausable).toBe(entry.pausable);
    });
  });
});
