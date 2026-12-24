import { describe, expect, it } from 'bun:test';
import { Code, ConnectError } from '@connectrpc/connect';
import { connectError } from '../connect-errors.js';

function binaryMetadata(value: unknown): Headers {
  const encoded = new TextEncoder().encode(JSON.stringify(value));
  const binary = String.fromCharCode(...encoded);
  return new Headers({
    'flektor-error-bin': btoa(binary),
    'x-request-id': 'request-1',
  });
}

describe('Connect error projection', () => {
  it('preserves engine semantics separately from Connect status and cause', () => {
    // Arrange
    const envelope = {
      scope: 'engine',
      code: 'NODE_TIMEOUT',
      category: 'internal',
      retryable: false,
      terminal: true,
      pausable: true,
      phase: 'node_run',
      message: 'provider authorization=fixture-secret timed out',
      contractVersion: '1.0.0',
      correlationId: 'corr-1',
      details: {
        deliveryState: 'outcome_unknown',
        authorization: 'fixture-secret',
      },
    };
    const metadata = binaryMetadata(envelope);
    const cause = new ConnectError(
      'status text must stay outside the envelope',
      Code.PermissionDenied,
      metadata,
    );

    // Act
    const error = connectError(cause, {
      idempotency_key: 'start-1',
      requestId: 'request-1',
    });

    // Assert
    expect(error.scope).toBe('engine');
    expect(error.code).toBe('NODE_TIMEOUT');
    expect(error.category).toBe('timeout');
    expect(error.retryable).toBe(true);
    expect(error.terminal).toBe(false);
    expect(error.pausable).toBe(false);
    expect(error.transportStatus).toBe(Code.PermissionDenied);
    expect(error.deliveryState).toBe('outcome_unknown');
    expect(error.details?.idempotencyKey).toBe('start-1');
    expect(error.details?.requestId).toBe('request-1');
    expect(error.cause).toBe(cause);
    expect(error.metadata.get('x-request-id')).toBe('request-1');
    expect(error.metadata.get('flektor-error-bin')).toBeNull();
    expect(JSON.stringify(error.toJSON())).not.toContain('fixture-secret');
    expect(JSON.stringify(error.toJSON())).not.toContain('transportStatus');
  });

  it('uses a safe SDK transport error when Connect metadata has no semantic envelope', () => {
    // Arrange
    const cause = new ConnectError(
      'private endpoint and authorization=fixture-secret',
      Code.Unavailable,
    );

    // Act
    const error = connectError(cause);

    // Assert
    expect(error.scope).toBe('sdk');
    expect(error.code).toBe(String(Code.Unavailable));
    expect(error.category).toBe('unknown');
    expect(error.transportStatus).toBe(Code.Unavailable);
    expect(error.deliveryState).toBe('outcome_unknown');
    expect(error.message).toBe(
      'RPC transport failed; delivery outcome is unknown',
    );
    expect(error.cause).toBe(cause);
  });

  it('names a rejected credential without exposing the remote message', () => {
    // Arrange
    const cause = new ConnectError(
      'authorization=fixture-secret',
      Code.Unauthenticated,
    );

    // Act
    const error = connectError(cause);

    // Assert
    expect(error.code).toBe(String(Code.Unauthenticated));
    expect(error.message).toBe(
      'the server rejected the credentials of this connection',
    );
  });

  it('exposes the typed worker negotiation reason from the connection error', () => {
    // Arrange
    const expected = 'sha256:current';
    const received = 'sha256:previous';
    const envelope = {
      scope: 'sdk',
      code: 'CONTRACT_INCOMPATIBLE',
      message: 'worker contract digest does not match the engine',
      contractVersion: '1.0.0',
      details: {
        reason: 'CONTRACT_DIGEST_MISMATCH',
        expected,
        received,
      },
    };
    const cause = new ConnectError(
      envelope.message,
      Code.FailedPrecondition,
      binaryMetadata(envelope),
    );

    // Act
    const error = connectError(cause);

    // Assert
    expect(error.code).toBe('CONTRACT_INCOMPATIBLE');
    expect(error.transportStatus).toBe(Code.FailedPrecondition);
    expect(error.details).toMatchObject({
      reason: 'CONTRACT_DIGEST_MISMATCH',
      expected,
      received,
    });
  });
});
