import { describe, expect, it } from 'bun:test';
import {
  FLEKTOR_PORT_CATALOG,
  FlektorPortError,
  normalizeOperatorManifest,
  normalizePortError,
  operatorManifestDigest,
} from '../index.js';
import { createPortCallContext, FakeClock } from '../testing.js';

describe('contracts', () => {
  it('creates deterministic call contexts and clocks', () => {
    const clock = new FakeClock(10);
    const context = createPortCallContext({
      requestId: 'request-1',
      idempotencyKey: 'operation-1',
    });

    clock.advance(5);

    expect(context.requestId).toBe('request-1');
    expect(context.idempotencyKey).toBe('operation-1');
    expect(clock.now()).toBe(15);
  });

  it('normalizes ordinary and cancelled errors', () => {
    const ordinary = normalizePortError(new Error('failed'), 'correlation-1');
    const cancelled = normalizePortError(
      new DOMException('cancelled', 'AbortError'),
      'correlation-2',
    );
    const typed = new FlektorPortError({
      code: 'CONFLICT',
      message: 'conflict',
      kind: 'conflict',
      retryable: true,
    });

    expect(ordinary.code).toBe('PORT_FAILED');
    expect(ordinary.terminal).toBe(true);
    expect(cancelled.kind).toBe('cancelled');
    expect(typed.retryable).toBe(true);
  });

  it('publishes the complete v1 port catalog with local clock ownership', () => {
    const arrange = FLEKTOR_PORT_CATALOG;
    const act = new Set(arrange.map((port) => port.name));

    expect(act.size).toBe(arrange.length);
    expect(act.has('executionStore')).toBe(true);
    expect(act.has('egressAuthorizer')).toBe(true);
    expect(arrange.find((port) => port.name === 'clock')?.ownership).toBe(
      'local',
    );
  });

  it('normalizes operator manifests and computes a stable digest', () => {
    const arrange = normalizeOperatorManifest({
      kind: 'acme.data:normalize',
      name: 'normalize',
      version: '1.0.0',
      package: { name: 'acme.data', version: '1.0.0' },
      inputSchema: { type: 'object' },
      outputSchema: { type: 'object' },
    });

    const act = {
      digest: operatorManifestDigest(arrange),
      reordered: operatorManifestDigest({
        ...arrange,
        requiredPorts: [...(arrange.requiredPorts ?? [])],
      }),
    };

    expect(arrange.schemaVersion).toBe('1.0.0');
    expect(arrange.resourceLimits).toBeNull();
    expect(act.digest).toMatch(/^sha256:[0-9a-f]{64}$/);
    expect(act.reordered).toBe(act.digest);
  });
});
