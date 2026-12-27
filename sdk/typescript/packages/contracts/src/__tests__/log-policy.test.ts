import { describe, expect, it } from 'bun:test';
import { applyLogPolicy } from '../log-policy.js';

describe('log policy', () => {
  const record = {
    level: 'info' as const,
    message: 'customer login',
    category: 'security',
    origin: 'api',
    workflowId: 'login',
    attributes: { tenant: 'acme', password: 'secret' },
    fields: { password: 'secret', user: 'dylan' },
  };

  it('filters by level, category, origin, workflow and attributes', () => {
    expect(
      applyLogPolicy(record, {
        minLevel: 'warn',
        categories: ['security'],
        origins: ['api'],
        workflows: ['login'],
        attributes: { tenant: 'acme' },
      }),
    ).toBeUndefined();
    expect(
      applyLogPolicy(
        { ...record, level: 'error' },
        {
          minLevel: 'warn',
          categories: ['security'],
          origins: ['api'],
          workflows: ['login'],
          attributes: { tenant: 'acme' },
        },
      ),
    ).toBeDefined();
  });

  it('redacts fields and applies deterministic sampling', () => {
    const result = applyLogPolicy(
      record,
      {
        redactFields: ['password'],
        sampleRate: 0.5,
        maxMessageBytes: 8,
        maxPayloadBytes: 256,
      },
      { sample: () => true },
    );
    expect(result?.message).toBe('customer');
    expect(result?.fields?.password).toBe('[REDACTED]');
    expect(result?.attributes?.password).toBe('[REDACTED]');
    expect(
      applyLogPolicy({ ...record, message: '💡💡' }, { maxMessageBytes: 4 })
        ?.message,
    ).toBe('💡');
    expect(
      applyLogPolicy(record, { sampleRate: 0 }, { sample: () => true }),
    ).toBeUndefined();
  });

  it('supports event and environment routing', () => {
    expect(
      applyLogPolicy(
        { ...record, eventType: 'started', environment: 'prod' },
        {
          eventTypes: ['completed'],
          environments: ['prod'],
        },
      ),
    ).toBeUndefined();
    expect(
      applyLogPolicy(
        { ...record, eventType: 'completed', environment: 'prod' },
        {
          eventTypes: ['completed'],
          environments: ['prod'],
        },
      ),
    ).toBeDefined();
  });
});
