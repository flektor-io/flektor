import { describe, expect, test } from 'bun:test';
import { WorkflowCircuitBreakers } from './circuit-breakers.js';

describe('workflow circuit-breaker controls', () => {
  test('sends the scoped operations and supplied principal through the owner bridge', async () => {
    const requests: unknown[] = [];
    const controls = new WorkflowCircuitBreakers(
      { organization: 'org', project: 'payments', environment: 'prod' },
      async (request) => {
        requests.push(request);
        return {
          state: 'open',
          openUntilMs: null,
          failures: 3,
          successes: 0,
        };
      },
    );
    const selector = {
      workflowId: 'authorize',
      version: '2.1.0',
      key: 'merchant-42',
    };
    const principal = {
      subject: 'operator@example.test',
      kind: 'user' as const,
    };

    await controls.get(selector);
    await controls.disable({
      ...selector,
      untilMs: 1_900_000_000_000,
      principal,
    });
    await controls.partiallyEnable({ ...selector, principal });
    await controls.resetFailures({ ...selector, principal });
    await controls.resetSuccesses({ ...selector, principal });
    await controls.enable({ ...selector, principal });

    expect(requests).toEqual([
      {
        operation: 'get',
        scope: {
          organization: 'org',
          project: 'payments',
          environment: 'prod',
        },
        ...selector,
      },
      {
        operation: 'disable',
        scope: {
          organization: 'org',
          project: 'payments',
          environment: 'prod',
        },
        ...selector,
        untilMs: 1_900_000_000_000,
        principal,
      },
      {
        operation: 'partially_enable',
        scope: {
          organization: 'org',
          project: 'payments',
          environment: 'prod',
        },
        ...selector,
        principal,
      },
      {
        operation: 'reset_failures',
        scope: {
          organization: 'org',
          project: 'payments',
          environment: 'prod',
        },
        ...selector,
        principal,
      },
      {
        operation: 'reset_successes',
        scope: {
          organization: 'org',
          project: 'payments',
          environment: 'prod',
        },
        ...selector,
        principal,
      },
      {
        operation: 'enable',
        scope: {
          organization: 'org',
          project: 'payments',
          environment: 'prod',
        },
        ...selector,
        principal,
      },
    ]);
  });
});
