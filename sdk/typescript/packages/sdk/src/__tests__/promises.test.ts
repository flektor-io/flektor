import { describe, expect, it } from 'bun:test';
import { readFile } from 'node:fs/promises';
import {
  FlektorControlClient,
  MemoryTransport,
  RpcClientError,
} from '@flektor-io/client';
import { MessageOperations } from '../messages.js';
import type { PromiseStatus } from '../promise-messages.js';

type PromiseCallbackCorpus = {
  scope: { organization: string; project: string; environment: string };
  promise: {
    execution: { executionId: string; runId: string };
    name: string;
  };
  callbacks: Array<{
    id: string;
    token: string;
    idempotencyKey: string;
    value: Record<string, boolean>;
    contentDigest: string;
    expectedDuplicate?: boolean;
    expectedErrorCode?: string;
    loseFirstResponse?: boolean;
  }>;
  expected: {
    conflictCode: string;
    logicalTransitions: number;
    promiseState: PromiseStatus;
    waiterCount: number;
  };
};

describe('session promise callbacks', () => {
  it('settles with a typed receipt and reads a token-free promise view', async () => {
    // Arrange
    const transport = new MemoryTransport()
      .handle('/flektor.control.v1.ControlService/SettlePromise', () => ({
        promise: {
          execution: { executionId: 'execution-3', runId: 'run-3' },
          name: 'payment-approved',
        },
        duplicate: false,
        state: 2,
        waiterCount: 1,
      }))
      .handle('/flektor.control.v1.ControlService/GetPromise', () => ({
        promise: {
          execution: { executionId: 'execution-3', runId: 'run-3' },
          name: 'payment-approved',
        },
        state: 2,
        createdAt: '2026-10-20T00:00:00Z',
        expiresAt: '',
        valueJson: btoa('{"approved":true}'),
      }));
    const operations = new MessageOperations(
      new FlektorControlClient(transport),
      {
        organization: 'test-org',
        project: 'commerce',
        environment: 'production',
      },
      undefined,
    );

    // Act
    const receipt = await operations.settlePromise(
      'opaque-callback-token',
      { value: { approved: true } },
      { idempotencyKey: 'callback-key' },
    );
    const view = await operations.getPromise({
      execution: { executionId: 'execution-3', runId: 'run-3' },
      name: 'payment-approved',
    });

    // Assert
    expect(receipt.idempotencyKey).toBe('callback-key');
    expect(receipt.state).toBe('resolved');
    expect(view.state).toBe('resolved');
    expect(view.value).toEqual({ approved: true });
    expect(transport.calls[0]?.request).toMatchObject({
      scope: {
        organization: 'test-org',
        project: 'commerce',
        environment: 'production',
      },
      token: 'opaque-callback-token',
      idempotencyKey: 'callback-key',
      valueJson: btoa('{"approved":true}'),
    });
    expect(transport.calls[1]?.request).not.toHaveProperty('token');
  });

  it('executes the shared duplicate, conflict and lost-response callback corpus', async () => {
    // Arrange
    const corpus = JSON.parse(
      await readFile(
        new URL(
          '../../../../../metadata/conformance/promise-callback-corpus.json',
          import.meta.url,
        ),
        'utf8',
      ),
    ) as PromiseCallbackCorpus;
    const stored = new Map<
      string,
      { digest: string; response: Record<string, unknown> }
    >();
    const lostKeys = new Set<string>();
    let logicalTransitions = 0;
    const transport = new MemoryTransport().handle(
      '/flektor.control.v1.ControlService/SettlePromise',
      async (rawRequest) => {
        const request = rawRequest as Record<string, unknown>;
        const key = String(request.idempotencyKey);
        const digest = String(request.contentDigest);
        const previous = stored.get(key);
        if (previous !== undefined) {
          if (previous.digest !== digest)
            throw new RpcClientError(
              'PROMISE_CONFLICT',
              'idempotency key has conflicting content',
            );
          return { ...previous.response, duplicate: true };
        }
        const response = {
          promise: corpus.promise,
          duplicate: false,
          state: 2,
          waiterCount: corpus.expected.waiterCount,
        };
        stored.set(key, { digest, response });
        logicalTransitions += 1;
        if (key === 'lost-response-key' && !lostKeys.has(key)) {
          lostKeys.add(key);
          throw new RpcClientError(
            'UNAVAILABLE',
            'simulated callback response loss',
            undefined,
            undefined,
            'outcome_unknown',
          );
        }
        return response;
      },
    );
    const operations = new MessageOperations(
      new FlektorControlClient(transport),
      corpus.scope,
      undefined,
    );
    const _requests = transport.calls;

    // Act
    const callback = (index: number) => {
      const value = corpus.callbacks[index];
      if (value === undefined)
        throw new Error(`Promise callback fixture is missing entry ${index}`);
      return value;
    };

    const first = callback(0);
    const initialReceipt = await operations.settlePromise(
      first.token,
      { value: first.value },
      { idempotencyKey: first.idempotencyKey },
    );
    const duplicate = callback(1);
    const duplicateReceipt = await operations.settlePromise(
      duplicate.token,
      { value: duplicate.value },
      { idempotencyKey: duplicate.idempotencyKey },
    );
    const conflict = callback(2);
    await expect(
      operations.settlePromise(
        conflict.token,
        { value: conflict.value },
        { idempotencyKey: conflict.idempotencyKey },
      ),
    ).rejects.toMatchObject({ code: conflict.expectedErrorCode });
    const lost = callback(3);
    await expect(
      operations.settlePromise(
        lost.token,
        { value: lost.value },
        { idempotencyKey: lost.idempotencyKey },
      ),
    ).rejects.toMatchObject({ deliveryState: 'outcome_unknown' });
    const recoveredReceipt = await operations.settlePromise(
      lost.token,
      { value: lost.value },
      { idempotencyKey: lost.idempotencyKey },
    );

    // Assert
    expect(initialReceipt.idempotencyKey).toBe(first.idempotencyKey);
    expect(initialReceipt.duplicate).toBe(false);
    expect(duplicateReceipt.duplicate).toBe(true);
    expect(recoveredReceipt.duplicate).toBe(true);
    expect(duplicateReceipt.promise).toEqual(initialReceipt.promise);
    expect(duplicateReceipt.state).toBe(corpus.expected.promiseState);
    expect(duplicateReceipt.waiterCount).toBe(corpus.expected.waiterCount);
    expect(recoveredReceipt.promise).toEqual(initialReceipt.promise);
    expect(logicalTransitions).toBe(corpus.expected.logicalTransitions);
    const settleRequests = transport.calls.filter((call) =>
      call.path.endsWith('/SettlePromise'),
    );
    for (const [index, callback] of corpus.callbacks.entries()) {
      const request = settleRequests[index]?.request as Record<string, unknown>;
      expect(request.contentDigest).toBe(callback.contentDigest);
      expect(request.idempotencyKey).toBe(callback.idempotencyKey);
    }
  });
});
