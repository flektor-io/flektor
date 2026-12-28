import { createHash } from 'node:crypto';
import { expect, test } from 'bun:test';
import type {
  Clock,
  ExecutionView,
  Job,
  JsonObject,
  PortCallContext,
} from '@flektor-io/contracts';
import { LocalEventPort } from '../event-port.js';

test('event bridge persists one delivery for a matching wait', async () => {
  const execution = { executionId: 'execution-1', runId: 'run-0' };
  const view: ExecutionView = {
    execution,
    revision: 1,
    status: 'suspended',
    data: {
      __flektorRustView: {
        metadata: { namespace: 'default', environment: 'default' },
        generation: 2,
        definition_hash: 'sha256:definition',
        state: {
          subscriptions: [
            {
              node: 'wait',
              invocationId: 'invocation-1',
              kind: {
                type: 'event',
                eventName: 'order.created',
                correlationDigest: createHash('sha256')
                  .update('order-1')
                  .digest('hex'),
              },
              state: 'pending',
              registration: { waitId: 'wait-1' },
            },
          ],
        },
      } as JsonObject,
    },
  };
  const jobs: Job[] = [];
  const clock: Clock = { now: () => 1_000 };
  const port = new LocalEventPort(
    { listExecutions: async () => [view] },
    {
      enqueue: async (_context: PortCallContext, job: Job) => {
        jobs.push(job);
      },
      enqueueAfter: async () => {},
    },
    clock,
  );
  const context: PortCallContext = {
    requestId: 'request-1',
    attempt: 1,
    signal: new AbortController().signal,
  };
  const request = {
    scope: { namespace: 'default', environment: 'default' },
    event: {
      eventType: 'order.created',
      payload: { orderId: 1 },
      eventId: 'event-1',
      correlationKey: 'order-1',
    },
  };

  const first = await port.publish(context, request);
  const duplicate = await port.publish(context, request);

  expect(first).toEqual({
    eventId: 'event-1',
    deliveredWaits: 1,
    duplicate: false,
  });
  expect(duplicate).toEqual({
    eventId: 'event-1',
    deliveredWaits: 0,
    duplicate: true,
  });
  expect(jobs).toHaveLength(1);
  expect(jobs[0]?.payload).toMatchObject({
    invocation_id: 'invocation-1',
    generation: 2,
    kind: { type: 'wake', reason: 'event' },
  });
});

test('event bridge routes wildcard cancelOn subscriptions to cancellation jobs', async () => {
  const execution = { executionId: 'execution-cancel', runId: 'run-0' };
  const view: ExecutionView = {
    execution,
    revision: 1,
    status: 'running',
    data: {
      __flektorRustView: {
        metadata: { namespace: 'default', environment: 'default' },
        generation: 0,
        definition_hash: 'sha256:definition',
        state: {
          subscriptions: [
            {
              node: '__flektor_cancel_on:start',
              invocationId: 'cancel-invocation',
              kind: {
                type: 'event',
                eventName: 'order.cancelled',
                correlationDigest: '*',
              },
              state: 'pending',
              registration: {
                kind: 'cancel_on',
                nodeId: 'start',
                waitId: 'cancel-wait',
              },
            },
          ],
        },
      } as JsonObject,
    },
  };
  const jobs: Job[] = [];
  const port = new LocalEventPort(
    { listExecutions: async () => [view] },
    {
      enqueue: async (_context: PortCallContext, job: Job) => {
        jobs.push(job);
      },
      enqueueAfter: async () => {},
    },
    { now: () => 1_000 },
  );
  const context: PortCallContext = {
    requestId: 'request-cancel',
    attempt: 1,
    signal: new AbortController().signal,
  };

  const receipt = await port.publish(context, {
    scope: { namespace: 'default', environment: 'default' },
    event: {
      eventType: 'order.cancelled',
      payload: { state: 'cancelled' },
      eventId: 'cancel-event',
      correlationKey: 'order-99',
    },
  });

  expect(receipt.deliveredWaits).toBe(1);
  expect(jobs[0]?.payload).toMatchObject({
    invocation_id: 'cancel-invocation',
    node: { id: 'start', input: { __flektor_cancel_on: true } },
    kind: { type: 'cancel_on' },
  });
});
