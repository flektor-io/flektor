import { expect, test } from 'bun:test';
import { FlektorError, WorkflowRef } from '@flektor-io/core';
import { Workflows } from '../families.js';
import type {
  Worker,
  WorkflowDefinition,
  WorkflowRegistration,
} from '../runtime-api.js';

const registration: WorkflowRegistration = {
  workflowId: 'orders',
  workflowVersion: '1.0.0',
  reference: WorkflowRef.version('orders', '1.0.0'),
  digest: `sha256:${'a'.repeat(64)}`,
  status: 'registered',
  duplicate: false,
  outcome: 'Created',
};

function definition(id: string): WorkflowDefinition {
  return {
    id,
    version: '1.0.0',
    document: {
      apiVersion: '1.0.0',
      workflow: { id, entry: ['finish'] },
      nodes: [{ id: 'finish', operation: 'core.end', input: {} }],
    },
  };
}

test('registerMany bounds concurrency and returns every outcome in input order', async () => {
  let calls = 0;
  let active = 0;
  let maximumActive = 0;
  const worker = {
    register: async (): Promise<WorkflowRegistration> => {
      const call = calls;
      calls += 1;
      active += 1;
      maximumActive = Math.max(maximumActive, active);
      try {
        await Promise.resolve();
        if (call === 2)
          throw new FlektorError(
            'WORKFLOW_REGISTRATION_CONFLICT',
            'workflow registration conflicts with an existing version',
          );
        return {
          ...registration,
          duplicate: call === 1,
          outcome: call === 1 ? 'Deduplicated' : 'Created',
        };
      } finally {
        active -= 1;
      }
    },
  } as unknown as Worker;

  const workflows = new Workflows(worker);
  const results = await workflows.registerMany(
    [
      definition('first'),
      definition('duplicate'),
      definition('conflict'),
      definition('last'),
    ],
    { concurrency: 2 },
  );

  expect(maximumActive).toBe(2);
  expect(calls).toBe(4);
  expect(results.map((item) => item.index)).toEqual([0, 1, 2, 3]);
  expect(results.map((item) => item.outcome)).toEqual([
    'registered',
    'already_registered',
    'failed',
    'registered',
  ]);
  expect(results[2]).toEqual({
    index: 2,
    outcome: 'failed',
    errorCode: 'WORKFLOW_REGISTRATION_CONFLICT',
  });
});

test('registerMany rejects concurrency outside the supported bound', async () => {
  const workflows = new Workflows({} as Worker);

  await expect(
    workflows.registerMany([], { concurrency: 0 }),
  ).rejects.toBeInstanceOf(RangeError);
});

test('unregister forwards the exact workflow version to the runtime', async () => {
  let request: { workflowId: string; version: string } | undefined;
  const workflows = new Workflows({
    unregisterWorkflow: async (workflowId: string, version: string) => {
      request = { workflowId, version };
      return true;
    },
  } as unknown as Worker);

  await expect(workflows.unregister('orders', '2.0.0')).resolves.toBe(true);
  expect(request).toEqual({ workflowId: 'orders', version: '2.0.0' });
});
