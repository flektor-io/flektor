import assert from 'node:assert/strict';
import { once } from 'node:events';
import test from 'node:test';
import { createServiceServer } from '../src/service.mjs';

async function startService(options = {}) {
  const service = createServiceServer({ log: () => {}, ...options });
  service.server.listen(0, '127.0.0.1');
  await once(service.server, 'listening');
  const address = service.server.address();
  return {
    ...service,
    get isReady() {
      return service.isReady;
    },
    baseUrl: `http://127.0.0.1:${address.port}`,
  };
}

test('readiness waits for setup and fails as shutdown starts', async () => {
  const service = await startService();
  try {
    assert.equal((await fetch(`${service.baseUrl}/livez`)).status, 200);
    assert.equal((await fetch(`${service.baseUrl}/readyz`)).status, 503);
    service.setApplication({ run: async () => ({ status: 'succeeded' }), close: async () => {} }, [
      ['approval', { id: 'approval' }],
    ]);
    assert.equal(service.isReady, true);
    assert.equal((await fetch(`${service.baseUrl}/readyz`)).status, 200);
    const shutdown = service.shutdown();
    assert.equal(service.isReady, false);
    await shutdown;
  } finally {
    if (service.server.listening) await service.shutdown();
  }
});

test('run route rejects missing authorization and unknown workflow IDs', async () => {
  const service = await startService({ serviceToken: 'service-secret' });
  service.setApplication({ run: async () => ({ status: 'succeeded' }), close: async () => {} }, [
    ['approval', { id: 'approval' }],
  ]);
  try {
    assert.equal(
      (await fetch(`${service.baseUrl}/run/approval`, { method: 'POST' })).status,
      401,
    );
    assert.equal(
      (
        await fetch(`${service.baseUrl}/run/missing`, {
          method: 'POST',
          headers: { authorization: 'Bearer service-secret' },
        })
      ).status,
      404,
    );
  } finally {
    await service.shutdown();
  }
});

test('shutdown drains accepted work before closing the application', async () => {
  let completeRun;
  let runStarted;
  const started = new Promise((resolveStarted) => {
    runStarted = resolveStarted;
  });
  let closed = false;
  const service = await startService({ drainDeadlineMs: 500 });
  service.setApplication(
    {
      run: async () => {
        runStarted();
        return new Promise((resolveRun) => {
          completeRun = resolveRun;
        });
      },
      close: async () => {
        closed = true;
      },
    },
    [['approval', { id: 'approval' }]],
  );
  const responsePromise = fetch(`${service.baseUrl}/run/approval`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: '{}',
  });
  await started;
  const shutdown = service.shutdown();
  await new Promise((resolvePause) => setTimeout(resolvePause, 20));
  assert.equal(closed, false);
  completeRun({ status: 'succeeded', executionId: 'run-1', runId: 'run-1', workflowId: 'approval', workflowVersion: '1' });
  const response = await responsePromise;
  assert.equal(response.status, 200);
  assert.equal((await response.json()).ok, true);
  await shutdown;
  assert.equal(closed, true);
});

test('shutdown closes the application when its drain deadline expires', async () => {
  let runStarted;
  const started = new Promise((resolveStarted) => {
    runStarted = resolveStarted;
  });
  let closed = false;
  const service = await startService({ drainDeadlineMs: 20 });
  service.setApplication(
    {
      run: async () => {
        runStarted();
        return new Promise(() => {});
      },
      close: async () => {
        closed = true;
      },
    },
    [['approval', { id: 'approval' }]],
  );
  const responsePromise = fetch(`${service.baseUrl}/run/approval`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: '{}',
  }).catch(() => undefined);
  await started;
  await service.shutdown();
  await responsePromise;
  assert.equal(closed, true);
});
