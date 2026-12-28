import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import { Flektor, Workflow } from '@flektor-io/sdk';
import { runThenClose } from './recovery.ts';

const scope = {
  organization: 'acme',
  project: 'quickstart',
  environment: 'development',
};
const expected = { orderId: 42, status: 'processed' };

function read(name: string): Promise<string> {
  return readFile(new URL(`../${name}`, import.meta.url), 'utf8');
}

const orderSource = await read('workflow.yaml');
const order = () => Workflow.fromYAML(orderSource);
const unknownOperation = () =>
  Workflow.fromYAML(orderSource.replace('core.set', 'acme.missing:operation'));

async function registerAndRun(app: Flektor, workflow: Workflow) {
  const registration = await app.register(workflow);
  return (await app.run(registration, { orderId: 42 })).output;
}

/**
 * A session whose `close` fails on purpose: no Host process can stop within one millisecond, and the
 * SDK terminates a process that misses its deadline.
 */
function sessionThatFailsToClose(): Promise<Flektor> {
  return Flektor.create({ scope, isolation: 'process', closeTimeoutMs: 1 });
}

test('parses without a Host and rejects invalid YAML', () => {
  order();
  assert.throws(() => Workflow.fromYAML('workflow: ['), {
    message: 'Invalid workflow YAML',
  });
});

test('a rejected registration leaves the session usable', async () => {
  const app = await Flektor.create({ scope });
  try {
    await assert.rejects(app.register(unknownOperation()), {
      code: 'OPERATOR_UNAVAILABLE',
      retryable: false,
    });
    assert.deepEqual(await registerAndRun(app, order()), expected);
  } finally {
    await app.close();
  }
});

test('a remote session runs the same order', async () => {
  const host = await Flektor.create({ scope });
  try {
    const connection = host.connection();
    assert.ok(connection);
    const remote = await Flektor.connect(connection);
    assert.deepEqual(await registerAndRun(remote, order()), expected);
    await remote.close();
    assert.deepEqual(await registerAndRun(host, order()), expected);
  } finally {
    await host.close();
  }
});

test('cancels a waiting execution', async () => {
  const app = await Flektor.create({ scope });
  try {
    const delay = Workflow.fromYAML(await read('testing-delay-workflow.yaml'));
    const registration = await app.register(delay);
    const execution = await app.start(registration, {});
    assert.equal((await execution.cancel('not needed')).status, 'cancelled');
    assert.equal((await execution.result()).status, 'cancelled');
  } finally {
    await app.close();
  }
});

test('the run error survives a close error', async () => {
  const app = await sessionThatFailsToClose();
  await assert.rejects(
    runThenClose(app, () => registerAndRun(app, unknownOperation())),
    { code: 'OPERATOR_UNAVAILABLE' },
  );
  // The session keeps the failed close: asking again does not retry it.
  await assert.rejects(app.close(), /did not stop before its deadline/);
});

test('a close error is thrown when the run succeeds', async () => {
  const app = await sessionThatFailsToClose();
  await assert.rejects(
    runThenClose(app, () => registerAndRun(app, order())),
    /did not stop before its deadline/,
  );
});
