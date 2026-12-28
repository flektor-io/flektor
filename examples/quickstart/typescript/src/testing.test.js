import assert from 'node:assert/strict';
import { readFile } from 'node:fs/promises';
import test from 'node:test';
import { Workflow } from '@flektor-io/sdk';
import { Handler, TestSession } from '@flektor-io/sdk/testing';

async function loadWorkflow(name) {
  const source = await readFile(new URL(`../${name}`, import.meta.url), 'utf8');
  return Workflow.fromYAML(source);
}

test('engine test covers retry, delay, compensation, and trace', async () => {
  const session = await TestSession.start({
    handlers: {
      'acme.payment:charge': Handler.sequence([
        Handler.fail('HTTP_503'),
        Handler.output({ charged: true }),
      ]),
    },
  });

  try {
    const retry = await loadWorkflow('testing-workflow.yaml');
    const retryRegistration = await session.register(retry);
    const retryExecution = await session.start(retryRegistration, { orderId: 42 });
    await session.runUntilIdle();
    while (session.clock.pendingTimers > 0) {
      await session.clock.advanceToNextTimer();
    }
    const retryResult = await retryExecution.result();
    const retryTrace = retryResult.trace;
    assert.equal(retryResult.status, 'succeeded');
    assert.equal(retryTrace.nodes.find((node) => node.nodeId === 'charge').attempts.length, 2);
    assert.equal(
      retryTrace.nodes.find((node) => node.nodeId === 'charge').attempts[0].errorCode,
      'NODE_FAILED',
    );

    const delay = await loadWorkflow('testing-delay-workflow.yaml');
    const delayRegistration = await session.register(delay);
    const delayExecution = await session.start(delayRegistration, {});
    await session.runUntilIdle();
    assert.equal(session.clock.pendingTimers, 1);
    await session.clock.advanceToNextTimer();
    assert.equal((await delayExecution.result()).status, 'succeeded');

    const compensation = await loadWorkflow('testing-compensation-workflow.yaml');
    const compensationRegistration = await session.register(compensation);
    const compensationExecution = await session.start(compensationRegistration, {});
    await session.runUntilIdle();
    const compensationResult = await compensationExecution.result();
    const compensationTrace = compensationResult.trace;
    assert.equal(compensationResult.status, 'compensated');
    assert.equal(
      compensationTrace.nodes.find((node) => node.nodeId === 'reserve').compensatedBy,
      'release',
    );
    assert.equal(
      compensationTrace.nodes.find((node) => node.nodeId === 'release').status,
      'succeeded',
    );
  } finally {
    await session.close();
  }
});
