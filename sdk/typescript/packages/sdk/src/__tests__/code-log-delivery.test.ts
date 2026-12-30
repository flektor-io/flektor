import { expect, test } from 'bun:test';
import type { LogRecord, LogSink } from '@flektor-io/contracts';
import type { CodeLogWriter } from '../../../client/src/code-activation-executor.js';
import { CodeLogDelivery } from '../code-log-delivery.js';

const record = {
  level: 'info',
  message: 'order received',
  fields: { total: 2 },
  emittedDuringReplay: false,
} as const;
const invocation = {
  workflowId: 'orders',
  workflowVersion: '1.0.0',
  identity: {
    execution: { executionId: 'execution', runId: 'run' },
    nodeId: '__main__',
    attempt: 1,
    invocationId: 'invocation',
  },
} as Parameters<CodeLogWriter>[1];

test('identifies the execution that wrote the record', async () => {
  // Arrange
  const records: LogRecord[] = [];
  const delivery = new CodeLogDelivery({
    emit: (_context, value) => {
      records.push(value);
    },
  });

  // Act
  await delivery.write(record, invocation);

  // Assert
  expect(records).toEqual([
    {
      level: 'info',
      message: 'order received',
      fields: { total: 2 },
      timestamp: expect.any(Number),
      workflowId: 'orders',
      attributes: {
        workflowVersion: '1.0.0',
        executionId: 'execution',
        invocationId: 'invocation',
        nodeId: '__main__',
        attempt: 1,
      },
    },
  ]);
});

test('waits for the records that the workflow did not await', async () => {
  // Arrange
  let delivered = false;
  const delivery = new CodeLogDelivery({
    emit: async () => {
      await Bun.sleep(5);
      delivered = true;
    },
  });

  // Act
  void delivery.write(record, invocation);
  await delivery.settle();

  // Assert
  expect(delivered).toBe(true);
});

const brokenSinks: readonly [string, LogSink][] = [
  [
    'fails',
    {
      emit: () => {
        throw new Error('log backend unavailable');
      },
    },
  ],
  ['never answers', { emit: () => new Promise(() => {}) }],
];

for (const [behavior, sink] of brokenSinks)
  test(`does not fail the workflow when the sink ${behavior}`, async () => {
    // Arrange
    const delivery = new CodeLogDelivery(sink, 5);

    // Act
    const outcome = await delivery.write(record, invocation);

    // Assert
    expect(outcome).toBeUndefined();
  });
