import { expect, test } from 'bun:test';
import type {
  FlektorEngineClient,
  WorkerActivationFrame,
  WorkerHello,
} from '@flektor-io/client';
import { defineCodeWorkflow } from '@flektor-io/code';
import { CodeActivationWorkerManager } from '../code-activation-worker.js';

test('owns and closes the Code worker after registration commits', async () => {
  // Arrange
  const outboundFrames: WorkerActivationFrame[] = [];
  let streamEnded = false;
  let resolveHello!: (hello: WorkerHello) => void;
  const helloReady = new Promise<WorkerHello>((resolve) => {
    resolveHello = resolve;
  });
  const engine = {
    workerActivation(request: unknown) {
      return {
        async *[Symbol.asyncIterator]() {
          try {
            for await (const frame of request as AsyncIterable<WorkerActivationFrame>) {
              outboundFrames.push(frame);
              if ('hello' in frame) resolveHello(frame.hello);
              yield frame;
            }
          } finally {
            streamEnded = true;
          }
        },
      };
    },
  } as unknown as FlektorEngineClient;
  const definition = defineCodeWorkflow({
    id: 'orders',
    version: '1.0.0',
    run: (_context, input) => input,
  });
  const manager = new CodeActivationWorkerManager(engine);
  const reservation = manager.reserve(definition);
  const workerId = reservation.workerId;

  // Act
  reservation.activate(`sha256:${'1'.repeat(64)}`);
  const hello = await helloReady;
  await manager.close();

  // Assert
  expect(hello).toMatchObject({
    workerId,
    capabilities: expect.arrayContaining(['durable-code-worker-v3']),
    workflowManifests: [
      expect.objectContaining({
        kind: 'code',
        id: 'orders',
        version: '1.0.0',
        digest: `sha256:${'1'.repeat(64)}`,
      }),
    ],
  });
  expect(streamEnded).toBe(true);
});

test('rolls back a failed Code registration reservation', async () => {
  // Arrange
  const engine = {
    workerActivation: () => ({ async *[Symbol.asyncIterator]() {} }),
  } as unknown as FlektorEngineClient;
  const manager = new CodeActivationWorkerManager(engine);
  const first = defineCodeWorkflow({
    id: 'orders',
    version: '1.0.0',
    run: (_context, input) => input,
  });
  const replacement = defineCodeWorkflow({
    id: 'orders',
    version: '1.0.0',
    run: (_context, input) => ({ replacement: input }),
  });
  let failedWorkerId = '';
  let replacementWorkerId = '';

  // Act
  const failure = await manager
    .register(first, async (workerId) => {
      failedWorkerId = workerId;
      throw new Error('registration rejected');
    })
    .then(
      () => undefined,
      (error: unknown) => error,
    );
  const registration = await manager.register(replacement, async (workerId) => {
    replacementWorkerId = workerId;
    return { digest: `sha256:${'3'.repeat(64)}` };
  });
  await manager.close();

  // Assert
  expect(failure).toBeInstanceOf(Error);
  expect(failedWorkerId).toMatch(/^sdk-code-/u);
  expect(replacementWorkerId).toMatch(/^sdk-code-/u);
  expect(replacementWorkerId).not.toBe(failedWorkerId);
  expect(registration.digest).toBe(`sha256:${'3'.repeat(64)}`);
});
