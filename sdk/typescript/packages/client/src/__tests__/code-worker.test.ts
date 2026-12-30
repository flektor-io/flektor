import { expect, test } from 'bun:test';
import {
  CODE_WORKER_PROTOCOL,
  codeInlineJson,
  createCodeBoundaryId,
  createCodeBoundaryOutcome,
  createCodeCommandBatch,
  createCodeInvocationIdentity,
  createCodeWorkerBoundaryAdapter,
  createCompletedCodeProgress,
  decodeCodeActivation,
  decodeCodeCommandBatch,
  decodeCodeInvocation,
  encodeCodeCommandBatch,
  encodeCodeInvocation,
  type CodeInvocationRequest,
  type CodeScope,
} from '../code-worker.js';
import { CodeFuture } from '@flektor-io/code';
import type { JsonObject } from '@flektor-io/types';
import { CodeActivationExecutor } from '../code-activation-executor.js';
import { ActivationCommandRecorder } from '../activation-command-recorder.js';

const scope: CodeScope = {
  organizationId: 'org',
  projectId: 'project',
  environment: 'test',
};

function identity() {
  return createCodeInvocationIdentity(
    scope,
    { executionId: 'execution', runId: 'run' },
    '__main__',
    1,
  );
}

test('creates stable identity and boundary fingerprints', () => {
  // Arrange
  const first = identity();

  // Act
  const second = identity();
  const boundaryId = createCodeBoundaryId(first, 'charge-card');

  // Assert
  expect(first).toEqual(second);
  expect(first.invocationId).toBe(
    'code:sha256:fc35fa9b5214adef5233f873095b0ae543d59175e41fd0b8edbe5c3553cdfead',
  );
  expect(boundaryId).toMatch(/^boundary:sha256:[0-9a-f]{64}$/u);
});

test('round trips canonical command batches', () => {
  // Arrange
  const boundary = createCodeBoundaryOutcome(
    'charge-card',
    createCodeBoundaryId(identity(), 'charge-card'),
    codeInlineJson({ ok: true, amount: 7 }),
  );
  const batch = createCodeCommandBatch(
    0,
    [
      {
        index: 0,
        name: 'run',
        boundaryId: null,
        payload: { command: 'run', name: 'charge-card', completionId: 1 },
        requiredCapabilities: [CODE_WORKER_PROTOCOL],
      },
    ],
    [boundary],
    createCompletedCodeProgress(codeInlineJson({ done: true })),
    0,
  );

  // Act
  const encoded = encodeCodeCommandBatch(batch);
  const decoded = decodeCodeCommandBatch(encoded);

  // Assert
  expect(decoded).toEqual(batch);
  expect(new TextDecoder().decode(encoded)).toBe(
    new TextDecoder().decode(encodeCodeCommandBatch(decoded)),
  );
});

test('round trips an invocation and rejects a tampered batch', () => {
  // Arrange
  const invocationIdentity = identity();
  const notification: CodeInvocationRequest['notifications'][number] = {
    completionId: 1,
    result: {
      type: 'value',
      bytes: [114, 101, 115, 117, 109, 101, 100],
      contentType: 'application/octet-stream',
    },
  };
  const request: CodeInvocationRequest = {
    identity: invocationIdentity,
    activationId: invocationIdentity.invocationId,
    workflowId: 'orders',
    workflowVersion: '1.0.0',
    documentDigest: `sha256:${'0'.repeat(64)}`,
    manifestDigest: `sha256:${'1'.repeat(64)}`,
    entrypoint: '__main__',
    language: 'typescript',
    now: '2026-09-13T00:00:00Z',
    input: codeInlineJson({ order: 7 }),
    replayCommands: [],
    notifications: [notification],
    boundaryHistory: [],
    versionHistory: [],
    observedCursor: 0,
    deadlineAt: null,
    traceContext: null,
    cancellationRequested: false,
  };
  const batch = createCodeCommandBatch(
    0,
    [],
    [],
    createCompletedCodeProgress(codeInlineJson({ done: true })),
    0,
  );
  const tampered = { ...batch, resultDigest: `sha256:${'f'.repeat(64)}` };

  // Act
  const decoded = decodeCodeInvocation(encodeCodeInvocation(request));

  // Assert
  expect(decoded).toEqual(request);
  expect(() =>
    decodeCodeInvocation(
      new TextEncoder().encode(
        JSON.stringify({ ...request, leaseToken: 'legacy', fence: 3 }),
      ),
    ),
  ).toThrow('unknown or missing fields');
  const activation = {
    activationId: 'worker-delivery-1',
    task: encodeCodeInvocation(request),
    leaseToken: 'worker-issued-lease',
    fence: 9,
  };
  expect(decodeCodeActivation(activation)).toEqual(request);
  expect(() =>
    decodeCodeActivation({ ...activation, activationId: '' }),
  ).toThrow('activationId');
  expect(() =>
    encodeCodeInvocation({
      ...request,
      notifications: [notification, notification],
    }),
  ).toThrow('notification completion ids must be unique');

  const longHistory = {
    ...request,
    replayCommands: Array.from({ length: 300 }, (_, index) => ({
      index,
      name: 'SetState',
      boundaryId: null,
      payload: { key: `state-${index}`, value: null },
      requiredCapabilities: [],
    })),
  } satisfies CodeInvocationRequest;
  expect(
    decodeCodeInvocation(encodeCodeInvocation(longHistory)).replayCommands,
  ).toHaveLength(300);

  expect(() =>
    decodeCodeCommandBatch(encodeCodeCommandBatch(tampered)),
  ).toThrow();
});

test('executes a Code activation into a durable command batch', async () => {
  // Arrange
  const invocationIdentity = identity();
  const request: CodeInvocationRequest = {
    identity: invocationIdentity,
    activationId: invocationIdentity.invocationId,
    workflowId: 'orders',
    workflowVersion: '1.0.0',
    documentDigest: `sha256:${'0'.repeat(64)}`,
    manifestDigest: `sha256:${'1'.repeat(64)}`,
    entrypoint: 'run',
    language: 'typescript',
    now: '2026-09-13T00:00:00Z',
    input: codeInlineJson({ order: 7 }),
    replayCommands: [],
    notifications: [],
    boundaryHistory: [],
    versionHistory: [],
    observedCursor: 0,
    deadlineAt: null,
    traceContext: null,
    cancellationRequested: false,
  };
  const executor = new CodeActivationExecutor();
  const controller = new AbortController();

  // Act
  const encoded = await executor.execute(
    request as unknown as JsonObject,
    controller.signal,
    { id: 'orders', version: '1.0.0' },
    request.manifestDigest,
    async (context, input) => {
      await context.state.set('last-order', input);
      return { accepted: true };
    },
  );
  const batch = decodeCodeCommandBatch(encoded);

  // Assert
  expect(batch.commands).toHaveLength(1);
  expect(batch.commands[0]).toMatchObject({
    index: 0,
    name: 'SetState',
    payload: {
      command: 'set_state',
      key: [108, 97, 115, 116, 45, 111, 114, 100, 101, 114],
    },
  });
  expect(batch.progress).toMatchObject({
    state: 'completed',
    output: codeInlineJson({ accepted: true }),
  });
});

test('version decisions replay across revisions and bracket existing commands', async () => {
  const invocationIdentity = identity();
  const request: CodeInvocationRequest = {
    identity: invocationIdentity,
    activationId: invocationIdentity.invocationId,
    workflowId: 'orders',
    workflowVersion: '1.0.0',
    documentDigest: `sha256:${'0'.repeat(64)}`,
    manifestDigest: `sha256:${'1'.repeat(64)}`,
    entrypoint: 'run',
    language: 'typescript',
    now: '2026-09-13T00:00:00Z',
    input: codeInlineJson({}),
    replayCommands: [],
    notifications: [],
    boundaryHistory: [],
    versionHistory: [],
    observedCursor: 0,
    deadlineAt: null,
    traceContext: null,
    cancellationRequested: false,
  };
  const executor = new CodeActivationExecutor();
  const controller = new AbortController();
  const first = decodeCodeCommandBatch(
    await executor.execute(
      request as unknown as JsonObject,
      controller.signal,
      { id: 'orders', version: '1.0.0' },
      request.manifestDigest,
      async (context) => ({
        version: await context.version('fraud-check', 1, 2),
      }),
    ),
  );
  const resumedRequest = {
    ...request,
    versionHistory: first.versionDecisions,
  };
  const resumed = decodeCodeCommandBatch(
    await executor.execute(
      resumedRequest as unknown as JsonObject,
      controller.signal,
      { id: 'orders', version: '1.0.0' },
      request.manifestDigest,
      async (context) => ({
        version: await context.version('fraud-check', 1, 2),
      }),
    ),
  );

  const recorder = new ActivationCommandRecorder({
    replayCommands: [],
    invocationId: invocationIdentity.invocationId,
    notifications: [],
  });
  recorder.run('old-command');
  const replayRequest = {
    ...request,
    replayCommands: [...recorder.recordedCommands()],
  };
  const before = decodeCodeCommandBatch(
    await executor.execute(
      replayRequest as unknown as JsonObject,
      controller.signal,
      { id: 'orders', version: '1.0.0' },
      request.manifestDigest,
      async (context) => {
        const version = await context.version('insert-before', 1, 2);
        context.run('old-command');
        return { version };
      },
    ),
  );
  const after = decodeCodeCommandBatch(
    await executor.execute(
      replayRequest as unknown as JsonObject,
      controller.signal,
      { id: 'orders', version: '1.0.0' },
      request.manifestDigest,
      async (context) => {
        context.run('old-command');
        const version = await context.version('insert-after', 1, 2);
        return { version };
      },
    ),
  );

  expect(first.versionDecisions).toEqual([
    { changeId: 'fraud-check', version: 2, commandIndex: 0 },
  ]);
  expect(resumed.versionDecisions).toEqual([]);
  expect(before.versionDecisions[0]?.version).toBe(1);
  expect(after.versionDecisions[0]?.version).toBe(2);
});

test('a retired journaled version becomes a pausable worker error', async () => {
  const invocationIdentity = identity();
  const request: CodeInvocationRequest = {
    identity: invocationIdentity,
    activationId: invocationIdentity.invocationId,
    workflowId: 'orders',
    workflowVersion: '1.0.0',
    documentDigest: `sha256:${'0'.repeat(64)}`,
    manifestDigest: `sha256:${'1'.repeat(64)}`,
    entrypoint: 'run',
    language: 'typescript',
    now: '2026-09-13T00:00:00Z',
    input: codeInlineJson({}),
    replayCommands: [],
    notifications: [],
    boundaryHistory: [],
    versionHistory: [{ changeId: 'fraud-check', version: 1, commandIndex: 0 }],
    observedCursor: 0,
    deadlineAt: null,
    traceContext: null,
    cancellationRequested: false,
  };

  const encoded = await new CodeActivationExecutor().execute(
    request as unknown as JsonObject,
    new AbortController().signal,
    { id: 'orders', version: '1.0.0' },
    request.manifestDigest,
    async (context) => ({
      version: await context.version('fraud-check', 2, 2),
    }),
  );
  const batch = decodeCodeCommandBatch(encoded);

  expect(batch.progress).toMatchObject({
    state: 'completed',
    error: {
      code: 'CODE_VERSION_UNSUPPORTED',
      category: 'pausable',
      retryable: false,
      terminal: true,
      details: {
        changeId: 'fraud-check',
        journaled: 1,
        minSupported: 2,
        maxSupported: 2,
      },
    },
  });
});

test('replays a boundary result without invoking its handler', async () => {
  // Arrange
  const invocationIdentity = identity();
  let calls = 0;
  const firstAdapter = createCodeWorkerBoundaryAdapter(
    invocationIdentity,
    [],
    () => CodeFuture.completion(1),
  );

  // Act
  const first = await firstAdapter.boundary(
    'charge-card',
    { order: 7 },
    (input) => {
      calls += 1;
      return { input, charged: true };
    },
  );
  const replay = async () => {
    const replayAdapter = createCodeWorkerBoundaryAdapter(
      invocationIdentity,
      firstAdapter.outcomes(),
      () => CodeFuture.completion(2),
    );
    return replayAdapter.boundary('charge-card', { order: 7 }, () => {
      calls += 1;
      return { input: { order: 7 }, charged: true };
    });
  };
  const firstReplay = await replay();
  const secondReplay = await replay();

  // Assert
  expect(first).toEqual({ input: { order: 7 }, charged: true });
  expect(firstReplay).toEqual({ input: { order: 7 }, charged: true });
  expect(secondReplay).toEqual({ input: { order: 7 }, charged: true });
  expect(calls).toBe(1);
});

test('replays the command of a boundary before the workflow waits again', async () => {
  // Arrange
  const invocationIdentity = identity();
  const request: CodeInvocationRequest = {
    identity: invocationIdentity,
    activationId: invocationIdentity.invocationId,
    workflowId: 'orders',
    workflowVersion: '1.0.0',
    documentDigest: `sha256:${'0'.repeat(64)}`,
    manifestDigest: `sha256:${'1'.repeat(64)}`,
    entrypoint: 'run',
    language: 'typescript',
    now: '2026-09-13T00:00:00Z',
    input: codeInlineJson({ order: 7 }),
    replayCommands: [],
    notifications: [],
    boundaryHistory: [],
    versionHistory: [],
    observedCursor: 0,
    deadlineAt: null,
    traceContext: null,
    cancellationRequested: false,
  };
  let calls = 0;
  const run = async (invocation: CodeInvocationRequest) =>
    decodeCodeCommandBatch(
      await new CodeActivationExecutor().execute(
        invocation as unknown as JsonObject,
        new AbortController().signal,
        { id: 'orders', version: '1.0.0' },
        invocation.manifestDigest,
        async (context, input) => {
          await context.boundary('request-approval', input, () => {
            calls += 1;
            return true;
          });
          return context.promise.get<{ approved: boolean }>('approval');
        },
      ),
    );

  // Act
  const waiting = await run(request);
  const settled = await run({
    ...request,
    replayCommands: waiting.commands,
    boundaryHistory: waiting.boundaries,
    notifications: [
      {
        completionId: 2,
        result: {
          type: 'value',
          bytes: [...new TextEncoder().encode('{"approved":true}')],
          contentType: 'application/json',
        },
      },
    ],
  });

  // Assert
  expect(waiting.commands.map((command) => command.name)).toEqual([
    'Run',
    'GetPromise',
  ]);
  expect(waiting.progress.state).toBe('suspended');
  expect(settled.commands).toEqual([]);
  expect(settled.progress).toMatchObject({
    state: 'completed',
    output: codeInlineJson({ approved: true }),
  });
  expect(calls).toBe(1);
});

test('writes only the log records that follow the replayed commands', async () => {
  // Arrange
  const invocationIdentity = identity();
  const recorder = new ActivationCommandRecorder({
    replayCommands: [],
    invocationId: invocationIdentity.invocationId,
    notifications: [],
  });
  recorder.run('charge');
  const request: CodeInvocationRequest = {
    identity: invocationIdentity,
    activationId: invocationIdentity.invocationId,
    workflowId: 'orders',
    workflowVersion: '1.0.0',
    documentDigest: `sha256:${'0'.repeat(64)}`,
    manifestDigest: `sha256:${'1'.repeat(64)}`,
    entrypoint: 'run',
    language: 'typescript',
    now: '2026-09-13T00:00:00Z',
    input: codeInlineJson({}),
    replayCommands: [...recorder.recordedCommands()],
    notifications: [],
    boundaryHistory: [],
    versionHistory: [],
    observedCursor: 0,
    deadlineAt: null,
    traceContext: null,
    cancellationRequested: false,
  };
  const written: unknown[] = [];
  const executor = new CodeActivationExecutor((record, invocation) => {
    written.push([record.message, record.fields, invocation.workflowId]);
  });

  // Act
  await executor.execute(
    request as unknown as JsonObject,
    new AbortController().signal,
    { id: 'orders', version: '1.0.0' },
    request.manifestDigest,
    async (context) => {
      await context.log('info', 'before');
      context.run('charge');
      await context.log('info', 'after', { total: 2 });
      return null;
    },
  );

  // Assert
  expect(written).toEqual([['after', { total: 2 }, 'orders']]);
});
