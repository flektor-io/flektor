import { expect, spyOn, test } from 'bun:test';
import { readFile } from 'node:fs/promises';
import { resolve } from 'node:path';
import { HostOperatorError } from '@flektor-io/core';
import type { JsonObject } from '@flektor-io/types';
import {
  ProtocolWorker,
  type ProtocolWorkerSession,
} from '../protocol-worker.js';
import {
  workerFrameFromJson,
  workerFrameWire,
  type WorkerActivationFrame,
  type WorkerHello,
} from '../worker.js';

class MemorySession implements ProtocolWorkerSession {
  readonly sent: WorkerActivationFrame[] = [];
  private readonly frames: WorkerActivationFrame[];

  constructor(
    frames: WorkerActivationFrame[],
    private readonly onSend?: (frame: WorkerActivationFrame) => void,
  ) {
    this.frames = [...frames];
  }

  send(frame: WorkerActivationFrame): void {
    this.sent.push(frame);
    this.onSend?.(frame);
  }

  async close(): Promise<void> {}

  async *[Symbol.asyncIterator](): AsyncIterator<WorkerActivationFrame> {
    yield* this.frames;
  }
}

class ResetSession implements ProtocolWorkerSession {
  readonly sent: WorkerActivationFrame[] = [];

  send(frame: WorkerActivationFrame): void {
    this.sent.push(frame);
  }

  async close(): Promise<void> {}

  [Symbol.asyncIterator](): AsyncIterator<WorkerActivationFrame> {
    return {
      next: async () => {
        throw new Error('stream reset');
      },
    };
  }
}

const hello: WorkerHello = {
  workerId: 'worker-1',
  buildId: 'typescript',
  deployment: 'orders',
  workerInstanceId: 'instance-1',
  sessionId: 'session-1',
  contractDigest: 'sha256:contract',
  capabilities: ['stream-activation-v1'],
  availableSlots: 1,
  queues: ['default'],
  reconnectManifest: [],
};

test('Host renewal reopens with the current token even when network retries are disabled', async () => {
  // Arrange
  let fire!: () => void;
  let scheduled!: () => void;
  const noticeScheduled = new Promise<void>((resolve) => {
    scheduled = resolve;
  });
  const originalSetTimeout = globalThis.setTimeout;
  const timer = spyOn(globalThis, 'setTimeout').mockImplementation(((
    callback: () => void,
    delay?: number,
  ) => {
    if (delay === 1234) {
      fire = callback;
      scheduled();
      return originalSetTimeout(() => {}, 1_000_000);
    }
    return originalSetTimeout(callback, delay);
  }) as typeof setTimeout);
  let closed!: () => void;
  const firstClosed = new Promise<void>((resolve) => {
    closed = resolve;
  });
  const first: ProtocolWorkerSession = {
    send(frame) {
      sent.push(frame);
    },
    close() {
      closed();
    },
    async *[Symbol.asyncIterator]() {
      yield workerFrameFromJson({
        credentialRenewal: { nextNotAfterUnixMs: '100', renewAfterMs: 1234 },
      });
      await firstClosed;
    },
  };
  const sent: WorkerActivationFrame[] = [];
  const second = new MemorySession([]);
  let token = 'old-token';
  const tokens: string[] = [];
  const worker = new ProtocolWorker(
    async () => {
      tokens.push(token);
      return tokens.length === 1 ? first : second;
    },
    { ...hello },
  );

  // Act
  try {
    const running = worker.run(async () => new Uint8Array());
    await noticeScheduled;
    token = 'new-token';
    fire();
    await running;
  } finally {
    timer.mockRestore();
  }

  // Assert
  expect(tokens).toEqual(['old-token', 'new-token']);
  const firstHello = sent.find((frame) => 'hello' in frame);
  const nextHello = second.sent.find((frame) => 'hello' in frame);
  expect(firstHello).toMatchObject({
    hello: {
      capabilities: expect.arrayContaining([
        'flektor.worker.credential-renewal.v1',
      ]),
    },
  });
  expect(
    nextHello && 'hello' in nextHello && nextHello.hello.sessionId,
  ).not.toBe(firstHello && 'hello' in firstHello && firstHello.hello.sessionId);
});

test('shared worker protocol fixture decodes every lifecycle frame', async () => {
  // Arrange
  const fixturePath = resolve(
    import.meta.dir,
    '../../../../../../contracts/1.0.0/fixtures/worker-protocol.json',
  );
  const fixture = JSON.parse(await readFile(fixturePath, 'utf8')) as {
    frames: Record<string, JsonObject>;
    lifecycle: string[];
    reconnect: { retainedLease: Record<string, unknown> };
  };
  const frame = (name: string): JsonObject => {
    const value = fixture.frames[name];
    if (value === undefined)
      throw new Error(`Worker protocol fixture is missing frame ${name}`);
    return value;
  };

  // Act
  const frames = fixture.lifecycle.map((name) =>
    workerFrameFromJson({ [name]: frame(name) } as JsonObject),
  );
  const activation = workerFrameFromJson({
    activation: frame('activation'),
  } as JsonObject);
  const cancel = workerFrameFromJson({
    cancel: frame('cancel'),
  } as JsonObject);
  const stale = workerFrameFromJson({
    activation: {
      ...frame('activation'),
      ...frame('staleStream'),
      task: 'dGFzaw==',
      leaseExpiresAtMs: 12345,
    },
  } as JsonObject);

  // Assert
  expect(frames.map((frame) => Object.keys(frame)[0])).toEqual(
    fixture.lifecycle,
  );
  expect(activation).toMatchObject({
    activation: {
      activationId: 'activation-1',
      fence: 4n,
      task: new TextEncoder().encode('task'),
    },
  });
  expect(cancel).toMatchObject({
    cancel: { activationId: 'activation-1', fence: 4n, reason: 'deadline' },
  });
  expect(stale).toMatchObject({
    activation: { activationId: 'activation-1', fence: 3n },
  });
  expect(fixture.reconnect.retainedLease).toEqual({
    activationId: 'activation-1',
    leaseToken: 'lease-1',
    fence: 4,
  });
  expect(frames[0]).toMatchObject({
    hello: {
      deployment: 'orders',
      reconnectManifest: [{ activationId: 'activation-1', fence: 4n }],
    },
  });
  expect(workerFrameWire({ hello })).toMatchObject({
    payload: { case: 'hello', value: { deployment: 'orders' } },
  });
});

test('worker credential renewal encodes protobuf uint64 values as bigint', () => {
  expect(
    workerFrameWire({
      credentialRenewal: {
        nextNotAfterUnixMs: 1_900_000_000_000n,
        renewAfterMs: 1_234,
      },
    }),
  ).toEqual({
    payload: {
      case: 'credentialRenewal',
      value: {
        nextNotAfterUnixMs: 1_900_000_000_000n,
        renewAfterMs: 1_234n,
      },
    },
  });
});

test('protocol worker completes, rejects stale streams, and reconnects', async () => {
  // Arrange
  const controller = new AbortController();
  let releaseHandler!: (result: Uint8Array) => void;
  const handlerResult = new Promise<Uint8Array>((resolve) => {
    releaseHandler = resolve;
  });
  const session = new MemorySession(
    [
      {
        activation: {
          leaseToken: 'lease-1',
          task: new Uint8Array([1]),
          fence: 4n,
          activationId: 'activation-1',
          deliveryAttempt: 1,
          idempotencyKey: 'activation-1',
          leaseExpiresAtMs: 0n,
        },
      },
      {
        activation: {
          leaseToken: 'stale',
          task: new Uint8Array([1]),
          fence: 3n,
          activationId: 'activation-1',
          deliveryAttempt: 2,
          idempotencyKey: 'activation-1',
          leaseExpiresAtMs: 0n,
        },
      },
      {
        cancel: {
          activationId: 'other',
          leaseToken: 'lease',
          fence: 1n,
          reason: 'deadline',
        },
      },
    ],
    (frame) => {
      if (
        'receipt' in frame &&
        !frame.receipt.accepted &&
        frame.receipt.error?.code === 'WORKER_STALE_STREAM'
      ) {
        releaseHandler(new Uint8Array([2]));
      }
      if ('completion' in frame) controller.abort();
    },
  );
  let opens = 0;
  const worker = new ProtocolWorker(
    async () => {
      opens += 1;
      if (opens === 1) throw new Error('reset');
      return session;
    },
    hello,
    { reconnectMs: 1 },
  );
  // Act
  await worker.run(() => handlerResult, controller.signal);

  // Assert
  expect(opens).toBeGreaterThanOrEqual(2);
  expect(session.sent.length).toBeGreaterThan(2);
  const first = session.sent[0];
  const second = session.sent.find((frame) => 'completion' in frame);
  const third = session.sent.find(
    (frame) => 'error' in frame && frame.error.code === 'WORKER_STALE_STREAM',
  );
  expect(first !== undefined && 'hello' in first).toBe(true);
  expect(second !== undefined && 'completion' in second).toBe(true);
  expect(
    third !== undefined &&
      'error' in third &&
      third.error.code === 'WORKER_STALE_STREAM',
  ).toBe(true);
});

test('protocol worker encodes handler failures as typed terminal engine outcomes', async () => {
  // Arrange
  const activation = {
    leaseToken: 'lease-failure',
    task: new Uint8Array([1]),
    fence: 2n,
    activationId: 'activation-failure',
    deliveryAttempt: 1,
    idempotencyKey: 'activation-failure',
    leaseExpiresAtMs: 0n,
  };
  const session = new MemorySession([{ activation }]);
  const worker = new ProtocolWorker(async () => session, hello);

  // Act
  await worker.run(async () => {
    throw new Error('sensitive callback detail');
  });

  // Assert
  const completion = session.sent.find((frame) => 'completion' in frame);
  expect(completion).toMatchObject({
    completion: {
      error: {
        code: 'NODE_FAILED',
        scope: 'engine',
        category: 'internal',
        pausable: false,
        phase: 'node_run',
        message:
          'Worker handler failed; throw a HostOperatorError to report a code and a message',
        retryable: true,
        terminal: false,
        errorContractVersion: '1.0.0',
      },
    },
  });
  expect(
    JSON.stringify(completion, (_key, value: unknown) =>
      typeof value === 'bigint' ? value.toString() : value,
    ),
  ).not.toContain('sensitive callback detail');
});

test('protocol worker reports the code and message of a HostOperatorError', async () => {
  // Arrange
  const activation = {
    leaseToken: 'lease-declined',
    task: new Uint8Array([1]),
    fence: 3n,
    deliveryAttempt: 1,
    leaseExpiresAtMs: 0n,
    activationId: 'activation-declined',
    idempotencyKey: 'activation-declined',
  };
  const session = new MemorySession([{ activation }]);
  const worker = new ProtocolWorker(async () => session, hello);

  // Act
  await worker.run(async () => {
    throw new HostOperatorError('APP.PAYMENTS.DECLINED', 'the card expired');
  });

  // Assert
  const completion = session.sent.find((frame) => 'completion' in frame);
  expect(completion).toMatchObject({
    completion: {
      error: {
        code: 'NODE_FAILED',
        message: 'APP.PAYMENTS.DECLINED: the card expired',
        retryable: false,
        terminal: true,
      },
    },
  });
});

test('protocol worker creates a new session identity after reconnect', async () => {
  // Arrange
  const firstSession = new ResetSession();
  const secondSession = new MemorySession([]);
  let opens = 0;
  const controller = new AbortController();
  const worker = new ProtocolWorker(
    async () => (opens++ === 0 ? firstSession : secondSession),
    hello,
    {
      reconnectMs: 1,
      onReady: () => {
        if (opens > 1) controller.abort();
      },
    },
  );

  // Act
  await worker.run(async () => new Uint8Array(), controller.signal);

  // Assert
  const firstHello = firstSession.sent[0];
  const secondHello = secondSession.sent[0];
  expect(firstHello !== undefined && 'hello' in firstHello).toBe(true);
  expect(secondHello !== undefined && 'hello' in secondHello).toBe(true);
  if (firstHello === undefined || !('hello' in firstHello))
    throw new Error('first hello was not sent');
  if (secondHello === undefined || !('hello' in secondHello))
    throw new Error('second hello was not sent');
  expect(firstHello.hello.sessionId).not.toBe(secondHello.hello.sessionId);
});

test('protocol worker reconciles active work and sends completion on the new session', async () => {
  const activation = {
    leaseToken: 'lease-reconnect',
    task: new Uint8Array([1]),
    fence: 4n,
    activationId: 'activation-reconnect',
    deliveryAttempt: 1,
    idempotencyKey: 'activation-reconnect',
    leaseExpiresAtMs: 100n,
  };
  const firstSession: ProtocolWorkerSession = {
    sent: [],
    send(frame) {
      this.sent.push(frame);
    },
    async close() {},
    async *[Symbol.asyncIterator]() {
      yield { activation };
    },
  } as ProtocolWorkerSession & { sent: WorkerActivationFrame[] };
  let releaseSecond!: () => void;
  const secondReleased = new Promise<void>((resolve) => {
    releaseSecond = resolve;
  });
  const secondSession = new MemorySession([]);
  const secondSessionIterable: ProtocolWorkerSession = {
    send: (frame) => secondSession.send(frame),
    close: () => {
      releaseSecond();
    },
    [Symbol.asyncIterator]() {
      return {
        async next(): Promise<IteratorResult<WorkerActivationFrame>> {
          await secondReleased;
          return { done: true, value: undefined };
        },
      };
    },
  };
  let opens = 0;
  let readySecond!: () => void;
  const secondReady = new Promise<void>((resolve) => {
    readySecond = resolve;
  });
  let completeHandler!: (result: Uint8Array) => void;
  const handlerResult = new Promise<Uint8Array>((resolve) => {
    completeHandler = resolve;
  });
  const worker = new ProtocolWorker(
    async () => (opens++ === 0 ? firstSession : secondSessionIterable),
    hello,
    {
      reconnectMs: 1,
      onReady: () => {
        if (opens > 1) readySecond();
      },
    },
  );
  const running = worker.run(() => handlerResult);

  await secondReady;
  const secondHello = secondSession.sent.find((frame) => 'hello' in frame);
  expect(secondHello !== undefined && 'hello' in secondHello).toBe(true);
  if (secondHello === undefined || !('hello' in secondHello))
    throw new Error('reconnect hello was not sent');
  expect(secondHello.hello.reconnectManifest).toEqual([
    {
      activationId: activation.activationId,
      leaseToken: activation.leaseToken,
      fence: activation.fence,
    },
  ]);

  completeHandler(new Uint8Array([2]));
  for (let attempt = 0; attempt < 100; attempt += 1) {
    if (secondSession.sent.some((frame) => 'completion' in frame)) break;
    await new Promise((resolve) => setTimeout(resolve, 1));
  }
  const completion = secondSession.sent.find((frame) => 'completion' in frame);
  expect(completion !== undefined && 'completion' in completion).toBe(true);
  if (completion === undefined || !('completion' in completion))
    throw new Error('completion was not sent on the reconnected session');
  expect(completion.completion.sessionId).toBe(secondHello.hello.sessionId);

  await worker.close();
  await running;
});

test('protocol worker ignores cancellation with a stale lease or fence', async () => {
  // Arrange
  const activation = {
    leaseToken: 'lease-current',
    task: new Uint8Array([1]),
    fence: 4n,
    activationId: 'activation-1',
    deliveryAttempt: 1,
    idempotencyKey: 'activation-1',
    leaseExpiresAtMs: 100n,
  };
  const controller = new AbortController();
  const session = new MemorySession(
    [
      { activation },
      {
        cancel: {
          activationId: 'activation-1',
          leaseToken: 'lease-stale',
          fence: 3n,
          reason: 'stale lease cancellation',
        },
      },
    ],
    (frame) => {
      if ('completion' in frame) controller.abort();
    },
  );
  const worker = new ProtocolWorker(async () => session, hello, {
    reconnectMs: 1,
  });
  let handlerSignal: AbortSignal | undefined;
  let handlerSignalAbortedWhenCompleted: boolean | undefined;

  // Act
  await worker.run(async (_activation, signal) => {
    handlerSignal = signal;
    await new Promise((resolve) => setTimeout(resolve, 10));
    if (signal.aborted)
      throw new Error('stale cancellation aborted the handler');
    handlerSignalAbortedWhenCompleted = signal.aborted;
    return new Uint8Array([2]);
  }, controller.signal);

  // Assert
  expect(handlerSignal).toBeDefined();
  expect(handlerSignalAbortedWhenCompleted).toBe(false);
  const completion = session.sent.find((frame) => 'completion' in frame);
  expect(completion).toMatchObject({
    completion: { activationId: 'activation-1', fence: 4n },
  });
  if (completion && 'completion' in completion) {
    expect(completion.completion.error).toBeUndefined();
    expect([...(completion.completion.result ?? [])]).toEqual([2]);
  }
});

test('protocol worker drains new activations and closes active handlers', async () => {
  // Arrange
  const activation = {
    leaseToken: 'lease-1',
    task: new Uint8Array([1]),
    fence: 1n,
    activationId: 'activation-1',
    deliveryAttempt: 1,
    idempotencyKey: 'activation-1',
    leaseExpiresAtMs: 100n,
  };
  const drainingSession = new MemorySession([{ activation }]);
  const drainingWorker = new ProtocolWorker(async () => drainingSession, hello);
  await drainingWorker.drain();

  const closingSession = new MemorySession([{ activation }]);
  const closingWorker = new ProtocolWorker(async () => closingSession, hello);
  let handlerStarted!: () => void;
  const started = new Promise<void>((resolve) => {
    handlerStarted = resolve;
  });
  let handlerSignal: AbortSignal | undefined;

  // Act
  await drainingWorker.run(async () => new Uint8Array([2]));
  const running = closingWorker.run(async (_activation, signal) => {
    handlerSignal = signal;
    handlerStarted();
    await new Promise<void>((_resolve, reject) => {
      signal.addEventListener('abort', () => reject(new Error('closed')), {
        once: true,
      });
    });
    return new Uint8Array();
  });
  await started;
  await closingWorker.close();
  await running;

  // Assert
  expect(drainingSession.sent[0]).toMatchObject({ hello: { draining: true } });
  expect(drainingSession.sent[1]).toMatchObject({
    receipt: {
      accepted: false,
      error: { code: 'WORKER_DRAINING' },
    },
  });
  expect(handlerSignal?.aborted).toBe(true);
  expect(closingSession.sent.some((frame) => 'goodbye' in frame)).toBe(true);
  expect(closingSession.sent.some((frame) => 'completion' in frame)).toBe(true);
});

test('protocol worker heartbeat renews the accepted lease', async () => {
  // Arrange
  const activation = {
    leaseToken: 'lease-heartbeat',
    task: new Uint8Array([1]),
    fence: 7n,
    activationId: 'activation-heartbeat',
    deliveryAttempt: 2,
    idempotencyKey: 'idempotency-heartbeat',
    leaseExpiresAtMs: 100n,
  };
  let signalHeartbeat!: (frame: WorkerActivationFrame) => void;
  const heartbeatSent = new Promise<WorkerActivationFrame>((resolve) => {
    signalHeartbeat = resolve;
  });
  const controller = new AbortController();
  const sentFrames: WorkerActivationFrame[] = [];
  const session: ProtocolWorkerSession = {
    send(frame) {
      sentFrames.push(frame);
      if (
        'heartbeat' in frame &&
        frame.heartbeat.activeLeases.some(
          (lease) => lease.activationId === activation.activationId,
        )
      ) {
        signalHeartbeat(frame);
      }
      if ('completion' in frame) controller.abort();
    },
    async close() {},
    async *[Symbol.asyncIterator]() {
      yield { activation };
      await heartbeatSent;
    },
  };
  const worker = new ProtocolWorker(async () => session, hello, {
    heartbeatIntervalMs: 1,
    reconnectMs: 1,
  });

  // Act
  await worker.run(async () => {
    await heartbeatSent;
    return new Uint8Array([2]);
  }, controller.signal);

  // Assert
  const heartbeat = sentFrames.find(
    (frame) =>
      'heartbeat' in frame &&
      frame.heartbeat.activeLeases.some(
        (lease) => lease.activationId === activation.activationId,
      ),
  );
  expect(heartbeat).toMatchObject({
    heartbeat: {
      availableSlots: 0,
      activeLeases: [
        {
          activationId: 'activation-heartbeat',
          leaseToken: 'lease-heartbeat',
          fence: 7n,
        },
      ],
    },
  });
});
