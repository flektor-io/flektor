import type {
  WorkerActivation,
  WorkerActivationFrame,
  WorkerActivationReference,
  WorkerHello,
} from './worker.js';
import { runProtocolWorkerSession } from './protocol-worker-session.js';

export type BlobRef = {
  kind: 'blob';
  reference: string;
};

export type ProtocolWorkerHandler = (
  activation: WorkerActivation,
  signal: AbortSignal,
) => Promise<Uint8Array | BlobRef>;

export type ProtocolWorkerStream = {
  send(frame: WorkerActivationFrame): void | boolean | Promise<void | boolean>;
  close(): void | Promise<void>;
};

export type ProtocolWorkerSession = ProtocolWorkerStream &
  AsyncIterable<WorkerActivationFrame>;

export type ProtocolWorkerFactory = (
  signal: AbortSignal,
) => Promise<ProtocolWorkerSession>;

export type ProtocolWorkerOptions = {
  reconnectMs?: number;
  heartbeatIntervalMs?: number;
  onReady?: () => void;
  createHello?: () => WorkerHello;
};

export class ProtocolWorker {
  private readonly fences = new Map<string, bigint>();
  private readonly leases = new Map<string, WorkerActivationReference>();
  private readonly active = new Map<string, Promise<void>>();
  private readonly controllers = new Map<string, AbortController>();
  private readonly pendingCompletions = new Map<
    string,
    Omit<import('./worker.js').WorkerCompletion, 'sessionId'>
  >();
  private readonly closeController = new AbortController();
  private sendTail: Promise<void> = Promise.resolve();
  private currentSession: ProtocolWorkerSession | undefined;
  private currentHello: WorkerHello;
  private readonly maxSlots: number;
  private draining = false;
  private closed = false;

  constructor(
    private readonly factory: ProtocolWorkerFactory,
    private readonly hello: WorkerHello,
    private readonly options: ProtocolWorkerOptions = {},
  ) {
    this.currentHello = hello;
    this.maxSlots = hello.availableSlots;
    if (
      options.heartbeatIntervalMs !== undefined &&
      options.heartbeatIntervalMs <= 0
    ) {
      throw new RangeError('worker heartbeat interval must be positive');
    }
  }

  async run(
    handler: ProtocolWorkerHandler,
    signal: AbortSignal = new AbortController().signal,
  ): Promise<void> {
    const runSignal = combinedSignal(signal, this.closeController.signal);
    while (!runSignal.aborted && !this.closed) {
      try {
        const result = await this.runSession(handler, runSignal);
        if (result === 'closed') return;
        if (result === 'disconnected' && (this.options.reconnectMs ?? 0) <= 0)
          return;
        await wait(
          result === 'renew' ? 0 : (this.options.reconnectMs ?? 0),
          runSignal,
        );
      } catch (error) {
        if (this.closed || runSignal.aborted) return;
        if ((this.options.reconnectMs ?? 0) <= 0) throw error;
        await wait(this.options.reconnectMs ?? 0, runSignal);
      }
    }
  }

  async drain(): Promise<void> {
    this.draining = true;
    if (this.currentSession === undefined) return;
    await this.sendCurrent((hello) => ({
      heartbeat: {
        workerId: hello.workerId,
        workerInstanceId: hello.workerInstanceId,
        sessionId: hello.sessionId,
        availableSlots: Math.max(0, this.maxSlots - this.active.size),
        draining: true,
        activeLeases: [...this.leases.values()],
      },
    }));
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    const session = this.currentSession;
    try {
      if (session !== undefined) {
        await this.sendCurrent((hello) => ({
          goodbye: {
            workerId: hello.workerId,
            workerInstanceId: hello.workerInstanceId,
            sessionId: hello.sessionId,
            reason: 'closed',
          },
        }));
      }
    } finally {
      this.closeController.abort(new Error('worker closed'));
      await session?.close();
    }
  }

  private async runSession(
    handler: ProtocolWorkerHandler,
    signal: AbortSignal,
  ): Promise<'renew' | 'disconnected' | 'closed'> {
    const proposedHello = this.options.createHello?.() ?? this.hello;
    this.currentHello = {
      ...proposedHello,
      sessionId: crypto.randomUUID(),
      availableSlots: Math.max(0, this.maxSlots - this.active.size),
      reconnectManifest: [...this.leases.values()],
    };
    return runProtocolWorkerSession(
      {
        factory: this.factory,
        hello: this.currentHello,
        maxSlots: this.maxSlots,
        options: this.options,
        fences: this.fences,
        leases: this.leases,
        active: this.active,
        controllers: this.controllers,
        pendingCompletions: this.pendingCompletions,
        sendCurrent: (buildFrame) => this.sendCurrent(buildFrame),
        isDraining: () => this.draining,
        setCurrentSession: (session) => {
          this.currentSession = session;
        },
      },
      handler,
      signal,
    );
  }

  private sendCurrent(
    buildFrame: (hello: WorkerHello) => WorkerActivationFrame,
  ): Promise<void> {
    const pending = this.sendTail.then(async () => {
      const session = this.currentSession;
      if (session === undefined)
        throw new Error('worker activation stream is disconnected');
      await session.send(buildFrame(this.currentHello));
    });
    this.sendTail = pending.catch(() => undefined);
    return pending;
  }
}

async function wait(millis: number, signal: AbortSignal): Promise<void> {
  if (millis <= 0 || signal.aborted) return;
  await new Promise<void>((resolve) => {
    const timer = setTimeout(resolve, millis);
    signal.addEventListener(
      'abort',
      () => {
        clearTimeout(timer);
        resolve();
      },
      { once: true },
    );
  });
}

function combinedSignal(first: AbortSignal, second: AbortSignal): AbortSignal {
  const controller = new AbortController();
  const abort = (event: Event) =>
    controller.abort((event.target as AbortSignal).reason);
  if (first.aborted) controller.abort(first.reason);
  else first.addEventListener('abort', abort, { once: true });
  if (second.aborted) controller.abort(second.reason);
  else second.addEventListener('abort', abort, { once: true });
  return controller.signal;
}
