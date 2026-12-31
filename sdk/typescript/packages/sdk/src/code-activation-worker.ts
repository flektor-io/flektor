import { randomUUID } from 'node:crypto';
import {
  CLIENT_CONTRACT_DIGEST,
  CLIENT_PROTOCOL_RANGE,
  ProtocolWorker,
  WorkerFrameQueue,
  type FlektorEngineClient,
  type ProtocolWorkerSession,
  type WorkerActivation,
  type WorkerActivationFrame,
  type WorkerHello,
} from '@flektor-io/client';
import { CODE_WORKER_CAPABILITY } from '@flektor-io/client/code';
import {
  CodeActivationExecutor,
  type CodeLogWriter,
  type CodeWorkflowCallback,
} from '../../client/src/code-activation-executor.js';
import type { CodeWorkflowDefinition } from '@flektor-io/code';
import { FlektorError } from '@flektor-io/core';
import type { JsonObject } from '@flektor-io/types';

type CodeWorkerEntry = {
  readonly key: string;
  readonly workerId: string;
  readonly definition: CodeWorkflowDefinition;
  reservations: number;
  digest?: string;
  worker?: ProtocolWorker;
  task?: Promise<void>;
};

export class CodeActivationReservation {
  private settled = false;

  constructor(
    private readonly owner: CodeActivationWorkerManager,
    private readonly entry: CodeWorkerEntry,
  ) {}

  get workerId(): string {
    return this.entry.workerId;
  }

  activate(digest: string): void {
    if (this.settled) return;
    this.settled = true;
    this.owner.activate(this.entry, digest);
  }

  rollback(): void {
    if (this.settled) return;
    this.settled = true;
    this.owner.rollback(this.entry);
  }
}

export class CodeActivationWorkerManager {
  private readonly entries = new Map<string, CodeWorkerEntry>();
  private readonly executor: CodeActivationExecutor;
  private closed = false;

  constructor(
    private readonly engine: FlektorEngineClient,
    writeLog?: CodeLogWriter,
  ) {
    this.executor = new CodeActivationExecutor(writeLog);
  }

  reserve(definition: CodeWorkflowDefinition): CodeActivationReservation {
    if (this.closed)
      throw new FlektorError(
        'RUNTIME_CLOSED',
        'Flektor runtime is closed',
        undefined,
      );
    const key = this.workflowKey(definition.id, definition.version);
    const existing = this.entries.get(key);
    if (existing !== undefined && existing.definition !== definition)
      throw new FlektorError(
        'WORKFLOW_REFERENCE_CONFLICT',
        'A different Code callback is already registered for this workflow reference',
        { workflowId: definition.id, workflowVersion: definition.version },
      );
    const entry = existing ?? {
      key,
      workerId: `sdk-code-${randomUUID()}`,
      definition,
      reservations: 0,
    };
    entry.reservations += 1;
    this.entries.set(key, entry);
    return new CodeActivationReservation(this, entry);
  }

  async register<T extends { readonly digest: string }>(
    definition: CodeWorkflowDefinition,
    registerWorkflow: (workerId: string) => Promise<T>,
  ): Promise<T> {
    const reservation = this.reserve(definition);
    try {
      const registration = await registerWorkflow(reservation.workerId);
      reservation.activate(registration.digest);
      return registration;
    } catch (error) {
      reservation.rollback();
      throw error;
    }
  }

  activate(entry: CodeWorkerEntry, digest: string): void {
    if (this.entries.get(entry.key) !== entry || this.closed)
      throw new FlektorError(
        'RUNTIME_CLOSED',
        'Flektor runtime is closed',
        undefined,
      );
    entry.reservations = Math.max(0, entry.reservations - 1);
    if (entry.worker !== undefined) {
      if (entry.digest !== digest)
        throw new FlektorError(
          'WORKFLOW_REFERENCE_CONFLICT',
          'The registered Code workflow digest changed for an active callback',
          {
            workflowId: entry.definition.id,
            workflowVersion: entry.definition.version,
          },
        );
      return;
    }
    entry.digest = digest;
    const hello = this.createHello(entry);
    const worker = new ProtocolWorker(
      (signal) =>
        Promise.resolve(new CodeActivationSession(this.engine, signal)),
      hello,
      {
        reconnectMs: 1_000,
        createHello: () => this.createHello(entry),
      },
    );
    entry.worker = worker;
    const callback: CodeWorkflowCallback = (context, input) =>
      entry.definition.run(context, input);
    entry.task = worker.run(async (activation, signal) =>
      this.executeActivation(entry, activation, signal, callback),
    );
  }

  rollback(entry: CodeWorkerEntry): void {
    if (this.entries.get(entry.key) !== entry) return;
    entry.reservations = Math.max(0, entry.reservations - 1);
    if (entry.reservations === 0 && entry.worker === undefined)
      this.entries.delete(entry.key);
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    const entries = [...this.entries.values()];
    const results = await Promise.allSettled(
      entries.map(async (entry) => {
        await entry.worker?.close();
        await entry.task;
      }),
    );
    this.entries.clear();
    const failure = results.find(
      (result): result is PromiseRejectedResult => result.status === 'rejected',
    );
    if (failure !== undefined) throw failure.reason;
  }

  private createHello(entry: CodeWorkerEntry): WorkerHello {
    return {
      workerId: entry.workerId,
      buildId: 'typescript',
      workerInstanceId: `instance-${entry.workerId}`,
      sessionId: randomUUID(),
      contractDigest: CLIENT_CONTRACT_DIGEST,
      capabilities: [
        'stream-activation-v1',
        'durable-worker-activation-v1',
        CODE_WORKER_CAPABILITY,
      ],
      availableSlots: 1,
      queues: ['default'],
      protocolRange: CLIENT_PROTOCOL_RANGE,
      workflowManifests: [
        {
          kind: 'code',
          id: entry.definition.id,
          version: entry.definition.version,
          ...entry.definition.manifest,
          digest: entry.digest ?? '',
        } as unknown as JsonObject,
      ],
      reconnectManifest: [],
    };
  }

  private async executeActivation(
    entry: CodeWorkerEntry,
    activation: WorkerActivation,
    signal: AbortSignal,
    callback: CodeWorkflowCallback,
  ): Promise<Uint8Array> {
    const parsed: unknown = JSON.parse(
      new TextDecoder().decode(activation.task),
    );
    if (parsed === null || typeof parsed !== 'object' || Array.isArray(parsed))
      throw new TypeError('Code activation task must be a JSON object');
    return this.executor.execute(
      parsed as JsonObject,
      signal,
      {
        id: entry.definition.id,
        version: entry.definition.version,
      },
      entry.digest,
      callback,
      entry.definition.manifest.handlers.find(
        (handler) => handler.name === 'run',
      )?.input.schema,
    );
  }

  private workflowKey(id: string, version: string): string {
    return `${id.length}:${id}${version}`;
  }
}

class CodeActivationSession implements ProtocolWorkerSession {
  private readonly outbound = new WorkerFrameQueue<WorkerActivationFrame>();
  private readonly inbound: AsyncIterable<WorkerActivationFrame>;
  private readonly signal: AbortSignal;

  constructor(engine: FlektorEngineClient, signal: AbortSignal) {
    this.signal = signal;
    this.inbound = engine.workerActivation(this.outbound, {
      signal,
      timeoutMs: 0,
    });
  }

  send(frame: WorkerActivationFrame): boolean {
    return this.outbound.push(frame);
  }

  close(): void {
    this.outbound.close();
  }

  async *[Symbol.asyncIterator](): AsyncIterator<WorkerActivationFrame> {
    for await (const frame of this.inbound) yield frame;
    if (!this.signal.aborted)
      throw new Error('Code activation stream closed unexpectedly');
  }
}
