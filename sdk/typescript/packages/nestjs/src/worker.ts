import type {
  FlektorEngineClient,
  WorkerActivation,
  WorkerActivationFrame,
  WorkerActivationReference,
  WorkerCompletion,
  WorkerHello,
} from '@flektor-io/client';
import { WorkerFrameQueue } from '@flektor-io/client';
import { CLIENT_CONTRACT_DIGEST } from '@flektor-io/client';
import { randomUUID } from 'node:crypto';
import {
  normalizeOperatorManifest,
  operatorManifestDigest,
} from '@flektor-io/contracts';
import type { CodeContext } from '@flektor-io/code';
import { CODE_WORKER_CAPABILITY } from '@flektor-io/client/code';
import type { OperatorManifest } from '@flektor-io/plugins';
import { validateManifest } from '@flektor-io/plugins';
import type { JsonObject, JsonValue } from '@flektor-io/types';
import type { FlektorRegistry } from './registry.js';

export type FlektorWorkerOptions = {
  workerId?: string;
  workerInstanceId?: string;
  buildId?: string;
  deployment?: string;
  capabilities?: string[];
  queues?: string[];
  ports?: string[];
  availableSlots?: number;
  reconnectMs?: number;
  heartbeatMs?: number;
  createCodeContext?: (
    task: JsonObject,
    signal: AbortSignal,
  ) => CodeContext | Promise<CodeContext>;
};

export class FlektorWorker {
  private controller: AbortController | undefined;
  private queue: WorkerFrameQueue<WorkerActivationFrame> | undefined;
  private task: Promise<void> | undefined;
  private activeCount = 0;
  private draining = false;
  private readonly workerInstanceId: string;
  private sessionId = '';
  private readonly active = new Map<string, Promise<WorkerCompletion>>();
  private readonly activeControllers = new Map<string, AbortController>();
  private readonly activeLeases = new Map<string, WorkerActivationReference>();
  private readonly pendingCompletions = new Map<string, WorkerCompletion>();

  constructor(
    private readonly engine: FlektorEngineClient,
    private readonly registry: FlektorRegistry,
    private readonly options: FlektorWorkerOptions = {},
  ) {
    this.workerInstanceId = options.workerInstanceId ?? randomUUID();
  }

  start(): void {
    if (this.controller) return;
    this.validateWorkloads();
    const controller = new AbortController();
    this.controller = controller;
    this.draining = false;
    this.activeCount = 0;
    this.task = this.run(controller.signal);
  }

  quiesce(): void {
    if (!this.controller) return;
    this.draining = true;
    this.queue?.push({ flowControl: { availableSlots: 0 } });
    this.queue?.push({
      heartbeat: {
        workerId: this.options.workerId ?? 'nestjs',
        workerInstanceId: this.workerInstanceId,
        sessionId: this.sessionId,
        availableSlots: 0,
        draining: true,
        activeLeases: [...this.activeLeases.values()],
      },
    });
  }

  async drain(deadlineMs = 30_000): Promise<boolean> {
    if (!this.controller) return true;
    this.quiesce();
    const deadline = Date.now() + Math.max(0, deadlineMs);
    while (this.activeCount > 0 && Date.now() < deadline)
      await waitForDrainTick(Math.min(25, deadline - Date.now()));
    return this.activeCount === 0;
  }

  async stop(): Promise<void> {
    const controller = this.controller;
    if (!controller) return;
    this.queue?.push({
      goodbye: {
        workerId: this.options.workerId ?? 'nestjs',
        workerInstanceId: this.workerInstanceId,
        sessionId: this.sessionId,
        reason: 'shutdown',
      },
    });
    controller.abort();
    this.queue?.close();
    await this.task;
    if (this.controller === controller) {
      this.controller = undefined;
      this.task = undefined;
      this.activeCount = 0;
      this.draining = false;
    }
  }

  isRunning(): boolean {
    return this.controller !== undefined;
  }

  inFlight(): number {
    return this.activeCount;
  }

  async wait(): Promise<void> {
    await this.task;
  }

  private async run(signal: AbortSignal): Promise<void> {
    while (!signal.aborted) {
      const queue = new WorkerFrameQueue<WorkerActivationFrame>();
      this.queue = queue;
      this.sessionId = randomUUID();
      queue.push({ hello: this.hello() });
      for (const completion of this.pendingCompletions.values())
        if (
          queue.push({
            completion: { ...completion, sessionId: this.sessionId },
          })
        )
          this.pendingCompletions.delete(completion.activationId);
      const heartbeat = setInterval(() => {
        queue.push({
          heartbeat: {
            workerId: this.options.workerId ?? 'nestjs',
            workerInstanceId: this.workerInstanceId,
            sessionId: this.sessionId,
            availableSlots: Math.max(
              0,
              (this.options.availableSlots ?? 1) - this.active.size,
            ),
            draining: signal.aborted || this.draining,
            activeLeases: [...this.activeLeases.values()],
          },
        });
      }, this.options.heartbeatMs ?? 5_000);
      try {
        for await (const frame of this.engine.workerActivation(queue, {
          signal,
          timeoutMs: 0,
        })) {
          if (signal.aborted) break;
          if ('error' in frame) {
            console.warn('Flektor worker activation rejected', {
              error: frame.error.message,
            });
            continue;
          }
          if ('cancel' in frame) {
            this.activeControllers
              .get(frame.cancel.activationId)
              ?.abort(frame.cancel.reason);
            continue;
          }
          if (!('activation' in frame)) continue;
          const capacity = Math.max(1, this.options.availableSlots ?? 1);
          if (this.draining || this.active.size >= capacity) {
            queue.push({
              receipt: {
                activationId: frame.activation.activationId,
                sessionId: this.sessionId,
                leaseToken: frame.activation.leaseToken,
                fence: frame.activation.fence,
                accepted: false,
                error: {
                  code: this.draining
                    ? 'WORKER_DRAINING'
                    : 'WORKER_CONCURRENCY_LIMIT',
                  phase: 'worker',
                  message: this.draining
                    ? 'Worker is quiescing'
                    : 'Worker concurrency limit reached',
                  retryable: true,
                  terminal: false,
                  errorContractVersion: '1',
                },
              },
            });
            queue.push({ flowControl: { availableSlots: 0 } });
            continue;
          }
          const activationController = new AbortController();
          this.activeControllers.set(
            frame.activation.activationId,
            activationController,
          );
          this.activeLeases.set(frame.activation.activationId, {
            activationId: frame.activation.activationId,
            leaseToken: frame.activation.leaseToken,
            fence: frame.activation.fence,
          });
          const activationSignal = combinedSignal(
            signal,
            activationController.signal,
          );
          const execution = this.complete(frame.activation, activationSignal);
          this.active.set(frame.activation.activationId, execution);
          this.activeCount = this.active.size;
          queue.push({
            receipt: {
              activationId: frame.activation.activationId,
              sessionId: this.sessionId,
              leaseToken: frame.activation.leaseToken,
              fence: frame.activation.fence,
              accepted: true,
            },
          });
          queue.push({
            flowControl: {
              availableSlots: Math.max(
                0,
                (this.options.availableSlots ?? 1) - this.active.size,
              ),
            },
          });
          void execution
            .then((completion) => {
              const current = { ...completion, sessionId: this.sessionId };
              if (!this.queue?.push({ completion: current }))
                this.pendingCompletions.set(current.activationId, current);
            })
            .finally(() => {
              this.active.delete(frame.activation.activationId);
              this.activeControllers.delete(frame.activation.activationId);
              this.activeLeases.delete(frame.activation.activationId);
              this.activeCount = this.active.size;
              if (!this.draining)
                this.queue?.push({
                  flowControl: {
                    availableSlots: Math.max(
                      0,
                      (this.options.availableSlots ?? 1) - this.active.size,
                    ),
                  },
                });
            });
        }
        if (!signal.aborted)
          console.warn('Flektor worker activation stream closed');
      } catch (error) {
        if (!signal.aborted)
          console.warn('Flektor worker activation unavailable', {
            error: error instanceof Error ? error.message : String(error),
          });
      }
      clearInterval(heartbeat);
      if (this.queue === queue) this.queue = undefined;
      queue.close();
      if (signal.aborted) {
        await Promise.all(this.active.values());
        this.active.clear();
        this.activeControllers.clear();
        this.activeLeases.clear();
        this.activeCount = 0;
      }
      if (!signal.aborted) await wait(this.options.reconnectMs ?? 1000, signal);
    }
  }

  private hello(): WorkerHello {
    const snapshot = this.registry.snapshot();
    return {
      workerId: this.options.workerId ?? 'nestjs',
      buildId: this.options.buildId ?? 'typescript',
      ...(this.options.deployment === undefined
        ? {}
        : { deployment: this.options.deployment }),
      workerInstanceId: this.workerInstanceId,
      sessionId: this.sessionId,
      contractDigest: CLIENT_CONTRACT_DIGEST,
      capabilities: this.options.capabilities ?? [
        'stream-activation-v1',
        'durable-worker-activation-v1',
        ...(snapshot.workflows.some((workflow) => workflow.type === 'code')
          ? [CODE_WORKER_CAPABILITY]
          : []),
      ],
      availableSlots: this.options.availableSlots ?? 1,
      queues: this.options.queues ?? ['default'],
      protocolRange: { min: 1, max: 1 },
      operatorManifests: snapshot.operators.map((operator) =>
        operatorManifestWire(operator.manifest),
      ),
      workflowManifests: snapshot.workflows.map((workflow) =>
        this.registry.workflowManifest(workflow),
      ),
      ports: this.options.ports ?? [],
      reconnectManifest: [...this.activeLeases.values()],
    };
  }

  private validateWorkloads(): void {
    for (const operator of this.registry.snapshot().operators) {
      const report = validateManifest(operator.manifest);
      if (!report.valid)
        throw new Error(
          report.diagnostics.map((diagnostic) => diagnostic.message).join('; '),
        );
    }
  }

  private async complete(
    activation: WorkerActivation,
    signal: AbortSignal,
  ): Promise<WorkerCompletion> {
    let task: JsonObject | undefined;
    let deadlineAt: number | undefined;
    let deadlineController: AbortController | undefined;
    let deadlineTimer: ReturnType<typeof setTimeout> | undefined;
    try {
      task = decodeTask(activation.task);
      deadlineAt = deadlineField(task);
      const executionSignal = signal;
      if (deadlineAt !== undefined) {
        deadlineController = new AbortController();
        if (deadlineAt <= Date.now()) deadlineController.abort('deadline');
        else
          deadlineTimer = setTimeout(
            () => deadlineController?.abort('deadline'),
            deadlineAt - Date.now(),
          );
      }
      const workloadSignal =
        deadlineController === undefined
          ? executionSignal
          : combinedSignal(executionSignal, deadlineController.signal);
      const isCodeActivation =
        task.activationId !== undefined && task.identity !== undefined;
      const durable =
        !isCodeActivation && this.options.createCodeContext
          ? await this.options.createCodeContext(task, workloadSignal)
          : undefined;
      const result = await this.registry.executeWorkerTask(
        task,
        workloadSignal,
        durable,
      );
      if (deadlineAt !== undefined && deadlineAt <= Date.now())
        throw new Error('WORKLOAD_TIMEOUT');
      return {
        activationId: activation.activationId,
        sessionId: this.sessionId,
        leaseToken: activation.leaseToken,
        fence: activation.fence,
        result: result instanceof Uint8Array ? result : encodeJson(result),
      };
    } catch (error) {
      const timedOut = deadlineAt !== undefined && deadlineAt <= Date.now();
      const cancelled = !timedOut && (signal.aborted || isAbortError(error));
      return {
        activationId: activation.activationId,
        sessionId: this.sessionId,
        leaseToken: activation.leaseToken,
        fence: activation.fence,
        error: {
          code: cancelled
            ? 'WORKLOAD_CANCELLED'
            : timedOut
              ? 'WORKLOAD_TIMEOUT'
              : 'WORKFLOW_FAILED',
          phase: 'worker',
          message:
            cancelled || timedOut
              ? cancelled
                ? 'Workload execution was cancelled'
                : 'Workload execution timed out'
              : error instanceof Error
                ? error.message
                : String(error),
          retryable:
            timedOut ||
            (!cancelled &&
              typeof error === 'object' &&
              error !== null &&
              'retryable' in error &&
              (error as { retryable?: unknown }).retryable === true),
          terminal: !cancelled && !timedOut,
          errorContractVersion: '1',
        },
      };
    } finally {
      if (deadlineTimer !== undefined) clearTimeout(deadlineTimer);
    }
  }
}

function isAbortError(error: unknown): boolean {
  return error instanceof Error && error.name === 'AbortError';
}

function operatorManifestWire(manifest: OperatorManifest): JsonObject {
  const normalized = normalizeOperatorManifest(manifest);
  return {
    ...normalized,
    manifestDigest: operatorManifestDigest(normalized),
  } as unknown as JsonObject;
}

function decodeTask(bytes: Uint8Array): JsonObject {
  const value = JSON.parse(new TextDecoder().decode(bytes)) as JsonValue;
  if (value === null || Array.isArray(value) || typeof value !== 'object')
    throw new Error('Worker activation task must be a JSON object');
  return value;
}

function encodeJson(value: JsonValue): Uint8Array {
  return new TextEncoder().encode(JSON.stringify(value));
}

function numberField(
  value: JsonObject | undefined,
  key: string,
): number | undefined {
  const candidate = value?.[key];
  return typeof candidate === 'number' && Number.isFinite(candidate)
    ? candidate
    : undefined;
}

function deadlineField(value: JsonObject | undefined): number | undefined {
  const numeric = numberField(value, 'deadlineAt');
  if (numeric !== undefined) return numeric;
  const candidate = value?.deadlineAt;
  if (typeof candidate !== 'string') return undefined;
  const parsed = Date.parse(candidate);
  return Number.isFinite(parsed) ? parsed : undefined;
}

async function waitForDrainTick(millis: number): Promise<void> {
  if (millis <= 0) return;
  await new Promise<void>((resolve) => setTimeout(resolve, millis));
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

function combinedSignal(...signals: readonly AbortSignal[]): AbortSignal {
  const controller = new AbortController();
  const abort = (event?: Event) =>
    controller.abort(
      event === undefined ? undefined : (event.target as AbortSignal).reason,
    );
  const aborted = signals.find((signal) => signal.aborted);
  if (aborted) {
    controller.abort(aborted.reason);
    return controller.signal;
  }
  for (const signal of signals)
    signal.addEventListener('abort', abort, { once: true });
  return controller.signal;
}
