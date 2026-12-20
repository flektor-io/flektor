import type { JsonObject, JsonValue } from '@flektor-io/types';
import { CLIENT_CONTRACT_DIGEST } from './negotiation.js';
import { ConnectRpcTransport } from './connect.js';
import { FlektorEngineClient } from './clients.js';
import { CallbackBearerAuthProvider } from './auth.js';
import {
  ProtocolWorker,
  type ProtocolWorkerSession,
} from './protocol-worker.js';
import type {
  WorkerActivation,
  WorkerActivationFrame,
  WorkerHello,
} from './worker.js';

export const GRAPH_NODE_CONTRACT_KIND = 'graph-node-v1' as const;
export const DURABLE_WORKER_ACTIVATION_CAPABILITY =
  'durable-worker-activation-v1' as const;
export const STREAM_ACTIVATION_CAPABILITY = 'stream-activation-v1' as const;

export type GraphNodeTask = {
  kind: typeof GRAPH_NODE_CONTRACT_KIND;
  workflowId: string;
  workflowVersion: string;
  workflowDigest: string;
  executionId: string;
  runId: string;
  nodeId: string;
  nodeDigest: string;
  operation: string;
  input: JsonValue;
  attempt: number;
  deadlineAt?: number;
  requiredCapabilities: string[];
};

export type GraphNodeError = {
  code: string;
  message: string;
  retryable?: boolean;
  details?: JsonValue;
};

export type GraphNodeResult = {
  kind: typeof GRAPH_NODE_CONTRACT_KIND;
  workflowId: string;
  executionId: string;
  runId: string;
  nodeId: string;
  nodeDigest: string;
  operation: string;
  activationId: string;
  fence: number;
  attempt: number;
  output?: JsonValue;
  error?: GraphNodeError;
};

export type GraphNodeOperationContext = {
  readonly task: GraphNodeTask;
  readonly activation: WorkerActivation;
  readonly signal: AbortSignal;
};

export type GraphNodeOperationHandler = (
  input: JsonValue,
  context: GraphNodeOperationContext,
) => JsonValue | Promise<JsonValue>;

export type GraphNodeWorkerTokenProvider = () => string | Promise<string>;

export type GraphNodeWorkerOptions = {
  endpoint: string;
  httpVersion?: '1.1' | '2';
  token?: string | GraphNodeWorkerTokenProvider;
  workerId: string;
  workerInstanceId?: string;
  buildId?: string;
  deployment?: string;
  capabilities?: string[];
  queues?: string[];
  ports?: string[];
  availableSlots?: number;
  reconnectMs?: number;
  onReady?: () => void;
  operations: Record<string, GraphNodeOperationHandler>;
};

export class GraphNodeWorker {
  private readonly engine: FlektorEngineClient;
  private readonly worker: ProtocolWorker;
  private readonly controller: AbortController;
  private task: Promise<void> | undefined;

  constructor(private readonly options: GraphNodeWorkerOptions) {
    if (!options.endpoint.trim())
      throw new Error('GraphNodeWorker endpoint is required');
    if (!options.workerId.trim())
      throw new Error('GraphNodeWorker workerId is required');
    if (Object.keys(options.operations).length === 0)
      throw new Error(
        'GraphNodeWorker requires at least one operation handler',
      );

    const token = options.token;
    const authProvider =
      typeof token === 'function'
        ? new CallbackBearerAuthProvider(token)
        : undefined;
    const transport = new ConnectRpcTransport({
      baseUrl: options.endpoint,
      httpVersion: options.httpVersion ?? '2',
      useBinaryFormat: false,
      ...(typeof token !== 'string' ? {} : { authorizationToken: token }),
      ...(authProvider === undefined ? {} : { authProvider }),
    });
    this.engine = new FlektorEngineClient(transport);
    this.controller = new AbortController();
    this.worker = new ProtocolWorker(
      (signal) => this.createSession(signal),
      this.hello(),
      {
        reconnectMs: options.reconnectMs ?? 1_000,
        ...(options.onReady === undefined ? {} : { onReady: options.onReady }),
      },
    );
  }

  run(signal: AbortSignal = this.controller.signal): Promise<void> {
    if (!this.task)
      this.task = this.worker.run(
        (activation, handlerSignal) => this.handle(activation, handlerSignal),
        signal,
      );
    return this.task;
  }

  drain(): Promise<void> {
    return this.worker.drain();
  }

  async close(): Promise<void> {
    await this.worker.close();
    await this.task;
  }

  async stop(): Promise<void> {
    await this.close();
    this.controller.abort();
  }

  private async createSession(
    signal: AbortSignal,
  ): Promise<ProtocolWorkerSession> {
    const input = new FrameQueue<WorkerActivationFrame>();
    const output = this.engine.workerActivation(input, {
      signal,
      timeoutMs: 0,
    });
    return {
      send: (frame) => input.push(frame),
      close: () => input.close(),
      [Symbol.asyncIterator]: () => output[Symbol.asyncIterator](),
    };
  }

  private hello(): WorkerHello {
    const operations = Object.keys(this.options.operations);
    return {
      workerId: this.options.workerId,
      buildId: this.options.buildId ?? 'graph-node-typescript',
      ...(this.options.deployment === undefined
        ? {}
        : { deployment: this.options.deployment }),
      workerInstanceId: this.options.workerInstanceId ?? randomId(),
      sessionId: randomId(),
      contractDigest: CLIENT_CONTRACT_DIGEST,
      capabilities: [
        DURABLE_WORKER_ACTIVATION_CAPABILITY,
        STREAM_ACTIVATION_CAPABILITY,
        ...(this.options.capabilities ?? []),
      ].filter((value, index, values) => values.indexOf(value) === index),
      availableSlots: Math.max(1, this.options.availableSlots ?? 1),
      queues: this.options.queues ?? ['default'],
      protocolRange: { min: 1, max: 1 },
      operatorManifests: operations.map((kind) => ({
        kind,
        name: kind,
        version: '1',
        packageId: '@flektor-io/graph-node-worker',
        packageVersion: '1',
        inputSchema: {},
        outputSchema: {},
        schemaVersion: '1',
      })),
      workflowManifests: [],
      ports: this.options.ports ?? [],
      reconnectManifest: [],
    };
  }

  private async handle(
    activation: WorkerActivation,
    signal: AbortSignal,
  ): Promise<Uint8Array> {
    const task = decodeTask(activation.task);
    const handler = this.options.operations[task.operation];
    if (!handler)
      throw new Error(`unsupported graph node operation: ${task.operation}`);
    try {
      const output = await handler(task.input, { task, activation, signal });
      return encodeJson({
        kind: GRAPH_NODE_CONTRACT_KIND,
        workflowId: task.workflowId,
        executionId: task.executionId,
        runId: task.runId,
        nodeId: task.nodeId,
        nodeDigest: task.nodeDigest,
        operation: task.operation,
        activationId: activation.activationId,
        fence: Number(activation.fence),
        attempt: task.attempt,
        output,
      } satisfies GraphNodeResult);
    } catch (error) {
      return encodeJson({
        kind: GRAPH_NODE_CONTRACT_KIND,
        workflowId: task.workflowId,
        executionId: task.executionId,
        runId: task.runId,
        nodeId: task.nodeId,
        nodeDigest: task.nodeDigest,
        operation: task.operation,
        activationId: activation.activationId,
        fence: Number(activation.fence),
        attempt: task.attempt,
        error: {
          code: signal.aborted
            ? 'WORKER_CANCELLED'
            : 'GRAPH_NODE_HANDLER_FAILED',
          message: error instanceof Error ? error.message : String(error),
          retryable: !signal.aborted,
        },
      } satisfies GraphNodeResult);
    }
  }
}

class FrameQueue<T> implements AsyncIterable<T>, AsyncIterator<T> {
  private readonly values: T[] = [];
  private readonly waiters: Array<(result: IteratorResult<T>) => void> = [];
  private closed = false;

  push(value: T): boolean {
    if (this.closed) return false;
    const waiter = this.waiters.shift();
    if (waiter) waiter({ done: false, value });
    else this.values.push(value);
    return true;
  }

  close(): void {
    if (this.closed) return;
    this.closed = true;
    for (const waiter of this.waiters.splice(0))
      waiter({ done: true, value: undefined });
  }

  next(): Promise<IteratorResult<T>> {
    const value = this.values.shift();
    if (value !== undefined) return Promise.resolve({ done: false, value });
    if (this.closed) return Promise.resolve({ done: true, value: undefined });
    return new Promise((resolve) => this.waiters.push(resolve));
  }

  [Symbol.asyncIterator](): AsyncIterator<T> {
    return this;
  }
}

function decodeTask(bytes: Uint8Array): GraphNodeTask {
  const value = JSON.parse(new TextDecoder().decode(bytes)) as JsonValue;
  if (value === null || Array.isArray(value) || typeof value !== 'object')
    throw new Error('graph node task must be a JSON object');
  const task = value as unknown as GraphNodeTask;
  if (
    task.kind !== GRAPH_NODE_CONTRACT_KIND ||
    typeof task.operation !== 'string'
  )
    throw new Error('graph node task kind or operation is invalid');
  return task;
}

function encodeJson(value: JsonObject): Uint8Array {
  return new TextEncoder().encode(JSON.stringify(value));
}

function randomId(): string {
  return (
    globalThis.crypto?.randomUUID?.() ??
    `${Date.now()}-${Math.random().toString(16).slice(2)}`
  );
}
