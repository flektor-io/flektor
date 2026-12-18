import type {
  CapabilitySnapshot,
  ExecutionBackend,
  HealthReport,
  WorkloadEvent,
  WorkloadInvocation,
  WorkloadResult,
} from '@flektor-io/contracts';
import {
  isJsonValue,
  type JsonObject,
  type JsonValue,
} from '@flektor-io/types';

export type ExecutionBackendHooks = {
  invoke(request: WorkloadInvocation): Promise<WorkloadResult>;
  openStream?(request: WorkloadInvocation): AsyncIterable<WorkloadEvent>;
  capabilities?(): Promise<CapabilitySnapshot>;
  health?(): Promise<HealthReport>;
  close?(): Promise<void>;
};

const emptyCapabilities: CapabilitySnapshot = {
  protocolVersion: '1',
  ports: [],
  operators: [],
  features: ['direct-execution'],
};

const readyHealth: HealthReport = {
  status: 'healthy',
  ok: true,
  provider: 'direct-execution',
};

export class DirectExecutionBackend implements ExecutionBackend {
  private closed = false;

  constructor(private readonly hooks: ExecutionBackendHooks) {}

  invoke(request: WorkloadInvocation): Promise<WorkloadResult> {
    if (this.closed)
      return Promise.reject(new Error('Execution backend is closed'));
    return this.hooks.invoke(request);
  }

  openStream(request: WorkloadInvocation): AsyncIterable<WorkloadEvent> {
    if (this.closed)
      return failedStream(new Error('Execution backend is closed'));
    if (this.hooks.openStream) return this.hooks.openStream(request);
    return invokeAsStream(this.hooks.invoke, request);
  }

  capabilities(): Promise<CapabilitySnapshot> {
    return this.hooks.capabilities?.() ?? Promise.resolve(emptyCapabilities);
  }

  health(): Promise<HealthReport> {
    return this.hooks.health?.() ?? Promise.resolve(readyHealth);
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    await this.hooks.close?.();
  }
}

export interface ExecutionTransport extends ExecutionBackendHooks {}

export type WorkerActivationRequest = {
  readonly task: Uint8Array;
  readonly invocation: WorkloadInvocation;
  readonly signal: AbortSignal;
};

export type WorkerActivationResponse = {
  readonly receipt: {
    readonly activationId: string;
    readonly accepted: boolean;
    readonly leaseToken: string;
    readonly fence: bigint;
    readonly error?: JsonObject;
  };
  readonly completion?: {
    readonly activationId: string;
    readonly leaseToken: string;
    readonly fence: bigint;
    readonly result?: Uint8Array;
    readonly error?: JsonObject;
  };
};

export type WorkerActivationEndpoint = {
  activate(request: WorkerActivationRequest): Promise<WorkerActivationResponse>;
  capabilities?(): Promise<CapabilitySnapshot>;
  health?(): Promise<HealthReport>;
  close?(): Promise<void>;
};

export class WorkerActivationExecutionTransport implements ExecutionTransport {
  private closed = false;
  private readonly controller = new AbortController();
  private readonly active = new Set<AbortController>();

  constructor(private readonly endpoint: WorkerActivationEndpoint) {}

  async invoke(request: WorkloadInvocation): Promise<WorkloadResult> {
    if (this.closed)
      return {
        error: errorValue('BACKEND_CLOSED', 'Execution backend is closed'),
      };
    const signal = combinedSignal(
      this.controller.signal,
      request.context.signal,
    );
    if (signal.aborted)
      return {
        error: errorValue('WORKLOAD_CANCELLED', 'Workload was cancelled'),
      };
    if (
      request.context.deadlineAt !== undefined &&
      request.context.deadlineAt <= Date.now()
    )
      return {
        error: errorValue('WORKLOAD_TIMEOUT', 'Workload deadline has expired'),
      };
    const task = encodeTask(request);
    const activationController = new AbortController();
    this.active.add(activationController);
    const activationSignal = combinedSignal(
      signal,
      activationController.signal,
    );
    const deadlineTimer =
      request.context.deadlineAt === undefined
        ? undefined
        : setTimeout(
            () => activationController.abort('deadline'),
            Math.max(1, request.context.deadlineAt - Date.now()),
          );
    try {
      const response = await this.endpoint.activate({
        task,
        invocation: request,
        signal: activationSignal,
      });
      return completionResult(response);
    } catch (error) {
      return {
        error: errorValue(
          activationSignal.aborted
            ? request.context.deadlineAt !== undefined &&
              request.context.deadlineAt <= Date.now()
              ? 'WORKLOAD_TIMEOUT'
              : 'WORKLOAD_CANCELLED'
            : 'WORKER_UNAVAILABLE',
          activationSignal.aborted
            ? request.context.deadlineAt !== undefined &&
              request.context.deadlineAt <= Date.now()
              ? 'Workload execution timed out'
              : 'Workload execution was cancelled'
            : error instanceof Error
              ? error.message
              : String(error),
        ),
      };
    } finally {
      if (deadlineTimer !== undefined) clearTimeout(deadlineTimer);
      this.active.delete(activationController);
    }
  }

  openStream(request: WorkloadInvocation): AsyncIterable<WorkloadEvent> {
    return invokeAsWorkerStream(this, request);
  }

  capabilities(): Promise<CapabilitySnapshot> {
    return this.endpoint.capabilities?.() ?? Promise.resolve(emptyCapabilities);
  }

  health(): Promise<HealthReport> {
    return this.endpoint.health?.() ?? Promise.resolve(readyHealth);
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.controller.abort();
    for (const controller of this.active) controller.abort();
    this.active.clear();
    await this.endpoint.close?.();
  }
}

export class TransportExecutionBackend implements ExecutionBackend {
  private closed = false;

  constructor(private readonly transport: ExecutionTransport) {}

  invoke(request: WorkloadInvocation): Promise<WorkloadResult> {
    if (this.closed)
      return Promise.reject(new Error('Execution backend is closed'));
    return this.transport.invoke(request);
  }

  openStream(request: WorkloadInvocation): AsyncIterable<WorkloadEvent> {
    if (this.closed)
      return failedStream(new Error('Execution backend is closed'));
    if (this.transport.openStream) return this.transport.openStream(request);
    return invokeAsStream(this.transport.invoke, request);
  }

  capabilities(): Promise<CapabilitySnapshot> {
    return (
      this.transport.capabilities?.() ?? Promise.resolve(emptyCapabilities)
    );
  }

  health(): Promise<HealthReport> {
    return this.transport.health?.() ?? Promise.resolve(readyHealth);
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    await this.transport.close?.();
  }
}

async function* invokeAsStream(
  invoke: (request: WorkloadInvocation) => Promise<WorkloadResult>,
  request: WorkloadInvocation,
): AsyncIterable<WorkloadEvent> {
  yield { type: 'started', callId: request.callId };
  try {
    yield { type: 'completed', result: await invoke(request) };
  } catch (error) {
    yield {
      type: 'failed',
      error: {
        code: 'EXECUTION_FAILED',
        message: error instanceof Error ? error.message : String(error),
      },
    };
  }
}

async function* failedStream(error: Error): AsyncIterable<WorkloadEvent> {
  yield {
    type: 'failed',
    error: { code: 'BACKEND_CLOSED', message: error.message },
  };
}

async function* invokeAsWorkerStream(
  transport: WorkerActivationExecutionTransport,
  request: WorkloadInvocation,
): AsyncIterable<WorkloadEvent> {
  yield { type: 'started', callId: request.callId };
  const result = await transport.invoke(request);
  if (result.error !== undefined) {
    yield { type: 'failed', error: result.error };
    return;
  }
  yield { type: 'completed', result };
}

function encodeTask(request: WorkloadInvocation): Uint8Array {
  const task: JsonObject = {
    workloadKind: request.kind,
    callId: request.callId,
    input: request.input,
    ...(request.queue === undefined ? {} : { queue: request.queue }),
    requestId: request.context.requestId ?? request.callId,
    ...(request.context.correlationId === undefined
      ? {}
      : { correlationId: request.context.correlationId }),
    attempt: request.context.invocation.attempt,
    ...(request.context.invocation.idempotencyKey === undefined
      ? { idempotencyKey: request.callId }
      : { idempotencyKey: request.context.invocation.idempotencyKey }),
    ...(request.context.deadlineAt === undefined
      ? {}
      : { deadlineAt: request.context.deadlineAt }),
    ...(Object.keys(request.context.metadata).length === 0
      ? {}
      : { metadata: request.context.metadata }),
    ...(request.workflowId === undefined
      ? {}
      : { workflowId: request.workflowId }),
    ...(request.workflowVersion === undefined
      ? {}
      : { workflowVersion: request.workflowVersion }),
    ...(request.context.execution?.executionId === undefined
      ? {}
      : { executionId: request.context.execution.executionId }),
    ...(request.context.execution?.runId === undefined
      ? {}
      : { runId: request.context.execution.runId }),
    ...(request.operatorKind === undefined
      ? {}
      : { operatorKind: request.operatorKind }),
    ...(request.operatorVersion === undefined
      ? {}
      : { operatorVersion: request.operatorVersion }),
    ...(request.manifestDigest === undefined
      ? {}
      : { manifestDigest: request.manifestDigest }),
    ...(request.requiredCapabilities === undefined
      ? {}
      : { requiredCapabilities: [...request.requiredCapabilities] }),
    ...(request.requiredPorts === undefined
      ? {}
      : { requiredPorts: [...request.requiredPorts] }),
    operatorContext: {
      invocation: request.context.invocation,
      ...(request.context.workflow === undefined
        ? {}
        : { workflow: request.context.workflow }),
      ...(request.context.execution === undefined
        ? {}
        : { execution: request.context.execution }),
      ...(request.context.deadlineAt === undefined
        ? {}
        : { deadlineAt: request.context.deadlineAt }),
      metadata: request.context.metadata,
    },
  };
  return new TextEncoder().encode(JSON.stringify(task));
}

function completionResult(response: WorkerActivationResponse): WorkloadResult {
  if (!response.receipt.accepted)
    return {
      error:
        response.receipt.error ??
        errorValue('WORKER_REJECTED', 'Worker rejected the activation'),
    };
  const completion = response.completion;
  if (!completion)
    return {
      error: errorValue('WORKER_INCOMPLETE', 'Worker returned no completion'),
    };
  if (
    completion.activationId !== response.receipt.activationId ||
    completion.leaseToken !== response.receipt.leaseToken ||
    completion.fence !== response.receipt.fence
  )
    return {
      error: errorValue(
        'WORKER_FENCE_MISMATCH',
        'Worker completion fence is invalid',
      ),
    };
  if (completion.error !== undefined) return { error: completion.error };
  if (completion.result === undefined)
    return {
      error: errorValue('WORKER_EMPTY_RESULT', 'Worker returned no result'),
    };
  try {
    const output = JSON.parse(
      new TextDecoder().decode(completion.result),
    ) as unknown;
    if (!isJsonValue(output))
      return {
        error: errorValue('WORKER_INVALID_RESULT', 'Worker result is not JSON'),
      };
    return { output };
  } catch {
    return {
      error: errorValue(
        'WORKER_INVALID_RESULT',
        'Worker result is invalid JSON',
      ),
    };
  }
}

function errorValue(code: string, message: string): JsonObject {
  return {
    code,
    message,
    retryable: code === 'WORKER_UNAVAILABLE',
    terminal: code !== 'WORKER_UNAVAILABLE',
  };
}

function combinedSignal(...signals: readonly AbortSignal[]): AbortSignal {
  if (signals.some((signal) => signal.aborted)) {
    const controller = new AbortController();
    controller.abort(signals.find((signal) => signal.aborted)?.reason);
    return controller.signal;
  }
  const controller = new AbortController();
  const abort = (event: Event) =>
    controller.abort((event.target as AbortSignal).reason);
  for (const signal of signals)
    signal.addEventListener('abort', abort, { once: true });
  return controller.signal;
}
