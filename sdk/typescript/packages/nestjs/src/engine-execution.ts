import type {
  ActivateWorkloadRequest,
  FlektorEngineClient,
} from '@flektor-io/client';
import type {
  CapabilitySnapshot,
  HealthReport,
  PortManifest,
} from '@flektor-io/contracts';
import type {
  WorkerActivationEndpoint,
  WorkerActivationRequest,
  WorkerActivationResponse,
} from '@flektor-io/runtime/execution-backend';
import type { JsonObject } from '@flektor-io/types';

export class FlektorEngineWorkloadEndpoint implements WorkerActivationEndpoint {
  constructor(private readonly engine: FlektorEngineClient) {}

  async activate(
    request: WorkerActivationRequest,
  ): Promise<WorkerActivationResponse> {
    const task = decodeTask(request.task);
    const deadlineMs = request.invocation.context.deadlineAt;
    const workerId = stringField(task, 'workerId');
    const activationId =
      request.invocation.context.invocation.idempotencyKey ??
      request.invocation.callId;
    const activationRequest: ActivateWorkloadRequest = {
      task: request.task,
      queue:
        stringField(task, 'queue') ?? request.invocation.queue ?? 'default',
      requestId:
        request.invocation.context.requestId ?? request.invocation.callId,
      correlationId: request.invocation.context.correlationId ?? '',
      activationId,
      idempotencyKey: activationId,
      attempt: request.invocation.context.invocation.attempt,
      manifestDigest: request.invocation.manifestDigest ?? '',
      requiredCapabilities: stringArray(task, 'requiredCapabilities'),
      requiredPorts: stringArray(task, 'requiredPorts'),
      ...(workerId === undefined ? {} : { workerId }),
      ...(deadlineMs === undefined ? {} : { deadlineMs }),
    };
    const value = (await this.engine.activateWorkload(activationRequest, {
      signal: request.signal,
      ...(deadlineMs === undefined ? {} : { deadline: new Date(deadlineMs) }),
    })) as JsonObject;
    const receipt = {
      activationId: stringField(value, 'activationId') ?? activationId,
      accepted: value.error === undefined,
      leaseToken: stringField(value, 'leaseToken') ?? '',
      fence: bigintField(value, 'fence'),
      ...(value.error === undefined
        ? {}
        : { error: value.error as JsonObject }),
    };
    return {
      receipt,
      ...(value.error === undefined
        ? {
            completion: {
              activationId: receipt.activationId,
              leaseToken: receipt.leaseToken,
              fence: receipt.fence,
              ...(value.result === undefined
                ? {}
                : { result: bytesField(value.result) }),
            },
          }
        : {}),
    };
  }

  async capabilities(): Promise<CapabilitySnapshot> {
    const value = (await this.engine.capabilities({})) as JsonObject;
    const ports = stringArray(value, 'ports').map(
      (name): PortManifest => ({
        name,
        version: stringField(value, 'version') ?? '1.0.0',
        operations: [],
        ownership: 'remote',
      }),
    );
    const operators = stringArray(value, 'operators').map((kind) => ({
      kind,
      version: stringField(value, 'version') ?? '1.0.0',
      manifestDigest: '',
      capabilities: [],
      ready: true,
    }));
    return {
      protocolVersion: stringField(value, 'protocol') ?? '1',
      ports,
      operators,
      features: stringArray(value, 'features'),
    };
  }

  async health(): Promise<HealthReport> {
    const value = (await this.engine.health({})) as JsonObject;
    const status = stringField(value, 'status');
    return {
      status:
        status === 'healthy' ||
        status === 'stale' ||
        status === 'unavailable' ||
        status === 'unknown'
          ? status
          : 'unknown',
      ok: status === 'healthy',
      provider: 'flektor-engine',
    };
  }
}

function stringField(value: JsonObject, key: string): string | undefined {
  const candidate = value[key];
  return typeof candidate === 'string' ? candidate : undefined;
}

function stringArray(value: JsonObject, key: string): string[] {
  const candidate = value[key];
  return Array.isArray(candidate)
    ? candidate.filter((item): item is string => typeof item === 'string')
    : [];
}

function decodeTask(bytes: Uint8Array): JsonObject {
  const value = JSON.parse(new TextDecoder().decode(bytes)) as unknown;
  if (value === null || typeof value !== 'object' || Array.isArray(value))
    throw new Error('Workload task must be a JSON object');
  return value as JsonObject;
}

function bigintField(value: JsonObject, key: string): bigint {
  const candidate = value[key];
  return BigInt(
    typeof candidate === 'bigint' ||
      typeof candidate === 'number' ||
      typeof candidate === 'string'
      ? candidate
      : 0,
  );
}

function bytesField(value: unknown): Uint8Array {
  if (value instanceof Uint8Array) return value;
  if (typeof value !== 'string') return new Uint8Array();
  const binary = globalThis.atob(value);
  return Uint8Array.from(binary, (character) => character.charCodeAt(0));
}
