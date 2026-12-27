import type { JsonObject, JsonValue } from '@flektor-io/types';
import type {
  ActivationCancel,
  WorkerActivationFrame,
  WorkerActivationReference,
  WorkerCompletion,
  WorkerError,
  WorkerGoodbye,
  WorkerHeartbeat,
  WorkerHello,
  WorkerReceipt,
} from './worker.js';

export function workerFrameFromJson(value: JsonObject): WorkerActivationFrame {
  if ('credentialRenewal' in value) {
    const renewal = objectFromJson(value.credentialRenewal);
    const renewAfterMs = numberFromJson(renewal.renewAfterMs);
    const deadline = renewal.nextNotAfterUnixMs;
    if (
      !Number.isSafeInteger(renewAfterMs) ||
      renewAfterMs < 0 ||
      renewAfterMs > 30_000 ||
      (deadline === undefined && renewAfterMs !== 0)
    ) {
      throw new Error('Worker credential renewal notice is invalid');
    }
    return {
      credentialRenewal: {
        ...(deadline === undefined
          ? {}
          : { nextNotAfterUnixMs: bigintFromJson(deadline) }),
        renewAfterMs,
      },
    };
  }
  if ('hello' in value) return { hello: workerHelloFromJson(value.hello) };
  if ('activation' in value) {
    const activation = objectFromJson(value.activation);
    return {
      activation: {
        activationId: stringFromJson(activation.activationId),
        deliveryAttempt: numberFromJson(activation.deliveryAttempt),
        idempotencyKey: stringFromJson(activation.idempotencyKey),
        leaseToken: stringFromJson(activation.leaseToken),
        task: bytesFromBase64(stringFromJson(activation.task)),
        fence: bigintFromJson(activation.fence),
        leaseExpiresAtMs: bigintFromJson(activation.leaseExpiresAtMs),
      },
    };
  }
  if ('completion' in value)
    return { completion: workerCompletionFromJson(value.completion) };
  if ('receipt' in value)
    return { receipt: workerReceiptFromJson(value.receipt) };
  if ('flowControl' in value) {
    const flowControl = objectFromJson(value.flowControl);
    return {
      flowControl: {
        availableSlots: numberFromJson(flowControl.availableSlots),
      },
    };
  }
  if ('heartbeat' in value)
    return { heartbeat: workerHeartbeatFromJson(value.heartbeat) };
  if ('goodbye' in value)
    return { goodbye: workerGoodbyeFromJson(value.goodbye) };
  if ('cancel' in value) {
    const cancel = objectFromJson(value.cancel);
    return { cancel: activationCancelFromJson(cancel) };
  }
  if ('error' in value) return { error: workerErrorFromJson(value.error) };
  throw new Error('Worker activation frame payload is missing');
}

function workerHelloFromJson(value: JsonValue): WorkerHello {
  const hello = objectFromJson(value);
  const range =
    hello.protocolRange === undefined
      ? undefined
      : objectFromJson(hello.protocolRange);
  return {
    workerId: stringFromJson(hello.workerId),
    buildId: stringFromJson(hello.buildId),
    ...(hello.deployment === undefined
      ? {}
      : { deployment: stringFromJson(hello.deployment) }),
    workerInstanceId: stringFromJson(hello.workerInstanceId),
    sessionId: stringFromJson(hello.sessionId),
    contractDigest: stringFromJson(hello.contractDigest),
    capabilities: stringArrayFromJson(hello.capabilities),
    availableSlots: numberFromJson(hello.availableSlots),
    queues: stringArrayFromJson(hello.queues),
    protocolRange: {
      min: numberFromJson(range?.min ?? hello.protocolMin ?? 1),
      max: numberFromJson(range?.max ?? hello.protocolMax ?? 1),
    },
    operatorManifests: [],
    workflowManifests: [],
    ports: stringArrayFromJson(hello.ports),
    draining: Boolean(hello.draining ?? false),
    reconnectManifest: arrayFromJson(hello.reconnectManifest).map(
      workerActivationReferenceFromJson,
    ),
  };
}

function workerCompletionFromJson(value: JsonValue): WorkerCompletion {
  const completion = objectFromJson(value);
  return {
    activationId: stringFromJson(completion.activationId),
    sessionId: stringFromJson(completion.sessionId),
    leaseToken: stringFromJson(completion.leaseToken),
    fence: bigintFromJson(completion.fence),
    ...(completion.result === undefined
      ? {}
      : { result: bytesFromJson(completion.result) }),
    ...(completion.error === undefined
      ? {}
      : { error: workerErrorFromJson(completion.error) }),
  };
}

function workerReceiptFromJson(value: JsonValue): WorkerReceipt {
  const receipt = objectFromJson(value);
  return {
    activationId: stringFromJson(receipt.activationId),
    sessionId: stringFromJson(receipt.sessionId),
    leaseToken: stringFromJson(receipt.leaseToken),
    fence: bigintFromJson(receipt.fence),
    accepted: Boolean(receipt.accepted ?? false),
    ...(receipt.error === undefined
      ? {}
      : { error: workerErrorFromJson(receipt.error) }),
  };
}

function workerHeartbeatFromJson(value: JsonValue): WorkerHeartbeat {
  const heartbeat = objectFromJson(value);
  return {
    workerId: stringFromJson(heartbeat.workerId),
    workerInstanceId: stringFromJson(heartbeat.workerInstanceId),
    sessionId: stringFromJson(heartbeat.sessionId),
    availableSlots: numberFromJson(heartbeat.availableSlots),
    draining: Boolean(heartbeat.draining ?? false),
    activeLeases: arrayFromJson(heartbeat.activeLeases).map(
      workerActivationReferenceFromJson,
    ),
    ...(heartbeat.activeLeasesDigest === undefined
      ? {}
      : { activeLeasesDigest: stringFromJson(heartbeat.activeLeasesDigest) }),
  };
}

function workerGoodbyeFromJson(value: JsonValue): WorkerGoodbye {
  const goodbye = objectFromJson(value);
  return {
    workerId: stringFromJson(goodbye.workerId),
    workerInstanceId: stringFromJson(goodbye.workerInstanceId),
    sessionId: stringFromJson(goodbye.sessionId),
    ...(goodbye.reason === undefined
      ? {}
      : { reason: stringFromJson(goodbye.reason) }),
  };
}

function workerActivationReferenceFromJson(
  value: JsonValue,
): WorkerActivationReference {
  const reference = objectFromJson(value);
  return {
    activationId: stringFromJson(reference.activationId),
    leaseToken: stringFromJson(reference.leaseToken),
    fence: bigintFromJson(reference.fence),
  };
}

function activationCancelFromJson(value: JsonObject): ActivationCancel {
  return {
    activationId: stringFromJson(value.activationId),
    leaseToken: stringFromJson(value.leaseToken),
    fence: bigintFromJson(value.fence),
    ...(value.reason === undefined
      ? {}
      : { reason: stringFromJson(value.reason) }),
  };
}

function workerErrorFromJson(value: JsonValue): WorkerError {
  const error = objectFromJson(value);
  return {
    code: stringFromJson(error.code),
    ...(error.scope === undefined
      ? {}
      : { scope: stringFromJson(error.scope) }),
    ...(error.category === undefined
      ? {}
      : { category: stringFromJson(error.category) }),
    ...(error.pausable === undefined
      ? {}
      : { pausable: Boolean(error.pausable) }),
    message: stringFromJson(error.message),
    ...(error.phase === undefined
      ? {}
      : { phase: stringFromJson(error.phase) }),
    ...(error.retryable === undefined
      ? {}
      : { retryable: Boolean(error.retryable) }),
    ...(error.terminal === undefined
      ? {}
      : { terminal: Boolean(error.terminal) }),
    ...(error.typedDetailsJson === undefined
      ? {}
      : { typedDetailsJson: stringFromJson(error.typedDetailsJson) }),
    ...(error.errorContractVersion === undefined
      ? {}
      : { errorContractVersion: stringFromJson(error.errorContractVersion) }),
  };
}

function objectFromJson(value: JsonValue): JsonObject {
  if (value === null || typeof value !== 'object' || Array.isArray(value))
    throw new TypeError('Worker activation frame field must be an object');
  return value;
}

function arrayFromJson(value: JsonValue | undefined): JsonValue[] {
  return Array.isArray(value) ? value : [];
}

function stringArrayFromJson(value: JsonValue | undefined): string[] {
  return Array.isArray(value) ? value.map(stringFromJson) : [];
}

function stringFromJson(value: JsonValue | undefined): string {
  return typeof value === 'string' ? value : '';
}

function numberFromJson(value: JsonValue | undefined): number {
  return typeof value === 'number' && Number.isFinite(value) ? value : 0;
}

function bigintFromJson(value: JsonValue | undefined): bigint {
  return BigInt(String(value ?? '0'));
}

function bytesFromJson(value: JsonValue): Uint8Array {
  return value instanceof Uint8Array
    ? value
    : bytesFromBase64(stringFromJson(value));
}

function bytesFromBase64(value: string): Uint8Array {
  const binary = globalThis.atob(value);
  return Uint8Array.from(binary, (character) => character.charCodeAt(0));
}
