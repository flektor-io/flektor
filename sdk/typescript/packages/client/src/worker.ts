import type { MessageInitShape } from '@bufbuild/protobuf';
import type { JsonObject } from '@flektor-io/types';
import type { WorkerActivationFrameSchema } from '../.generated/proto/contracts/1.0.0/proto/flektor_engine_v1_pb.js';
import { workerFrameFromJson } from './worker-json.js';

export { workerFrameFromJson } from './worker-json.js';

export type WorkerHello = {
  workerId: string;
  buildId: string;
  deployment?: string;
  workerInstanceId: string;
  sessionId: string;
  contractDigest: string;
  capabilities: string[];
  availableSlots: number;
  queues: string[];
  protocolRange?: { min: number; max: number };
  operatorManifests?: JsonObject[];
  workflowManifests?: JsonObject[];
  ports?: string[];
  draining?: boolean;
  reconnectManifest: WorkerActivationReference[];
};

export type WorkerActivationReference = {
  activationId: string;
  leaseToken: string;
  fence: bigint;
};

export type WorkerActivation = {
  leaseToken: string;
  task: Uint8Array;
  fence: bigint;
  activationId: string;
  deliveryAttempt: number;
  idempotencyKey: string;
  leaseExpiresAtMs: bigint;
};

export type WorkerError = {
  code: string;
  scope?: string;
  category?: string;
  pausable?: boolean;
  phase?: string;
  message: string;
  retryable?: boolean;
  terminal?: boolean;
  typedDetailsJson?: string;
  errorContractVersion?: string;
};

export type WorkerCompletion = {
  activationId: string;
  sessionId: string;
  leaseToken: string;
  fence: bigint;
  result?: Uint8Array;
  error?: WorkerError;
};

export type WorkerReceipt = {
  activationId: string;
  sessionId: string;
  leaseToken: string;
  fence: bigint;
  accepted: boolean;
  error?: WorkerError;
};

export type WorkerFlowControl = {
  availableSlots: number;
};

export type WorkerHeartbeat = {
  workerId: string;
  workerInstanceId: string;
  sessionId: string;
  availableSlots: number;
  draining?: boolean;
  activeLeases: WorkerActivationReference[];
  activeLeasesDigest?: string;
};

export type WorkerGoodbye = {
  workerId: string;
  workerInstanceId: string;
  sessionId: string;
  reason?: string;
};

export type ActivationCancel = {
  activationId: string;
  leaseToken: string;
  fence: bigint;
  reason?: string;
};

export type WorkerActivationFrame =
  | { hello: WorkerHello }
  | { activation: WorkerActivation }
  | { completion: WorkerCompletion }
  | { receipt: WorkerReceipt }
  | { flowControl: WorkerFlowControl }
  | { heartbeat: WorkerHeartbeat }
  | { goodbye: WorkerGoodbye }
  | { cancel: ActivationCancel }
  | { credentialRenewal: { nextNotAfterUnixMs?: bigint; renewAfterMs: number } }
  | { error: WorkerError };

export function workerFrameWire(
  frame: WorkerActivationFrame,
): MessageInitShape<typeof WorkerActivationFrameSchema> {
  if ('hello' in frame)
    return {
      payload: {
        case: 'hello',
        value: {
          workerId: frame.hello.workerId,
          buildId: frame.hello.buildId,
          ...(frame.hello.deployment === undefined
            ? {}
            : { deployment: frame.hello.deployment }),
          workerInstanceId: frame.hello.workerInstanceId,
          sessionId: frame.hello.sessionId,
          contractDigest: frame.hello.contractDigest,
          capabilities: frame.hello.capabilities,
          availableSlots: frame.hello.availableSlots,
          queues: frame.hello.queues,
          protocolMin: frame.hello.protocolRange?.min ?? 1,
          protocolMax: frame.hello.protocolRange?.max ?? 1,
          operatorManifestsJson: encodeJson(
            frame.hello.operatorManifests ?? [],
          ),
          workflowManifestsJson: encodeJson(
            frame.hello.workflowManifests ?? [],
          ),
          draining: frame.hello.draining ?? false,
          ports: frame.hello.ports ?? [],
          reconnectManifest: frame.hello.reconnectManifest,
        },
      },
    };
  if ('activation' in frame)
    return {
      payload: { case: 'activation', value: frame.activation },
    };
  if ('completion' in frame)
    return {
      payload: { case: 'completion', value: frame.completion },
    };
  if ('receipt' in frame)
    return {
      payload: { case: 'receipt', value: frame.receipt },
    };
  if ('flowControl' in frame)
    return {
      payload: { case: 'flowControl', value: frame.flowControl },
    };
  if ('heartbeat' in frame)
    return {
      payload: { case: 'heartbeat', value: frame.heartbeat },
    };
  if ('goodbye' in frame)
    return {
      payload: { case: 'goodbye', value: frame.goodbye },
    };
  if ('cancel' in frame)
    return {
      payload: { case: 'cancel', value: frame.cancel },
    };
  if ('credentialRenewal' in frame)
    return {
      payload: {
        case: 'credentialRenewal',
        value: {
          ...frame.credentialRenewal,
          renewAfterMs: BigInt(frame.credentialRenewal.renewAfterMs),
        },
      },
    };
  return {
    payload: { case: 'error', value: frame.error },
  };
}

export async function* workerFrameInput(
  frames: AsyncIterable<WorkerActivationFrame>,
): AsyncIterable<MessageInitShape<typeof WorkerActivationFrameSchema>> {
  for await (const frame of frames) yield workerFrameWire(frame);
}

export async function* workerFrameOutput(
  frames: AsyncIterable<JsonObject>,
): AsyncIterable<WorkerActivationFrame> {
  for await (const frame of frames) yield workerFrameFromJson(frame);
}

function encodeJson(value: unknown): Uint8Array {
  return new TextEncoder().encode(JSON.stringify(value));
}
