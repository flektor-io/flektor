import { digestJson } from '@flektor-io/types';
import type { JsonObject, JsonValue, PortCallContext } from './common.js';
import type { HealthReport } from './capabilities.js';

export type NodeRole = 'control' | 'worker';

export type ExecutionLocation = 'local' | 'remote';

export type NodeOwnership = 'local' | 'remote';

export type FlektorPortName =
  | 'clock'
  | 'idGenerator'
  | 'executionStore'
  | 'stateStore'
  | 'jobQueue'
  | 'jobConsumer'
  | 'jobControl'
  | 'eventPort'
  | 'lockPort'
  | 'executionCommandPort'
  | 'invocationPort'
  | 'workflowCallPort'
  | 'timerPort'
  | 'schedulerAdapter'
  | 'durablePromisePort'
  | 'humanTaskPort'
  | 'runtimeProfilePort'
  | 'placementPort'
  | 'authorizationPort'
  | 'definitionTrustRootPort'
  | 'secretProvider'
  | 'secretStorePort'
  | 'configProvider'
  | 'requestIdentitySigner'
  | 'requestIdentityVerifier'
  | 'blobStorePort'
  | 'artifactStorePort'
  | 'cacheProvider'
  | 'cacheControlPort'
  | 'circuitBreakerStore'
  | 'schemaResolverPort'
  | 'assetResolverPort'
  | 'entityStorePort'
  | 'entityInboxPort'
  | 'entityInvocationPort'
  | 'entityDefinitionRegistryPort'
  | 'entityCommandOutboxPort'
  | 'entityHandlerPort'
  | 'logSink'
  | 'metricsSink'
  | 'runtimeEventSink'
  | 'decisionTracePort'
  | 'queueObservation'
  | 'vQueuePort'
  | 'limitPort'
  | 'snapshotRepositoryPort'
  | 'egressResolver'
  | 'egressAuthorizer';

export type PortBindings = Partial<Readonly<Record<FlektorPortName, unknown>>>;

export type FlektorTransport = {
  invoke(request: PortInvocation): Promise<PortResult>;
  openStream(request: PortInvocation): AsyncIterable<PortStreamEvent>;
  capabilities?(): Promise<CapabilitySnapshot>;
  health?(): Promise<HealthReport>;
  close?(): Promise<void>;
};

export type WorkloadRegistry = {
  register(workload: unknown): void | Promise<void>;
  resolve?(kind: WorkloadKind, name: string, version?: string): unknown;
};

export type LifecycleOptions = {
  readonly mode?: 'durable';
  readonly healthTimeoutMs?: number;
  readonly shutdownTimeoutMs?: number;
};

export type FlektorNodeOptions = {
  readonly role: NodeRole;
  readonly execution: ExecutionLocation;
  readonly ports?: PortBindings;
  readonly transport?: FlektorTransport;
  readonly workloads?: WorkloadRegistry;
  readonly security?: SecurityOptions;
  readonly lifecycle?: LifecycleOptions;
};

export type NodeManifest = {
  readonly role: NodeRole;
  readonly execution: ExecutionLocation;
  readonly ownership?: NodeOwnership;
  readonly protocolVersion: string;
  readonly nodeId?: string;
  readonly capabilities?: readonly string[];
  readonly transport?: string;
  readonly authentication?: 'disabled' | 'optional' | 'required';
};

export type RuntimeManifest = {
  readonly runtimeId: string;
  readonly version: string;
  readonly protocolRange: { readonly min: number; readonly max: number };
  readonly capabilities: readonly string[];
  readonly ports: readonly string[];
};

export type PortManifest = {
  readonly name: string;
  readonly version: string;
  readonly operations: readonly string[];
  readonly ownership: NodeOwnership;
  readonly streaming?: boolean;
  readonly maxPayloadBytes?: number;
  readonly capabilities?: Readonly<Record<string, boolean | number | string>>;
};

export type PortInvoker = {
  invoke(request: PortInvocation): Promise<PortResult>;
  openStream(request: PortInvocation): AsyncIterable<PortStreamEvent>;
};

export type PortInvocation = {
  readonly version: string;
  readonly protocolVersion?: string;
  readonly callId: string;
  readonly port: string;
  readonly operation: string;
  readonly args: readonly JsonValue[];
  readonly context: PortCallContext;
};

export type PortResult =
  | { readonly ok: true; readonly payload: JsonValue }
  | { readonly ok: false; readonly error: JsonValue };

export type PortStreamEvent =
  | { readonly type: 'opened'; readonly streamId: string }
  | {
      readonly type: 'item';
      readonly sequence: number;
      readonly payload: JsonValue;
    }
  | { readonly type: 'completed'; readonly sequence: number }
  | { readonly type: 'error'; readonly error: JsonValue };

export type WorkloadKind = 'workflow' | 'operator';

export type WorkflowManifest = {
  readonly kind: string;
  readonly id: string;
  readonly version: string;
  readonly digest: string;
  readonly requiredCapabilities?: readonly string[];
  readonly requiredPorts?: readonly string[];
};

export type OperatorManifest = {
  readonly kind: string;
  readonly name: string;
  readonly version: string;
  readonly packageId: string;
  readonly packageVersion: string;
  readonly manifestDigest?: string;
  readonly inputSchema: JsonObject;
  readonly outputSchema: JsonObject;
  readonly requiredCapabilities?: readonly string[];
  readonly requiredPorts?: readonly string[];
  readonly compatibleBackends?: readonly string[];
  readonly executionModes?: readonly string[];
  readonly permissions?: readonly string[];
  readonly resourceLimits?: JsonValue;
  readonly trust?: JsonObject | string;
  readonly artifactDigest?: string;
  readonly schemaVersion: string;
};

export type OperatorManifestSource = {
  readonly kind?: string;
  readonly name: string;
  readonly version: string;
  readonly package?: {
    readonly name: string;
    readonly version: string;
  };
  readonly packageId?: string;
  readonly packageVersion?: string;
  readonly manifestDigest?: string;
  readonly inputSchema: JsonObject;
  readonly outputSchema: JsonObject;
  readonly requiredCapabilities?: readonly string[];
  readonly capabilities?: readonly string[];
  readonly requiredPorts?: readonly string[];
  readonly compatibleBackends?: readonly string[];
  readonly executionModes?: readonly string[];
  readonly permissions?: readonly string[];
  readonly resourceLimits?: JsonValue;
  readonly trust?: JsonObject | string;
  readonly artifactDigest?: string;
  readonly schemaVersion?: string;
};

export function normalizeOperatorManifest(
  source: OperatorManifestSource,
): OperatorManifest {
  return {
    kind: source.kind ?? source.name,
    name: source.name,
    version: source.version,
    packageId: source.packageId ?? source.package?.name ?? '',
    packageVersion: source.packageVersion ?? source.package?.version ?? '',
    inputSchema: source.inputSchema,
    outputSchema: source.outputSchema,
    requiredCapabilities: [
      ...(source.requiredCapabilities ?? source.capabilities ?? []),
    ],
    requiredPorts: [...(source.requiredPorts ?? [])],
    compatibleBackends: [...(source.compatibleBackends ?? [])],
    executionModes: [...(source.executionModes ?? [])],
    permissions: [...(source.permissions ?? [])],
    resourceLimits: source.resourceLimits ?? null,
    ...(source.trust === undefined ? {} : { trust: source.trust }),
    ...(source.artifactDigest === undefined
      ? {}
      : { artifactDigest: source.artifactDigest }),
    schemaVersion: source.schemaVersion ?? '1.0.0',
  };
}

export function operatorManifestDigest(manifest: OperatorManifest): string {
  const { manifestDigest: _, ...content } = manifest;
  return digestJson(content as unknown as JsonValue);
}

export type OperatorInvocation = {
  readonly version: string;
  readonly callId: string;
  readonly manifest: Pick<
    OperatorManifest,
    'kind' | 'version' | 'manifestDigest'
  >;
  readonly input: JsonValue;
  readonly context: OperatorContext;
};

export type OperatorResult =
  | { readonly output: JsonValue; readonly metadata?: JsonObject }
  | {
      readonly code: string;
      readonly message: string;
      readonly retryable?: boolean;
    };

export type WorkloadInvocation = {
  readonly version: string;
  readonly callId: string;
  readonly kind: WorkloadKind;
  readonly queue?: string;
  readonly workflowId?: string;
  readonly workflowVersion?: string;
  readonly operatorKind?: string;
  readonly operatorVersion?: string;
  readonly manifestDigest?: string;
  readonly requiredCapabilities?: readonly string[];
  readonly requiredPorts?: readonly string[];
  readonly input: JsonValue;
  readonly context: OperatorContext;
};

export type WorkloadResult = {
  readonly output?: JsonValue;
  readonly metadata?: JsonObject;
  readonly error?: JsonObject;
};

export type WorkloadEvent =
  | { readonly type: 'started'; readonly callId: string }
  | {
      readonly type: 'progress';
      readonly sequence: number;
      readonly payload: JsonValue;
    }
  | { readonly type: 'completed'; readonly result: WorkloadResult }
  | { readonly type: 'failed'; readonly error: JsonObject };

export type OperatorContext = {
  readonly requestId?: string;
  readonly correlationId?: string;
  readonly invocation: {
    readonly callId: string;
    readonly attempt: number;
    readonly idempotencyKey?: string;
  };
  readonly workflow?: {
    readonly id: string;
    readonly version: string;
  };
  readonly execution?: {
    readonly executionId: string;
    readonly runId?: string;
  };
  readonly deadlineAt?: number;
  readonly signal: AbortSignal;
  readonly metadata: JsonObject;
  readonly logger: OperatorLogger;
  readonly secrets: OperatorSecrets;
  readonly state: OperatorState;
  readonly capabilities: OperatorCapabilities;
};

export type OperatorLogger = {
  debug(message: string, fields?: JsonObject): void | Promise<void>;
  info(message: string, fields?: JsonObject): void | Promise<void>;
  warn(message: string, fields?: JsonObject): void | Promise<void>;
  error(message: string, fields?: JsonObject): void | Promise<void>;
};

export type OperatorSecrets = {
  resolve(reference: string): Promise<string | undefined>;
};

export type OperatorState = {
  get<T extends JsonValue = JsonValue>(key: string): Promise<T | undefined>;
  set(key: string, value: JsonValue): Promise<void>;
  delete(key: string): Promise<void>;
};

export type OperatorCapabilities = {
  has(capability: string): boolean;
  invoke(name: string, input: JsonValue): Promise<JsonValue>;
};

export type CapabilitySnapshot = {
  readonly protocolVersion: string;
  readonly ports: readonly PortManifest[];
  readonly operators: readonly OperatorAvailability[];
  readonly features: readonly string[];
  readonly maxPayloadBytes?: number;
};

export type OperatorAvailability = {
  readonly kind: string;
  readonly version: string;
  readonly manifestDigest: string;
  readonly workerId?: string;
  readonly capabilities: readonly string[];
  readonly ready: boolean;
};

export type WorkerManifest = {
  readonly workerId: string;
  readonly buildId: string;
  readonly protocolRange: { readonly min: number; readonly max: number };
  readonly queues: readonly string[];
  readonly capabilities: readonly string[];
  readonly operators: readonly OperatorManifest[];
  readonly workflows: readonly WorkflowManifest[];
};

export type ReadinessReport = {
  readonly ready: boolean;
  readonly phase: 'created' | 'starting' | 'ready' | 'draining' | 'closed';
  readonly reports: Readonly<Record<string, HealthReport>>;
  readonly errors: readonly string[];
};

export interface ExecutionBackend {
  invoke(request: WorkloadInvocation): Promise<WorkloadResult>;
  openStream(request: WorkloadInvocation): AsyncIterable<WorkloadEvent>;
  capabilities(): Promise<CapabilitySnapshot>;
  health(): Promise<HealthReport>;
  close(): Promise<void>;
}

export type SecurityOptions = {
  readonly mode?: 'internal' | 'authenticated';
  readonly nodeId?: string;
  readonly principal?: string;
  readonly permissions?: readonly string[];
  readonly verifier?: (
    token: string,
    context: PortCallContext,
  ) => boolean | Promise<boolean>;
  readonly signer?: (
    context: PortCallContext,
  ) => string | undefined | Promise<string | undefined>;
};

const port = (
  name: FlektorPortName,
  ownership: NodeOwnership,
  operations: readonly string[],
  streaming = false,
): PortManifest => ({
  name,
  version: '1',
  operations,
  ownership,
  ...(streaming ? { streaming: true } : {}),
});

export const FLEKTOR_PORT_CATALOG = [
  port('clock', 'local', ['now']),
  port('idGenerator', 'local', ['next']),
  port('executionStore', 'remote', [
    'load',
    'pendingGate',
    'holdPendingGate',
    'releasePendingGate',
    'start',
    'commit',
    'commitDelta',
    'lastSuccessfulExecution',
    'replayEvents',
    'replayEventsPage',
    'commitBatch',
    'claim',
    'renewClaim',
    'releaseClaim',
    'sweepOutbox',
    'retentionMarks',
    'compactJournal',
    'purgeExecution',
  ]),
  port('stateStore', 'remote', [
    'loadState',
    'fetch',
    'get',
    'diff',
    'getMany',
    'listKeys',
    'apply',
  ]),
  port('jobQueue', 'remote', ['enqueue', 'enqueueAfter', 'control']),
  port('jobConsumer', 'remote', ['receiveBatch']),
  port('jobControl', 'remote', ['ack', 'retry']),
  port('eventPort', 'remote', ['wait', 'registerWait', 'cancelWait']),
  port('lockPort', 'remote', ['acquire', 'renew', 'release']),
  port('executionCommandPort', 'remote', ['start', 'cancel', 'resume']),
  port('invocationPort', 'remote', ['invoke', 'cancel']),
  port('workflowCallPort', 'remote', ['call']),
  port('timerPort', 'remote', ['schedule', 'cancel']),
  port('schedulerAdapter', 'remote', ['schedule', 'cancel', 'poll']),
  port('durablePromisePort', 'remote', ['create', 'resolve', 'reject', 'wait']),
  port('humanTaskPort', 'remote', ['create', 'complete', 'cancel', 'wait']),
  port('runtimeProfilePort', 'remote', ['get', 'list']),
  port('placementPort', 'remote', ['place', 'capabilities']),
  port('authorizationPort', 'remote', ['authorize']),
  port('definitionTrustRootPort', 'remote', ['verify']),
  port('secretProvider', 'remote', ['resolve']),
  port('secretStorePort', 'remote', ['put', 'delete', 'list']),
  port('configProvider', 'remote', ['get', 'snapshot']),
  port('requestIdentitySigner', 'remote', ['sign']),
  port('requestIdentityVerifier', 'remote', ['verify']),
  port('blobStorePort', 'remote', ['put', 'get', 'delete', 'list']),
  port('artifactStorePort', 'remote', ['put', 'get', 'delete', 'list']),
  port('cacheProvider', 'remote', ['get', 'set', 'delete']),
  port('cacheControlPort', 'remote', ['invalidate', 'clear']),
  port('circuitBreakerStore', 'remote', ['get', 'record', 'reset']),
  port('schemaResolverPort', 'remote', ['resolve']),
  port('assetResolverPort', 'remote', ['resolve']),
  port('entityStorePort', 'remote', [
    'load',
    'acquire',
    'renew',
    'release',
    'commit',
    'read',
  ]),
  port('entityInboxPort', 'remote', [
    'enqueue',
    'lookup',
    'claim',
    'next',
    'complete',
    'fail',
    'cancel',
    'stats',
  ]),
  port('entityInvocationPort', 'remote', ['invoke']),
  port('entityDefinitionRegistryPort', 'remote', ['register', 'lookup']),
  port('entityCommandOutboxPort', 'remote', ['leaseOutbox', 'ackOutbox']),
  port('entityHandlerPort', 'remote', ['invoke']),
  port('logSink', 'remote', ['emit']),
  port('metricsSink', 'remote', ['emit']),
  port('runtimeEventSink', 'remote', ['emit']),
  port('decisionTracePort', 'remote', ['append', 'query']),
  port('queueObservation', 'remote', ['observeQueue', 'deepHealth']),
  port('vQueuePort', 'remote', ['enqueue', 'dequeue', 'ack']),
  port('limitPort', 'remote', ['check', 'consume']),
  port('snapshotRepositoryPort', 'remote', ['save', 'load', 'delete']),
  port('egressResolver', 'remote', ['resolve']),
  port('egressAuthorizer', 'remote', ['authorize']),
] as const satisfies readonly PortManifest[];
