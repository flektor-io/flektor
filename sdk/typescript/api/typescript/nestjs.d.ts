import { $ as normalizePortError, Ar as AuthoringDocument, G as RuntimeConfigProvider, J as RuntimeConfigValues, Jn as Scope, K as RuntimeConfigReloadOptions, Q as FlektorPortError, W as RuntimeConfigManager, X as PortWireRequest, Y as PortWireReply, Z as PortWireStreamEvent, a as BlobTransferAck, c as BlobTransferCommand, d as BlobTransferResult, dt as RpcClientError, et as DurationMs, f as BlobTransferSession, ft as RpcTransport, g as NodeConnectTransportOptions, i as BlobTransferAbort, l as BlobTransferComplete, lt as CallOptions, m as ConnectRpcTransport, n as registerPortBridgeServer, nt as PortCallContext, o as BlobTransferChunk, p as BlobTransferStart, q as RuntimeConfigSnapshot, r as BlobTransferStore, rt as TimestampMs, s as BlobTransferChunkRequest, t as PortBridgeServerHandler, tt as MaybePromise, u as BlobTransferEvent, ut as MemoryTransport } from "./index-<chunk>.js";
import { $ as Job, B as ExecutionEventPage, C as ExecutionView, D as NodeClaimRenewal, E as NodeClaim, F as TransitionCommit, I as TransitionDelta, J as ControlReceiptClaimOutcome, N as StartRequest, O as NodeClaimRequest, Q as ControlReceiptRecord, S as ExecutionStore, T as InvocationReceipt, X as ControlReceiptCommit, Y as ControlReceiptClaimRequest, Z as ControlReceiptIdentity, _ as MetricRecord, a as StateEntry, at as QueueControlAction, b as RuntimeEventSink, c as StateKeyPage, ct as HealthReport, et as JobConsumer, f as StateScope, g as LogSink, h as LogRecord, i as StateDiff, it as JobQueue, k as NormalizedTransition, l as StateLookup, m as LogLevel, nt as JobControlContext, o as StateHydration, ot as QueueControlReceipt, p as StateStorePort, q as ControlReceiptClaim, r as StateCommit, rt as JobDelivery, st as QueueControlRequest, t as PortBridge, tt as JobControl, u as StateMutation, ut as RequiredCapability, v as MetricsSink, x as ExecutionRef, y as RuntimeEvent, z as ExecutionEvent } from "./bridge-<chunk>.js";
import { DiscoveryService, ModuleRef } from "@nestjs/core";
import { i as JsonValue, n as JsonObject, r as JsonPrimitive, t as JsonArray } from "./index-<chunk>.js";
import { DynamicModule, InjectionToken, OnApplicationShutdown, OnModuleInit, Type } from "@nestjs/common";
import { D as CodeContext, g as CodeWorkflowManifest } from "./code-<chunk>.js";
import { a as FlektorPluginDataClient, i as FlektorPluginClient, n as FlektorEngineClient, o as FlektorPluginHostClient, r as FlektorExecutionClient, s as FlektorRuntimeControlClient, t as FlektorControlClient } from "./clients-<chunk>.js";
import { d as OperatorContext$1, h as OperatorManifest$1, m as OperatorHandler$1 } from "./types-<chunk>.js";
import { ConnectRouter, HandlerContext } from "@connectrpc/connect";
interface Clock {
  now(): TimestampMs;
}
type NodeRole = 'control' | 'worker';
type ExecutionLocation = 'local' | 'remote';
type NodeOwnership = 'local' | 'remote';
type FlektorPortName = 'clock' | 'idGenerator' | 'executionStore' | 'stateStore' | 'jobQueue' | 'jobConsumer' | 'jobControl' | 'eventPort' | 'lockPort' | 'executionCommandPort' | 'invocationPort' | 'workflowCallPort' | 'timerPort' | 'schedulerAdapter' | 'durablePromisePort' | 'humanTaskPort' | 'runtimeProfilePort' | 'placementPort' | 'authorizationPort' | 'definitionTrustRootPort' | 'secretProvider' | 'secretStorePort' | 'configProvider' | 'requestIdentitySigner' | 'requestIdentityVerifier' | 'blobStorePort' | 'artifactStorePort' | 'cacheProvider' | 'cacheControlPort' | 'circuitBreakerStore' | 'schemaResolverPort' | 'assetResolverPort' | 'entityStorePort' | 'entityInboxPort' | 'entityInvocationPort' | 'entityDefinitionRegistryPort' | 'entityCommandOutboxPort' | 'entityHandlerPort' | 'logSink' | 'metricsSink' | 'runtimeEventSink' | 'decisionTracePort' | 'queueObservation' | 'vQueuePort' | 'limitPort' | 'snapshotRepositoryPort' | 'egressResolver' | 'egressAuthorizer';
type PortBindings = Partial<Readonly<Record<FlektorPortName, unknown>>>;
type FlektorTransport = {
  invoke(request: PortInvocation): Promise<PortResult>;
  openStream(request: PortInvocation): AsyncIterable<PortStreamEvent>;
  capabilities?(): Promise<CapabilitySnapshot>;
  health?(): Promise<HealthReport>;
  close?(): Promise<void>;
};
type WorkloadRegistry = {
  register(workload: unknown): void | Promise<void>;
  resolve?(kind: WorkloadKind, name: string, version?: string): unknown;
};
type LifecycleOptions = {
  readonly mode?: 'durable';
  readonly healthTimeoutMs?: number;
  readonly shutdownTimeoutMs?: number;
};
type FlektorNodeOptions = {
  readonly role: NodeRole;
  readonly execution: ExecutionLocation;
  readonly ports?: PortBindings;
  readonly transport?: FlektorTransport;
  readonly workloads?: WorkloadRegistry;
  readonly security?: SecurityOptions;
  readonly lifecycle?: LifecycleOptions;
};
type NodeManifest = {
  readonly role: NodeRole;
  readonly execution: ExecutionLocation;
  readonly ownership?: NodeOwnership;
  readonly protocolVersion: string;
  readonly nodeId?: string;
  readonly capabilities?: readonly string[];
  readonly transport?: string;
  readonly authentication?: 'disabled' | 'optional' | 'required';
};
type RuntimeManifest = {
  readonly runtimeId: string;
  readonly version: string;
  readonly protocolRange: {
    readonly min: number;
    readonly max: number;
  };
  readonly capabilities: readonly string[];
  readonly ports: readonly string[];
};
type PortManifest = {
  readonly name: string;
  readonly version: string;
  readonly operations: readonly string[];
  readonly ownership: NodeOwnership;
  readonly streaming?: boolean;
  readonly maxPayloadBytes?: number;
  readonly capabilities?: Readonly<Record<string, boolean | number | string>>;
};
type PortInvoker = {
  invoke(request: PortInvocation): Promise<PortResult>;
  openStream(request: PortInvocation): AsyncIterable<PortStreamEvent>;
};
type PortInvocation = {
  readonly version: string;
  readonly protocolVersion?: string;
  readonly callId: string;
  readonly port: string;
  readonly operation: string;
  readonly args: readonly JsonValue[];
  readonly context: PortCallContext;
};
type PortResult = {
  readonly ok: true;
  readonly payload: JsonValue;
} | {
  readonly ok: false;
  readonly error: JsonValue;
};
type PortStreamEvent = {
  readonly type: 'opened';
  readonly streamId: string;
} | {
  readonly type: 'item';
  readonly sequence: number;
  readonly payload: JsonValue;
} | {
  readonly type: 'completed';
  readonly sequence: number;
} | {
  readonly type: 'error';
  readonly error: JsonValue;
};
type WorkloadKind = 'workflow' | 'operator';
type WorkflowManifest = {
  readonly kind: string;
  readonly id: string;
  readonly version: string;
  readonly digest: string;
  readonly requiredCapabilities?: readonly string[];
  readonly requiredPorts?: readonly string[];
};
type OperatorManifest = {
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
type OperatorManifestSource = {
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
export declare function normalizeOperatorManifest(source: OperatorManifestSource): OperatorManifest;
export declare function operatorManifestDigest(manifest: OperatorManifest): string;
type OperatorInvocation = {
  readonly version: string;
  readonly callId: string;
  readonly manifest: Pick<OperatorManifest, 'kind' | 'version' | 'manifestDigest'>;
  readonly input: JsonValue;
  readonly context: OperatorContext;
};
type OperatorResult = {
  readonly output: JsonValue;
  readonly metadata?: JsonObject;
} | {
  readonly code: string;
  readonly message: string;
  readonly retryable?: boolean;
};
type WorkloadInvocation = {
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
type WorkloadResult = {
  readonly output?: JsonValue;
  readonly metadata?: JsonObject;
  readonly error?: JsonObject;
};
type WorkloadEvent = {
  readonly type: 'started';
  readonly callId: string;
} | {
  readonly type: 'progress';
  readonly sequence: number;
  readonly payload: JsonValue;
} | {
  readonly type: 'completed';
  readonly result: WorkloadResult;
} | {
  readonly type: 'failed';
  readonly error: JsonObject;
};
type OperatorContext = {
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
type OperatorLogger = {
  debug(message: string, fields?: JsonObject): void | Promise<void>;
  info(message: string, fields?: JsonObject): void | Promise<void>;
  warn(message: string, fields?: JsonObject): void | Promise<void>;
  error(message: string, fields?: JsonObject): void | Promise<void>;
};
type OperatorSecrets = {
  resolve(reference: string): Promise<string | undefined>;
};
type OperatorState = {
  get<T extends JsonValue = JsonValue>(key: string): Promise<T | undefined>;
  set(key: string, value: JsonValue): Promise<void>;
  delete(key: string): Promise<void>;
};
type OperatorCapabilities = {
  has(capability: string): boolean;
  invoke(name: string, input: JsonValue): Promise<JsonValue>;
};
type CapabilitySnapshot = {
  readonly protocolVersion: string;
  readonly ports: readonly PortManifest[];
  readonly operators: readonly OperatorAvailability[];
  readonly features: readonly string[];
  readonly maxPayloadBytes?: number;
};
type OperatorAvailability = {
  readonly kind: string;
  readonly version: string;
  readonly manifestDigest: string;
  readonly workerId?: string;
  readonly capabilities: readonly string[];
  readonly ready: boolean;
};
type WorkerManifest = {
  readonly workerId: string;
  readonly buildId: string;
  readonly protocolRange: {
    readonly min: number;
    readonly max: number;
  };
  readonly queues: readonly string[];
  readonly capabilities: readonly string[];
  readonly operators: readonly OperatorManifest[];
  readonly workflows: readonly WorkflowManifest[];
};
type ReadinessReport = {
  readonly ready: boolean;
  readonly phase: 'created' | 'starting' | 'ready' | 'draining' | 'closed';
  readonly reports: Readonly<Record<string, HealthReport>>;
  readonly errors: readonly string[];
};
interface ExecutionBackend {
  invoke(request: WorkloadInvocation): Promise<WorkloadResult>;
  openStream(request: WorkloadInvocation): AsyncIterable<WorkloadEvent>;
  capabilities(): Promise<CapabilitySnapshot>;
  health(): Promise<HealthReport>;
  close(): Promise<void>;
}
type SecurityOptions = {
  readonly mode?: 'internal' | 'authenticated';
  readonly nodeId?: string;
  readonly principal?: string;
  readonly permissions?: readonly string[];
  readonly verifier?: (token: string, context: PortCallContext) => boolean | Promise<boolean>;
  readonly signer?: (context: PortCallContext) => string | undefined | Promise<string | undefined>;
};
export declare const FLEKTOR_PORT_CATALOG: readonly [PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest, PortManifest];
type EventWaitRequest = {
  readonly executionId: string;
  readonly invocationId: string;
  readonly nodeId: string;
  readonly eventName: string;
  readonly correlationKey: string;
  readonly timeoutMs: DurationMs;
  readonly payload: JsonObject;
};
interface EventPort {
  wait(context: PortCallContext, resource: string | undefined, name: string, correlationId: string, timeoutMs: DurationMs): MaybePromise<JsonObject>;
  registerWait(context: PortCallContext, resource: string | undefined, request: EventWaitRequest): MaybePromise<string>;
  cancelWait(context: PortCallContext, resource: string | undefined, waitId: string): MaybePromise<void>;
}
type PortReadiness = {
  readonly ready: boolean;
  readonly phase: 'created' | 'connecting' | 'ready' | 'draining' | 'closed';
  readonly reports: Readonly<Record<string, HealthReport>>;
  readonly errors: readonly string[];
};
type LogPolicyInput = LogRecord & {
  readonly category?: string;
  readonly origin?: string;
  readonly environment?: string;
  readonly workflowId?: string;
  readonly eventType?: string;
  readonly attributes?: JsonObject;
};
type LogPolicyContext = {
  readonly environment?: string;
  readonly sample?: (rate: number, record: LogPolicyInput) => boolean;
};
type LogPolicy = {
  readonly minLevel?: LogLevel;
  readonly categories?: readonly string[];
  readonly origins?: readonly string[];
  readonly environments?: readonly string[];
  readonly workflows?: readonly string[];
  readonly eventTypes?: readonly string[];
  readonly attributes?: Readonly<Record<string, JsonValue>>;
  readonly sampleRate?: number;
  readonly redactFields?: readonly string[];
  readonly maxMessageBytes?: number;
  readonly maxPayloadBytes?: number;
  readonly decide?: (record: LogPolicyInput, context: LogPolicyContext) => boolean;
};
type QueueState = 'ready' | 'delayed' | 'claimed';
type QueueMetric<T> = {
  readonly supported: boolean;
  readonly value?: T;
};
type QueueStateObservation = {
  readonly state: QueueState;
  readonly depth: number;
  readonly bytes: QueueMetric<number>;
  readonly oldestAgeSeconds: QueueMetric<number>;
};
type QueueObservationSnapshot = {
  readonly queue: string;
  readonly provider: string;
  readonly observedAt: number;
  readonly freshnessSeconds: number;
  readonly states: readonly QueueStateObservation[];
  readonly health: HealthReport;
  readonly labels: Readonly<Record<string, string>>;
};
interface QueueObservationPort {
  observeQueue(context: PortCallContext, queue: string): MaybePromise<QueueObservationSnapshot>;
  deepHealth(context: PortCallContext, queue: string): MaybePromise<HealthReport>;
}
type SecretReference = {
  readonly name: string;
  readonly version?: string;
};
interface SecretProvider {
  resolve(context: PortCallContext, reference: SecretReference): MaybePromise<string | undefined>;
}
type WorkflowOptions = {
  id: string;
  version?: string;
  queue?: string;
};
interface WorkflowRunner<Input extends JsonValue = JsonValue, Output extends JsonValue = JsonValue> {
  run(context: WorkflowRunContext, input: Input): Output | Promise<Output>;
}
type WorkflowRunHandler<Input extends JsonValue = JsonValue, Output extends JsonValue = JsonValue> = WorkflowRunner<Input, Output>['run'];
type WorkflowDefinition<Input extends JsonValue = JsonValue, Output extends JsonValue = JsonValue> = {
  id: string;
  version: string;
  type: 'graph' | 'code';
  definition?: () => AuthoringDocument | JsonObject;
  run?: WorkflowRunHandler<Input, Output>;
  manifest?: CodeWorkflowManifest;
  target: Type<unknown>;
};
type WorkflowRunContext = {
  workflowId: string;
  workflowVersion: string;
  signal: AbortSignal;
  durable?: CodeContext;
};
type ActivityDefinition = {
  kind: string;
  target: Type<unknown>;
  method: string;
  execute?: (input: Record<string, JsonValue>, context: {
    readonly workflowId: string;
    readonly nodeId: string;
    readonly now: () => number;
    readonly state: {
      get(key: string): JsonValue | undefined;
      set(key: string, value: JsonValue): void;
      delete(key: string): boolean;
    };
    readonly event: JsonValue;
  }) => JsonValue | Promise<JsonValue>;
};
type HandlerDefinition = {
  target: Type<unknown>;
  method: string;
  name?: string;
};
type FlektorMetadata = {
  workflows: WorkflowDefinition[];
  activities: ActivityDefinition[];
  operators: Array<OperatorHandler$1 & {
    target: Type<unknown>;
  }>;
  signals: HandlerDefinition[];
  queries: HandlerDefinition[];
  updates: HandlerDefinition[];
};
export declare class FlektorOperatorContextFactory {
  private remoteBridge;
  private remoteTransport;
  private readonly options;
  private readonly portManager;
  constructor(options: FlektorModuleOptions, portManager: FlektorPortManager | undefined);
  create(task: JsonObject, signal: AbortSignal): OperatorContext$1;
  private logger;
  private invoke;
  private bridge;
  private capabilities;
}
export declare class FlektorRegistry {
  private readonly codeActivationExecutor;
  private readonly workflows;
  private readonly activities;
  private readonly operators;
  private readonly signals;
  private readonly queries;
  private readonly updates;
  private readonly workflowDigests;
  private readonly operatorContextFactory;
  constructor(operatorContextFactory?: FlektorOperatorContextFactory);
  register(metadata: FlektorMetadata): this;
  sync(client: FlektorControlClient, options: {
    scope: Scope;
    workerId?: string;
  }): Promise<void>;
  snapshot(): {
    workflows: WorkflowDefinition[];
    activities: ActivityDefinition[];
    operators: OperatorHandler$1[];
    signals: HandlerDefinition[];
    queries: HandlerDefinition[];
    updates: HandlerDefinition[];
  };
  executeWorkerTask(task: JsonObject, signal: AbortSignal, durable?: CodeContext): Promise<JsonValue | Uint8Array>;
  workflowManifest(workflow: WorkflowDefinition): JsonObject;
  private executeCodeActivation;
  private executeOperatorTask;
  private addUnique;
  private static isJsonValue;
  private addHandler;
}
type FlektorWorkerOptions = {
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
  createCodeContext?: (task: JsonObject, signal: AbortSignal) => CodeContext | Promise<CodeContext>;
};
export declare class FlektorWorker {
  private readonly engine;
  private readonly registry;
  private readonly options;
  private controller;
  private queue;
  private task;
  private activeCount;
  private draining;
  private readonly workerInstanceId;
  private sessionId;
  private readonly active;
  private readonly activeControllers;
  private readonly activeLeases;
  private readonly pendingCompletions;
  constructor(engine: FlektorEngineClient, registry: FlektorRegistry, options?: FlektorWorkerOptions);
  start(): void;
  quiesce(): void;
  drain(deadlineMs?: number): Promise<boolean>;
  stop(): Promise<void>;
  isRunning(): boolean;
  inFlight(): number;
  wait(): Promise<void>;
  private run;
  private hello;
  private validateWorkloads;
  private complete;
}
type PortBinding<T> = {
  readonly useClass: Type<T>;
} | {
  readonly useExisting: InjectionToken<T>;
} | {
  readonly useFactory: (...args: never[]) => T | Promise<T>;
  readonly inject?: InjectionToken[];
};
type FlektorObservabilityOptions = {
  readonly logSink?: PortBinding<LogSink>;
  readonly metricsSink?: PortBinding<MetricsSink>;
  readonly runtimeEventSink?: PortBinding<RuntimeEventSink>;
  readonly logs?: {
    readonly policy?: LogPolicy | PortBinding<LogPolicy>;
    readonly sinks?: readonly (PortBinding<LogSink> & {
      readonly policy?: LogPolicy;
    })[];
  };
};
type FlektorLifecycleOptions = {
  readonly mode?: 'durable';
  readonly healthTimeoutMs?: number;
  readonly shutdownTimeoutMs?: number;
  readonly requiredCapabilities?: readonly RequiredCapability[];
};
type FlektorModuleOptions = {
  readonly role?: NodeRole;
  readonly execution?: 'remote';
  readonly ownership?: NodeOwnership;
  readonly portBridgeUrl?: string;
  readonly portBridgeTimeoutMs?: number;
  readonly authorizationToken?: string;
  readonly controlBaseUrl?: string;
  readonly controlTransport?: RpcTransport;
  readonly workloads?: WorkloadRegistry;
  readonly security?: SecurityOptions;
  readonly imports?: DynamicModule['imports'];
  readonly transport?: RpcTransport;
  readonly autoSync?: boolean;
  readonly scope?: Scope;
  readonly workerId?: string;
  readonly worker?: FlektorWorkerOptions;
  readonly runtimeConfig?: RuntimeConfigValues | RuntimeConfigSnapshot | RuntimeConfigProvider;
  readonly runtimeConfigReload?: RuntimeConfigReloadOptions;
  readonly executionStore?: PortBinding<ExecutionStore>;
  readonly stateStore?: PortBinding<StateStorePort>;
  readonly jobQueue?: PortBinding<JobQueue>;
  readonly jobConsumer?: PortBinding<JobConsumer>;
  readonly jobControl?: PortBinding<JobControl>;
  readonly eventPort?: PortBinding<EventPort>;
  readonly logSink?: PortBinding<LogSink>;
  readonly metricsSink?: PortBinding<MetricsSink>;
  readonly runtimeEventSink?: PortBinding<RuntimeEventSink>;
  readonly queueObservation?: PortBinding<QueueObservationPort>;
  readonly secretProvider?: PortBinding<SecretProvider>;
  readonly clock?: PortBinding<Clock>;
  readonly observability?: FlektorObservabilityOptions;
  readonly lifecycle?: FlektorLifecycleOptions;
  readonly ports?: Partial<Readonly<Record<FlektorPortName, PortBinding<unknown> | object>>>;
};
type FlektorRemoteModuleOptions = Omit<FlektorModuleOptions, 'transport'> & {
  readonly baseUrl?: string;
  readonly timeoutMs?: number;
  readonly httpVersion?: '1.1' | '2';
  readonly controlHttpVersion?: '1.1' | '2';
  readonly transport?: RpcTransport;
  readonly queue?: string;
  readonly authorizationToken?: string;
};
type FlektorModuleValueOptions = Omit<FlektorModuleOptions, 'executionStore' | 'stateStore' | 'jobQueue' | 'jobConsumer' | 'jobControl' | 'eventPort' | 'logSink' | 'metricsSink' | 'runtimeEventSink' | 'queueObservation' | 'secretProvider' | 'clock' | 'observability' | 'ports'> & {
  readonly role?: NodeRole;
  readonly execution?: 'remote';
  readonly ownership?: NodeOwnership;
  readonly executionStore?: ExecutionStore | PortBinding<ExecutionStore>;
  readonly stateStore?: StateStorePort | PortBinding<StateStorePort>;
  readonly jobQueue?: JobQueue | PortBinding<JobQueue>;
  readonly jobConsumer?: JobConsumer | PortBinding<JobConsumer>;
  readonly jobControl?: JobControl | PortBinding<JobControl>;
  readonly eventPort?: EventPort | PortBinding<EventPort>;
  readonly logSink?: LogSink | PortBinding<LogSink>;
  readonly metricsSink?: MetricsSink | PortBinding<MetricsSink>;
  readonly runtimeEventSink?: RuntimeEventSink | PortBinding<RuntimeEventSink>;
  readonly queueObservation?: QueueObservationPort | PortBinding<QueueObservationPort>;
  readonly secretProvider?: SecretProvider | PortBinding<SecretProvider>;
  readonly clock?: Clock | PortBinding<Clock>;
  readonly observability?: {
    readonly logSink?: LogSink | PortBinding<LogSink>;
    readonly metricsSink?: MetricsSink | PortBinding<MetricsSink>;
    readonly runtimeEventSink?: RuntimeEventSink | PortBinding<RuntimeEventSink>;
    readonly logs?: {
      readonly policy?: LogPolicy | PortBinding<LogPolicy>;
      readonly sinks?: readonly (PortBinding<LogSink> & {
        readonly policy?: LogPolicy;
      })[];
    };
  };
  readonly ports?: Partial<Readonly<Record<FlektorPortName, unknown | PortBinding<unknown>>>>;
};
type FlektorRemoteModuleValueOptions = Omit<FlektorModuleValueOptions, 'transport'> & {
  readonly baseUrl?: string;
  readonly timeoutMs?: number;
  readonly httpVersion?: '1.1' | '2';
  readonly controlHttpVersion?: '1.1' | '2';
  readonly transport?: RpcTransport;
  readonly queue?: string;
  readonly authorizationToken?: string;
};
type FlektorModuleAsyncOptions = {
  readonly imports?: DynamicModule['imports'];
  readonly inject?: InjectionToken[];
  readonly useFactory: (...args: never[]) => FlektorModuleValueOptions | Promise<FlektorModuleValueOptions>;
};
type FlektorNodeModuleOptions = FlektorModuleOptions & {
  readonly role: NodeRole;
  readonly execution: 'remote';
};
type FlektorNodeModuleValueOptions = FlektorModuleValueOptions & {
  readonly role?: NodeRole;
  readonly execution?: 'remote';
};
type FlektorNodeModuleAsyncOptions = {
  readonly role: NodeRole;
  readonly execution: 'remote';
  readonly imports?: DynamicModule['imports'];
  readonly inject?: InjectionToken[];
  readonly useFactory: (...args: never[]) => FlektorNodeModuleValueOptions | Promise<FlektorNodeModuleValueOptions>;
};
type FlektorRemoteModuleAsyncOptions = {
  readonly imports?: DynamicModule['imports'];
  readonly inject?: InjectionToken[];
  readonly useFactory: (...args: never[]) => FlektorRemoteModuleValueOptions | Promise<FlektorRemoteModuleValueOptions>;
};
type PortMap = {
  readonly executionStore?: ExecutionStore;
  readonly stateStore?: StateStorePort;
  readonly jobQueue?: JobQueue;
  readonly jobConsumer?: JobConsumer;
  readonly jobControl?: JobControl;
  readonly eventPort?: EventPort;
  readonly logSink?: LogSink;
  readonly metricsSink?: MetricsSink;
  readonly runtimeEventSink?: RuntimeEventSink;
  readonly queueObservation?: QueueObservationPort;
  readonly secretProvider?: SecretProvider;
  readonly clock?: Clock;
  readonly [name: string]: unknown;
};
export declare class FlektorPortManager {
  private lifecycle;
  private dispatcher;
  private ports;
  private readonly moduleRef;
  private readonly options;
  constructor(moduleRef: ModuleRef, options: FlektorModuleOptions | undefined);
  onApplicationBootstrap(): Promise<void>;
  start(): Promise<void>;
  stop(): Promise<void>;
  readiness(): PortReadiness;
  capabilities(): readonly string[];
  port<T>(name: keyof PortMap): T | undefined;
  bridge(): PortBridge;
  private resolvePorts;
  private getOptional;
  private isDurableMode;
}
export declare class FlektorPortBridgeHandler implements PortBridgeServerHandler {
  private readonly ports;
  private readonly options;
  readonly blobTransfer: BlobTransferStore;
  constructor(ports: FlektorPortManager, options: FlektorModuleOptions);
  authorize(token: string | undefined, context: PortCallContext): Promise<void>;
  sign(context: PortCallContext): Promise<string | undefined>;
  invoke(request: PortWireRequest): Promise<PortWireReply>;
  openStream(request: PortWireRequest): AsyncIterable<PortWireStreamEvent>;
  readiness(): PortReadiness;
  capabilities(): readonly string[];
  durableCapabilities(): readonly string[];
  health(): {
    ok: boolean;
    status: "created" | "connecting" | "ready" | "draining" | "closed";
    reason: string | undefined;
  };
  beginBlobTransfer(start: BlobTransferStart): BlobTransferSession;
  uploadBlobChunk(chunk: BlobTransferChunk): BlobTransferAck;
  downloadBlobChunk(request: BlobTransferChunkRequest): BlobTransferChunk;
  completeBlobTransfer(request: BlobTransferComplete): BlobTransferResult;
  abortBlobTransfer(request: BlobTransferAbort): void;
  transferBlob(commands: AsyncIterable<BlobTransferCommand>, signal: AbortSignal): AsyncIterable<BlobTransferEvent>;
  private stream;
  private toLocalRequest;
  private toWireReply;
  private toWireStreamEvent;
  private toWireError;
}
type FlektorControlConnectHandler = {
  control(method: string, request: JsonObject, context: HandlerContext): JsonValue | Promise<JsonValue>;
  controlStream?(method: string, request: JsonObject, context: HandlerContext): AsyncIterable<JsonObject>;
  runtime(method: string, request: JsonObject, context: HandlerContext): JsonValue | Promise<JsonValue>;
};
export declare function registerFlektorControlServices(router: ConnectRouter, handler: FlektorControlConnectHandler): void;
export declare function Workflow(options: WorkflowOptions): ClassDecorator;
export declare function Workflow<Input extends JsonValue, Output extends JsonValue>(options: WorkflowOptions): <Target extends Type<WorkflowRunner<Input, Output>>>(target: Target) => void;
export declare function Activity(kind: string): MethodDecorator;
export declare function OperatorHandler(manifest: OperatorManifest$1): ClassDecorator;
export declare function Signal(name?: string): MethodDecorator;
export declare function Query(name?: string): MethodDecorator;
export declare function Update(name?: string): MethodDecorator;
export declare function InjectFlektorControlClient(): ParameterDecorator;
export declare class FlektorDiscoveryService {
  private readonly reflector;
  private readonly discovery;
  constructor(discovery?: DiscoveryService);
  discover(): FlektorMetadata;
  scan(targets: Type<unknown>[], instances?: ReadonlyMap<Type<unknown>, unknown>): FlektorMetadata;
}
type ExecutionBackendHooks = {
  invoke(request: WorkloadInvocation): Promise<WorkloadResult>;
  openStream?(request: WorkloadInvocation): AsyncIterable<WorkloadEvent>;
  capabilities?(): Promise<CapabilitySnapshot>;
  health?(): Promise<HealthReport>;
  close?(): Promise<void>;
};
interface ExecutionTransport extends ExecutionBackendHooks {}
type WorkerActivationRequest = {
  readonly task: Uint8Array;
  readonly invocation: WorkloadInvocation;
  readonly signal: AbortSignal;
};
type WorkerActivationResponse = {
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
type WorkerActivationEndpoint = {
  activate(request: WorkerActivationRequest): Promise<WorkerActivationResponse>;
  capabilities?(): Promise<CapabilitySnapshot>;
  health?(): Promise<HealthReport>;
  close?(): Promise<void>;
};
declare class TransportExecutionBackend implements ExecutionBackend {
  private readonly transport;
  private closed;
  constructor(transport: ExecutionTransport);
  invoke(request: WorkloadInvocation): Promise<WorkloadResult>;
  openStream(request: WorkloadInvocation): AsyncIterable<WorkloadEvent>;
  capabilities(): Promise<CapabilitySnapshot>;
  health(): Promise<HealthReport>;
  close(): Promise<void>;
}
export declare class FlektorRuntimeService implements OnApplicationShutdown {
  private discovered;
  private readonly registry;
  private readonly client;
  private readonly discovery;
  private readonly options;
  private readonly portManager;
  constructor(registry: FlektorRegistry, engine: FlektorEngineClient | undefined, client: FlektorControlClient | undefined, discovery: FlektorDiscoveryService | undefined, options: FlektorModuleOptions, portManager: FlektorPortManager | undefined);
  private readonly worker;
  private readonly remoteExecution;
  sync(): Promise<void>;
  startWorker(): void;
  stopWorker(): Promise<void>;
  quiesceWorker(): void;
  drainWorker(deadlineMs?: number): Promise<boolean>;
  waitWorker(signal?: AbortSignal): Promise<void>;
  isWorkerRunning(): boolean;
  inFlightWorker(): number;
  remoteBackend(): TransportExecutionBackend;
  onApplicationShutdown(): Promise<void>;
  private discover;
}
export declare class FlektorModule {
  static forRoot(options: FlektorModuleOptions): DynamicModule;
  static forRootAsync(options: FlektorModuleAsyncOptions): DynamicModule;
  static forNode(options: FlektorNodeModuleOptions): DynamicModule;
  static forNodeAsync(options: FlektorNodeModuleAsyncOptions): DynamicModule;
  static forRemote(options?: FlektorRemoteModuleOptions): DynamicModule;
  static forRemoteAsync(options: FlektorRemoteModuleAsyncOptions): DynamicModule;
}
export declare class FlektorRuntimeConfigService implements OnModuleInit, OnApplicationShutdown {
  private managerValue;
  private startValue;
  private readonly options;
  constructor(options: FlektorModuleOptions);
  get manager(): RuntimeConfigManager | undefined;
  get snapshot(): RuntimeConfigSnapshot | undefined;
  onModuleInit(): Promise<void>;
  start(): Promise<void>;
  reload(): Promise<boolean>;
  onApplicationShutdown(): Promise<void>;
}
export declare const FLEKTOR_OPTIONS: unique symbol;
export declare const FLEKTOR_RPC_TRANSPORT: unique symbol;
export declare const FLEKTOR_CONTROL_RPC_TRANSPORT: unique symbol;
export declare const FLEKTOR_OPERATOR_CONTEXT_FACTORY: unique symbol;
declare const FLEKTOR_EXECUTION_STORE: unique symbol;
declare const FLEKTOR_STATE_STORE: unique symbol;
declare const FLEKTOR_JOB_QUEUE: unique symbol;
declare const FLEKTOR_JOB_CONSUMER: unique symbol;
declare const FLEKTOR_JOB_CONTROL: unique symbol;
declare const FLEKTOR_EVENT_PORT: unique symbol;
declare const FLEKTOR_LOG_SINK: unique symbol;
declare const FLEKTOR_METRICS_SINK: unique symbol;
declare const FLEKTOR_RUNTIME_EVENT_SINK: unique symbol;
declare const FLEKTOR_QUEUE_OBSERVATION: unique symbol;
declare const FLEKTOR_SECRET_PROVIDER: unique symbol;
declare const FLEKTOR_CLOCK: unique symbol;
export declare const FLEKTOR_PORT_TOKENS: {
  readonly executionStore: typeof FLEKTOR_EXECUTION_STORE;
  readonly stateStore: typeof FLEKTOR_STATE_STORE;
  readonly jobQueue: typeof FLEKTOR_JOB_QUEUE;
  readonly jobConsumer: typeof FLEKTOR_JOB_CONSUMER;
  readonly jobControl: typeof FLEKTOR_JOB_CONTROL;
  readonly eventPort: typeof FLEKTOR_EVENT_PORT;
  readonly logSink: typeof FLEKTOR_LOG_SINK;
  readonly metricsSink: typeof FLEKTOR_METRICS_SINK;
  readonly runtimeEventSink: typeof FLEKTOR_RUNTIME_EVENT_SINK;
  readonly queueObservation: typeof FLEKTOR_QUEUE_OBSERVATION;
  readonly secretProvider: typeof FLEKTOR_SECRET_PROVIDER;
  readonly clock: typeof FLEKTOR_CLOCK;
  readonly idGenerator: symbol;
  readonly lockPort: symbol;
  readonly executionCommandPort: symbol;
  readonly invocationPort: symbol;
  readonly workflowCallPort: symbol;
  readonly timerPort: symbol;
  readonly schedulerAdapter: symbol;
  readonly durablePromisePort: symbol;
  readonly humanTaskPort: symbol;
  readonly runtimeProfilePort: symbol;
  readonly placementPort: symbol;
  readonly authorizationPort: symbol;
  readonly definitionTrustRootPort: symbol;
  readonly secretStorePort: symbol;
  readonly configProvider: symbol;
  readonly requestIdentitySigner: symbol;
  readonly requestIdentityVerifier: symbol;
  readonly blobStorePort: symbol;
  readonly artifactStorePort: symbol;
  readonly cacheProvider: symbol;
  readonly cacheControlPort: symbol;
  readonly circuitBreakerStore: symbol;
  readonly schemaResolverPort: symbol;
  readonly assetResolverPort: symbol;
  readonly entityStorePort: symbol;
  readonly entityInboxPort: symbol;
  readonly entityInvocationPort: symbol;
  readonly entityCommandOutboxPort: symbol;
  readonly entityHandlerPort: symbol;
  readonly decisionTracePort: symbol;
  readonly vQueuePort: symbol;
  readonly limitPort: symbol;
  readonly snapshotRepositoryPort: symbol;
  readonly egressResolver: symbol;
  readonly egressAuthorizer: symbol;
};
export declare class FlektorEngineWorkloadEndpoint implements WorkerActivationEndpoint {
  private readonly engine;
  constructor(engine: FlektorEngineClient);
  activate(request: WorkerActivationRequest): Promise<WorkerActivationResponse>;
  capabilities(): Promise<CapabilitySnapshot>;
  health(): Promise<HealthReport>;
}
export { type ActivityDefinition, type CallOptions, type CapabilitySnapshot, type Clock, ConnectRpcTransport, type ControlReceiptClaim, type ControlReceiptClaimOutcome, type ControlReceiptClaimRequest, type ControlReceiptCommit, type ControlReceiptIdentity, type ControlReceiptRecord, type EventPort, type EventWaitRequest, type ExecutionBackend, type ExecutionEvent, type ExecutionEventPage, type ExecutionLocation, type ExecutionRef, type ExecutionStore, type ExecutionView, FlektorControlClient, FlektorEngineClient, FlektorExecutionClient, type FlektorLifecycleOptions, type FlektorMetadata, type FlektorModuleAsyncOptions, type FlektorModuleOptions, type FlektorModuleValueOptions, type FlektorNodeModuleAsyncOptions, type FlektorNodeModuleOptions, type FlektorNodeModuleValueOptions, type FlektorNodeOptions, type FlektorObservabilityOptions, FlektorPluginClient, FlektorPluginDataClient, FlektorPluginHostClient, FlektorPortError, type FlektorPortName, type FlektorRemoteModuleAsyncOptions, type FlektorRemoteModuleOptions, type FlektorRemoteModuleValueOptions, FlektorRuntimeControlClient, type FlektorTransport, type FlektorWorkerOptions, type HandlerDefinition, type InvocationReceipt, type Job, type JobConsumer, type JobControl, type JobControlContext, type JobDelivery, type JobQueue, type JsonArray, type JsonObject, type JsonPrimitive, type JsonValue, type LifecycleOptions, type LogRecord, type LogSink, MemoryTransport, type MetricRecord, type MetricsSink, type NodeClaim, type NodeClaimRenewal, type NodeClaimRequest, type NodeConnectTransportOptions, type NodeManifest, type NodeOwnership, type NodeRole, type NormalizedTransition, type OperatorAvailability, type OperatorContext, type OperatorInvocation, type OperatorManifest, type OperatorManifestSource, type OperatorResult, type PortBinding, type PortBindings, type PortCallContext, type PortInvocation, type PortInvoker, type PortManifest, type PortResult, type PortStreamEvent, type QueueControlAction, type QueueControlReceipt, type QueueControlRequest, type QueueObservationPort, type QueueObservationSnapshot, type ReadinessReport, RpcClientError, type RpcTransport, type RuntimeEvent, type RuntimeEventSink, type RuntimeManifest, type SecretProvider, type SecretReference, type SecurityOptions, type StartRequest, type StateCommit, type StateDiff, type StateEntry, type StateHydration, type StateKeyPage, type StateLookup, type StateMutation, type StateScope, type StateStorePort, type TransitionCommit, type TransitionDelta, type WorkerManifest, type WorkflowDefinition, type WorkflowManifest, type WorkflowOptions, type WorkflowRunContext, type WorkflowRunHandler, type WorkflowRunner, type WorkloadEvent, type WorkloadInvocation, type WorkloadKind, type WorkloadRegistry, type WorkloadResult, normalizePortError, registerPortBridgeServer as registerFlektorPortBridge };