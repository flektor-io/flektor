import {
  isManagedNativeProfile,
  type ManagedNativeProfile,
  PROFILE_CAPABILITIES,
} from './native-host-package.js';
import type { ApplicationExpressionFunctionRegistry } from './expression-functions.js';
import {
  EMPTY_FEATURE_DECISION_SNAPSHOT,
  HostAdminClient,
  type NegotiatedSession,
  negotiateSession,
} from '@flektor-io/client';
import { ResponseLimits } from '@flektor-io/client';
import type {
  AuthProvider,
  BackfillScheduleRequest,
  ChangeScheduleStateRequest,
  CallOptions,
  CommandReceipt,
  ControlInfoResponse,
  EffectiveConfig,
  HostStatus,
  ControlExecutionRef,
  CreateScheduleRequest,
  ExecutionDetail,
  ExportReplayResponse,
  FeatureDecisionSnapshot,
  FlektorControlClient,
  FlektorEngineClient,
  GetScheduleRequest,
  HoldPendingGateRequest,
  ApplyMigrationRequest,
  GetMigrationReceiptRequest,
  ListExecutionsRequest,
  ListExecutionsResponse,
  ListSchedulesRequest,
  ListSchedulesResponse,
  MigrationPlan,
  MigrationReceipt,
  PlanMigrationRequest,
  ScheduleOccurrencesReceipt,
  ScheduleRecord,
  ScheduleWriteReceipt,
  QueryExecutionsRequest,
  QueryExecutionsResponse,
  CountExecutionsRequest,
  CountExecutionsResponse,
  PreviewBatchRequest,
  PreviewBatchResponse,
  ApplyBatchRequest,
  GetBatchRequest,
  GetBatchResponse,
  BatchControlRequest,
  BatchCommandReceipt,
  ListTimelineRequest,
  ListTimelineResponse,
  SetCaptureRequest,
  SetCaptureResponse,
  ExplainReadinessRequest,
  PendingExecutionStatus,
  PendingGateReceipt as ClientPendingGateReceipt,
  PreviewResetRequest,
  PreviewResetResponse,
  PreviewRestartRequest,
  PreviewRestartResponse,
  PublishEventRequest,
  PublishEventResponse,
  RegisterSourceBindingResponse,
  SourceBinding,
  RestartAsNewRequest,
  RestartReceipt,
  ResetToPointRequest,
  ReleasePendingGateRequest,
  RetryPolicyOptions,
  Scope,
  StartNodeTestRequest,
  StartNodeTestResponse,
  TakeExecutionResultResponse,
  SubmitControlRequest,
  TriggerScheduleRequest,
  UpdateScheduleRequest,
  TimelineEntry,
  HumanTaskView,
} from '@flektor-io/client';
import {
  normalizeExecutionStatus,
  type ExecutionStatus,
} from './execution-status.generated.js';
import {
  validateHostOperators,
  type DefinedHostOperator,
  type HostOperatorDescriptor,
  type HostOperatorMetric,
  type HostOperatorSecretResolver,
} from './host-operators.js';

export type { ExecutionStatus } from './execution-status.generated.js';
import type {
  AuthoringDocument,
  WorkflowExtensionDefinition,
  FlektorErrorCode,
  Report,
} from '@flektor-io/core';
import type { CodeWorkflowDefinition } from '@flektor-io/code';
import { randomUUID } from 'node:crypto';
import type {
  AdapterComposition,
  LocalAdapterOptions,
} from '@flektor-io/runtime/adapter-composition';
import { AdapterComposer } from '@flektor-io/runtime/adapter-composition';
import type { AdapterBundle, RemoteAdapter } from './adapter-bundle.js';
import { adapterCapabilities, flattenAdapterBundle } from './adapter-bundle.js';
import { ArchiveOperations } from './archive.js';
import { ArtifactOperations } from './artifacts.js';
import { CodeLogDelivery } from './code-log-delivery.js';
import {
  createManagedHostToken,
  createManagedPortBridgeToken,
} from './host-credentials.js';
export type {
  AdapterBundle,
  AdapterSource,
  FlektorAdapters,
  ObservabilityAdapters,
  PersistenceAdapters,
  QueueAdapters,
  RemoteAdapter,
} from './adapter-bundle.js';
import {
  LOOPBACK_DEFAULT_STARTUP_TIMEOUT_MS,
  LOOPBACK_DEFAULT_STOP_DEADLINE_MS,
  LOOPBACK_MAX_STARTUP_TIMEOUT_MS,
  LOOPBACK_MAX_STOP_DEADLINE_MS,
  type LogSink,
} from '@flektor-io/contracts';
import { FlektorError, preflightDocument, WorkflowRef } from '@flektor-io/core';
import {
  type HostAdapterSections,
  requireAdapterCapabilities,
  selectedAdapterSections,
  usesAdapterSections,
} from './adapter-sections.js';
import type { JsonObject, JsonValue } from '@flektor-io/types';
import type { Workflow } from './authoring.js';
import {
  HOST_OPTIONS_RANGE_CONSTRAINTS,
  type HostProfileSelection,
} from './host-options-types.generated.js';
import type {
  HostCapacityOptions,
  HostAdminOptions,
  HostDurabilityOptions,
  HostCacheOptions,
  HostCasRetryOptions,
  HostListenerOptions,
  HostLimitsOptions,
  HostObservabilityOptions,
  HostRetentionOptions,
  HostRuntimeOptions,
  HostSecurityOptions,
  HostServerOptions,
  HostSessionOptions,
  HostWorkerOptions,
  HostQueueOptions,
} from './host-options-types.generated.js';
export type { HostCapacityOptions } from './host-options-types.generated.js';
export type { HostDurabilityOptions } from './host-options-types.generated.js';
export type {
  AdminRole,
  HostAdminOptions,
} from './host-options-types.generated.js';
import type {
  LoopbackHost,
  LoopbackHostOptions,
  ManagedPortBridge,
} from './host.js';
import { ResultWaitRegistry } from './result-wait-registry.js';
import type { CodeActivationWorkerManager } from './code-activation-worker.js';
import { MessageOperations } from './messages.js';
import { MessageCodec } from './message-codec.js';
import type {
  MessageOptions,
  QueryOptions,
  QueryResult,
  SignalReceipt,
  UpdateReceipt,
  UpdateResult,
} from './messages.js';
import type {
  PromiseError,
  PromiseReceipt,
  PromiseRef,
  PromiseView,
} from './promise-messages.js';
export type {
  MessageOptions,
  QueryConsistency,
  QueryOptions,
  QueryResult,
  SignalReceipt,
  UpdateReceipt,
  UpdateResult,
  UpdateState,
} from './messages.js';
export type {
  PromiseError,
  PromiseOptions,
  PromiseReceipt,
  PromiseRef,
  PromiseStatus,
  PromiseView,
} from './promise-messages.js';

/**
 * Deadline for cancelled result waits and the local Host to stop. Absent values use the
 * thirty-second default; values outside 1 ms to the `limits.json` stop ceiling are rejected.
 */
function resolveCloseTimeout(closeTimeoutMs: number | undefined): number {
  if (closeTimeoutMs === undefined) return LOOPBACK_DEFAULT_STOP_DEADLINE_MS;
  if (
    !Number.isInteger(closeTimeoutMs) ||
    closeTimeoutMs < 1 ||
    closeTimeoutMs > LOOPBACK_MAX_STOP_DEADLINE_MS
  )
    throw new FlektorError(
      'HOST_CLOSE_TIMEOUT_INVALID',
      `close timeout must be between 1 ms and ${LOOPBACK_MAX_STOP_DEADLINE_MS} ms`,
      undefined,
    );
  return closeTimeoutMs;
}

const LOCAL_RUNTIME_ADAPTER_PORTS = new Set([
  'executionStore',
  'stateStore',
  'jobQueue',
  'jobConsumer',
]);

export type Int64Input = bigint | string | number;

/** Selects the runtime profile applied when an execution is admitted. */
export type RuntimeProfileSelector = {
  readonly profileId: string;
  /** Omit to select the latest profile version at admission. */
  readonly version?: number;
  readonly namespace?: string;
};

export type WorkflowDocumentDefinition = {
  readonly id?: string;
  readonly version?: string;
  readonly document: AuthoringDocument | Workflow;
};

export type WorkflowDefinition =
  | AuthoringDocument
  | Workflow
  | WorkflowDocumentDefinition
  | WorkflowExtensionDefinition;

export type WorkflowDefinitionLoadClassification =
  'retryable' | 'terminal' | 'pausable';

export type LoadedWorkflowDefinition = {
  readonly definition: AuthoringDocument | Workflow;
  readonly expectedDigest: string;
};

export type WorkflowDefinitionLoader = (
  workflowId: string,
  version: string,
  scope: Scope,
  signal: AbortSignal,
) => Promise<LoadedWorkflowDefinition>;

export class WorkflowDefinitionLoadError extends Error {
  readonly classification: WorkflowDefinitionLoadClassification;

  constructor(classification: WorkflowDefinitionLoadClassification) {
    super('workflow definition loader failed');
    this.name = 'WorkflowDefinitionLoadError';
    this.classification = classification;
  }
}

export type OperatorDefinition = {
  readonly id: string;
  readonly version?: string;
  readonly manifest?: JsonObject;
};

export type FlektorConnection = {
  readonly endpoint: string;
  readonly engineEndpoint?: string;
  readonly token?: string | (() => string | Promise<string>);
  readonly useBinaryFormat?: boolean;
  readonly timeoutMs?: number;
  /**
   * Milliseconds `close()` waits for cancelled result waits to finish. Defaults to 30000 and
   * must not exceed 300000.
   */
  readonly closeTimeoutMs?: number;
  readonly scope: Scope;
  readonly retry?: RetryPolicyOptions;
  readonly authProvider?: AuthProvider;
};

export type ComponentBootstrapOptions = {
  readonly project?: string;
  readonly componentCache?: string;
  readonly offline?: boolean;
  readonly profile?: ManagedNativeProfile;
};

export type FlektorOperatorDefinition = OperatorDefinition & {
  readonly endpoint?: string;
  readonly remote?: RemoteAdapter;
};

export type BundledConnectorName =
  'http' | 'cache' | 'data-validation' | 'decision-table';

/** A connector that ships with the SDK, by name or with its connection settings. */
export type BundledConnector =
  | BundledConnectorName
  | {
      readonly name: BundledConnectorName;
      readonly settings?: JsonObject;
    };

export type HostOptions = HostAdapterSections & {
  readonly hostProfile?: HostProfileSelection;
  readonly durability?: HostDurabilityOptions;
  readonly token?: string;
  readonly egressOrigins?: readonly string[];
  readonly allowPrivateNetworks?: boolean;
  readonly adapters?: AdapterBundle;
  readonly operators?: Readonly<Record<string, FlektorOperatorDefinition>>;
  readonly hostOperators?: readonly DefinedHostOperator[];
  readonly hostSecretResolver?: HostOperatorSecretResolver;
  /**
   * Connectors that ship with the SDK, selected by name: `connectors: ['http']`.
   *
   * The Host completes their versions and digests. Selecting one uses the `service` profile and
   * grants the permissions that the connector declares; network access also needs
   * `egressOrigins`. An object with an `adapter` binds a custom connector port instead.
   */
  readonly connectors?: readonly (BundledConnector | JsonObject)[];
  readonly connectorProfile?: JsonObject;
  readonly workers?: readonly JsonObject[];
  readonly runtime?: HostRuntimeOptions;
  readonly worker?: HostWorkerOptions;
  readonly queue?: HostQueueOptions;
  readonly caches?: HostCacheOptions;
  readonly casRetry?: HostCasRetryOptions;
  readonly listener?: HostListenerOptions;
  readonly security?: HostSecurityOptions;
  readonly limits?: HostLimitsOptions;
  readonly retention?: HostRetentionOptions;
  readonly observability?: HostObservabilityOptions;
  readonly server?: HostServerOptions;
  readonly sessions?: HostSessionOptions;
  readonly admin?: HostAdminOptions;
  readonly capacity?: HostCapacityOptions;
  readonly nodeCachePolicy?: 'on' | 'off';
  readonly resources?: readonly JsonObject[];
  readonly portBridgeEndpoint?: string;
  readonly portBridgeToken?: string;
  readonly portBridgeProtocol?: 'connect' | 'json';
  readonly startupTimeoutMs?: number;
  /**
   * Milliseconds a terminal-result reservation waits for its execution to
   * start. The Host applies 5000 when omitted; values outside 1000–60000 are
   * rejected before startup.
   */
  readonly resultReservationMs?: number;
  readonly responseMaxBytes?: number;
  readonly errorResponseMaxBytes?: number;
  /**
   * Milliseconds the Worker and the local Host wait while closing. Defaults to 30000; values
   * outside 1–300000 are rejected before startup.
   */
  readonly closeTimeoutMs?: number;
};

/** Selects whether a managed local Host shares the SDK process or uses a child process. */
export type HostIsolation = 'in_process' | 'process';

const RESULT_RESERVATION_MIN_MS = 1_000;
const RESULT_RESERVATION_MAX_MS = 60_000;

export type WorkflowRegistration = {
  readonly workflowId: string;
  readonly workflowVersion: string;
  readonly reference: WorkflowRef;
  readonly digest: string;
  readonly status: string;
  readonly duplicate: boolean;
  readonly outcome: string;
};

export type OperatorRegistration = {
  readonly operatorId: string;
  readonly operatorVersion: string;
  readonly digest?: string;
};

export type StartExecutionRequest = {
  readonly workflow:
    | string
    | { readonly id: string; readonly version?: string }
    | WorkflowRef
    | WorkflowRegistration;
  readonly input: JsonValue;
  readonly featureDecisionSnapshot?: FeatureDecisionSnapshot;
  readonly profile?: RuntimeProfileSelector;
  readonly executionId?: string;
  readonly runId?: string;
  readonly requestId?: string;
  readonly idempotencyKey?: string;
  readonly scope?: Scope;
  readonly includeNodeOutputs?: boolean;
  readonly timeoutMs?: number;
  readonly signal?: AbortSignal;
};

export type ExecutionResult = {
  readonly executionId: string;
  readonly runId: string;
  readonly workflowId: string;
  readonly workflowVersion: string;
  readonly status: ExecutionStatus;
  readonly requestId: string;
  readonly idempotencyKey: string;
  readonly revision?: bigint;
  readonly output?: JsonValue;
  readonly error?: FlektorError;
  readonly trace?: JsonValue;
};

export type ExecutionSnapshot = {
  readonly executionId: string;
  readonly runId: string;
  readonly workflowId: string;
  readonly workflowVersion: string;
  readonly status: ExecutionStatus;
  readonly revision?: bigint;
  readonly output?: JsonValue;
  readonly definition?: ExecutionDetail['definition'];
  readonly runtimeProfile?: ExecutionDetail['runtimeProfile'];
  readonly diagnostics?: JsonValue;
};

export type ExecutionReference = ControlExecutionRef;

export type ExecutionPage = ListExecutionsResponse;
export type TimelinePage = ListTimelineResponse;
export type ControlInfo = ControlInfoResponse;
export type {
  EffectiveConfig,
  EffectiveConfigEntry,
  HostStatus,
  RuntimeConfigRejection,
} from '@flektor-io/client';
export type PendingStatus = PendingExecutionStatus;
export type PendingGate = ClientPendingGateReceipt['gate'];
export type PendingGateReceipt = ClientPendingGateReceipt;
export type ReplayExport = ExportReplayResponse;
export type CommandReceiptResult = CommandReceipt;

export type ExecutionQuery = Omit<ListExecutionsRequest, 'scope'> & {
  readonly scope?: Scope;
};
export type ExecutionVisibilityQuery = Omit<QueryExecutionsRequest, 'scope'> & {
  readonly scope?: Scope;
};
export type ExecutionVisibilityCountRequest = Omit<
  CountExecutionsRequest,
  'scope'
> & {
  readonly scope?: Scope;
};
export type ExecutionVisibilityPage = QueryExecutionsResponse;
export type ExecutionVisibilityCount = CountExecutionsResponse;

export type TimelineQuery = Omit<ListTimelineRequest, 'scope'> & {
  readonly scope?: Scope;
};

export type ExecutionControlAction = SubmitControlRequest['action'] &
  Pick<SubmitControlRequest, 'reason'>;
export type ControlAction = ExecutionControlAction;

export type StartNodeTestOptions = Omit<StartNodeTestRequest, 'scope'> & {
  readonly scope?: Scope;
};

export type NodeTestResult = {
  readonly nodeId: string;
  readonly operation: string;
  readonly status: string;
  readonly resolvedInput: JsonObject;
  readonly output: JsonObject;
  readonly attempts: number;
  readonly durationMs: number;
  readonly error?: FlektorError | null;
  readonly redactedFields: readonly string[];
};

export interface NodeTestHandle {
  readonly executionId: string;
  readonly execution: ExecutionReference;
  status(): Promise<ExecutionStatusSnapshot>;
  cancel(reason: string): Promise<CommandReceipt>;
  result(): Promise<NodeTestResult>;
  close(): Promise<void>;
}

export type EventPublishOptions = Omit<PublishEventRequest, 'scope'> & {
  readonly scope?: Scope;
};

export type SourceBindingOptions = Omit<
  SourceBinding,
  'sourceKind' | 'revision' | 'enabled'
> & {
  readonly scope?: Scope;
  readonly sourceKind?: string;
  readonly revision?: number;
  readonly enabled?: boolean;
};

export type ExecutionStatusSnapshot = {
  readonly executionId: string;
  readonly status: ExecutionStatus;
  readonly revision?: bigint;
};

export type EventStreamOptions = {
  readonly afterCursor?: Int64Input;
  readonly nodeIds?: readonly string[];
  readonly eventKinds?: readonly string[];
  readonly signal?: AbortSignal;
};

export type ValidationReport = Report<AuthoringDocument>;

export type ExecutionEvent = {
  readonly cursor?: bigint;
  readonly status?: ExecutionStatus;
  readonly payload?: JsonValue;
  readonly observedAt?: string;
  readonly snapshot?: ExecutionDetail;
  readonly timeline?: TimelineEntry;
  readonly command?: CommandReceipt;
  readonly terminal?: { readonly status: ExecutionStatus } & JsonObject;
};

export interface ExecutionHandle {
  readonly executionId: string;
  snapshot(): Promise<ExecutionSnapshot>;
  status(): Promise<ExecutionStatusSnapshot>;
  result(): Promise<ExecutionResult>;
  close(): Promise<void>;
  events(options?: EventStreamOptions): AsyncIterable<ExecutionEvent>;
  signal<T extends JsonValue>(
    name: string,
    payload: T,
    options?: MessageOptions,
  ): Promise<SignalReceipt>;
  query<T extends JsonValue, R extends JsonValue = JsonValue>(
    name: string,
    payload: T,
    options?: QueryOptions,
  ): Promise<QueryResult<R>>;
  update<T extends JsonValue>(
    name: string,
    payload: T,
    options?: MessageOptions,
  ): Promise<UpdateReceipt>;
  pause(reason: string): Promise<ExecutionStatusSnapshot>;
  resume(reason: string): Promise<ExecutionStatusSnapshot>;
  cancel(reason: string): Promise<ExecutionStatusSnapshot>;
  terminate(reason: string): Promise<ExecutionStatusSnapshot>;
  control(action: ExecutionControlAction): Promise<CommandReceiptResult>;
}

type RuntimeScopedRequest<Request extends { readonly scope: Scope }> = Omit<
  Request,
  'scope'
> & { readonly scope?: Scope };

export interface Worker {
  /** Exports, reads, holds, and purges the execution archive. */
  readonly archive: ArchiveOperations;
  /** Writes, reads, and retains artifacts. The Host needs an artifact store. */
  readonly artifacts: ArtifactOperations;
  withScope(scope: Scope): Worker;
  capabilities(): NegotiatedSession;
  health(): Promise<JsonObject>;
  info(scope?: Scope): Promise<ControlInfo>;
  effectiveConfig(scope?: Scope): Promise<EffectiveConfig>;
  hostStatus(scope?: Scope): Promise<HostStatus>;
  negotiate(required?: readonly string[]): Promise<NegotiatedSession>;
  validate(definition: WorkflowDefinition): Promise<ValidationReport>;
  register(
    definition: WorkflowDefinition,
    expectedDigest?: string,
  ): Promise<WorkflowRegistration>;
  unregisterWorkflow?(workflowId: string, version: string): Promise<boolean>;
  registerOperator(
    definition: OperatorDefinition,
  ): Promise<OperatorRegistration>;
  createSchedule(
    request: RuntimeScopedRequest<CreateScheduleRequest>,
  ): Promise<ScheduleWriteReceipt>;
  getSchedule(
    request: RuntimeScopedRequest<GetScheduleRequest>,
  ): Promise<ScheduleRecord>;
  listSchedules(
    request: RuntimeScopedRequest<ListSchedulesRequest>,
  ): Promise<ListSchedulesResponse>;
  updateSchedule(
    request: RuntimeScopedRequest<UpdateScheduleRequest>,
  ): Promise<ScheduleWriteReceipt>;
  pauseSchedule(
    request: RuntimeScopedRequest<ChangeScheduleStateRequest>,
  ): Promise<ScheduleWriteReceipt>;
  resumeSchedule(
    request: RuntimeScopedRequest<ChangeScheduleStateRequest>,
  ): Promise<ScheduleWriteReceipt>;
  deleteSchedule(
    request: RuntimeScopedRequest<ChangeScheduleStateRequest>,
  ): Promise<ScheduleWriteReceipt>;
  triggerSchedule(
    request: RuntimeScopedRequest<TriggerScheduleRequest>,
  ): Promise<ScheduleOccurrencesReceipt>;
  backfillSchedule(
    request: RuntimeScopedRequest<BackfillScheduleRequest>,
  ): Promise<ScheduleOccurrencesReceipt>;
  planMigration(
    request: RuntimeScopedRequest<PlanMigrationRequest>,
  ): Promise<MigrationPlan>;
  applyMigration(
    request: RuntimeScopedRequest<ApplyMigrationRequest>,
  ): Promise<MigrationReceipt>;
  getMigrationReceipt(
    request: RuntimeScopedRequest<GetMigrationReceiptRequest>,
  ): Promise<MigrationReceipt>;
  start(request: StartExecutionRequest): Promise<ExecutionHandle>;
  listExecutions(query?: ExecutionQuery): Promise<ExecutionPage>;
  searchExecutions(
    query?: ExecutionVisibilityQuery,
  ): Promise<ExecutionVisibilityPage>;
  countExecutions(
    query?: ExecutionVisibilityCountRequest,
  ): Promise<ExecutionVisibilityCount>;
  previewBatch(
    request: Omit<PreviewBatchRequest, 'scope'> & {
      readonly scope?: Scope;
    },
  ): Promise<PreviewBatchResponse>;
  applyBatch(
    request: Omit<ApplyBatchRequest, 'scope'> & {
      readonly scope?: Scope;
    },
  ): Promise<BatchCommandReceipt>;
  getBatch(
    request: Omit<GetBatchRequest, 'scope'> & {
      readonly scope?: Scope;
    },
  ): Promise<GetBatchResponse>;
  pauseBatch(
    request: Omit<BatchControlRequest, 'scope'> & {
      readonly scope?: Scope;
    },
  ): Promise<BatchCommandReceipt>;
  resumeBatch(
    request: Omit<BatchControlRequest, 'scope'> & {
      readonly scope?: Scope;
    },
  ): Promise<BatchCommandReceipt>;
  cancelBatch(
    request: Omit<BatchControlRequest, 'scope'> & {
      readonly scope?: Scope;
    },
  ): Promise<BatchCommandReceipt>;
  getExecution(
    execution: ExecutionReference,
    scope?: Scope,
  ): Promise<ExecutionSnapshot>;
  signal<T extends JsonValue>(
    execution: ExecutionReference,
    name: string,
    payload: T,
    options?: MessageOptions,
  ): Promise<SignalReceipt>;
  query<T extends JsonValue, R extends JsonValue = JsonValue>(
    execution: ExecutionReference,
    name: string,
    payload: T,
    options?: QueryOptions,
  ): Promise<QueryResult<R>>;
  update<T extends JsonValue>(
    execution: ExecutionReference,
    name: string,
    payload: T,
    options?: MessageOptions,
  ): Promise<UpdateReceipt>;
  updateResult<R extends JsonValue = JsonValue>(
    execution: ExecutionReference,
    updateId: string,
    options?: QueryOptions,
  ): Promise<UpdateResult<R>>;
  humanTasks(
    execution: ExecutionReference,
    scope?: Scope,
  ): Promise<readonly HumanTaskView[]>;
  pendingStatus(
    execution: ExecutionReference,
    scope?: Scope,
  ): Promise<PendingStatus>;
  holdPendingGate(
    options: Omit<HoldPendingGateRequest, 'scope'> & { scope?: Scope },
  ): Promise<ClientPendingGateReceipt>;
  releasePendingGate(
    options: Omit<ReleasePendingGateRequest, 'scope'> & { scope?: Scope },
  ): Promise<ClientPendingGateReceipt>;
  timeline(query: TimelineQuery): Promise<TimelinePage>;
  executionTrace(
    execution: ExecutionReference,
    scope?: Scope,
  ): Promise<JsonValue>;
  setCapture(
    options: Omit<SetCaptureRequest, 'scope'> & { readonly scope?: Scope },
  ): Promise<SetCaptureResponse>;
  explainReadiness(
    execution: ExecutionReference,
    options?: { readonly node?: string; readonly scope?: Scope },
  ): Promise<JsonValue>;
  controlReceipt(
    execution: ExecutionReference,
    commandId: string,
    scope?: Scope,
  ): Promise<CommandReceiptResult>;
  publishEvent(options: EventPublishOptions): Promise<PublishEventResponse>;
  registerSourceBinding(
    options: SourceBindingOptions,
  ): Promise<RegisterSourceBindingResponse>;
  settlePromise(
    token: string,
    outcome: { readonly value: JsonValue } | { readonly error: PromiseError },
    options?: MessageOptions,
  ): Promise<PromiseReceipt>;
  getPromise<T extends JsonValue = JsonValue>(
    promise: PromiseRef,
    options?: QueryOptions,
  ): Promise<PromiseView<T>>;
  startNodeTest(options: StartNodeTestOptions): Promise<StartNodeTestResponse>;
  startNodeTestHandle(options: StartNodeTestOptions): Promise<NodeTestHandle>;
  exportReplay(
    execution: ExecutionReference,
    scope?: Scope,
  ): Promise<ReplayExport>;
  previewRestart(
    options: Omit<PreviewRestartRequest, 'scope'> & { scope?: Scope },
  ): Promise<PreviewRestartResponse>;
  restartAsNew(
    options: Omit<RestartAsNewRequest, 'scope'> & { scope?: Scope },
  ): Promise<RestartReceipt>;
  previewReset(
    options: Omit<PreviewResetRequest, 'scope'> & { scope?: Scope },
  ): Promise<PreviewResetResponse>;
  resetToPoint(
    options: Omit<ResetToPointRequest, 'scope'> & { scope?: Scope },
  ): Promise<RestartReceipt>;
  evaluatePolicyBatch(
    request: JsonObject & { readonly scope?: Scope },
  ): Promise<JsonObject>;
  close(): Promise<void>;
}

/** Owns a Rust Host and the Worker connection attached to it. */
export class ManagedHost {
  readonly admin: HostAdminClient | undefined;

  constructor(
    private readonly runtime: Worker,
    private readonly host: LoopbackHost,
    private readonly portBridge?: ManagedPortBridge,
    private readonly adapterComposition?: AdapterComposition,
  ) {
    this.admin =
      host.adminEndpoint !== undefined && host.adminToken !== undefined
        ? new HostAdminClient({
            endpoint: host.adminEndpoint,
            token: host.adminToken,
          })
        : undefined;
  }

  private closePromise: Promise<void> | undefined;

  get endpoint(): string {
    return this.host.endpoint;
  }

  get token(): string | undefined {
    return this.host.token;
  }

  worker(): Worker {
    return this.runtime;
  }

  hostOperatorMetrics(): readonly HostOperatorMetric[] {
    return this.portBridge?.hostOperatorMetrics?.() ?? [];
  }

  workflowCircuitBreakerControl(request: unknown): Promise<unknown> {
    return this.host.workflowCircuitBreakerControl(request);
  }

  close(): Promise<void> {
    this.closePromise ??= this.closeOwnedResources();
    return this.closePromise;
  }

  private async closeOwnedResources(): Promise<void> {
    try {
      await this.runtime.close();
    } finally {
      try {
        await this.host.stop();
      } finally {
        try {
          await this.portBridge?.close();
        } finally {
          this.adapterComposition?.close();
        }
      }
    }
  }
}

export namespace HostOptionsProjection {
  export function nodeCachePolicy(
    options: Pick<HostOptions, 'nodeCachePolicy'>,
  ): Pick<LoopbackHostOptions, 'nodeCachePolicy'> {
    return options.nodeCachePolicy === undefined
      ? {}
      : { nodeCachePolicy: options.nodeCachePolicy };
  }

  /** A durable Host uses a PortBridge only for Host operators and auxiliary adapters. */
  export function callsApplicationFunctions(
    options: Pick<HostOptions, 'durability' | 'portBridgeEndpoint'>,
  ): boolean {
    return (
      options.portBridgeEndpoint === undefined &&
      (options.durability?.backend ?? 'stateless') === 'stateless'
    );
  }

  export function validateSections(options: HostOptions): void {
    if (options.hostOperators !== undefined)
      validateHostOperators(options.hostOperators);
    const ranges = new Map(
      HOST_OPTIONS_RANGE_CONSTRAINTS.map((constraint) => [
        constraint.path,
        constraint,
      ]),
    );
    const sections: readonly (readonly [string, unknown])[] = [
      ['hostProfile', options.hostProfile],
      ['durability', options.durability],
      ['runtime', options.runtime],
      ['worker', options.worker],
      ['queue', options.queue],
      ['caches', options.caches],
      ['casRetry', options.casRetry],
      ['listener', options.listener],
      ['security', options.security],
      ['limits', options.limits],
      ['retention', options.retention],
      ['observability', options.observability],
      ['server', options.server],
      ['sessions', options.sessions],
      ['admin', options.admin],
      ['capacity', options.capacity],
    ];
    for (const [section, value] of sections) {
      if (value !== undefined) validateValue(value, section, ranges);
    }
  }

  export function hostConfig(
    options: HostOptions,
    adapterConfig: Readonly<Record<string, unknown>>,
    operatorConfig: Readonly<Record<string, unknown>> | undefined,
  ): JsonObject | undefined {
    const hostOperatorDescriptors: readonly HostOperatorDescriptor[] =
      options.hostOperators === undefined
        ? []
        : validateHostOperators(options.hostOperators);
    const connectorPorts = (options.connectors ?? []).filter(isConnectorPort);
    const hostConfig: Record<string, unknown> = {
      ...(options.hostProfile === undefined
        ? {}
        : { hostProfile: options.hostProfile }),
      ...(options.durability === undefined
        ? {}
        : { durability: options.durability }),
      ...selectedAdapterSections(options),
      ...(Object.keys(adapterConfig).length === 0
        ? {}
        : { adapters: adapterConfig }),
      ...(operatorConfig === undefined ? {} : { operators: operatorConfig }),
      ...(hostOperatorDescriptors.length === 0
        ? {}
        : { hostOperators: hostOperatorDescriptors }),
      ...(connectorPorts.length === 0 ? {} : { connectors: connectorPorts }),
      ...(options.connectorProfile === undefined
        ? {}
        : { connectorProfile: options.connectorProfile }),
      ...(options.workers === undefined ? {} : { workers: options.workers }),
      ...(options.runtime === undefined ? {} : { runtime: options.runtime }),
      ...(options.worker === undefined ? {} : { worker: options.worker }),
      ...(options.queue === undefined ? {} : { queue: options.queue }),
      ...(options.caches === undefined ? {} : { caches: options.caches }),
      ...(options.casRetry === undefined ? {} : { casRetry: options.casRetry }),
      ...(options.listener === undefined ? {} : { listener: options.listener }),
      ...(options.security === undefined ? {} : { security: options.security }),
      ...(options.limits === undefined ? {} : { limits: options.limits }),
      ...(options.retention === undefined
        ? {}
        : { retention: options.retention }),
      ...(options.observability === undefined
        ? {}
        : { observability: options.observability }),
      ...(options.server === undefined ? {} : { server: options.server }),
      ...(options.sessions === undefined ? {} : { sessions: options.sessions }),
      ...(options.admin === undefined ? {} : { admin: options.admin }),
      ...(options.capacity === undefined ? {} : { capacity: options.capacity }),
      ...(options.resources === undefined
        ? {}
        : { resources: options.resources }),
    };
    return Object.keys(hostConfig).length === 0
      ? undefined
      : (hostConfig as unknown as JsonObject);
  }

  function validateValue(
    value: unknown,
    path: string,
    ranges: ReadonlyMap<
      string,
      (typeof HOST_OPTIONS_RANGE_CONSTRAINTS)[number]
    >,
  ): void {
    if (Array.isArray(value)) {
      value.forEach((item, index) => {
        validateValue(item, `${path}[${index}]`, ranges);
      });
      return;
    }
    if (typeof value === 'object' && value !== null) {
      for (const [key, child] of Object.entries(value))
        validateValue(child, `${path}.${key}`, ranges);
      return;
    }
    const constraint =
      ranges.get(path) ?? ranges.get(path.replace(/\[\d+\]/g, '[]'));
    if (constraint === undefined) return;
    const invalidType =
      typeof value !== 'number' ||
      !Number.isFinite(value) ||
      (constraint.integer && !Number.isSafeInteger(value));
    const belowMinimum =
      typeof value === 'number' &&
      constraint.minimum !== undefined &&
      value < constraint.minimum;
    const aboveMaximum =
      typeof value === 'number' &&
      constraint.maximum !== undefined &&
      value > constraint.maximum;
    if (invalidType || belowMinimum || aboveMaximum) {
      const field = `hostConfig.${path}`;
      throw new FlektorError(
        'INVALID_INPUT',
        `${field} is outside its supported range`,
        {
          field,
          ...(constraint.minimum === undefined
            ? {}
            : { minimum: constraint.minimum }),
          ...(constraint.maximum === undefined
            ? {}
            : { maximum: constraint.maximum }),
        },
        { scope: 'engine' },
      );
    }
  }
}

export namespace SessionRuntimeFactory {
  export async function connectRemote(
    connection: FlektorConnection,
  ): Promise<Worker> {
    validateScope(connection.scope);
    if (!connection.endpoint.trim())
      throw new FlektorError(
        'REMOTE_ENDPOINT_MISSING',
        'A remote endpoint is required',
        undefined,
      );
    if (
      connection.engineEndpoint !== undefined &&
      !connection.engineEndpoint.trim()
    )
      throw new FlektorError(
        'REMOTE_ENDPOINT_MISSING',
        'A remote engine endpoint must be non-empty when provided',
        undefined,
      );
    return createRemote(connection);
  }

  export async function createManaged(
    options: HostOptions,
    scope: Scope,
    signal?: AbortSignal,
    bootstrap?: ComponentBootstrapOptions,
    isolation: HostIsolation = 'in_process',
    expressionFunctions?: ApplicationExpressionFunctionRegistry,
  ): Promise<ManagedHost> {
    validateScope(scope);
    if (isolation !== 'in_process' && isolation !== 'process')
      throw new FlektorError(
        'INVALID_INPUT',
        'managed Host isolation mode is invalid',
        undefined,
      );
    if (
      bootstrap !== undefined &&
      ((bootstrap.project !== undefined && bootstrap.project.trim() === '') ||
        (bootstrap.componentCache !== undefined &&
          bootstrap.componentCache.trim() === '') ||
        (bootstrap.offline !== undefined &&
          typeof bootstrap.offline !== 'boolean') ||
        (bootstrap.profile !== undefined &&
          !isManagedNativeProfile(bootstrap.profile)))
    )
      throw new FlektorError(
        'INVALID_INPUT',
        'component bootstrap options are invalid',
        undefined,
      );
    HostOptionsProjection.validateSections(options);
    const bundledConnectors = selectBundledConnectors(options);
    requireAdapterCapabilities(options, PROFILE_CAPABILITIES.service);
    const nativeProfile = await selectNativeProfile(
      bootstrap,
      bundledConnectors.length > 0 || usesAdapterSections(options),
    );
    if (nativeProfile !== (bootstrap?.profile ?? 'runtime'))
      bootstrap = { ...bootstrap, profile: nativeProfile };
    validateNativeProfileHostOptions(options, nativeProfile);
    const responseLimits = new ResponseLimits(
      options.responseMaxBytes,
      options.errorResponseMaxBytes,
    );
    const startupTimeoutMs =
      options.startupTimeoutMs ?? LOOPBACK_DEFAULT_STARTUP_TIMEOUT_MS;
    if (
      !Number.isInteger(startupTimeoutMs) ||
      startupTimeoutMs < 1 ||
      startupTimeoutMs > LOOPBACK_MAX_STARTUP_TIMEOUT_MS
    )
      throw new FlektorError(
        'HOST_START_TIMEOUT_INVALID',
        'startup timeout must be between 1 ms and 5 minutes',
        undefined,
      );
    const { resultReservationMs } = options;
    if (
      resultReservationMs !== undefined &&
      (!Number.isInteger(resultReservationMs) ||
        resultReservationMs < RESULT_RESERVATION_MIN_MS ||
        resultReservationMs > RESULT_RESERVATION_MAX_MS)
    )
      throw new FlektorError(
        'HOST_RESULT_RESERVATION_INVALID',
        `result reservation must be between ${RESULT_RESERVATION_MIN_MS} ms and ${RESULT_RESERVATION_MAX_MS} ms`,
        undefined,
      );
    const closeTimeoutMs = resolveCloseTimeout(options.closeTimeoutMs);
    const startupDeadline = globalThis.performance.now() + startupTimeoutMs;
    const remainingStartupTimeoutMs = (): number => {
      if (signal?.aborted) throw managedStartupCancelled(signal.reason);
      const remaining = Math.floor(
        startupDeadline - globalThis.performance.now(),
      );
      if (remaining < 1)
        throw new FlektorError(
          'HOST_START_TIMEOUT',
          'local Host startup exceeded its configured deadline',
          undefined,
        );
      return remaining;
    };
    const adapterPorts = flattenAdapterBundle(options.adapters);
    const configuredAdapters = new Map<string, unknown>(
      Object.entries(adapterPorts)
        .filter((entry) => entry[1] !== undefined)
        .map(([name, value]) => [name, value] as [string, unknown]),
    );
    const hostToken = createManagedHostToken(options.token);
    const portBridgeToken = createManagedPortBridgeToken(
      hostToken,
      options.portBridgeToken,
    );
    const startupId = randomUUID();
    let portBridge: ManagedPortBridge | undefined;
    let host: LoopbackHost | undefined;
    let runtime: Worker | undefined;
    let adapterComposition: AdapterComposition | undefined;
    const startupDeadlineController = new AbortController();
    const startupTimer = setTimeout(
      () => startupDeadlineController.abort(),
      Math.max(1, startupDeadline - globalThis.performance.now()),
    );
    const startupSignal =
      signal === undefined
        ? startupDeadlineController.signal
        : AbortSignal.any([signal, startupDeadlineController.signal]);
    try {
      remainingStartupTimeoutMs();
      const remoteAdapters = new Map<string, unknown>(
        [...configuredAdapters].filter(
          ([, value]) =>
            typeof value === 'object' && value !== null && 'remote' in value,
        ),
      );
      const localPortOverrides = new Map<string, unknown>(
        [...configuredAdapters].filter(
          ([name, value]) =>
            !LOCAL_RUNTIME_ADAPTER_PORTS.has(name) &&
            localAdapter(value) !== undefined,
        ),
      );
      const localAdapterOptions: LocalAdapterOptions = {
        ...(localAdapter(adapterPorts.executionStore) === undefined
          ? {}
          : {
              executionStore: localAdapter(
                adapterPorts.executionStore,
              ) as NonNullable<LocalAdapterOptions['executionStore']>,
            }),
        ...(localAdapter(adapterPorts.stateStore) === undefined
          ? {}
          : {
              stateStore: localAdapter(adapterPorts.stateStore) as NonNullable<
                LocalAdapterOptions['stateStore']
              >,
            }),
        ...(localAdapter(adapterPorts.jobQueue) === undefined
          ? {}
          : {
              queue: localAdapter(adapterPorts.jobQueue) as NonNullable<
                LocalAdapterOptions['queue']
              >,
            }),
        ...(localAdapter(adapterPorts.jobConsumer) === undefined
          ? {}
          : {
              jobConsumer: localAdapter(
                adapterPorts.jobConsumer,
              ) as NonNullable<LocalAdapterOptions['jobConsumer']>,
            }),
        overrides: localPortOverrides,
        requestAdapters: new Set(
          Object.keys(options.adapters?.ports ?? {}).filter((name) =>
            localPortOverrides.has(name),
          ),
        ),
      };
      adapterComposition =
        configuredAdapters.size === 0
          ? undefined
          : AdapterComposer.compose(localAdapterOptions);
      const hostOperators = options.hostOperators ?? [];
      if (
        configuredAdapters.size > 0 ||
        hostOperators.length > 0 ||
        (expressionFunctions !== undefined &&
          HostOptionsProjection.callsApplicationFunctions(options))
      ) {
        const { startPortBridge } = await waitForManagedStartup(
          import('./host.js'),
          startupSignal,
        );
        remainingStartupTimeoutMs();
        portBridge = await waitForManagedStartup(
          startPortBridge(
            remoteAdapters,
            portBridgeToken,
            adapterComposition?.bridge,
            adapterCapabilities(options.adapters),
            hostOperators,
            options.hostSecretResolver,
            expressionFunctions,
          ),
          startupSignal,
          (lateBridge) => lateBridge.close(),
        );
      }
      const adapterConfig = Object.fromEntries(
        Object.entries(adapterPorts)
          .filter(([, value]) => value !== undefined)
          .map(([name, value]) => [
            name,
            value && typeof value === 'object' && 'remote' in value
              ? value
              : { local: true },
          ]),
      );
      const operatorConfig =
        options.operators === undefined
          ? undefined
          : Object.fromEntries(
              Object.entries(options.operators).map(([name, definition]) => {
                const endpoint =
                  definition.endpoint ?? definition.remote?.endpoint;
                if (endpoint === undefined || endpoint.trim() === '') {
                  throw new FlektorError(
                    'OPERATOR_NOT_CONFIGURED',
                    `Operator ${name} requires a versioned endpoint`,
                    undefined,
                  );
                }
                return [name, { ...definition, endpoint }];
              }),
            );
      const hostConfig = HostOptionsProjection.hostConfig(
        options,
        adapterConfig,
        operatorConfig,
      );
      const hostOptions: LoopbackHostOptions = {
        startupTimeoutMs: remainingStartupTimeoutMs(),
        startupId,
        ...(options.egressOrigins === undefined
          ? {}
          : { egressOrigins: [...options.egressOrigins] }),
        ...(options.allowPrivateNetworks === undefined
          ? {}
          : { allowPrivateNetworks: options.allowPrivateNetworks }),
        token: hostToken,
        managedScope: scope,
        ...(resultReservationMs === undefined ? {} : { resultReservationMs }),
        ...(options.closeTimeoutMs === undefined ? {} : { closeTimeoutMs }),
        ...HostOptionsProjection.nodeCachePolicy(options),
        ...(options.responseMaxBytes === undefined
          ? {}
          : { responseMaxBytes: responseLimits.responseMaxBytes }),
        ...(options.errorResponseMaxBytes === undefined
          ? {}
          : { errorResponseMaxBytes: responseLimits.errorResponseMaxBytes }),
        ...(hostConfig === undefined ? {} : { hostConfig }),
        ...(bundledConnectors.length === 0 ? {} : { bundledConnectors }),
        ...(bootstrap === undefined ? {} : { bootstrap }),
      };
      if (portBridge !== undefined) {
        hostOptions.portBridgeEndpoint = portBridge.endpoint;
        hostOptions.portBridgeToken = portBridgeToken;
        hostOptions.portBridgeProtocol = 'connect';
      } else if (options.portBridgeEndpoint !== undefined) {
        hostOptions.portBridgeEndpoint = options.portBridgeEndpoint;
        if (options.portBridgeToken !== undefined)
          hostOptions.portBridgeToken = options.portBridgeToken;
        hostOptions.portBridgeProtocol =
          options.portBridgeProtocol ?? 'connect';
      }
      const { startLoopbackHost } = await waitForManagedStartup(
        import('./host.js'),
        startupSignal,
      );
      hostOptions.startupTimeoutMs = remainingStartupTimeoutMs();
      const processHostPath =
        isolation === 'process'
          ? await waitForManagedStartup(
              import('./native-host.js').then(({ prepareProcessHost }) =>
                prepareProcessHost(bootstrap, startupSignal),
              ),
              startupSignal,
            )
          : undefined;
      hostOptions.startupTimeoutMs = remainingStartupTimeoutMs();
      host = await waitForManagedStartup(
        startLoopbackHost(
          hostOptions,
          startupSignal,
          isolation,
          processHostPath,
        ),
        startupSignal,
        (lateHost) => lateHost.stop(),
      );
      const engineEndpoint = await waitForManagedStartup(
        discoverManagedEngineEndpoint(
          host.endpoint,
          startupSignal,
          remainingStartupTimeoutMs(),
        ),
        startupSignal,
      );
      const token = hostToken;
      runtime = await waitForManagedStartup(
        createRemote(
          {
            endpoint: host.endpoint,
            engineEndpoint,
            scope,
            ...(token === undefined ? {} : { token }),
            timeoutMs: remainingStartupTimeoutMs(),
            closeTimeoutMs,
          },
          startupSignal,
          responseLimits,
          portBridge?.logSink,
        ),
        startupSignal,
        (lateRuntime) => lateRuntime.close(),
      );
      if (startupSignal.aborted)
        throw managedStartupError(
          startupSignal.reason,
          signal,
          startupDeadlineController.signal,
          startupDeadline,
        );
      runtime = enforceNativeProfile(runtime, nativeProfile);
      return new ManagedHost(runtime, host, portBridge, adapterComposition);
    } catch (error) {
      const startupError = managedStartupError(
        error,
        signal,
        startupDeadlineController.signal,
        startupDeadline,
      );
      try {
        await runtime?.close();
      } catch {}
      try {
        await host?.stop();
      } catch {}
      try {
        await portBridge?.close();
      } catch {}
      adapterComposition?.close();
      throw startupError;
    } finally {
      clearTimeout(startupTimer);
    }
  }

  function localAdapter(value: unknown): unknown {
    if (typeof value === 'object' && value !== null && 'remote' in value)
      return undefined;
    return value;
  }

  async function createRemote(
    options: FlektorConnection,
    signal?: AbortSignal,
    responseLimits: ResponseLimits = new ResponseLimits(),
    logSink?: LogSink,
  ): Promise<Worker> {
    const { ConnectRpcTransport, FlektorControlClient, FlektorEngineClient } =
      await import('@flektor-io/client');
    const tokenSource = options.token;
    const authorizationToken =
      typeof tokenSource === 'string' ? tokenSource : undefined;
    const authProvider =
      options.authProvider ??
      (typeof tokenSource === 'function'
        ? {
            getToken: async () => tokenSource(),
            onUnauthorized: async () => {},
          }
        : undefined);
    const transport = new ConnectRpcTransport({
      baseUrl: options.endpoint,
      ...(options.useBinaryFormat === undefined
        ? {}
        : { useBinaryFormat: options.useBinaryFormat }),
      ...(authorizationToken === undefined ? {} : { authorizationToken }),
      ...(options.retry === undefined ? {} : { retry: options.retry }),
      ...(authProvider === undefined ? {} : { authProvider }),
      responseMaxBytes: responseLimits.responseMaxBytes,
      errorResponseMaxBytes: responseLimits.errorResponseMaxBytes,
    });
    const engineTransport =
      options.engineEndpoint === undefined
        ? transport
        : new ConnectRpcTransport({
            baseUrl: options.engineEndpoint,
            httpVersion: '2',
            ...(options.useBinaryFormat === undefined
              ? {}
              : { useBinaryFormat: options.useBinaryFormat }),
            ...(authorizationToken === undefined ? {} : { authorizationToken }),
            ...(authProvider === undefined ? {} : { authProvider }),
            ...(options.retry === undefined ? {} : { retry: options.retry }),
            responseMaxBytes: responseLimits.responseMaxBytes,
            errorResponseMaxBytes: responseLimits.errorResponseMaxBytes,
          });
    const engine = new FlektorEngineClient(engineTransport);
    const resultTransport = new ConnectRpcTransport({
      baseUrl: options.endpoint,
      ...(options.useBinaryFormat === undefined
        ? {}
        : { useBinaryFormat: options.useBinaryFormat }),
      ...(authorizationToken === undefined ? {} : { authorizationToken }),
      ...(authProvider === undefined ? {} : { authProvider }),
      responseMaxBytes: responseLimits.responseMaxBytes,
      errorResponseMaxBytes: responseLimits.errorResponseMaxBytes,
    });
    const resultClient = new FlektorControlClient(resultTransport);
    const callOptions =
      options.timeoutMs === undefined && signal === undefined
        ? undefined
        : {
            ...(options.timeoutMs === undefined
              ? {}
              : { timeoutMs: options.timeoutMs }),
            ...(signal === undefined ? {} : { signal }),
          };
    try {
      const session = await negotiateSession(
        engine,
        callOptions === undefined ? {} : { callOptions },
      );
      if (signal?.aborted)
        throw new FlektorError(
          'HOST_START_CANCELLED',
          'local Host startup was cancelled',
          undefined,
        );
      return new RemoteRuntime(
        options,
        new FlektorControlClient(transport),
        engine,
        resultClient,
        session,
        new FlektorControlClient(engineTransport),
        {
          resultWaits: new ResultWaitRegistry(),
          closed: false,
          ...(logSink === undefined
            ? {}
            : { codeLogs: new CodeLogDelivery(logSink) }),
        },
      );
    } catch (error) {
      if (signal?.aborted)
        throw new FlektorError(
          'HOST_START_CANCELLED',
          'local Host startup was cancelled',
          undefined,
        );
      throw toFlektorError(error, 'CONTRACT_INCOMPATIBLE');
    }
  }
}

function validateScope(scope: Scope | undefined): void {
  for (const component of [
    scope?.organization,
    scope?.project,
    scope?.environment,
  ]) {
    if (
      typeof component !== 'string' ||
      !component.trim() ||
      component.trim() !== component
    )
      throw new FlektorError(
        'INVALID_INPUT',
        'scope must be { organization, project, environment } with non-empty values and no surrounding spaces',
      );
  }
}

function managedStartupCancelled(cause?: unknown): FlektorError {
  return new FlektorError(
    'HOST_START_CANCELLED',
    'local Host startup was cancelled',
    undefined,
    cause === undefined ? undefined : { cause },
  );
}

function managedStartupTimeout(cause?: unknown): FlektorError {
  return new FlektorError(
    'HOST_START_TIMEOUT',
    'local Host startup exceeded its configured deadline',
    undefined,
    cause === undefined ? undefined : { cause },
  );
}

async function discoverManagedEngineEndpoint(
  controlEndpoint: string,
  signal: AbortSignal,
  timeoutMs: number,
): Promise<string> {
  let response: Response;
  try {
    response = await fetch(
      new URL('/.well-known/flektor/control/v1', controlEndpoint),
      { signal: AbortSignal.any([signal, AbortSignal.timeout(timeoutMs)]) },
    );
  } catch (cause) {
    throw new FlektorError(
      'EMBEDDED_STARTUP_FAILED',
      'managed Host engine discovery failed',
      undefined,
      { cause },
    );
  }
  if (!response.ok)
    throw new FlektorError(
      'EMBEDDED_STARTUP_FAILED',
      'managed Host engine discovery failed',
      { status: response.status },
    );
  let discovery: unknown;
  try {
    discovery = await response.json();
  } catch (cause) {
    throw new FlektorError(
      'ENGINE_INVALID_RESPONSE',
      'managed Host engine discovery returned invalid JSON',
      undefined,
      { cause },
    );
  }
  if (
    discovery === null ||
    typeof discovery !== 'object' ||
    !('protocol' in discovery) ||
    discovery.protocol !== 'flektor.control.v1' ||
    !('grpcEndpoint' in discovery) ||
    typeof discovery.grpcEndpoint !== 'string'
  )
    throw new FlektorError(
      'ENGINE_INVALID_RESPONSE',
      'managed Host engine discovery returned an invalid endpoint',
    );
  let engineEndpoint: URL;
  try {
    engineEndpoint = new URL(discovery.grpcEndpoint);
  } catch (cause) {
    throw new FlektorError(
      'ENGINE_INVALID_RESPONSE',
      'managed Host engine discovery returned an invalid endpoint',
      undefined,
      { cause },
    );
  }
  if (
    (engineEndpoint.protocol !== 'http:' &&
      engineEndpoint.protocol !== 'https:') ||
    engineEndpoint.username !== '' ||
    engineEndpoint.password !== '' ||
    engineEndpoint.pathname !== '/' ||
    engineEndpoint.search !== '' ||
    engineEndpoint.hash !== ''
  )
    throw new FlektorError(
      'ENGINE_INVALID_RESPONSE',
      'managed Host engine discovery returned an invalid endpoint',
    );
  return engineEndpoint.origin;
}

function managedStartupError(
  cause: unknown,
  callerSignal: AbortSignal | undefined,
  deadlineSignal: AbortSignal,
  deadlineAt: number,
): unknown {
  if (callerSignal?.aborted) return managedStartupCancelled(cause);
  if (deadlineSignal.aborted || globalThis.performance.now() >= deadlineAt)
    return managedStartupTimeout(cause);
  return cause;
}

function waitForManagedStartup<T>(
  operation: Promise<T>,
  signal: AbortSignal,
  onLateResult?: (value: T) => void | Promise<void>,
): Promise<T> {
  if (signal.aborted) {
    void operation.then(
      (value) => Promise.resolve(onLateResult?.(value)).catch(() => {}),
      () => undefined,
    );
    return Promise.reject(
      signal.reason ?? new Error('local Host startup was cancelled'),
    );
  }
  return new Promise<T>((resolve, reject) => {
    let settled = false;
    const cleanup = (): void => signal.removeEventListener('abort', onAbort);
    const onAbort = (): void => {
      settled = true;
      cleanup();
      reject(signal.reason ?? new Error('local Host startup was cancelled'));
    };
    signal.addEventListener('abort', onAbort, { once: true });
    operation.then(
      (value) => {
        if (settled) {
          void Promise.resolve(onLateResult?.(value)).catch(() => {});
          return;
        }
        settled = true;
        cleanup();
        resolve(value);
      },
      (error: unknown) => {
        if (settled) return;
        settled = true;
        cleanup();
        reject(error);
      },
    );
  });
}

type RemoteRuntimeState = {
  readonly resultWaits: ResultWaitRegistry;
  codeWorkers?: CodeActivationWorkerManager;
  readonly codeLogs?: CodeLogDelivery;
  closed: boolean;
  closePromise?: Promise<void>;
};

class RemoteRuntime implements Worker {
  private readonly client: FlektorControlClient;
  private readonly extensionClient: FlektorControlClient;
  private readonly engine: FlektorEngineClient;
  private readonly resultClient: FlektorControlClient;
  private readonly connectionOptions: FlektorConnection;
  private readonly scope: Scope;
  private readonly timeoutMs: number | undefined;
  private readonly session: NegotiatedSession;
  private readonly workerId: string;
  private readonly resultWaits: ResultWaitRegistry;
  private readonly shared: RemoteRuntimeState;
  private readonly closeTimeoutMs: number;
  private readonly messages: MessageOperations;
  readonly artifacts: ArtifactOperations;
  readonly archive: ArchiveOperations;
  constructor(
    options: FlektorConnection,
    client: FlektorControlClient,
    engine: FlektorEngineClient,
    resultClient: FlektorControlClient,
    session: NegotiatedSession,
    extensionClient: FlektorControlClient = client,
    shared?: RemoteRuntimeState,
  ) {
    this.connectionOptions = options;
    this.client = client;
    this.extensionClient = extensionClient;
    this.engine = engine;
    this.resultClient = resultClient;
    this.timeoutMs = options.timeoutMs;
    this.closeTimeoutMs = resolveCloseTimeout(options.closeTimeoutMs);
    this.scope = options.scope;
    this.shared = shared ?? {
      resultWaits: new ResultWaitRegistry(),
      closed: false,
    };
    this.resultWaits = this.shared.resultWaits;
    this.messages = new MessageOperations(client, this.scope, this.timeoutMs);
    this.artifacts = new ArtifactOperations(client, this.scope, this.timeoutMs);
    this.archive = new ArchiveOperations(client, this.scope, this.timeoutMs);
    this.session = session;
    this.workerId = uniqueId('sdk-worker');
  }

  capabilities(): NegotiatedSession {
    return this.session;
  }

  withScope(scope: Scope): Worker {
    validateScope(scope);
    return new RemoteRuntime(
      { ...this.connectionOptions, scope },
      this.client,
      this.engine,
      this.resultClient,
      this.session,
      this.extensionClient,
      this.shared,
    );
  }

  async health(): Promise<JsonObject> {
    this.ensureOpen();
    try {
      return (await this.engine.health(
        {},
        this.timeoutMs === undefined
          ? undefined
          : { timeoutMs: this.timeoutMs },
      )) as JsonObject;
    } catch (error) {
      throw toFlektorError(error, 'ENGINE_HEALTH_FAILED');
    }
  }

  async info(scope: Scope = this.scope): Promise<ControlInfo> {
    this.ensureOpen();
    return this.client.getInfo(
      { scope },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
  }

  async effectiveConfig(scope: Scope = this.scope): Promise<EffectiveConfig> {
    this.ensureOpen();
    return this.client.getEffectiveConfig(
      { scope },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
  }

  async hostStatus(scope: Scope = this.scope): Promise<HostStatus> {
    this.ensureOpen();
    return this.client.getHostStatus(
      { scope },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
  }

  async createSchedule(
    request: RuntimeScopedRequest<CreateScheduleRequest>,
  ): Promise<ScheduleWriteReceipt> {
    return this.scheduleCall(() =>
      this.client.createSchedule(
        { ...request, scope: request.scope ?? this.scope },
        this.scheduleCallOptions(),
      ),
    );
  }

  async getSchedule(
    request: RuntimeScopedRequest<GetScheduleRequest>,
  ): Promise<ScheduleRecord> {
    return this.scheduleCall(() =>
      this.client.getSchedule(
        { ...request, scope: request.scope ?? this.scope },
        this.scheduleCallOptions(),
      ),
    );
  }

  async listSchedules(
    request: RuntimeScopedRequest<ListSchedulesRequest>,
  ): Promise<ListSchedulesResponse> {
    return this.scheduleCall(() =>
      this.client.listSchedules(
        { ...request, scope: request.scope ?? this.scope },
        this.scheduleCallOptions(),
      ),
    );
  }

  async updateSchedule(
    request: RuntimeScopedRequest<UpdateScheduleRequest>,
  ): Promise<ScheduleWriteReceipt> {
    return this.scheduleCall(() =>
      this.client.updateSchedule(
        { ...request, scope: request.scope ?? this.scope },
        this.scheduleCallOptions(),
      ),
    );
  }

  async pauseSchedule(
    request: RuntimeScopedRequest<ChangeScheduleStateRequest>,
  ): Promise<ScheduleWriteReceipt> {
    return this.scheduleCall(() =>
      this.client.pauseSchedule(
        { ...request, scope: request.scope ?? this.scope },
        this.scheduleCallOptions(),
      ),
    );
  }

  async resumeSchedule(
    request: RuntimeScopedRequest<ChangeScheduleStateRequest>,
  ): Promise<ScheduleWriteReceipt> {
    return this.scheduleCall(() =>
      this.client.resumeSchedule(
        { ...request, scope: request.scope ?? this.scope },
        this.scheduleCallOptions(),
      ),
    );
  }

  async deleteSchedule(
    request: RuntimeScopedRequest<ChangeScheduleStateRequest>,
  ): Promise<ScheduleWriteReceipt> {
    return this.scheduleCall(() =>
      this.client.deleteSchedule(
        { ...request, scope: request.scope ?? this.scope },
        this.scheduleCallOptions(),
      ),
    );
  }

  async triggerSchedule(
    request: RuntimeScopedRequest<TriggerScheduleRequest>,
  ): Promise<ScheduleOccurrencesReceipt> {
    return this.scheduleCall(() =>
      this.client.triggerSchedule(
        { ...request, scope: request.scope ?? this.scope },
        this.scheduleCallOptions(),
      ),
    );
  }

  async backfillSchedule(
    request: RuntimeScopedRequest<BackfillScheduleRequest>,
  ): Promise<ScheduleOccurrencesReceipt> {
    return this.scheduleCall(() =>
      this.client.backfillSchedule(
        { ...request, scope: request.scope ?? this.scope },
        this.scheduleCallOptions(),
      ),
    );
  }

  async planMigration(
    request: RuntimeScopedRequest<PlanMigrationRequest>,
  ): Promise<MigrationPlan> {
    return this.migrationCall(() =>
      this.client.planMigration(
        { ...request, scope: request.scope ?? this.scope },
        this.scheduleCallOptions(),
      ),
    );
  }

  async applyMigration(
    request: RuntimeScopedRequest<ApplyMigrationRequest>,
  ): Promise<MigrationReceipt> {
    const commandId = request.commandId.trim() || uniqueId('migration');
    return this.migrationCall(async () => {
      try {
        return await this.client.applyMigration(
          { ...request, commandId, scope: request.scope ?? this.scope },
          this.scheduleCallOptions(),
        );
      } catch (error) {
        const mapped = toFlektorError(error, 'MIGRATION_UNSUPPORTED');
        if (mapped.deliveryState !== 'outcome_unknown') throw mapped;
        throw new FlektorError(
          mapped.code,
          mapped.message,
          {
            ...mapped.details,
            commandId,
            execution: request.execution,
          },
          {
            cause: error,
            scope: mapped.scope,
            contractVersion: mapped.contractVersion,
            ...(mapped.phase === undefined ? {} : { phase: mapped.phase }),
            ...(mapped.correlationId === undefined
              ? {}
              : { correlationId: mapped.correlationId }),
            ...(mapped.origin === undefined ? {} : { origin: mapped.origin }),
            ...(mapped.transportStatus === undefined
              ? {}
              : { transportStatus: mapped.transportStatus }),
            deliveryState: mapped.deliveryState,
          },
        );
      }
    });
  }

  async getMigrationReceipt(
    request: RuntimeScopedRequest<GetMigrationReceiptRequest>,
  ): Promise<MigrationReceipt> {
    return this.migrationCall(() =>
      this.client.getMigrationReceipt(
        { ...request, scope: request.scope ?? this.scope },
        this.scheduleCallOptions(),
      ),
    );
  }

  private scheduleCallOptions(): CallOptions | undefined {
    return this.timeoutMs === undefined
      ? undefined
      : { timeoutMs: this.timeoutMs };
  }

  private async scheduleCall<T>(request: () => Promise<T>): Promise<T> {
    this.ensureOpen();
    try {
      return await request();
    } catch (error) {
      throw toFlektorError(error, 'SCHEDULES_UNAVAILABLE');
    }
  }

  private async migrationCall<T>(request: () => Promise<T>): Promise<T> {
    this.ensureOpen();
    try {
      return await request();
    } catch (error) {
      throw toFlektorError(error, 'MIGRATION_UNSUPPORTED');
    }
  }

  async negotiate(
    required: readonly string[] = [],
  ): Promise<NegotiatedSession> {
    this.ensureOpen();
    try {
      const session = await negotiateSession(
        this.engine,
        this.timeoutMs === undefined
          ? {}
          : { callOptions: { timeoutMs: this.timeoutMs } },
      );
      const missing = required.filter(
        (capability) => !session.capabilities.includes(capability),
      );
      if (missing.length > 0)
        throw new FlektorError(
          'CONTRACT_INCOMPATIBLE',
          'required engine capabilities are unavailable',
          { missing },
        );
      return session;
    } catch (error) {
      throw toFlektorError(error, 'CONTRACT_INCOMPATIBLE');
    }
  }

  async validate(
    definition: WorkflowDefinition,
  ): Promise<Report<AuthoringDocument>> {
    const normalized = normalizeGraph(definition);
    if (!normalized)
      return isWorkflowExtensionDefinition(definition)
        ? { valid: true, diagnostics: [], structuralOnly: true }
        : preflightDocument(definition);
    const structural = preflightDocument(normalized.document);
    if (!structural.valid) return structural;
    try {
      const response = await this.client.validateGraphWorkflow(
        {
          scope: this.scope,
          requestId: uniqueId('validate'),
          document: normalized.document,
        },
        this.timeoutMs === undefined
          ? undefined
          : { timeoutMs: this.timeoutMs },
      );
      return {
        valid: response.valid ?? false,
        structuralOnly: response.structuralOnly ?? false,
        value: normalized.document,
        diagnostics: (response.diagnostics ?? []).map((diagnostic) => ({
          code: diagnostic.code,
          message: diagnostic.message,
          ...(diagnostic.path ? { path: diagnostic.path } : {}),
          ...(diagnostic.subject ? { subject: diagnostic.subject } : {}),
          severity:
            diagnostic.severity === 'warning' || diagnostic.severity === 'info'
              ? diagnostic.severity
              : 'error',
          source:
            diagnostic.source === 'sdk_preflight' ? 'sdk_preflight' : 'engine',
        })),
      };
    } catch (error) {
      throw toFlektorError(error, 'WORKFLOW_VALIDATION_FAILED');
    }
  }

  async register(
    definition: WorkflowDefinition,
    expectedDigest?: string,
  ): Promise<WorkflowRegistration> {
    this.ensureOpen();
    let normalized: ReturnType<typeof normalizeDefinition>;
    try {
      normalized = normalizeDefinition(definition);
      if (normalized.kind === 'graph') {
        const structural = preflightDocument(normalized.document);
        if (!structural.valid)
          throw new FlektorError(
            'INVALID_WORKFLOW',
            structural.diagnostics.map((item) => item.message).join('; '),
            { diagnostics: structural.diagnostics },
          );
      }
    } catch (error) {
      throw toFlektorError(error, 'INVALID_WORKFLOW');
    }
    try {
      if (normalized.kind === 'graph') {
        const response = await this.client.registerGraphWorkflow({
          scope: this.scope,
          requestId: uniqueId('register'),
          idempotencyKey: registrationIdempotencyKey(
            normalized.id,
            normalized.version,
          ),
          workflowId: normalized.id,
          version: normalized.version,
          document: normalized.document,
          ...(expectedDigest === undefined ? {} : { digest: expectedDigest }),
        });
        return registrationFromResponse(
          response,
          normalized.id,
          normalized.version,
          this.scope,
        );
      }
      if (expectedDigest !== undefined) {
        throw new FlektorError(
          'INVALID_WORKFLOW',
          'definition loaders must return graph workflow documents',
        );
      }
      const registerExtension = async (workerId: string) => {
        const response = await this.extensionClient.registerExtensionWorkflow(
          normalized.definition.registrationRequest({
            scope: this.scope as unknown as JsonObject,
            workerId,
            requestId: uniqueId('register'),
            idempotencyKey: registrationIdempotencyKey(
              normalized.id,
              normalized.version,
            ),
          }),
        );
        return registrationFromResponse(
          response,
          normalized.id,
          normalized.version,
          this.scope,
        );
      };
      if (this.isCodeWorkflowDefinition(normalized.definition)) {
        const manager = await this.codeActivationManager();
        return await manager.register(normalized.definition, registerExtension);
      }
      return registerExtension(this.workerId);
    } catch (error) {
      throw toFlektorError(error, 'WORKFLOW_REGISTRATION_FAILED');
    }
  }

  async unregisterWorkflow(
    workflowId: string,
    version: string,
  ): Promise<boolean> {
    this.ensureOpen();
    const response = await this.client.unregisterWorkflow(
      {
        scope: this.scope,
        workflowId,
        workflowVersion: version,
      },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
    return response.removed;
  }

  async registerOperator(
    definition: OperatorDefinition,
  ): Promise<OperatorRegistration> {
    throw new FlektorError(
      'OPERATOR_REGISTRATION_UNAVAILABLE',
      `Operator registration is not available through the control protocol: ${definition.id}`,
      { operatorId: definition.id },
    );
  }

  async listExecutions(query: ExecutionQuery = {}): Promise<ExecutionPage> {
    this.ensureOpen();
    return this.client.listExecutions(
      { ...query, scope: query.scope ?? this.scope },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
  }

  async searchExecutions(
    query: ExecutionVisibilityQuery = {},
  ): Promise<ExecutionVisibilityPage> {
    this.ensureOpen();
    return this.client.queryExecutions(
      {
        ...query,
        scope: query.scope ?? this.scope,
        pageSize: query.pageSize ?? 50,
      },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
  }

  async countExecutions(
    query: ExecutionVisibilityCountRequest = {},
  ): Promise<ExecutionVisibilityCount> {
    this.ensureOpen();
    return this.client.countExecutions(
      { ...query, scope: query.scope ?? this.scope },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
  }

  async previewBatch(
    request: Omit<PreviewBatchRequest, 'scope'> & {
      readonly scope?: Scope;
    },
  ): Promise<PreviewBatchResponse> {
    this.ensureOpen();
    return this.client.previewBatch(
      { ...request, scope: request.scope ?? this.scope },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
  }

  async applyBatch(
    request: Omit<ApplyBatchRequest, 'scope'> & {
      readonly scope?: Scope;
    },
  ): Promise<BatchCommandReceipt> {
    this.ensureOpen();
    return this.client.applyBatch(
      { ...request, scope: request.scope ?? this.scope },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
  }

  async getBatch(
    request: Omit<GetBatchRequest, 'scope'> & {
      readonly scope?: Scope;
    },
  ): Promise<GetBatchResponse> {
    this.ensureOpen();
    return this.client.getBatch(
      { ...request, scope: request.scope ?? this.scope },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
  }

  async pauseBatch(
    request: Omit<BatchControlRequest, 'scope'> & {
      readonly scope?: Scope;
    },
  ): Promise<BatchCommandReceipt> {
    this.ensureOpen();
    return this.client.pauseBatch(
      { ...request, scope: request.scope ?? this.scope },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
  }

  async resumeBatch(
    request: Omit<BatchControlRequest, 'scope'> & {
      readonly scope?: Scope;
    },
  ): Promise<BatchCommandReceipt> {
    this.ensureOpen();
    return this.client.resumeBatch(
      { ...request, scope: request.scope ?? this.scope },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
  }

  async cancelBatch(
    request: Omit<BatchControlRequest, 'scope'> & {
      readonly scope?: Scope;
    },
  ): Promise<BatchCommandReceipt> {
    this.ensureOpen();
    return this.client.cancelBatch(
      { ...request, scope: request.scope ?? this.scope },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
  }

  async getExecution(
    execution: ExecutionReference,
    scope: Scope = this.scope,
  ): Promise<ExecutionSnapshot> {
    this.ensureOpen();
    const detail = await this.client.getExecution(
      { scope, execution },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
    return snapshotFromDetail(detail, execution);
  }

  signal<T extends JsonValue>(
    execution: ExecutionReference,
    name: string,
    payload: T,
    options?: MessageOptions,
  ): Promise<SignalReceipt> {
    this.ensureOpen();
    return this.messages.signal(execution, name, payload, options);
  }

  query<T extends JsonValue, R extends JsonValue = JsonValue>(
    execution: ExecutionReference,
    name: string,
    payload: T,
    options?: QueryOptions,
  ): Promise<QueryResult<R>> {
    this.ensureOpen();
    return this.messages.query<T, R>(execution, name, payload, options);
  }

  update<T extends JsonValue>(
    execution: ExecutionReference,
    name: string,
    payload: T,
    options?: MessageOptions,
  ): Promise<UpdateReceipt> {
    this.ensureOpen();
    return this.messages.update(execution, name, payload, options);
  }

  updateResult<R extends JsonValue = JsonValue>(
    execution: ExecutionReference,
    updateId: string,
    options?: QueryOptions,
  ): Promise<UpdateResult<R>> {
    this.ensureOpen();
    return this.messages.updateResult<R>(execution, updateId, options);
  }

  async humanTasks(
    execution: ExecutionReference,
    scope: Scope = this.scope,
  ): Promise<readonly HumanTaskView[]> {
    this.ensureOpen();
    const response = await this.client.listHumanTasks(
      { scope, execution },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
    return MessageCodec.decode(
      response.tasksJson ?? '',
    ) as unknown as HumanTaskView[];
  }

  async pendingStatus(
    execution: ExecutionReference,
    scope: Scope = this.scope,
  ): Promise<PendingStatus> {
    this.ensureOpen();
    return this.client.getPendingExecutionStatus(
      { scope, execution },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
  }

  async holdPendingGate(
    options: Omit<HoldPendingGateRequest, 'scope'> & { scope?: Scope },
  ): Promise<ClientPendingGateReceipt> {
    this.ensureOpen();
    return this.client.holdPendingGate(
      {
        ...options,
        scope: options.scope ?? this.scope,
      } as HoldPendingGateRequest,
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
  }

  async releasePendingGate(
    options: Omit<ReleasePendingGateRequest, 'scope'> & { scope?: Scope },
  ): Promise<ClientPendingGateReceipt> {
    this.ensureOpen();
    return this.client.releasePendingGate(
      {
        ...options,
        scope: options.scope ?? this.scope,
      } as ReleasePendingGateRequest,
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
  }

  async timeline(query: TimelineQuery): Promise<TimelinePage> {
    this.ensureOpen();
    return this.client.listTimeline(
      { ...query, scope: query.scope ?? this.scope } as ListTimelineRequest,
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
  }

  async executionTrace(
    execution: ExecutionReference,
    scope: Scope = this.scope,
  ): Promise<JsonValue> {
    this.ensureOpen();
    const response = await this.client.getExecutionTrace(
      { scope, execution },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
    return JSON.parse(response.traceJson) as JsonValue;
  }

  async setCapture(
    options: Omit<SetCaptureRequest, 'scope'> & { readonly scope?: Scope },
  ): Promise<SetCaptureResponse> {
    this.ensureOpen();
    return this.client.setCapture(
      { ...options, scope: options.scope ?? this.scope } as SetCaptureRequest,
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
  }

  async explainReadiness(
    execution: ExecutionReference,
    options: { readonly node?: string; readonly scope?: Scope } = {},
  ): Promise<JsonValue> {
    this.ensureOpen();
    const response = await this.client.explainReadiness(
      {
        scope: options.scope ?? this.scope,
        execution,
        ...(options.node === undefined ? {} : { nodeId: options.node }),
      } as ExplainReadinessRequest,
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
    return JSON.parse(response.readinessJson) as JsonValue;
  }

  async controlReceipt(
    execution: ExecutionReference,
    commandId: string,
    scope: Scope = this.scope,
  ): Promise<CommandReceiptResult> {
    this.ensureOpen();
    if (!commandId.trim()) throw new TypeError('commandId is required');
    return this.client.getControlReceipt(
      { scope, execution, commandId },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
  }

  async publishEvent(
    options: EventPublishOptions,
  ): Promise<PublishEventResponse> {
    this.ensureOpen();
    return this.client.publishEvent(
      { ...options, scope: options.scope ?? this.scope },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
  }

  async registerSourceBinding(
    options: SourceBindingOptions,
  ): Promise<RegisterSourceBindingResponse> {
    this.ensureOpen();
    const {
      scope,
      sourceKind = 'http',
      revision = 1,
      enabled = true,
      ...binding
    } = options;
    return this.client.registerSourceBinding(
      {
        scope: scope ?? this.scope,
        binding: { ...binding, sourceKind, revision, enabled },
      },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
  }

  settlePromise(
    token: string,
    outcome: { readonly value: JsonValue } | { readonly error: PromiseError },
    options?: MessageOptions,
  ): Promise<PromiseReceipt> {
    this.ensureOpen();
    return this.messages.settlePromise(token, outcome, options);
  }

  getPromise<T extends JsonValue = JsonValue>(
    promise: PromiseRef,
    options?: QueryOptions,
  ): Promise<PromiseView<T>> {
    this.ensureOpen();
    return this.messages.getPromise<T>(promise, options);
  }

  async startNodeTest(
    options: StartNodeTestOptions,
  ): Promise<StartNodeTestResponse> {
    this.ensureOpen();
    return this.client.startNodeTest(
      { ...options, scope: options.scope ?? this.scope },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
  }

  async startNodeTestHandle(
    options: StartNodeTestOptions,
  ): Promise<NodeTestHandle> {
    this.ensureOpen();
    const scope = options.scope ?? this.scope;
    const responseTask = this.client.startNodeTest(
      { ...options, scope },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
    const resultAbort = new AbortController();
    const resultTask = responseTask.then((response) => {
      const execution = response.execution;
      if (!execution?.executionId)
        throw new FlektorError(
          'ENGINE_INVALID_RESPONSE',
          'engine response omitted node test execution reference',
        );
      if (resultAbort.signal.aborted)
        throw (
          resultAbort.signal.reason ??
          new FlektorError(
            'RUNTIME_CLOSED',
            'Flektor runtime is closed',
            undefined,
          )
        );
      return this.resultClient.takeExecutionResult(
        {
          scope,
          execution: {
            executionId: execution.executionId,
            ...(execution.runId === undefined
              ? {}
              : { runId: execution.runId }),
          },
        },
        { signal: resultAbort.signal },
      );
    });
    void resultTask.catch(() => undefined);
    let unregisterWait: () => void = () => undefined;
    try {
      unregisterWait = this.resultWaits.register({
        abort: resultAbort,
        promise: resultTask,
      });
      const response = await responseTask;
      const execution = response.execution;
      if (!execution?.executionId)
        throw new FlektorError(
          'ENGINE_INVALID_RESPONSE',
          'engine response omitted node test execution reference',
        );
      return new RemoteNodeTestHandle(
        this.client,
        scope,
        {
          executionId: execution.executionId,
          ...(execution.runId === undefined ? {} : { runId: execution.runId }),
        },
        this.timeoutMs,
        resultTask,
        resultAbort,
        unregisterWait,
      );
    } catch (error) {
      resultAbort.abort(error);
      unregisterWait();
      throw error;
    }
  }

  async exportReplay(
    execution: ExecutionReference,
    scope: Scope = this.scope,
  ): Promise<ReplayExport> {
    this.ensureOpen();
    return this.client.exportReplay(
      { scope, execution },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
  }

  async previewRestart(
    options: Omit<PreviewRestartRequest, 'scope'> & { scope?: Scope },
  ): Promise<PreviewRestartResponse> {
    this.ensureOpen();
    return this.client.previewRestart(
      { ...options, scope: options.scope ?? this.scope },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
  }

  async restartAsNew(
    options: Omit<RestartAsNewRequest, 'scope'> & { scope?: Scope },
  ): Promise<RestartReceipt> {
    this.ensureOpen();
    return this.client.restartAsNew(
      { ...options, scope: options.scope ?? this.scope },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
  }

  async previewReset(
    options: Omit<PreviewResetRequest, 'scope'> & { scope?: Scope },
  ): Promise<PreviewResetResponse> {
    this.ensureOpen();
    return this.client.previewReset(
      { ...options, scope: options.scope ?? this.scope } as PreviewResetRequest,
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
  }

  async resetToPoint(
    options: Omit<ResetToPointRequest, 'scope'> & { scope?: Scope },
  ): Promise<RestartReceipt> {
    this.ensureOpen();
    return this.client.resetToPoint(
      { ...options, scope: options.scope ?? this.scope },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    );
  }

  async evaluatePolicyBatch(
    request: JsonObject & { readonly scope?: Scope },
  ): Promise<JsonObject> {
    this.ensureOpen();
    return (await this.client.evaluatePolicyBatch(
      { ...request, scope: request.scope ?? this.scope },
      this.timeoutMs === undefined ? undefined : { timeoutMs: this.timeoutMs },
    )) as JsonObject;
  }

  async start(request: StartExecutionRequest): Promise<ExecutionHandle> {
    this.ensureOpen();
    if (request.signal?.aborted) throw cancellationError();
    let reference: {
      id: string;
      version?: string;
      versionTag?: string;
      scope?: Pick<Scope, 'project' | 'environment'>;
    };
    try {
      reference = workflowReference(request.workflow);
    } catch (error) {
      throw toFlektorError(error, 'EXECUTION_START_FAILED');
    }
    let resultAbort: AbortController | undefined;
    try {
      const scope =
        reference.scope === undefined
          ? (request.scope ?? this.scope)
          : {
              organization: this.scope.organization,
              project: reference.scope.project,
              environment: reference.scope.environment,
            };
      const executionId = request.executionId ?? uniqueId('flektor');
      const runId = request.runId ?? 'run-0';
      const requestId = request.requestId?.trim() || uniqueId('request');
      const idempotencyKey =
        request.idempotencyKey?.trim() || uniqueId('idempotency');
      resultAbort = new AbortController();
      const resultPromise = this.resultClient.takeExecutionResult(
        { scope, execution: { executionId, runId } },
        { signal: resultAbort.signal },
      );
      void resultPromise.catch(() => undefined);
      const unregisterWait = this.resultWaits.register({
        abort: resultAbort,
        promise: resultPromise,
      });
      const response = await this.client.startExecution(
        {
          scope,
          input: request.input,
          featureDecisionCatalogDigest:
            this.session.featureDecisionCatalogDigest,
          featureDecisionSnapshot:
            request.featureDecisionSnapshot ?? EMPTY_FEATURE_DECISION_SNAPSHOT,
          ...(request.profile === undefined
            ? {}
            : { profile: request.profile }),
          workflowId: reference.id,
          ...(reference.version === undefined
            ? {}
            : { workflowVersion: reference.version }),
          ...(reference.versionTag === undefined
            ? {}
            : { workflowVersionTag: reference.versionTag }),
          requestId,
          executionId,
          runId,
          collectResult: true,
          ...(request.includeNodeOutputs === true
            ? { includeNodeOutputs: true }
            : {}),
          ...(request.timeoutMs === undefined
            ? {}
            : { timeoutMs: request.timeoutMs }),
          idempotencyKey,
        },
        request.signal === undefined ? undefined : { signal: request.signal },
      );
      const execution = response.execution;
      if (!execution)
        throw new FlektorError(
          'ENGINE_INVALID_RESPONSE',
          'Engine did not return an execution reference',
          undefined,
        );
      return new RemoteExecutionHandle(
        this.client,
        scope,
        execution,
        reference,
        requestId,
        idempotencyKey,
        this.timeoutMs,
        resultPromise,
        resultAbort,
        unregisterWait,
      );
    } catch (error) {
      resultAbort?.abort();
      throw toFlektorError(error, 'EXECUTION_START_FAILED');
    }
  }

  async close(): Promise<void> {
    if (this.shared.closePromise) return this.shared.closePromise;
    this.shared.closed = true;
    const pending = this.resultWaits.abortAll(
      new FlektorError(
        'RUNTIME_CLOSED',
        'Flektor runtime is closed',
        undefined,
      ),
    );
    this.shared.closePromise = Promise.all([
      this.resultWaits.settle(this.closeTimeoutMs, pending),
      this.closeCodeWorkers(),
    ]).then(() => undefined);
    return this.shared.closePromise;
  }

  private async closeCodeWorkers(): Promise<void> {
    try {
      await this.shared.codeWorkers?.close();
    } finally {
      await this.shared.codeLogs?.settle();
    }
  }

  private async codeActivationManager(): Promise<CodeActivationWorkerManager> {
    if (this.shared.codeWorkers === undefined) {
      const { CodeActivationWorkerManager } = await import(
        './code-activation-worker.js'
      );
      this.shared.codeWorkers ??= new CodeActivationWorkerManager(
        this.engine,
        this.shared.codeLogs?.write,
      );
    }
    return this.shared.codeWorkers;
  }

  private isCodeWorkflowDefinition(
    definition: WorkflowExtensionDefinition,
  ): definition is WorkflowExtensionDefinition & CodeWorkflowDefinition {
    const candidate = definition as WorkflowExtensionDefinition & {
      readonly manifest?: unknown;
      readonly run?: unknown;
    };
    return (
      typeof candidate.run === 'function' &&
      candidate.manifest !== null &&
      typeof candidate.manifest === 'object'
    );
  }

  private ensureOpen(): void {
    if (this.shared.closed)
      throw new FlektorError(
        'RUNTIME_CLOSED',
        'Flektor runtime is closed',
        undefined,
      );
  }
}

class RemoteExecutionHandle implements ExecutionHandle {
  readonly executionId: string;
  private resultConsumed = false;
  private closed = false;
  private resultTask: Promise<TakeExecutionResultResponse> | undefined;
  private resultAbort: AbortController | undefined;
  private unregisterWait: (() => void) | undefined;
  private readonly messages: MessageOperations;
  constructor(
    private readonly client: FlektorControlClient,
    private readonly scope: Scope,
    private readonly execution: { executionId: string; runId?: string },
    private readonly workflow: { id: string; version?: string },
    private readonly requestId: string,
    private readonly idempotencyKey: string,
    private readonly timeoutMs: number | undefined,
    resultTask: Promise<TakeExecutionResultResponse> | undefined,
    resultAbort: AbortController | undefined,
    unregisterWait: (() => void) | undefined,
  ) {
    this.executionId = execution.executionId;
    this.messages = new MessageOperations(
      client,
      scope,
      timeoutMs,
      execution as ExecutionReference,
    );
    this.resultTask = resultTask;
    this.resultAbort = resultAbort;
    this.unregisterWait = unregisterWait;
  }

  signal<T extends JsonValue>(
    name: string,
    payload: T,
    options?: MessageOptions,
  ): Promise<SignalReceipt> {
    return this.messages.signalForHandle(name, payload, options);
  }

  query<T extends JsonValue, R extends JsonValue = JsonValue>(
    name: string,
    payload: T,
    options?: QueryOptions,
  ): Promise<QueryResult<R>> {
    return this.messages.queryForHandle<T, R>(name, payload, options);
  }

  update<T extends JsonValue>(
    name: string,
    payload: T,
    options?: MessageOptions,
  ): Promise<UpdateReceipt> {
    return this.messages.updateForHandle(name, payload, options);
  }

  async snapshot(): Promise<ExecutionSnapshot> {
    try {
      const detail = await this.client.getExecution(
        {
          scope: this.scope,
          execution: this.execution,
        },
        this.timeoutMs === undefined
          ? undefined
          : { timeoutMs: this.timeoutMs },
      );
      const summary = detail.summary;
      const output = decodeBase64Json(detail.outputJson);
      const diagnostics = decodeBase64Json(detail.redactedViewJson);
      return {
        executionId: this.execution.executionId,
        runId: this.execution.runId ?? '1',
        workflowId: summary?.workflowId ?? this.workflow.id,
        workflowVersion:
          summary?.workflowVersion ?? this.workflow.version ?? '',
        status: normalizeExecutionStatus(summary?.status ?? 'unknown'),
        ...(summary?.revision === undefined
          ? {}
          : { revision: BigInt(summary.revision) }),
        ...(output === undefined ? {} : { output }),
        ...(diagnostics === undefined ? {} : { diagnostics }),
        ...(detail.definition === undefined
          ? {}
          : { definition: detail.definition }),
        ...(detail.runtimeProfile === undefined
          ? {}
          : { runtimeProfile: detail.runtimeProfile }),
      };
    } catch (error) {
      throw toFlektorError(error, 'EXECUTION_LOOKUP_FAILED');
    }
  }

  async status(): Promise<ExecutionStatusSnapshot> {
    const snapshot = await this.snapshot();
    return {
      executionId: snapshot.executionId,
      status: snapshot.status,
      ...(snapshot.revision === undefined
        ? {}
        : { revision: snapshot.revision }),
    };
  }

  async result(): Promise<ExecutionResult> {
    if (this.closed)
      throw new FlektorError('EXECUTION_CLOSED', 'execution handle is closed', {
        executionId: this.execution.executionId,
      });
    if (this.resultConsumed)
      throw new FlektorError(
        'EXECUTION_RESULT_CONSUMED',
        'Execution result can only be consumed once',
        { executionId: this.execution.executionId },
      );
    this.resultConsumed = true;
    const resultTask = this.resultTask;
    const resultAbort = this.resultAbort;
    if (!resultTask)
      throw new FlektorError(
        'EXECUTION_RESULT_UNAVAILABLE',
        'Execution has no terminal result subscription',
        { executionId: this.execution.executionId },
      );
    try {
      const response = await resultTask;
      const rawStatus = response.status.toLowerCase();
      if (!isTerminalStatus(rawStatus) && rawStatus !== 'unknown')
        throw new FlektorError(
          'ENGINE_INVALID_RESPONSE',
          'engine returned a nonterminal execution result',
        );
      const status = normalizeExecutionStatus(rawStatus);
      const encodedError = response.errorEnvelopeJson;
      const directError = (response as unknown as { errorEnvelope?: JsonValue })
        .errorEnvelope;
      const hasEncodedError =
        encodedError !== undefined &&
        encodedError !== null &&
        encodedError !== '' &&
        !(encodedError instanceof Uint8Array && encodedError.length === 0);
      const rawError = !hasEncodedError
        ? (directError ?? undefined)
        : decodeTerminalBase64Json(encodedError, 'error envelope');
      const semanticError =
        rawError === undefined
          ? undefined
          : FlektorError.fromEnvelope(rawError);
      if (semanticError?.scope === 'sdk') throw semanticError;
      const error =
        semanticError ??
        (status === 'succeeded' ||
        status === 'completed' ||
        status === 'short_circuited'
          ? undefined
          : new FlektorError(
              'WORKFLOW_FAILED',
              response.errorMessage ||
                `Execution ended with ${response.status}`,
              undefined,
              { scope: 'engine' },
            ));
      const output = decodeTerminalBase64Json(
        response.resultJson,
        'execution result',
      );
      const fallbackOutput = (response as unknown as { result?: JsonValue })
        .result;
      const trace = decodeTerminalTrace(response.traceJson);
      const revision = (
        response as TakeExecutionResultResponse & {
          readonly revision?: Int64Input;
        }
      ).revision;
      if (
        (status === 'succeeded' ||
          status === 'completed' ||
          status === 'short_circuited') &&
        output === undefined &&
        fallbackOutput === undefined
      )
        throw new FlektorError(
          'ENGINE_INVALID_RESPONSE',
          'engine response omitted execution result',
        );
      return {
        executionId: this.execution.executionId,
        runId: this.execution.runId ?? 'run-0',
        workflowId: this.workflow.id,
        workflowVersion: this.workflow.version ?? '',
        status,
        requestId: this.requestId,
        idempotencyKey: this.idempotencyKey,
        ...(revision === undefined
          ? {}
          : { revision: normalizeRuntimeInt64(revision) }),
        ...(output === undefined && fallbackOutput === undefined
          ? {}
          : { output: output ?? fallbackOutput }),
        ...(error === undefined ? {} : { error }),
        ...(trace === undefined ? {} : { trace }),
      };
    } catch (error) {
      if (
        resultAbort?.signal.aborted &&
        resultAbort.signal.reason instanceof Error
      )
        throw resultAbort.signal.reason;
      throw toFlektorError(error, 'EXECUTION_LOOKUP_FAILED');
    } finally {
      this.releaseResultWait();
    }
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.resultConsumed = true;
    this.resultAbort?.abort(
      new FlektorError('EXECUTION_CLOSED', 'execution handle is closed', {
        executionId: this.execution.executionId,
      }),
    );
    this.releaseResultWait();
  }

  private releaseResultWait(): void {
    this.resultAbort?.abort();
    this.unregisterWait?.();
    this.resultTask = undefined;
    this.resultAbort = undefined;
    this.unregisterWait = undefined;
  }

  async *events(
    options: EventStreamOptions = {},
  ): AsyncIterable<ExecutionEvent> {
    let cursor =
      options.afterCursor === undefined
        ? 0n
        : normalizeRuntimeInt64(options.afterCursor);
    let firstSnapshot = true;
    let reconnectAttempts = 0;
    try {
      for (;;) {
        const request = {
          scope: this.scope,
          execution: this.execution,
          afterCursor: cursor,
          ...(options.nodeIds === undefined
            ? {}
            : { nodeIds: options.nodeIds }),
          ...(options.eventKinds === undefined
            ? {}
            : { eventKinds: options.eventKinds }),
        };
        let terminal = false;
        try {
          for await (const event of this.client.watchExecution(
            request,
            options.signal === undefined
              ? undefined
              : { signal: options.signal },
          )) {
            if (options.signal?.aborted) return;
            const eventCursor =
              event.cursor === undefined
                ? firstSnapshot
                  ? cursor
                  : undefined
                : normalizeRuntimeInt64(event.cursor);
            const isTerminal = event.terminal?.status !== undefined;
            if (
              eventCursor !== undefined &&
              eventCursor <= cursor &&
              !isTerminal &&
              !firstSnapshot
            )
              continue;
            if (eventCursor !== undefined) cursor = eventCursor;
            if (isTerminal) terminal = true;
            if (
              eventCursor === undefined &&
              event.terminal?.status === undefined &&
              !firstSnapshot
            )
              continue;
            firstSnapshot = false;
            reconnectAttempts = 0;
            yield {
              ...(eventCursor === undefined ? {} : { cursor: eventCursor }),
              ...(event.observedAt === undefined
                ? {}
                : { observedAt: event.observedAt }),
              ...(event.snapshot === undefined
                ? {}
                : { snapshot: event.snapshot }),
              ...(event.timeline === undefined
                ? {}
                : { timeline: event.timeline }),
              ...(event.command === undefined
                ? {}
                : { command: event.command }),
              ...(event.terminal === undefined
                ? {}
                : {
                    terminal: {
                      ...event.terminal,
                      status: normalizeExecutionStatus(event.terminal.status),
                    },
                  }),
              ...(event.terminal?.status === undefined
                ? {}
                : { status: normalizeExecutionStatus(event.terminal.status) }),
            };
          }
        } catch (error) {
          if (options.signal?.aborted) return;
          const streamError = toFlektorError(error, 'EVENT_STREAM_FAILED');
          if (
            !isRetryableEventStreamFailure(streamError) ||
            reconnectAttempts >= 3
          )
            throw streamError;
          reconnectAttempts += 1;
          if (
            !(await waitForPoll(
              25 * 2 ** (reconnectAttempts - 1),
              options.signal,
            ))
          )
            return;
          continue;
        }
        if (terminal) return;
        const detail = await this.client.getExecution({
          scope: this.scope,
          execution: this.execution,
        });
        if (isTerminalStatus(detail.summary?.status ?? '')) return;
        if (!(await waitForPoll(undefined, options.signal))) return;
      }
    } catch (error) {
      throw toFlektorError(error, 'EVENT_STREAM_FAILED');
    }
  }

  pause(reason: string): Promise<ExecutionStatusSnapshot> {
    return this.submitControl({
      action: 'pause',
      reason,
    });
  }

  resume(reason: string): Promise<ExecutionStatusSnapshot> {
    return this.submitControl({
      action: 'resume',
      reason,
    });
  }

  cancel(reason: string): Promise<ExecutionStatusSnapshot> {
    return this.submitControl({
      action: 'cancel',
      reason,
    });
  }

  terminate(reason: string): Promise<ExecutionStatusSnapshot> {
    return this.submitControl({
      action: 'terminate',
      reason,
    });
  }

  async control(action: ExecutionControlAction): Promise<CommandReceiptResult> {
    try {
      const detail = await this.client.getExecution(
        {
          scope: this.scope,
          execution: this.execution,
        },
        this.timeoutMs === undefined
          ? undefined
          : { timeoutMs: this.timeoutMs },
      );
      return await this.client.submitControl(
        {
          scope: this.scope,
          execution: this.execution,
          commandId: uniqueId('command'),
          expectedRevision: normalizeRuntimeInt64(detail.summary?.revision),
          reason: action.reason,
          action,
        },
        this.timeoutMs === undefined
          ? undefined
          : { timeoutMs: this.timeoutMs },
      );
    } catch (error) {
      throw toFlektorError(error, 'EXECUTION_CONTROL_FAILED');
    }
  }

  private async submitControl(
    action: ExecutionControlAction,
  ): Promise<ExecutionStatusSnapshot> {
    try {
      const detail = await this.client.getExecution(
        {
          scope: this.scope,
          execution: this.execution,
        },
        this.timeoutMs === undefined
          ? undefined
          : { timeoutMs: this.timeoutMs },
      );
      const receipt = await this.client.submitControl(
        {
          scope: this.scope,
          execution: this.execution,
          commandId: uniqueId('command'),
          expectedRevision: normalizeRuntimeInt64(detail.summary?.revision),
          reason: action.reason,
          action,
        },
        this.timeoutMs === undefined
          ? undefined
          : { timeoutMs: this.timeoutMs },
      );
      const updated = await this.client.getExecution(
        {
          scope: this.scope,
          execution: this.execution,
        },
        this.timeoutMs === undefined
          ? undefined
          : { timeoutMs: this.timeoutMs },
      );
      return {
        executionId: this.executionId,
        status: normalizeExecutionStatus(
          updated.summary?.status ?? receipt.status,
        ),
        revision: BigInt(receipt.appliedRevision || '0'),
      };
    } catch (error) {
      throw toFlektorError(error, 'EXECUTION_CONTROL_FAILED');
    }
  }
}

class RemoteNodeTestHandle implements NodeTestHandle {
  readonly executionId: string;
  readonly execution: ControlExecutionRef;
  private resultConsumed = false;
  private closed = false;
  private resultTask: Promise<TakeExecutionResultResponse> | undefined;
  private resultAbort: AbortController | undefined;
  private unregisterWait: (() => void) | undefined;

  constructor(
    private readonly client: FlektorControlClient,
    private readonly scope: Scope,
    execution: ControlExecutionRef,
    private readonly timeoutMs: number | undefined,
    resultTask: Promise<TakeExecutionResultResponse>,
    resultAbort: AbortController,
    unregisterWait: () => void,
  ) {
    this.executionId = execution.executionId;
    this.execution = execution;
    this.resultTask = resultTask;
    this.resultAbort = resultAbort;
    this.unregisterWait = unregisterWait;
  }

  async status(): Promise<ExecutionStatusSnapshot> {
    try {
      const detail = await this.client.getExecution(
        { scope: this.scope, execution: this.execution },
        this.timeoutMs === undefined
          ? undefined
          : { timeoutMs: this.timeoutMs },
      );
      return {
        executionId: this.executionId,
        status: normalizeExecutionStatus(detail.summary?.status ?? 'unknown'),
        ...(detail.summary?.revision === undefined
          ? {}
          : { revision: BigInt(detail.summary.revision) }),
      };
    } catch (error) {
      throw toFlektorError(error, 'EXECUTION_LOOKUP_FAILED');
    }
  }

  async cancel(reason: string): Promise<CommandReceipt> {
    try {
      const detail = await this.client.getExecution(
        { scope: this.scope, execution: this.execution },
        this.timeoutMs === undefined
          ? undefined
          : { timeoutMs: this.timeoutMs },
      );
      return await this.client.submitControl(
        {
          scope: this.scope,
          execution: this.execution,
          commandId: uniqueId('node-test-cancel'),
          expectedRevision: normalizeRuntimeInt64(detail.summary?.revision),
          reason,
          action: { action: 'cancel' },
        },
        this.timeoutMs === undefined
          ? undefined
          : { timeoutMs: this.timeoutMs },
      );
    } catch (error) {
      throw toFlektorError(error, 'EXECUTION_CONTROL_FAILED');
    }
  }

  async result(): Promise<NodeTestResult> {
    if (this.closed)
      throw new FlektorError('EXECUTION_CLOSED', 'node test handle is closed', {
        executionId: this.executionId,
      });
    if (this.resultConsumed)
      throw new FlektorError(
        'EXECUTION_RESULT_CONSUMED',
        'Node test result can only be consumed once',
        { executionId: this.executionId },
      );
    this.resultConsumed = true;
    const resultTask = this.resultTask;
    const resultAbort = this.resultAbort;
    if (!resultTask)
      throw new FlektorError(
        'EXECUTION_RESULT_UNAVAILABLE',
        'node test handle has no terminal result subscription',
        { executionId: this.executionId },
      );
    try {
      const response = await resultTask;
      const status = response.status.toLowerCase();
      if (!isTerminalStatus(status) && status !== 'timed_out')
        throw new FlektorError(
          'ENGINE_INVALID_RESPONSE',
          'engine returned a nonterminal node test result',
        );
      const decoded = decodeTerminalBase64Json(
        response.resultJson,
        'node test result',
      );
      if (!isJsonObjectValue(decoded))
        throw new FlektorError(
          'ENGINE_INVALID_RESPONSE',
          'engine returned a malformed node test result',
        );
      const resultStatus = decoded.status;
      const resolvedInput = decoded.resolvedInput;
      const output = decoded.output;
      const attempts = decoded.attempts;
      const durationMs = decoded.durationMs;
      const redactedFields = decoded.redactedFields;
      if (
        typeof decoded.nodeId !== 'string' ||
        typeof decoded.operation !== 'string' ||
        typeof resultStatus !== 'string' ||
        resultStatus.toLowerCase() !== status ||
        !isJsonObjectValue(resolvedInput) ||
        !isJsonObjectValue(output) ||
        typeof attempts !== 'number' ||
        typeof durationMs !== 'number' ||
        !Array.isArray(redactedFields) ||
        redactedFields.some((field) => typeof field !== 'string')
      )
        throw new FlektorError(
          'ENGINE_INVALID_RESPONSE',
          'engine returned a malformed node test result',
        );
      const error = isJsonObjectValue(decoded.error)
        ? FlektorError.fromEnvelope(decoded.error)
        : decoded.error == null
          ? null
          : (() => {
              throw new FlektorError(
                'ENGINE_INVALID_RESPONSE',
                'engine returned a malformed node test error',
              );
            })();
      return {
        nodeId: decoded.nodeId,
        operation: decoded.operation,
        status,
        resolvedInput,
        output,
        attempts,
        durationMs,
        error,
        redactedFields: redactedFields as string[],
      };
    } catch (error) {
      if (
        resultAbort?.signal.aborted &&
        resultAbort.signal.reason instanceof Error
      )
        throw resultAbort.signal.reason;
      throw toFlektorError(error, 'EXECUTION_RESULT_LOOKUP_FAILED');
    } finally {
      this.releaseResultWait();
    }
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    this.resultConsumed = true;
    this.resultAbort?.abort(
      new FlektorError('EXECUTION_CLOSED', 'node test handle is closed', {
        executionId: this.executionId,
      }),
    );
    this.releaseResultWait();
  }

  private releaseResultWait(): void {
    this.resultAbort?.abort();
    this.unregisterWait?.();
    this.resultTask = undefined;
    this.resultAbort = undefined;
    this.unregisterWait = undefined;
  }
}

function isJsonObjectValue(value: unknown): value is JsonObject {
  return typeof value === 'object' && value !== null && !Array.isArray(value);
}

function snapshotFromDetail(
  detail: ExecutionDetail,
  execution: ExecutionReference,
): ExecutionSnapshot {
  const summary = detail.summary;
  const output = decodeBase64Json(detail.outputJson);
  const diagnostics = decodeBase64Json(detail.redactedViewJson);
  return {
    executionId: execution.executionId,
    runId: execution.runId ?? '1',
    workflowId: summary?.workflowId ?? '',
    workflowVersion: summary?.workflowVersion ?? '',
    status: normalizeExecutionStatus(summary?.status ?? 'unknown'),
    ...(summary?.revision === undefined
      ? {}
      : { revision: BigInt(summary.revision) }),
    ...(output === undefined ? {} : { output }),
    ...(diagnostics === undefined ? {} : { diagnostics }),
    ...(detail.definition === undefined
      ? {}
      : { definition: detail.definition }),
    ...(detail.runtimeProfile === undefined
      ? {}
      : { runtimeProfile: detail.runtimeProfile }),
  };
}

function normalizeDefinition(definition: WorkflowDefinition):
  | {
      readonly kind: 'graph';
      readonly id: string;
      readonly version: string;
      readonly document: AuthoringDocument;
    }
  | {
      readonly kind: 'extension';
      readonly id: string;
      readonly version: string;
      readonly definition: WorkflowExtensionDefinition;
    } {
  const graph = normalizeGraph(definition);
  if (graph) {
    return {
      kind: 'graph',
      id: graph.document.workflow.id,
      version: graph.version,
      document: graph.document,
    };
  }
  if (!isWorkflowExtensionDefinition(definition))
    throw new TypeError(
      'Workflow definition must be a graph document or an installed workflow module definition',
    );
  if (!definition.id.trim() || !definition.version.trim())
    throw new TypeError('Workflow id and version must not be empty');
  return {
    kind: 'extension',
    id: definition.id.trim(),
    version: definition.version.trim(),
    definition,
  };
}

function registrationFromResponse(
  response: {
    readonly workflowId?: string;
    readonly workflowVersion?: string;
    readonly digest?: string;
    readonly status?: string;
    readonly duplicate?: boolean;
    readonly outcome?: string;
  },
  fallbackId: string,
  fallbackVersion: string,
  scope: Scope,
): WorkflowRegistration {
  if (!response.digest)
    throw new FlektorError(
      'ENGINE_INVALID_RESPONSE',
      'Engine did not return the authoritative workflow digest',
      undefined,
    );
  return {
    workflowId: response.workflowId ?? fallbackId,
    workflowVersion: response.workflowVersion ?? fallbackVersion,
    reference: WorkflowRef.version(
      response.workflowId ?? fallbackId,
      response.workflowVersion ?? fallbackVersion,
      scope.project,
      scope.environment,
    ),
    digest: response.digest,
    status: response.status ?? 'registered',
    duplicate: response.duplicate ?? false,
    outcome:
      response.outcome ?? (response.duplicate ? 'Deduplicated' : 'Created'),
  };
}

function normalizeRuntimeInt64(
  value: Int64Input | undefined,
  fallback = 0n,
): bigint {
  const minimum = -(1n << 63n);
  const maximum = (1n << 64n) - 1n;
  const checked = (candidate: bigint): bigint => {
    if (candidate < minimum || candidate > maximum)
      throw new RangeError('64-bit integer is outside the supported range');
    return candidate;
  };
  if (value === undefined) return fallback;
  if (typeof value === 'bigint') return checked(value);
  if (typeof value === 'number') {
    if (!Number.isSafeInteger(value))
      throw new RangeError('64-bit integer numbers must be safe integers');
    return checked(BigInt(value));
  }
  if (!/^[+-]?\d+$/.test(value.trim()))
    throw new TypeError('64-bit integer strings must be decimal integers');
  return checked(BigInt(value));
}

function isTerminalStatus(status: string): boolean {
  return [
    'succeeded',
    'completed',
    'failed',
    'cancelled',
    'terminated',
    'compensated',
    'short_circuited',
  ].includes(status.toLowerCase());
}

function decodeBase64Json(
  value: string | Uint8Array | undefined,
): JsonValue | undefined {
  if (value === undefined || value.length === 0) return undefined;
  try {
    if (value instanceof Uint8Array)
      return JSON.parse(new TextDecoder().decode(value)) as JsonValue;
    const binary = atob(value);
    const bytes = Uint8Array.from(binary, (character) =>
      character.charCodeAt(0),
    );
    return JSON.parse(new TextDecoder().decode(bytes)) as JsonValue;
  } catch {
    return undefined;
  }
}

function decodeTerminalBase64Json(
  value: unknown,
  field: string,
): JsonValue | undefined {
  if (value === undefined || value === null || value === '') return undefined;
  try {
    if (value instanceof Uint8Array)
      return JSON.parse(
        new TextDecoder('utf-8', { fatal: true }).decode(value),
      ) as JsonValue;
    if (typeof value !== 'string')
      throw new TypeError('expected base64 text or bytes');
    const binary = atob(value);
    const bytes = Uint8Array.from(binary, (character) =>
      character.charCodeAt(0),
    );
    return JSON.parse(
      new TextDecoder('utf-8', { fatal: true }).decode(bytes),
    ) as JsonValue;
  } catch (cause) {
    throw new FlektorError(
      'ENGINE_INVALID_RESPONSE',
      `engine returned an invalid ${field}`,
      undefined,
      {
        cause,
      },
    );
  }
}

function decodeTerminalTrace(value: unknown): JsonValue | undefined {
  if (value === undefined || value === null || value === '') return undefined;
  try {
    if (typeof value !== 'string') throw new TypeError('expected JSON text');
    return JSON.parse(value) as JsonValue;
  } catch (cause) {
    throw new FlektorError(
      'ENGINE_INVALID_RESPONSE',
      'engine returned an invalid execution trace',
      undefined,
      {
        cause,
      },
    );
  }
}

function normalizeGraph(definition: WorkflowDefinition):
  | {
      readonly document: AuthoringDocument;
      readonly version: string;
    }
  | undefined {
  if (isWorkflowExtensionDefinition(definition)) return undefined;
  if (isWorkflow(definition))
    return {
      document: definition.toJSON(),
      version: '1.0.0',
    };
  if (isAuthoringDocument(definition))
    return {
      document: definition,
      version: '1.0.0',
    };
  if (
    typeof definition !== 'object' ||
    definition === null ||
    !('document' in definition)
  )
    return undefined;
  const document = isWorkflow(definition.document)
    ? definition.document.toJSON()
    : definition.document;
  return {
    document,
    version: definition.version ?? '1.0.0',
  };
}

const BUNDLED_CONNECTOR_NAMES: ReadonlySet<string> =
  new Set<BundledConnectorName>([
    'http',
    'cache',
    'data-validation',
    'decision-table',
  ]);

function isConnectorPort(
  connector: BundledConnector | JsonObject,
): connector is JsonObject {
  return typeof connector !== 'string' && 'adapter' in connector;
}

function selectBundledConnectors(options: HostOptions): JsonObject[] {
  const selected = (options.connectors ?? [])
    .filter((connector) => !isConnectorPort(connector))
    .map((connector) =>
      typeof connector === 'string'
        ? { name: connector }
        : (connector as JsonObject),
    );
  const names = new Set<string>();
  for (const { name } of selected) {
    if (typeof name !== 'string' || !BUNDLED_CONNECTOR_NAMES.has(name))
      throw new FlektorError(
        'INVALID_INPUT',
        `connectors accepts these names: ${[...BUNDLED_CONNECTOR_NAMES].join(', ')}`,
        { path: 'connectors' },
      );
    if (names.has(name))
      throw new FlektorError(
        'INVALID_INPUT',
        `connector ${name} is selected more than once`,
        { path: 'connectors' },
      );
    names.add(name);
  }
  if (selected.length > 0 && options.connectorProfile !== undefined)
    throw new FlektorError(
      'INVALID_INPUT',
      'select connectors by name or with connectorProfile, not with both',
      { path: 'connectors' },
    );
  return selected;
}

/** The profile that the application, its component project or its connectors ask for. */
async function selectNativeProfile(
  bootstrap: ComponentBootstrapOptions | undefined,
  usesBundledConnectors: boolean,
): Promise<ManagedNativeProfile> {
  const declared =
    bootstrap?.project === undefined
      ? bootstrap?.profile
      : (await import('./native-runtime.js')).runtimeProfile(bootstrap);
  if (usesBundledConnectors && declared === 'runtime')
    throw new FlektorError(
      'CAPABILITY_UNAVAILABLE',
      'the connectors that ship with the SDK require the service profile',
      { capability: 'service connector profile' },
    );
  return declared ?? (usesBundledConnectors ? 'service' : 'runtime');
}

function validateNativeProfileHostOptions(
  options: HostOptions,
  profile: ManagedNativeProfile,
): void {
  if (profile === 'service') return;
  if (options.observability?.otlp != null)
    throw new FlektorError(
      'CAPABILITY_UNAVAILABLE',
      'OTLP telemetry requires the service profile',
      { capability: 'telemetry-otlp' },
    );
  const connectorProfile = options.connectorProfile;
  if (
    connectorProfile !== undefined &&
    (hasProfileItems(connectorProfile.packages) ||
      hasProfileItems(connectorProfile.bindings) ||
      hasProfileItems(connectorProfile.providerSettings))
  )
    throw new FlektorError(
      'OPERATOR_UNAVAILABLE',
      'service connectors require the service profile',
      { kind: 'service connector profile' },
    );
}

function hasProfileItems(value: JsonValue | undefined): boolean {
  if (Array.isArray(value)) return value.length > 0;
  return typeof value === 'object' && value !== null
    ? Object.keys(value).length > 0
    : false;
}

/** @internal Test seam for the logical profile's workflow validation policy. */
export function enforceNativeProfile(
  runtime: Worker,
  profile: ManagedNativeProfile,
): Worker {
  if (profile === 'service') return runtime;
  return new Proxy(runtime, {
    get(target, property) {
      if (property === 'validate') {
        return async (
          definition: WorkflowDefinition,
        ): Promise<ValidationReport> => {
          const match = decimalExpressionPath(definition);
          if (match === undefined) return target.validate(definition);
          const normalized = normalizeGraph(definition);
          return {
            ...(normalized === undefined ? {} : { value: normalized.document }),
            valid: false,
            diagnostics: [
              {
                code: 'expression_feature_unavailable',
                message: '$decimal expressions require the service profile',
                path: match,
                severity: 'error',
                source: 'sdk_preflight',
              },
            ],
          };
        };
      }
      if (property === 'register') {
        return async (
          definition: WorkflowDefinition,
          expectedDigest?: string,
        ): Promise<WorkflowRegistration> => {
          const match = decimalExpressionPath(definition);
          if (match !== undefined)
            throw new FlektorError(
              'INVALID_WORKFLOW',
              '$decimal expressions require the service profile',
              {
                diagnostics: [
                  {
                    code: 'expression_feature_unavailable',
                    message: '$decimal expressions require the service profile',
                    path: match,
                    severity: 'error',
                    source: 'sdk_preflight',
                  },
                ],
              },
            );
          return target.register(definition, expectedDigest);
        };
      }
      const value = Reflect.get(target, property, target) as unknown;
      return typeof value === 'function' ? value.bind(target) : value;
    },
  });
}

function decimalExpressionPath(
  definition: WorkflowDefinition,
): string | undefined {
  const graph = normalizeGraph(definition);
  if (graph === undefined) return undefined;
  return findDecimalExpression(graph.document, 'document');
}

function findDecimalExpression(
  value: unknown,
  path: string,
): string | undefined {
  if (Array.isArray(value)) {
    for (let index = 0; index < value.length; index += 1) {
      const match = findDecimalExpression(value[index], `${path}[${index}]`);
      if (match !== undefined) return match;
    }
    return undefined;
  }
  if (typeof value !== 'object' || value === null) return undefined;
  for (const [key, nested] of Object.entries(value)) {
    const nestedPath = `${path}.${key}`;
    if (key.toLowerCase() === '$decimal') return nestedPath;
    const match = findDecimalExpression(nested, nestedPath);
    if (match !== undefined) return match;
  }
  return undefined;
}

function workflowReference(value: StartExecutionRequest['workflow']): {
  id: string;
  version?: string;
  versionTag?: string;
  scope?: Pick<Scope, 'project' | 'environment'>;
} {
  if (typeof value === 'string') return reference(value);
  if (typeof value === 'object' && value !== null && 'workflowId' in value)
    return reference(
      value.workflowId,
      'workflowVersion' in value ? value.workflowVersion : value.version,
      'versionTag' in value ? value.versionTag : undefined,
      'namespace' in value && 'environment' in value
        ? { project: value.namespace, environment: value.environment }
        : undefined,
    );
  if (typeof value === 'object' && value !== null && 'id' in value)
    return reference(value.id, value.version);
  throw new TypeError('Workflow reference must include a workflow id');
}

function reference(
  id: unknown,
  version?: unknown,
  versionTag?: unknown,
  scope?: Pick<Scope, 'project' | 'environment'>,
): {
  id: string;
  version?: string;
  versionTag?: string;
  scope?: Pick<Scope, 'project' | 'environment'>;
} {
  if (typeof id !== 'string' || !id.trim())
    throw new TypeError('Workflow reference id must not be empty');
  if (version !== undefined && versionTag !== undefined)
    throw new TypeError(
      'Workflow reference must select a version or version tag',
    );
  if (version !== undefined && (typeof version !== 'string' || !version.trim()))
    throw new TypeError('Workflow reference version must not be empty');
  if (
    versionTag !== undefined &&
    (typeof versionTag !== 'string' || !versionTag.trim())
  )
    throw new TypeError('Workflow reference version tag must not be empty');
  return {
    id: id.trim(),
    ...(version === undefined ? {} : { version: version.trim() }),
    ...(versionTag === undefined ? {} : { versionTag: versionTag.trim() }),
    ...(scope === undefined ? {} : { scope }),
  };
}

function isWorkflow(value: unknown): value is Workflow {
  return (
    typeof value === 'object' &&
    value !== null &&
    typeof (value as Workflow).toJSON === 'function'
  );
}

function isAuthoringDocument(value: unknown): value is AuthoringDocument {
  return (
    typeof value === 'object' &&
    value !== null &&
    'workflow' in value &&
    'nodes' in value
  );
}

function isWorkflowExtensionDefinition(
  value: unknown,
): value is WorkflowExtensionDefinition {
  return (
    typeof value === 'object' &&
    value !== null &&
    typeof (value as WorkflowExtensionDefinition).id === 'string' &&
    typeof (value as WorkflowExtensionDefinition).version === 'string' &&
    typeof (value as WorkflowExtensionDefinition).registrationRequest ===
      'function'
  );
}

function uniqueId(prefix: string): string {
  const random = globalThis.crypto?.randomUUID?.();
  return `${prefix}-${random ?? `${Date.now().toString(36)}-${Math.random().toString(36).slice(2)}`}`;
}

function registrationIdempotencyKey(id: string, version: string): string {
  return `register:${id}:${version}`;
}

function toFlektorError(
  error: unknown,
  fallbackCode: FlektorErrorCode,
): FlektorError {
  if (error instanceof FlektorError) return error;
  const candidate = error as
    | {
        code?: unknown;
        details?: unknown;
        scope?: unknown;
        contractVersion?: unknown;
        phase?: unknown;
        node?: unknown;
        correlationId?: unknown;
        origin?: unknown;
        transportStatus?: unknown;
        deliveryState?: unknown;
      }
    | undefined;
  const rawCode =
    typeof candidate?.code === 'string' && candidate.code.trim()
      ? candidate.code
      : fallbackCode;
  const message = error instanceof Error ? error.message : String(error);
  const origin = candidate?.origin;
  const safeOrigin =
    typeof origin === 'object' &&
    origin !== null &&
    typeof (origin as { namespace?: unknown }).namespace === 'string' &&
    typeof (origin as { code?: unknown }).code === 'string'
      ? {
          namespace: (origin as { namespace: string }).namespace,
          code: (origin as { code: string }).code,
        }
      : undefined;
  const deliveryState =
    candidate?.deliveryState === 'not_sent' ||
    candidate?.deliveryState === 'outcome_unknown'
      ? candidate.deliveryState
      : undefined;
  return new FlektorError(rawCode, message, candidate?.details, {
    cause: error,
    ...(typeof candidate?.scope === 'string' ? { scope: candidate.scope } : {}),
    ...(typeof candidate?.contractVersion === 'string'
      ? { contractVersion: candidate.contractVersion }
      : {}),
    ...(typeof candidate?.phase === 'string' ? { phase: candidate.phase } : {}),
    ...(typeof candidate?.node === 'string' ? { node: candidate.node } : {}),
    ...(typeof candidate?.correlationId === 'string'
      ? { correlationId: candidate.correlationId }
      : {}),
    ...(safeOrigin === undefined ? {} : { origin: safeOrigin }),
    ...(typeof candidate?.transportStatus === 'number'
      ? { transportStatus: candidate.transportStatus }
      : {}),
    ...(deliveryState === undefined ? {} : { deliveryState }),
  });
}

function cancellationError(): FlektorError {
  return new FlektorError('CANCELLED', 'Operation was cancelled');
}

function isRetryableEventStreamFailure(error: FlektorError): boolean {
  if (error.scope !== 'sdk' || error.deliveryState !== 'outcome_unknown')
    return false;
  return error.retryable || error.transportStatus === 14;
}

function waitForPoll(
  remaining?: number,
  signal?: AbortSignal,
): Promise<boolean> {
  return new Promise((resolve) => {
    if (signal?.aborted) {
      resolve(false);
      return;
    }
    const timer = setTimeout(
      () => {
        cleanup();
        resolve(true);
      },
      Math.min(25, remaining ?? 25),
    );
    const onAbort = () => {
      clearTimeout(timer);
      cleanup();
      resolve(false);
    };
    const cleanup = () => signal?.removeEventListener('abort', onAbort);
    signal?.addEventListener('abort', onAbort, { once: true });
  });
}
