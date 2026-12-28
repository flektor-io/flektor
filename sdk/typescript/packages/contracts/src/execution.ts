import type {
  PersistenceCapabilities,
  RequiredCapability,
} from './capabilities.js';
import type {
  DurationMs,
  JsonObject,
  JsonValue,
  MaybePromise,
  PortCallContext,
  TimestampMs,
} from './common.js';
import type { Job } from './queue.js';
import type {
  ControlReceiptCommit,
  ControlReceiptClaim,
  ControlReceiptClaimOutcome,
  ControlReceiptClaimRequest,
  ControlReceiptIdentity,
  ControlReceiptRecord,
} from './control-receipts.js';
import type {
  PendingGate,
  PendingGateHoldRequest,
  PendingGateReleaseRequest,
  PendingGateReceipt,
} from './pending-gates.js';
import type {
  EventEnvelope,
  ExecutionEvent,
  ExecutionEventPage,
  StateMutationSummary,
} from './durable-events.js';
import type { WorkflowRegistryStoreOperations } from './workflow-registry.js';

export type ExecutionRef = {
  readonly executionId: string;
  readonly runId?: string;
  readonly workflowId?: string;
};

export type ExecutionView = {
  readonly execution: ExecutionRef;
  readonly revision: number;
  readonly status: string;
  readonly data: JsonObject;
  readonly timeline?: readonly JsonObject[];
};

export type FeatureDecisionSnapshot = JsonObject & {
  readonly schemaVersion: number;
  readonly contextFingerprint: string;
  readonly resolvedAt: string;
  readonly decisions: readonly JsonObject[];
  readonly fingerprint: string;
};

export type StartRequest = {
  readonly execution: ExecutionRef;
  readonly input: JsonValue;
  readonly workflowId?: string;
  readonly idempotencyKey?: string;
  readonly workflowVersion?: string;
  readonly rustView?: JsonObject;
};

export type InvocationReceipt = {
  readonly execution: ExecutionRef;
  readonly revision: number;
  readonly duplicate: boolean;
};

export type NormalizedTransition<T = JsonValue> = {
  readonly transitionId: string;
  readonly execution: ExecutionRef;
  readonly invocationId?: string;
  readonly fencingToken?: string;
  readonly expectedRevision: number;
  readonly view: ExecutionView;
  readonly jobs?: readonly Job[];
  readonly events?: readonly EventEnvelope[];
  readonly stateMutation?: StateMutationSummary;
  readonly controlReceipt?: ControlReceiptCommit;
  readonly value: T;
};

export type TransitionDelta = {
  readonly transitionId: string;
  readonly execution: ExecutionRef;
  readonly expectedRevision: number;
  readonly revision: number;
  readonly value: JsonValue;
};

export type TransitionCommit = {
  readonly execution: ExecutionRef;
  readonly revision: number;
  readonly duplicate: boolean;
  readonly value?: JsonValue;
};

export type SuccessfulExecutionRef = {
  readonly execution: ExecutionRef;
  readonly finishedAt: TimestampMs;
};

export type NodeClaimRequest = {
  readonly execution: ExecutionRef;
  readonly node: string;
  readonly invocationId: string;
  readonly generation: number;
  readonly ownerId: string;
  readonly fencingToken?: string;
  readonly now: TimestampMs;
  readonly leaseDurationMs: DurationMs;
};

export type NodeClaimRenewal = {
  readonly execution: ExecutionRef;
  readonly invocationId: string;
  readonly ownerId: string;
  readonly fencingToken: string;
  readonly now: TimestampMs;
  readonly leaseDurationMs: DurationMs;
};

export type NodeClaim = NodeClaimRequest & {
  readonly expiresAt: TimestampMs;
};

export type RetentionMarks = {
  readonly retainUntil?: TimestampMs;
  readonly safeSequence?: number;
};

export type PurgeScope = 'journalOnly' | 'resultAndJournal' | 'everything';

export type PurgeReport = {
  readonly scope: PurgeScope;
  readonly alreadyAbsent: boolean;
  readonly removed: number;
};

export type WorkflowRegistryDecision = {
  readonly registration: JsonObject;
  readonly outcome: 'Created' | 'Deduplicated';
};

export interface ExecutionStore extends WorkflowRegistryStoreOperations {
  capabilities?(): PersistenceCapabilities;
  registerWorkflow?(
    context: PortCallContext,
    record: JsonObject,
  ): MaybePromise<WorkflowRegistryDecision>;
  lookupWorkflow?(
    context: PortCallContext,
    scope: JsonObject,
    definitionId: string,
    selector: JsonValue,
  ): MaybePromise<JsonObject | undefined>;
  load(
    context: PortCallContext,
    execution: ExecutionRef,
  ): MaybePromise<ExecutionView | undefined>;
  pendingGate?(
    context: PortCallContext,
    execution: ExecutionRef,
  ): MaybePromise<PendingGate | undefined>;
  holdPendingGate?(
    context: PortCallContext,
    request: PendingGateHoldRequest,
  ): MaybePromise<PendingGateReceipt>;
  releasePendingGate?(
    context: PortCallContext,
    request: PendingGateReleaseRequest,
  ): MaybePromise<PendingGateReceipt>;
  listExecutions?(
    context: PortCallContext,
    workflowId: string | undefined,
    statuses: readonly string[],
    limit: number,
  ): MaybePromise<readonly ExecutionView[]>;
  start(
    context: PortCallContext,
    request: StartRequest,
  ): MaybePromise<InvocationReceipt>;
  commit(
    context: PortCallContext,
    transition: NormalizedTransition<void>,
  ): MaybePromise<TransitionCommit>;
  lookupControlReceipt?(
    context: PortCallContext,
    identity: ControlReceiptIdentity,
  ): MaybePromise<ControlReceiptRecord | undefined>;
  claimControlReceipt?(
    context: PortCallContext,
    request: ControlReceiptClaimRequest,
  ): MaybePromise<ControlReceiptClaimOutcome>;
  renewControlReceiptClaim?(
    context: PortCallContext,
    claim: ControlReceiptClaim,
    leaseMs: number,
  ): MaybePromise<ControlReceiptClaim | undefined>;
  persistControlReceipt?(
    context: PortCallContext,
    claim: ControlReceiptClaim,
    receipt: readonly number[],
  ): MaybePromise<void>;
  releaseControlReceiptClaim?(
    context: PortCallContext,
    claim: ControlReceiptClaim,
  ): MaybePromise<void>;
  commitDelta?(
    context: PortCallContext,
    delta: TransitionDelta,
  ): MaybePromise<TransitionCommit>;
  lastSuccessfulExecution?(
    context: PortCallContext,
    workflowId: string,
    from: TimestampMs,
    until: TimestampMs,
  ): MaybePromise<SuccessfulExecutionRef | undefined>;
  replayEvents?(
    context: PortCallContext,
    execution: ExecutionRef,
  ): MaybePromise<readonly ExecutionEvent[]>;
  replayEventsPage?(
    context: PortCallContext,
    execution: ExecutionRef,
    afterSequence: number | undefined,
    limit: number,
  ): MaybePromise<ExecutionEventPage>;
  commitBatch?(
    context: PortCallContext,
    transitions: readonly NormalizedTransition<void>[],
  ): MaybePromise<readonly TransitionCommit[]>;
  claim?(
    context: PortCallContext,
    request: NodeClaimRequest,
  ): MaybePromise<NodeClaim | undefined>;
  renewClaim?(
    context: PortCallContext,
    request: NodeClaimRenewal,
  ): MaybePromise<NodeClaim | undefined>;
  releaseClaim?(
    context: PortCallContext,
    execution: ExecutionRef,
    invocationId: string,
    ownerId: string,
    fencingToken: string,
  ): MaybePromise<void>;
  sweepOutbox?(context: PortCallContext): MaybePromise<number>;
  retentionMarks?(
    context: PortCallContext,
    execution: ExecutionRef,
  ): MaybePromise<RetentionMarks | undefined>;
  compactJournal?(
    context: PortCallContext,
    execution: ExecutionRef,
    safeSequence: number,
  ): MaybePromise<number>;
  purgeExecution?(
    context: PortCallContext,
    execution: ExecutionRef,
    scope: PurgeScope,
  ): MaybePromise<PurgeReport>;
}

export type ExecutionStoreRequirement = {
  readonly capabilities?: readonly RequiredCapability[];
};
