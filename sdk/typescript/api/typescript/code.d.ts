/** Public facade for the optional Code SDK subpath. */
import { GenMessage, GenService } from "@bufbuild/protobuf/codegenv2";
import { Cr as WorkflowRegistrationResponseSchema, Sr as Scope } from "./index-<chunk>.js";
import { Message } from "@bufbuild/protobuf";
import { t as Flektor } from "./session-<chunk>.js";
import { K as WorkflowRegistration } from "./runtime-<chunk>.js";
import { dt as WorkflowExtensionDefinition, ft as WorkflowExtensionRegistration, pt as WorkflowRef } from "./bridge-<chunk>.js";
import { i as JsonValue, n as JsonObject } from "./index-<chunk>.js";
import { A as WorkflowContextOptions, C as WorkflowLogRecord, D as CodeContext, E as WorkflowRuntimeAdapter, F as WorkflowFutureLimits, I as defaultCodeFutureLimits, L as futureTreeToWire, M as WorkflowClient, N as CodeCombinatorError, O as CodeContextOptions, P as CodeFutureLimits, R as validateFutureTree, S as WorkflowHandlerManifest, T as WorkflowRun, _ as DurableFutureTree, a as workflow, b as WorkflowDefinition, c as CodeHandlerManifest, d as CodePortExecution, f as CodePortLimits, g as CodeWorkflowManifest, h as CodeWorkflowDefinition, i as defineCodeWorkflow, j as WorkflowTarget, k as CodeTarget, l as CodeLogRecord, m as CodeRuntimeAdapter, n as MAX_AWAKEABLE_TTL_MS, o as ActivityDefinition, p as CodePortScope, r as activity, s as CodeExecutionRef, t as CodeFuture, u as CodePortCallContext, v as ServiceInvocationTarget, w as WorkflowManifest, x as WorkflowHandlerDefinition, y as ValueOrFailure } from "./code-<chunk>.js";
import { t as WorkerActivation } from "./worker-<chunk>.js";
export declare const DEFAULT_CODE_PORT_LIMITS: CodePortLimits;
export declare class CodePortError extends Error {
  readonly code: string;
  readonly details: JsonValue | undefined;
  readonly retryable: boolean | undefined;
  readonly terminal: boolean | undefined;
  constructor(error: {
    readonly code: string;
    readonly message: string;
    readonly details?: JsonValue;
    readonly retryable?: boolean;
    readonly terminal?: boolean;
    readonly cause?: unknown;
  });
}
export declare class CodeVersionUnsupportedError extends Error {
  readonly details: {
    readonly changeId: string;
    readonly journaled: number;
    readonly minSupported: number;
    readonly maxSupported: number;
  };
  readonly code = "CODE_VERSION_UNSUPPORTED";
  constructor(details: {
    readonly changeId: string;
    readonly journaled: number;
    readonly minSupported: number;
    readonly maxSupported: number;
  });
}
export declare const CODE_WORKER_PROTOCOL = "durable-code-worker-v3";
export declare const CODE_WORKER_CAPABILITY = "durable-code-worker-v3";
export declare const CODE_WORKER_LIMITS: {
  readonly maxCommands: 256;
  readonly maxBoundaries: 64;
  readonly maxHistory: 100000;
  readonly maxInlineBytes: number;
  readonly maxBatchBytes: number;
  readonly maxIdentifierBytes: 256;
  readonly maxVersionChangeIdBytes: 128;
};
type CodeScope = {
  organizationId: string;
  projectId: string;
  environment: string;
};
type CodeInvocationIdentity = {
  scope: CodeScope;
  execution: CodeExecutionRef;
  nodeId: string;
  attempt: number;
  invocationId: string;
  idempotencyKey: string;
};
type CodePayload = {
  kind: 'inline';
  bytes: number[];
  contentType: string;
} | {
  kind: 'blob';
  reference: JsonObject;
};
type CodeBoundaryInvocation = {
  boundaryId: string;
  invocationId: string;
  handler: string;
  input: CodePayload;
};
type CodeWorkerErrorCategory = 'retryable' | 'terminal' | 'cancelled' | 'deadline' | 'size' | 'digest' | 'stale_fence' | 'unavailable' | 'pausable' | 'invalid';
type CodeWorkerError = {
  code: string;
  category: CodeWorkerErrorCategory;
  message: string;
  retryable: boolean;
  terminal: boolean;
  details?: JsonObject;
};
type CodeVersionDecision = {
  changeId: string;
  version: number;
  commandIndex: number;
};
type CodeBoundaryOutcome = {
  boundaryId: string;
  invocationId: string;
  result: CodePayload | null;
  error: CodeWorkerError | null;
  resultDigest: string;
};
type CodeProgressState = 'running' | 'suspended' | 'completed';
type CodeProgress = {
  state: CodeProgressState;
  nextCommandIndex: number;
  waitKey: string | null;
  output: CodePayload | null;
  error: CodeWorkerError | null;
};
type CodeCommand = {
  index: number;
  name: string;
  boundaryId: string | null;
  payload: JsonValue;
  requiredCapabilities: string[];
};
type CodeCommandBatch = {
  baseCommandIndex: number;
  commands: CodeCommand[];
  boundaries: CodeBoundaryOutcome[];
  versionDecisions: CodeVersionDecision[];
  progress: CodeProgress;
  observedCursor: number;
  resultDigest: string;
};
type CodeNotificationResult = {
  type: 'value';
  bytes: number[];
  contentType: string;
} | {
  type: 'void';
} | {
  type: 'failure';
  code: string;
  message: string;
  retryable: boolean;
};
type CodeNotification = {
  completionId: number;
  result: CodeNotificationResult;
};
type CodeInvocationRequest = {
  identity: CodeInvocationIdentity;
  activationId: string;
  workflowId: string;
  workflowVersion: string;
  documentDigest: string;
  manifestDigest: string;
  entrypoint: string;
  language: string;
  now: string;
  input: CodePayload;
  replayCommands: CodeCommand[];
  notifications: CodeNotification[];
  boundaryHistory: CodeBoundaryOutcome[];
  versionHistory: CodeVersionDecision[];
  observedCursor: number;
  deadlineAt: string | null;
  traceContext: JsonObject | null;
  cancellationRequested: boolean;
};
type CodeWorkerBoundaryAdapter = {
  boundary: <T extends JsonValue>(name: string, input: JsonValue, handler: (input: JsonValue) => T | Promise<T>) => Promise<T>;
  outcomes: () => readonly CodeBoundaryOutcome[];
};
export declare function codeInlineJson(value: JsonValue): CodePayload;
export declare function createCodeInvocationIdentity(scope: CodeScope, execution: CodeExecutionRef, nodeId: string, attempt: number): CodeInvocationIdentity;
export declare function createCodeBoundaryId(identity: CodeInvocationIdentity, boundaryId: string): string;
export declare function createCodeBoundaryOutcome(boundaryId: string, invocationId: string, result: CodePayload): CodeBoundaryOutcome;
export declare function createCompletedCodeProgress(output: CodePayload): CodeProgress;
export declare function createCodeWorkerBoundaryAdapter(identity: CodeInvocationIdentity, history: readonly CodeBoundaryOutcome[], run: (name: string) => CodeFuture | Promise<CodeFuture>): CodeWorkerBoundaryAdapter;
export declare function createCodeCommandBatch(baseCommandIndex: number, commands: CodeCommand[], boundaries: CodeBoundaryOutcome[], progress: CodeProgress, observedCursor: number, versionDecisions?: CodeVersionDecision[]): CodeCommandBatch;
export declare function encodeCodeInvocation(request: CodeInvocationRequest): Uint8Array;
export declare function decodeCodeInvocation(bytes: Uint8Array): CodeInvocationRequest;
/** Decode a Code task carried by a common Worker activation. */
export declare function decodeCodeActivation(activation: Pick<WorkerActivation, 'activationId' | 'task'>): CodeInvocationRequest;
export declare function encodeCodeCommandBatch(batch: CodeCommandBatch): Uint8Array;
export declare function decodeCodeCommandBatch(bytes: Uint8Array): CodeCommandBatch;
export declare function validateCodeInvocationRequest(value: unknown): asserts value is CodeInvocationRequest;
export declare function validateCodeInvocationIdentity(value: unknown): asserts value is CodeInvocationIdentity;
export declare function validateCodeCommandBatch(value: unknown): asserts value is CodeCommandBatch;
/**
 * @generated from message flektor.code.v1.RegisterWorkflowRequest
 */
type RegisterWorkflowRequest = Message<"flektor.code.v1.RegisterWorkflowRequest"> & {
  /**
   * @generated from field: flektor.control.v1.Scope scope = 1;
   */
  scope?: Scope | undefined;
  /**
   * @generated from field: string request_id = 2;
   */
  requestId: string;
  /**
   * @generated from field: string idempotency_key = 3;
   */
  idempotencyKey: string;
  /**
   * @generated from field: string workflow_id = 4;
   */
  workflowId: string;
  /**
   * @generated from field: string workflow_version = 5;
   */
  workflowVersion: string;
  /**
   * @generated from field: bytes manifest_json = 6;
   */
  manifestJson: Uint8Array;
  /**
   * @generated from field: string digest = 7;
   */
  digest: string;
  /**
   * @generated from field: string worker_id = 8;
   */
  workerId: string;
  /**
   * @generated from field: bytes source_ref_json = 9;
   */
  sourceRefJson: Uint8Array;
  /**
   * @generated from field: bytes artifact_json = 10;
   */
  artifactJson: Uint8Array;
};
/**
 * Describes the message flektor.code.v1.RegisterWorkflowRequest.
 * Use `create(RegisterWorkflowRequestSchema)` to create a new message.
 */
export declare const RegisterWorkflowRequestSchema: GenMessage<RegisterWorkflowRequest>;
/**
 * @generated from service flektor.code.v1.CodeService
 */
export declare const CodeService: GenService<{
  /**
   * @generated from rpc flektor.code.v1.CodeService.RegisterWorkflow
   */
  registerWorkflow: {
    methodKind: "unary";
    input: typeof RegisterWorkflowRequestSchema;
    output: typeof WorkflowRegistrationResponseSchema;
  };
}>;
export { type ActivityDefinition, type CodeBoundaryInvocation, type CodeBoundaryOutcome, CodeCombinatorError, type CodeCommand, type CodeCommandBatch, CodeContext, CodeContext as WorkflowContext, type CodeContextOptions, type CodeExecutionRef, CodeFuture, type CodeFutureLimits, type CodeHandlerManifest, type CodeInvocationIdentity, type CodeInvocationRequest, type CodeLogRecord, type CodeNotification, type CodeNotificationResult, type CodePayload, type CodePortCallContext, type CodePortExecution, type CodePortLimits, type CodePortScope, type CodeProgress, type CodeProgressState, type CodeRuntimeAdapter, type CodeScope, type CodeTarget, type CodeWorkerBoundaryAdapter, type CodeWorkerError, type CodeWorkerErrorCategory, type CodeWorkflowDefinition, type CodeWorkflowManifest, type DurableFutureTree, Flektor, MAX_AWAKEABLE_TTL_MS, type ServiceInvocationTarget, type ValueOrFailure, WorkflowClient, type WorkflowContextOptions, type WorkflowDefinition, type WorkflowExtensionDefinition, type WorkflowExtensionRegistration, type WorkflowFutureLimits, type WorkflowHandlerDefinition, type WorkflowHandlerManifest, type WorkflowLogRecord, type WorkflowManifest, WorkflowRef, type WorkflowRegistration, type WorkflowRun, type WorkflowRuntimeAdapter, type WorkflowTarget, activity, defaultCodeFutureLimits, defineCodeWorkflow, futureTreeToWire, validateFutureTree, workflow };