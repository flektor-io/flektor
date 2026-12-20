import { i as JsonValue, n as JsonObject } from "./index-<chunk>.js";
import { n as NativeBridgeProfile, r as PreparedBridge, t as ManagedNativeProfile } from "./native-<chunk>.js";
import { Nt as Workflow, Ut as ExecutionStatus } from "./runtime-<chunk>.js";
import { Ar as AuthoringDocument } from "./index-<chunk>.js";
import { h as CodeWorkflowDefinition } from "./code-<chunk>.js";
type HandlerReply = {
  readonly kind: 'output';
  readonly value: JsonValue;
} | {
  readonly kind: 'failure';
  readonly code: string;
};
/** Deterministic replies consumed by a real engine operator activation. */
export declare class Handler {
  private readonly replies;
  private constructor();
  static sequence(handlers: readonly Handler[]): Handler;
  static output(value: JsonValue): Handler;
  static fail(code: string): Handler;
  toJSON(): readonly HandlerReply[];
}
type ComponentBootstrap = {
  readonly project?: string;
  readonly componentCache?: string;
  readonly offline?: boolean;
  readonly profile?: ManagedNativeProfile;
};
type TestSessionOptions = {
  readonly handlers?: Readonly<Record<string, Handler>>;
  readonly secrets?: Readonly<Record<string, string>>;
  readonly seed?: number;
  readonly bootstrap?: ComponentBootstrap;
  readonly signal?: AbortSignal;
};
type TestWorkflowRegistration = {
  readonly registrationId: string;
  readonly workflowId: string;
  readonly workflowVersion: string;
  readonly kind?: 'graph' | 'code';
  readonly digest?: string;
};
type TestExecutionRef = {
  readonly executionId: string;
  readonly runId: string;
};
type TestExecutionResult = {
  readonly executionId: string;
  readonly runId: string;
  readonly workflowId: string;
  readonly workflowVersion: string;
  readonly status: ExecutionStatus;
  readonly requestId: string;
  readonly idempotencyKey: string;
  readonly revision: bigint;
  readonly output?: JsonValue;
  readonly trace: JsonValue;
};
type TestHandlerDelivery = {
  readonly nodeId: string;
  readonly execution: TestExecutionRef;
  readonly invocationId: string;
  readonly idempotencyKey: string;
  readonly attempt: number;
  readonly output?: JsonObject;
  readonly errorCode?: string;
};
type BridgeInfo = {
  readonly bridge: string;
  readonly abiVersion: number;
  readonly abiMinor: number;
  readonly contractVersion: string;
  readonly sdkVersion: string;
  readonly hostVersion: string;
  readonly sourceRevision: string;
  readonly targetTriple: string;
  readonly profile: string;
  readonly capabilities: readonly string[];
  readonly maxOptionsBytes: number;
};
type BridgeHandle = object;
type TestSessionBridgeHandle = object;
interface NativeBridge {
  info(): BridgeInfo;
  supportsTestSessions(): boolean;
  start(options: Uint8Array): Promise<BridgeHandle>;
  cancelStart(startupId: string): void;
  read(kind: 'endpoint' | 'token' | 'admin_endpoint' | 'admin_token', handle: BridgeHandle): string;
  supportsWorkflowCircuitBreakerControl?(): boolean;
  workflowCircuitBreakerControl?(handle: BridgeHandle, request: Uint8Array): Promise<unknown>;
  stop(handle: BridgeHandle, deadlineMs: number): Promise<void>;
  free(handle: BridgeHandle): void;
  createTestSession(options: Uint8Array): TestSessionBridgeHandle;
  dispatchTestSession(handle: TestSessionBridgeHandle, request: Uint8Array): unknown;
  dispatchTestSessionAsync(handle: TestSessionBridgeHandle, request: Uint8Array): Promise<unknown>;
  freeTestSession(handle: TestSessionBridgeHandle): void;
}
type NativeBridgeDependencies = {
  readonly assetRoot: string;
  readonly target: string;
  readonly sdkVersion: string;
  readonly loadBridge: (library: string) => NativeBridge;
  readonly prepareRuntime?: (bootstrap?: ComponentBootstrap, signal?: AbortSignal, profile?: NativeBridgeProfile) => Promise<PreparedBridge>;
};
declare function startNativeTestSession(configuration: unknown, bootstrap?: ComponentBootstrap, signal?: AbortSignal, dependencies?: NativeBridgeDependencies): Promise<{
  dispatch(request: unknown): unknown;
  dispatchAsync(request: unknown): Promise<unknown>;
  close(): void;
}>;
type TestBridge = Awaited<ReturnType<typeof startNativeTestSession>>;
/** Manual clock backed by the same timer queues used by the Rust runtime. */
export declare class TestClock {
  private readonly bridge;
  private readonly drive;
  constructor(bridge: TestBridge, drive: (request: JsonObject) => Promise<unknown>);
  get now(): string;
  get pendingTimers(): number;
  advance(milliseconds: number): Promise<void>;
  advanceToNextTimer(): Promise<void>;
}
/** A workflow handle driven by the native engine test session. */
export declare class TestExecution {
  private readonly bridge;
  readonly execution: TestExecutionRef;
  constructor(bridge: TestBridge, execution: TestExecutionRef);
  result(): Promise<TestExecutionResult>;
}
export declare class TestSession {
  private readonly bridge;
  readonly clock: TestClock;
  private closed;
  private readonly codeWorkflows;
  private readonly codeExecutor;
  private driveQueue;
  private constructor();
  static start(options?: TestSessionOptions): Promise<TestSession>;
  register<Input extends JsonValue, Output extends JsonValue>(workflow: Workflow | AuthoringDocument | CodeWorkflowDefinition<Input, Output>): Promise<TestWorkflowRegistration>;
  start(registration: TestWorkflowRegistration, input: JsonObject): Promise<TestExecution>;
  runUntilIdle(): Promise<void>;
  deliverTwice(execution: TestExecution, nodeId: string): Promise<readonly [TestHandlerDelivery, TestHandlerDelivery]>;
  dropResultOnce(execution: TestExecution, nodeId: string): Promise<void>;
  publishEvent(execution: TestExecution, name: string, correlationId: string, payloadValue: JsonObject): Promise<void>;
  signal(execution: TestExecution, name: string, correlationId: string, payloadValue: JsonObject): Promise<void>;
  completeHumanTask(execution: TestExecution, taskId: string, completion: JsonObject): Promise<void>;
  close(): Promise<void>;
  private requireOpen;
  private drive;
  private driveWithCode;
  private executeCodeActivation;
}
export type { TestExecutionRef, TestExecutionResult, TestHandlerDelivery, TestSessionOptions, TestWorkflowRegistration };