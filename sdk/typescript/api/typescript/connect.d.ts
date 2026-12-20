import { At as ExecutionDetail, C as ApiKeyAuthProviderOptions, Ct as ControlInfoRequest, D as OidcPkceAuthProviderOptions, Dn as PreviewRestartResponse, E as OidcPkceAuthProvider, En as PreviewRestartRequest, Ft as ExportReplayRequest, Hn as RestartDeriveSelector, Ht as GetControlReceiptRequest, It as ExportReplayResponse, Jn as Scope, Mn as PublishEventResponse, Mt as ExecutionSummary, O as OidcPkceAuthorizeContext, S as ApiKeyAuthProvider, St as ControlExecutionRef, T as AuthProvider, Tn as PreviewResetResponse, Un as RestartReceipt, Vn as RestartAsNewRequest, Wt as GetExecutionRequest, _ as RetryClock, _r as ValidationDiagnostic, an as ListExecutionsRequest, ar as SubmitControlRequest, b as RetryingRpcTransport, br as WorkflowRegistrationResponse, bt as CommandReceipt, dt as RpcClientError, en as GraphWorkflowRegistration, g as NodeConnectTransportOptions, gr as ValidateGraphWorkflowRequest, h as ConnectRpcTransportOptions, in as Int64Input, ir as StartNodeTestResponse, jn as PublishEventRequest, ln as ListTimelineRequest, lr as TimelineEntry, lt as CallOptions, m as ConnectRpcTransport, nr as StartExecutionResponse, on as ListExecutionsResponse, rn as HumanPrincipal, rr as StartNodeTestRequest, un as ListTimelineResponse, ut as MemoryTransport, v as RetryPolicy, vr as ValidationReportResponse, vt as CallContext, w as ApiKeySource, wn as PreviewResetRequest, wt as ControlInfoResponse, x as RetryingRpcTransportOptions, xn as PluginPackageSummary, xr as normalizeInt64, xt as ControlAction, y as RetryPolicyOptions, yr as WatchExecutionRequest, zn as ResetToPointRequest } from "./index-<chunk>.js";
import { a as WorkerError, c as WorkerReceipt, i as WorkerCompletion, n as WorkerActivationFrame, o as WorkerFlowControl, r as WorkerActivationReference, s as WorkerHello, t as WorkerActivation } from "./worker-<chunk>.js";
import { i as JsonValue } from "./index-<chunk>.js";
import { a as FlektorPluginDataClient, i as FlektorPluginClient, n as FlektorEngineClient, o as FlektorPluginHostClient, r as FlektorExecutionClient, s as FlektorRuntimeControlClient, t as FlektorControlClient } from "./clients-<chunk>.js";
type BlobRef = {
  kind: 'blob';
  reference: string;
};
type ProtocolWorkerHandler = (activation: WorkerActivation, signal: AbortSignal) => Promise<Uint8Array | BlobRef>;
type ProtocolWorkerStream = {
  send(frame: WorkerActivationFrame): void | boolean | Promise<void | boolean>;
  close(): void | Promise<void>;
};
type ProtocolWorkerSession = ProtocolWorkerStream & AsyncIterable<WorkerActivationFrame>;
type ProtocolWorkerFactory = (signal: AbortSignal) => Promise<ProtocolWorkerSession>;
type ProtocolWorkerOptions = {
  reconnectMs?: number;
  heartbeatIntervalMs?: number;
  onReady?: () => void;
  createHello?: () => WorkerHello;
};
export declare class ProtocolWorker {
  private readonly factory;
  private readonly hello;
  private readonly options;
  private readonly fences;
  private readonly leases;
  private readonly active;
  private readonly controllers;
  private readonly pendingCompletions;
  private readonly closeController;
  private sendTail;
  private currentSession;
  private currentHello;
  private readonly maxSlots;
  private draining;
  private closed;
  constructor(factory: ProtocolWorkerFactory, hello: WorkerHello, options?: ProtocolWorkerOptions);
  run(handler: ProtocolWorkerHandler, signal?: AbortSignal): Promise<void>;
  drain(): Promise<void>;
  close(): Promise<void>;
  private runSession;
  private sendCurrent;
}
export declare const GRAPH_NODE_CONTRACT_KIND: "graph-node-v1";
export declare const DURABLE_WORKER_ACTIVATION_CAPABILITY: "durable-worker-activation-v1";
export declare const STREAM_ACTIVATION_CAPABILITY: "stream-activation-v1";
type GraphNodeTask = {
  kind: typeof GRAPH_NODE_CONTRACT_KIND;
  workflowId: string;
  workflowVersion: string;
  workflowDigest: string;
  executionId: string;
  runId: string;
  nodeId: string;
  nodeDigest: string;
  operation: string;
  input: JsonValue;
  attempt: number;
  deadlineAt?: number;
  requiredCapabilities: string[];
};
type GraphNodeError = {
  code: string;
  message: string;
  retryable?: boolean;
  details?: JsonValue;
};
type GraphNodeResult = {
  kind: typeof GRAPH_NODE_CONTRACT_KIND;
  workflowId: string;
  executionId: string;
  runId: string;
  nodeId: string;
  nodeDigest: string;
  operation: string;
  activationId: string;
  fence: number;
  attempt: number;
  output?: JsonValue;
  error?: GraphNodeError;
};
type GraphNodeOperationContext = {
  readonly task: GraphNodeTask;
  readonly activation: WorkerActivation;
  readonly signal: AbortSignal;
};
type GraphNodeOperationHandler = (input: JsonValue, context: GraphNodeOperationContext) => JsonValue | Promise<JsonValue>;
type GraphNodeWorkerTokenProvider = () => string | Promise<string>;
type GraphNodeWorkerOptions = {
  endpoint: string;
  httpVersion?: '1.1' | '2';
  token?: string | GraphNodeWorkerTokenProvider;
  workerId: string;
  workerInstanceId?: string;
  buildId?: string;
  deployment?: string;
  capabilities?: string[];
  queues?: string[];
  ports?: string[];
  availableSlots?: number;
  reconnectMs?: number;
  onReady?: () => void;
  operations: Record<string, GraphNodeOperationHandler>;
};
export declare class GraphNodeWorker {
  private readonly options;
  private readonly engine;
  private readonly worker;
  private readonly controller;
  private task;
  constructor(options: GraphNodeWorkerOptions);
  run(signal?: AbortSignal): Promise<void>;
  drain(): Promise<void>;
  close(): Promise<void>;
  stop(): Promise<void>;
  private createSession;
  private hello;
  private handle;
}
export { ApiKeyAuthProvider, type ApiKeyAuthProviderOptions, type ApiKeySource, type AuthProvider, type BlobRef, type CallContext, type CallOptions, type CommandReceipt, ConnectRpcTransport, type ConnectRpcTransportOptions, type ControlAction, type ControlExecutionRef, type ControlInfoRequest, type ControlInfoResponse, type ExecutionDetail, type ExecutionSummary, type ExportReplayRequest, type ExportReplayResponse, FlektorControlClient, FlektorEngineClient, FlektorExecutionClient, FlektorPluginClient, FlektorPluginDataClient, FlektorPluginHostClient, FlektorRuntimeControlClient, type GetControlReceiptRequest, type GetExecutionRequest, type GraphNodeError, type GraphNodeOperationContext, type GraphNodeOperationHandler, type GraphNodeResult, type GraphNodeTask, type GraphNodeWorkerOptions, type GraphWorkflowRegistration, type HumanPrincipal, type Int64Input, type ListExecutionsRequest, type ListExecutionsResponse, type ListTimelineRequest, type ListTimelineResponse, MemoryTransport, type NodeConnectTransportOptions, OidcPkceAuthProvider, type OidcPkceAuthProviderOptions, type OidcPkceAuthorizeContext, type PluginPackageSummary, type PreviewResetRequest, type PreviewResetResponse, type PreviewRestartRequest, type PreviewRestartResponse, type ProtocolWorkerFactory, type ProtocolWorkerHandler, type ProtocolWorkerOptions, type ProtocolWorkerSession, type ProtocolWorkerStream, type PublishEventRequest, type PublishEventResponse, type ResetToPointRequest, type RestartAsNewRequest, type RestartDeriveSelector, type RestartReceipt, type RetryClock, type RetryPolicy, type RetryPolicyOptions, RetryingRpcTransport, type RetryingRpcTransportOptions, RpcClientError, type Scope, type StartExecutionResponse, type StartNodeTestRequest, type StartNodeTestResponse, type SubmitControlRequest, type TimelineEntry, type ValidateGraphWorkflowRequest, type ValidationDiagnostic, type ValidationReportResponse, type WatchExecutionRequest, type WorkerActivation, type WorkerActivationFrame, type WorkerActivationReference, type WorkerCompletion, type WorkerError, type WorkerFlowControl, type WorkerHello, type WorkerReceipt, type WorkflowRegistrationResponse, normalizeInt64 };