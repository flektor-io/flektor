import type { JsonObject, JsonValue } from './json.js';
import type { MetricsPolicy, NodeMetricsPolicy } from './metric-policy.js';
export type {
  BuiltInFamily,
  CustomMetric,
  MetricDimension,
  MetricsPolicy,
  NodeMetricsPolicy,
} from './metric-policy.js';
import type { DocumentInclude, Edge } from './edges.js';
import type { MessageHandlerDefinition } from './message-handler.js';
import type { TriggerValueExpression } from './trigger-value.js';
import type {
  Breakpoint,
  CancelOn,
  FlowControl,
  InvocationTrigger,
} from './flow-control.js';
import type {
  CachePolicy,
  CircuitBreakerPolicy,
  CompletionPolicy,
  EventCatalog,
  NodeDispatch,
  NodeTracePolicy,
  OnBudgetExhausted,
  OnFailure,
  OnSkip,
  ProfileSelector,
  RepeatPolicy,
  RetryPolicy,
  SimulationConfig,
  WorkerSelector,
  WorkflowTracePolicy,
  WorkflowPolicies,
} from './policies.js';
export type { MessageHandlerDefinition } from './message-handler.js';
export type { TriggerValueExpression } from './trigger-value.js';

export type {
  DocumentInclude,
  Edge,
  EdgeEndpoint,
  EdgeErrorFilter,
  EdgeNodeRef,
  EdgeOutcome,
  IncludeSection,
} from './edges.js';

export type {
  CachePolicy,
  CircuitBreakerPolicy,
  CompletionPolicy,
  EventCatalog,
  EventDefinition,
  EventSchema,
  NodeDispatch,
  NodeTracePolicy,
  OnBudgetExhausted,
  OnFailure,
  OnSkip,
  ProfileSelector,
  ProfileVersionSelector,
  RepeatPolicy,
  RetryOn,
  RetryPolicy,
  SimulationConfig,
  TimeoutPolicy,
  TraceCaptureSelection,
  TraceValuePolicy,
  WorkflowTraceCapture,
  WorkflowTracePolicy,
  WorkflowCircuitBreakerFailurePolicy,
  WorkflowCircuitBreakerOpenPolicy,
  WorkflowCircuitBreakerPolicy,
  WorkflowCircuitBreakerRecoveryPolicy,
  WorkflowPolicies,
  WorkerSelector,
} from './policies.js';
export type {
  BatchControl,
  Breakpoint,
  BreakpointMode,
  CancelOn,
  CancelPrevious,
  ConcurrencyControl,
  ConcurrencyScope,
  DebounceControl,
  FlowControl,
  InvocationTrigger,
  InvocationTriggerSource,
  RateLimitControl,
  SingletonControl,
  ThrottleControl,
} from './flow-control.js';

export type DeferRunOn = 'success' | 'failure' | 'cancelled';

export type WorkflowRunTarget = {
  type: 'workflowRun';
  workflowId: string;
  version: string;
  scope?: string | null;
};

export type DeferDocument = {
  id: string;
  target: WorkflowRunTarget;
  runOn: DeferRunOn[];
  input: TriggerValueExpression;
  idempotency: TriggerValueExpression;
  maxDepth: number;
};

export type AuthoringFragment = {
  paramsSchema?: JsonValue;
  nodes?: NodeDocument[];
  edges?: Edge[];
};

export type NodeDocument = {
  id: string;
  operation: string;
  fragment?: string;
  with?: JsonObject;
  hermetic?: boolean;
  input?: JsonValue;
  cancelOn?: CancelOn | null;
  flowControl?: FlowControl | null;
  breakpoint?: Breakpoint | null;
  timeout?: number | null;
  retries?: RetryPolicy | null;
  cache?: CachePolicy | null;
  circuitBreaker?: CircuitBreakerPolicy | null;
  compensateWith?: string | null;
  acknowledgeDuplicateEffects?: boolean;
  costlySubjectCall?: boolean;
  onFailure?: OnFailure | null;
  onSkip?: OnSkip | null;
  repeat?: RepeatPolicy | null;
  precondition?: JsonValue;
  outputSchema?: JsonValue;
  placement?: WorkerSelector | null;
  dispatch?: NodeDispatch | null;
  trace?: NodeTracePolicy | null;
  metrics?: NodeMetricsPolicy | null;
  simulation?: SimulationConfig | null;
};

export type WorkflowMetadata = {
  id: string;
  entry: string[];
  name?: string | null;
  inputSchema?: JsonValue;
  outputSchema?: JsonValue;
  sensitiveData?: string[] | null;
  completionPolicy?: CompletionPolicy | null;
  responseNode?: string | null;
  outputMode?: string | null;
  metricsPolicy?: MetricsPolicy | null;
  policies?: WorkflowPolicies | null;
  runtimeProfile?: ProfileSelector | null;
  placement?: WorkerSelector | null;
  queue?: string | null;
  decisionBudgetMs?: number | null;
  timeoutMs?: number | null;
  onBudgetExhausted?: OnBudgetExhausted | null;
  trace?: WorkflowTracePolicy | null;
  invocationTriggers?: InvocationTrigger[];
  maxFanOut?: number | null;
};

export type AuthoringApiVersion = `1.0.${number}`;

export type WorkflowFunctionDeclaration = {
  name: string;
  version: string;
  args: number;
  argsSchema?: (JsonObject | boolean)[];
  resultSchema?: JsonObject | boolean;
};

export type AuthoringDocument = {
  apiVersion: AuthoringApiVersion;
  workflow: WorkflowMetadata;
  functions?: WorkflowFunctionDeclaration[];
  eventCatalog?: EventCatalog | null;
  consts?: JsonObject[] | null;
  lets?: JsonObject[];
  includes?: DocumentInclude[];
  fragments?: Record<string, AuthoringFragment>;
  retryProfiles?: Record<string, RetryPolicy>;
  tools?: Record<string, string>;
  defers?: DeferDocument[];
  handlers?: MessageHandlerDefinition[];
  edges?: Edge[];
  edgesExhaustive?: boolean;
  nodes: NodeDocument[];
};
