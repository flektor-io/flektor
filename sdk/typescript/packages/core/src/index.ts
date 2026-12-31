export { NodeBuilder, type SpanSpec } from './node-builder.js';
export { WorkflowRef } from './workflow-ref.js';
export type {
  WorkflowExtensionDefinition,
  WorkflowExtensionRegistration,
} from './workflow-extension.js';
export { PublicWorkflow } from './public-workflow.js';
export type {
  TraceSpec,
  WorkflowCallBinding,
  WorkflowCallOptions,
} from './workflow.js';
export {
  type Diagnostic,
  type DiagnosticOrigin,
  type DiagnosticSource,
  type DiagnosticSeverity,
  type AuthoringValidationOptions,
  type CompactionSummary,
  errorDiagnostic,
} from './diagnostics.js';
export {
  FlektorError,
  type FlektorErrorCode,
  type FlektorErrorCategory,
  type FlektorErrorScope,
  type FlektorErrorOrigin,
  type FlektorErrorEnvelope,
} from './errors.js';
export { redactErrorText } from './error-redaction.js';
export {
  HostOperatorError,
  hostOperatorFailure,
  isHostOperatorError,
  thrownHostOperatorFailure,
} from './host-operator-errors.js';
export type {
  HostOperatorErrorOptions,
  HostOperatorFailure,
} from './host-operator-errors.js';
export { defineHostOperator, validateHostOperators } from './host-operators.js';
export type {
  DefinedHostOperator,
  HostOperatorContext,
  HostOperatorLogger,
  HostOperatorDefinition,
  HostOperatorDescriptor,
  HostOperatorEffect,
  HostOperatorInvocation,
  HostOperatorLogPolicy,
  HostOperatorMetric,
  HostOperatorReply,
  HostOperatorSecretResolver,
} from './host-operators.js';
export type { PreflightReport, Report } from './diagnostics.js';
export type { ValidationLevel } from './diagnostics.js';
export {
  type Condition,
  condition,
  type Expression,
  expr,
  type ValueExpr,
} from './expressions.js';
export { NodeHandle, type NodeRef, nodeId } from './handles.js';
export { defaultResourceLimits, type ResourceLimits } from './limits.js';
export {
  isReference,
  type Reference,
  type ReferencePrefix,
  reference,
  referencePath,
  referencePrefixes,
  refs,
} from './references.js';
export type {
  AuthoringDocument,
  WorkflowFunctionDeclaration,
  AuthoringApiVersion,
  BatchControl,
  Breakpoint,
  BreakpointMode,
  CancelOn,
  CancelPrevious,
  CachePolicy,
  CircuitBreakerPolicy,
  CompletionPolicy,
  DeferDocument,
  MessageHandlerDefinition,
  DeferRunOn,
  WorkflowRunTarget,
  ConcurrencyControl,
  ConcurrencyScope,
  DebounceControl,
  EventCatalog,
  EventDefinition,
  Edge,
  EdgeEndpoint,
  EdgeErrorFilter,
  EdgeNodeRef,
  EdgeOutcome,
  DocumentInclude,
  IncludeSection,
  AuthoringFragment,
  EventSchema,
  FlowControl,
  InvocationTrigger,
  InvocationTriggerSource,
  NodeDocument,
  NodeDispatch,
  OnBudgetExhausted,
  OnFailure,
  OnSkip,
  ProfileSelector,
  ProfileVersionSelector,
  RetryOn,
  RepeatPolicy,
  RetryPolicy,
  RateLimitControl,
  SimulationConfig,
  SingletonControl,
  ThrottleControl,
  TimeoutPolicy,
  TriggerValueExpression,
  WorkerSelector,
  WorkflowMetadata,
  NodeTracePolicy,
  TraceCaptureSelection,
  TraceValuePolicy,
  WorkflowTraceCapture,
  WorkflowTracePolicy,
  WorkflowCircuitBreakerFailurePolicy,
  WorkflowCircuitBreakerOpenPolicy,
  WorkflowCircuitBreakerPolicy,
  WorkflowCircuitBreakerRecoveryPolicy,
  WorkflowPolicies,
} from './types/document.js';
export type { FlektorWorkflowAuthoringDocument } from './types/generated.js';
export type {
  JsonArray,
  JsonObject,
  JsonPrimitive,
  JsonValue,
} from './types/json.js';
export {
  cloneJson,
  isJsonObject,
  isJsonValue,
} from './types/json.js';
export { preflight, preflightDocument } from './preflight.js';

export type {
  BuiltInFamily,
  CustomMetric,
  MetricDimension,
  MetricsPolicy,
  NodeMetricsPolicy,
} from './types/metric-policy.js';
