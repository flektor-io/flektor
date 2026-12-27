/** Optional Code authoring and execution APIs. */
export {
  CodeFuture,
  MAX_AWAKEABLE_TTL_MS,
  activity,
  defineCodeWorkflow,
  workflow,
  type ActivityDefinition,
  type CodeExecutionRef,
  type CodeHandlerManifest,
  type CodeLogRecord,
  type CodePortCallContext,
  type CodePortExecution,
  type CodePortLimits,
  type CodePortScope,
  type CodeRuntimeAdapter,
  type CodeWorkflowDefinition,
  type CodeWorkflowManifest,
  type DurableFutureTree,
  type ServiceInvocationTarget,
  type ValueOrFailure,
  type WorkflowDefinition,
  type WorkflowHandlerDefinition,
  type WorkflowHandlerManifest,
  type WorkflowLogRecord,
  type WorkflowManifest,
  type WorkflowRun,
  type WorkflowRuntimeAdapter,
} from './code.js';
export {
  CodeContext,
  WorkflowContext,
  type CodeContextOptions,
  type CodeTarget,
  type WorkflowContextOptions,
  type WorkflowTarget,
} from './code-context.js';
export { CodeVersionUnsupportedError } from './code-version.js';
export { CodePortError, DEFAULT_CODE_PORT_LIMITS } from './code-context.js';
export { WorkflowClient } from './workflow-client.js';
export {
  CodeCombinatorError,
  defaultCodeFutureLimits,
  futureTreeToWire,
  validateFutureTree,
  type CodeFutureLimits,
  type WorkflowFutureLimits,
} from './code-limits.js';
export { WorkflowRef } from '@flektor-io/core';
export type {
  WorkflowExtensionDefinition,
  WorkflowExtensionRegistration,
} from '@flektor-io/core';
