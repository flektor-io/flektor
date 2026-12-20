import type { JsonObject, JsonValue } from '@flektor-io/types';
import type { WorkflowExtensionDefinition } from '@flektor-io/core';
import type { CodeContext } from './code-context.js';
import type { CodeFuture } from './code.js';

export type ValueOrFailure<T extends JsonValue = JsonValue> =
  | { readonly kind: 'value'; readonly value: T; readonly contentType?: string }
  | { readonly kind: 'void' }
  | {
      readonly kind: 'failure';
      readonly code: string;
      readonly message: string;
      readonly details?: JsonValue;
    };

export type CodeExecutionRef = JsonObject & {
  readonly executionId: string;
  readonly runId: string;
};

export type ServiceInvocationTarget = {
  readonly namespace: string;
  readonly environment?: string;
  readonly workflow: string;
  readonly version?: string;
  readonly versionTag?: string;
  readonly key?: string;
  readonly handler?: string;
};

export type DurableFutureTree =
  | { readonly kind: 'completion'; readonly id: number }
  | { readonly kind: 'all'; readonly children: readonly DurableFutureTree[] }
  | {
      readonly kind: 'firstSucceeded';
      readonly children: readonly DurableFutureTree[];
    }
  | {
      readonly kind: 'firstCompleted';
      readonly children: readonly DurableFutureTree[];
    }
  | {
      readonly kind: 'quorum';
      readonly required: number;
      readonly children: readonly DurableFutureTree[];
    };

export type CodeLogRecord = {
  readonly level: 'debug' | 'info' | 'warn' | 'error';
  readonly message: string;
  readonly fields: JsonObject;
  readonly invocationId?: string;
  readonly emittedDuringReplay: boolean;
};

export type WorkflowLogRecord = CodeLogRecord;

export type CodeRuntimeAdapter = {
  readonly phase?: () => string;
  readonly invocationId?: () => string | undefined;
  readonly now?: () => string;
  readonly run?: (name: string) => CodeFuture | Promise<CodeFuture>;
  readonly boundary?: <T extends JsonValue>(
    name: string,
    input: JsonValue,
    handler: (input: JsonValue) => T | Promise<T>,
  ) => T | Promise<T>;
  readonly sleep?: (
    durationMs: number,
    name?: string,
  ) => CodeFuture | Promise<CodeFuture>;
  readonly call?: <T extends JsonValue>(
    target: ServiceInvocationTarget,
    payload: JsonValue,
    contentType?: string,
  ) => CodeFuture<T> | Promise<T>;
  readonly stateGet?: <T extends JsonValue>(
    key: string,
  ) => CodeFuture<T> | Promise<T | undefined>;
  readonly stateSet?: (
    key: string,
    value: JsonValue,
    contentType?: string,
  ) => void | Promise<void>;
  readonly stateClear?: (key: string) => void | Promise<void>;
  readonly send?: (
    target: ServiceInvocationTarget,
    payload: JsonValue,
    contentType?: string,
    idempotencyKey?: string,
  ) => void | Promise<void>;
  readonly promiseGet?: <T extends JsonValue>(
    name: string,
  ) => CodeFuture<T> | Promise<T>;
  readonly promiseCreateAwakeable?: (
    name: string,
    ttlMs?: number,
  ) => CodeFuture<string> | Promise<string>;
  readonly promiseComplete?: (
    name: string,
    value: ValueOrFailure,
  ) => void | Promise<void>;
  readonly attach?: (
    execution: CodeExecutionRef,
  ) => CodeFuture<CodeExecutionRef> | Promise<CodeFuture<CodeExecutionRef>>;
  readonly outputOf?: <T extends JsonValue>(
    execution: CodeExecutionRef,
  ) => CodeFuture<T> | Promise<T>;
  readonly output?: (value: ValueOrFailure) => void | Promise<void>;
  readonly end?: () => void | Promise<void>;
  readonly cancel?: (reason: string) => void | Promise<void>;
  readonly version?: (
    changeId: string,
    minSupported: number,
    maxSupported: number,
  ) => Promise<number>;
  readonly log?: (record: CodeLogRecord) => void | Promise<void>;
  readonly portInvoke?: (
    port: string,
    operation: string,
    args: readonly JsonValue[],
  ) => Promise<JsonValue>;
  readonly portStream?: (
    port: string,
    operation: string,
    args: readonly JsonValue[],
  ) => AsyncIterable<JsonValue>;
};

export type CodePortScope = {
  readonly organizationId: string;
  readonly projectId: string;
  readonly environment: string;
};

export type CodePortExecution = {
  readonly executionId: string;
  readonly runId: string;
};

export type CodePortCallContext = {
  readonly scope: CodePortScope;
  readonly execution: CodePortExecution;
  readonly nodeId: string;
  readonly attempt: number;
  readonly activationId: string;
  readonly invocationId: string;
  readonly requestId: string;
  readonly idempotencyKey: string;
  readonly deadlineAt?: number;
  readonly traceContext?: Readonly<Record<string, string>>;
  readonly signal: AbortSignal;
};

export type CodePortLimits = {
  readonly maxStreamItems: number;
  readonly maxStreamBytes: number;
};

export type WorkflowRuntimeAdapter = CodeRuntimeAdapter;

export type CodeWorkflowManifest = {
  readonly protocol: { readonly min: number; readonly max: number };
  readonly sdk: { readonly language: 'typescript'; readonly version: string };
  readonly codeVersion: string;
  readonly handlers: CodeHandlerManifest[];
  readonly capabilities?: string[];
  readonly commands?: readonly string[];
};

export type WorkflowManifest = CodeWorkflowManifest;

export type CodeHandlerManifest = {
  readonly name: string;
  readonly kind: 'workflow_main' | 'signal' | 'query' | 'update';
  readonly input: {
    readonly contentType: string;
    readonly schema?: JsonObject;
  };
  readonly output: {
    readonly contentType: string;
    readonly schema?: JsonObject;
  };
  readonly concurrency?: 'per_key' | 'concurrent' | 'read_only';
};

export type WorkflowHandlerManifest = CodeHandlerManifest;

export type CodeWorkflowRun<
  Input extends JsonValue = JsonValue,
  Output extends JsonValue = JsonValue,
> = (context: CodeContext, input: Input) => Output | Promise<Output>;

export type WorkflowRun<
  Input extends JsonValue = JsonValue,
  Output extends JsonValue = JsonValue,
> = CodeWorkflowRun<Input, Output>;

export type CodeWorkflowDefinition<
  Input extends JsonValue = JsonValue,
  Output extends JsonValue = JsonValue,
> = WorkflowExtensionDefinition & {
  readonly id: string;
  readonly version: string;
  readonly manifest: CodeWorkflowManifest;
  readonly run: CodeWorkflowRun<Input, Output>;
};

export type WorkflowDefinition<
  Input extends JsonValue = JsonValue,
  Output extends JsonValue = JsonValue,
> = CodeWorkflowDefinition<Input, Output>;

export type WorkflowHandlerDefinition<
  Input extends JsonValue = JsonValue,
  Output extends JsonValue = JsonValue,
> = CodeWorkflowDefinition<Input, Output>;

export type ActivityDefinition<
  Input extends JsonValue = JsonValue,
  Output extends JsonValue = JsonValue,
> = {
  readonly id: string;
  readonly version: string;
  readonly run: (input: Input) => Output | Promise<Output>;
};
