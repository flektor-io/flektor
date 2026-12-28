import type { JsonObject, JsonValue } from '@flektor-io/types';
import type { ComponentBootstrap } from '../native-runtime.js';
import type { ExecutionStatus } from '../runtime-api.js';
import type { Handler } from './handler.js';

export type TestSessionOptions = {
  readonly handlers?: Readonly<Record<string, Handler>>;
  readonly secrets?: Readonly<Record<string, string>>;
  readonly seed?: number;
  readonly bootstrap?: ComponentBootstrap;
  readonly signal?: AbortSignal;
};

export type TestWorkflowRegistration = {
  readonly registrationId: string;
  readonly workflowId: string;
  readonly workflowVersion: string;
  readonly kind?: 'graph' | 'code';
  readonly digest?: string;
};

export type TestExecutionRef = {
  readonly executionId: string;
  readonly runId: string;
};

export type TestExecutionResult = {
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

export type TestHandlerDelivery = {
  readonly nodeId: string;
  readonly execution: TestExecutionRef;
  readonly invocationId: string;
  readonly idempotencyKey: string;
  readonly attempt: number;
  readonly output?: JsonObject;
  readonly errorCode?: string;
};
