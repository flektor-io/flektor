import type {
  DefinedHostOperator,
  HostOperatorSecretResolver,
} from '@flektor-io/core';

export type KernelJsonValue =
  | null
  | boolean
  | number
  | string
  | KernelJsonValue[]
  | { [key: string]: KernelJsonValue };

export interface KernelApplicationFunction {
  readonly version: string;
  readonly args: number;
  readonly fn: (
    ...args: KernelJsonValue[]
  ) => KernelJsonValue | Promise<unknown>;
}

export type KernelFunctionSet = Readonly<
  Record<string, KernelApplicationFunction>
>;

export interface KernelDefinitionOptions {
  operators: readonly DefinedHostOperator[];
  functions?: KernelFunctionSet;
}

export interface KernelStartOptions {
  executionId: string;
  now?: Date;
  context?: Record<string, KernelJsonValue>;
  variables?: Record<string, KernelJsonValue>;
}

export interface KernelRunOptions extends KernelStartOptions {
  maxConcurrency?: number;
  signal?: AbortSignal;
  secretHandles?: (call: KernelPendingCall) => readonly string[];
  secretResolver?: HostOperatorSecretResolver;
}

export interface KernelLimits {
  maxDepth: number;
  maxOutputBytes: number;
}

export interface KernelPendingCall {
  callId: string;
  executionId: string;
  nodeId: string;
  operation: string;
  input: Record<string, KernelJsonValue>;
  attempt: number;
}

export type KernelCallResult =
  | { status: 'success'; value: KernelJsonValue }
  | { status: 'failure'; code: string; message?: string; retryable: boolean };

export type KernelStep =
  | { type: 'pending'; calls: KernelPendingCall[] }
  | { type: 'completed'; status: string; output: KernelJsonValue }
  | {
      type: 'failed';
      error: { code: string; message?: string; retryable: boolean };
    }
  | { type: 'cancelled' };

export interface KernelInspection {
  executionId: string;
  status: string;
  nodes: Record<string, KernelJsonValue>;
  pendingCalls: number;
  steps: number;
  functionCalls: Record<string, number>;
}

export class KernelError extends Error {
  constructor(readonly code: string) {
    super(`Flektor kernel operation failed: ${code}`);
    this.name = 'KernelError';
  }
}

export interface StandaloneEnvironment {
  event?: KernelJsonValue;
  context?: KernelJsonValue;
  variables?: Record<string, KernelJsonValue>;
  consts?: Record<string, KernelJsonValue>;
  now?: string | Date;
  functions?: KernelFunctionSet;
}
