import { DefinedHostOperator, HostOperatorSecretResolver } from "./host-<chunk>.js";
interface WasmKernelRunBinding {
  advance_time(now: string): string;
  cancel(): string;
  complete(callId: string, result: string, observedAt: string): string;
  dispose(): void;
  inspect(): string;
  next_step(): string;
}
interface WasmStandaloneExpressionBinding {
  dispose(): void;
  evaluate(environment: string, functions: KernelWasmFunctionSet): string;
}
type KernelWasmFunctionSet = Readonly<Record<string, {
  readonly version: string;
  readonly args: number;
  readonly fn: (...args: unknown[]) => unknown;
}>>;
type KernelJsonValue = null | boolean | number | string | KernelJsonValue[] | {
  [key: string]: KernelJsonValue;
};
interface KernelApplicationFunction {
  readonly version: string;
  readonly args: number;
  readonly fn: (...args: KernelJsonValue[]) => KernelJsonValue | Promise<unknown>;
}
type KernelFunctionSet = Readonly<Record<string, KernelApplicationFunction>>;
interface KernelDefinitionOptions {
  operators: readonly DefinedHostOperator[];
  functions?: KernelFunctionSet;
}
interface KernelStartOptions {
  executionId: string;
  now?: Date;
  context?: Record<string, KernelJsonValue>;
  variables?: Record<string, KernelJsonValue>;
}
interface KernelRunOptions extends KernelStartOptions {
  maxConcurrency?: number;
  signal?: AbortSignal;
  secretHandles?: (call: KernelPendingCall) => readonly string[];
  secretResolver?: HostOperatorSecretResolver;
}
interface KernelLimits {
  maxDepth: number;
  maxOutputBytes: number;
}
interface KernelPendingCall {
  callId: string;
  executionId: string;
  nodeId: string;
  operation: string;
  input: Record<string, KernelJsonValue>;
  attempt: number;
}
type KernelCallResult = {
  status: 'success';
  value: KernelJsonValue;
} | {
  status: 'failure';
  code: string;
  message?: string;
  retryable: boolean;
};
type KernelStep = {
  type: 'pending';
  calls: KernelPendingCall[];
} | {
  type: 'completed';
  status: string;
  output: KernelJsonValue;
} | {
  type: 'failed';
  error: {
    code: string;
    message?: string;
    retryable: boolean;
  };
} | {
  type: 'cancelled';
};
interface KernelInspection {
  executionId: string;
  status: string;
  nodes: Record<string, KernelJsonValue>;
  pendingCalls: number;
  steps: number;
  functionCalls: Record<string, number>;
}
export declare class KernelError extends Error {
  readonly code: string;
  constructor(code: string);
}
interface StandaloneEnvironment {
  event?: KernelJsonValue;
  context?: KernelJsonValue;
  variables?: Record<string, KernelJsonValue>;
  consts?: Record<string, KernelJsonValue>;
  now?: string | Date;
  functions?: KernelFunctionSet;
}
export declare function resolveTemplate(template: KernelJsonValue, environment?: StandaloneEnvironment): Promise<KernelJsonValue>;
export declare function compileExpression(expression: KernelJsonValue, limits?: Partial<KernelLimits>): Promise<CompiledExpression>;
export declare function evaluateExpression(expression: KernelJsonValue, environment?: StandaloneEnvironment, limits?: Partial<KernelLimits>): Promise<KernelJsonValue>;
export declare class CompiledExpression {
  private readonly binding;
  private disposed;
  constructor(binding: WasmStandaloneExpressionBinding);
  evaluate(environment?: StandaloneEnvironment): KernelJsonValue;
  dispose(): void;
  private ensureActive;
}
export declare class KernelDefinition {
  private readonly binding;
  private readonly operations;
  readonly requiredOperations: readonly string[];
  private disposed;
  private constructor();
  static compile(document: unknown, options?: KernelDefinitionOptions): Promise<KernelDefinition>;
  start(input: KernelJsonValue, options: KernelStartOptions): KernelRun;
  dispose(): void;
  get disposedHandle(): boolean;
  operation(kind: string): DefinedHostOperator | undefined;
  private ensureActive;
}
export declare class KernelRun {
  private readonly binding;
  private disposed;
  constructor(binding: WasmKernelRunBinding);
  next(): KernelStep;
  complete(callId: string, result: KernelCallResult, observedAt?: Date): void;
  advanceTime(now: Date): void;
  cancel(): void;
  inspect(): KernelInspection;
  dispose(): void;
  private ensureActive;
}
export declare function compileDefinition(document: unknown, options?: KernelDefinitionOptions): Promise<KernelDefinition>;
export declare function runToCompletion(definition: KernelDefinition, input: KernelJsonValue, options: KernelRunOptions): Promise<KernelStep>;
export type { KernelApplicationFunction, KernelCallResult, KernelDefinitionOptions, KernelFunctionSet, KernelInspection, KernelJsonValue, KernelLimits, KernelPendingCall, KernelRunOptions, KernelStartOptions, KernelStep, StandaloneEnvironment };