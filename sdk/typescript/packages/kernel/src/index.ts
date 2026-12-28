import { validateHostOperators } from '@flektor-io/core';
import type { DefinedHostOperator } from '@flektor-io/core';
import type {
  WasmKernelDefinitionBinding,
  WasmKernelRunBinding,
} from './bindings.js';
import { loadKernelBindings } from './bindings.js';
import {
  constructBinding,
  decodeEnvelope,
  decodeJson,
  encodeJson,
  encodeJsonDocument,
  toIsoTime,
} from './codec.js';
import {
  failure,
  invokeOperator,
  toKernelDescriptor,
  wasmFunctionSet,
} from './functions.js';
import { KernelError } from './types.js';
import type {
  KernelApplicationFunction,
  KernelCallResult,
  KernelDefinitionOptions,
  KernelFunctionSet,
  KernelInspection,
  KernelJsonValue,
  KernelLimits,
  KernelPendingCall,
  KernelRunOptions,
  KernelStartOptions,
  KernelStep,
  StandaloneEnvironment,
} from './types.js';

export { KernelError };
export type {
  KernelApplicationFunction,
  KernelCallResult,
  KernelDefinitionOptions,
  KernelFunctionSet,
  KernelInspection,
  KernelJsonValue,
  KernelLimits,
  KernelPendingCall,
  KernelRunOptions,
  KernelStartOptions,
  KernelStep,
  StandaloneEnvironment,
};

export class KernelDefinition {
  private disposed = false;

  private constructor(
    private readonly binding: WasmKernelDefinitionBinding,
    private readonly operations: Map<string, DefinedHostOperator>,
    readonly requiredOperations: readonly string[],
  ) {}

  static async compile(
    document: unknown,
    options: KernelDefinitionOptions = { operators: [] },
  ): Promise<KernelDefinition> {
    const operators = validateHostOperators(options.operators);
    const module = await loadKernelBindings();
    const documentJson = encodeJsonDocument(document);
    const operationJson = encodeJson(operators.map(toKernelDescriptor));
    const functions = wasmFunctionSet(options.functions);
    const binding = constructBinding(
      () =>
        new module.WasmKernelDefinition(documentJson, operationJson, functions),
    );
    const requiredOperations = decodeJson<string[]>(
      binding.required_operations(),
    );
    const byKind = new Map(
      options.operators.map((operator) => [
        operator.kind.toUpperCase(),
        operator,
      ]),
    );
    return new KernelDefinition(binding, byKind, requiredOperations);
  }

  start(input: KernelJsonValue, options: KernelStartOptions): KernelRun {
    this.ensureActive();
    const binding = constructBinding(() =>
      this.binding.start(
        encodeJson(input),
        options.executionId,
        toIsoTime(options.now ?? new Date()),
        encodeJson(options.context ?? {}),
        encodeJson(options.variables ?? {}),
      ),
    );
    return new KernelRun(binding);
  }

  dispose(): void {
    if (this.disposed) return;
    this.binding.dispose();
    this.disposed = true;
  }

  get disposedHandle(): boolean {
    return this.disposed;
  }

  operation(kind: string): DefinedHostOperator | undefined {
    return this.operations.get(kind.toUpperCase());
  }

  private ensureActive(): void {
    if (this.disposed) throw new KernelError('FLEKTOR.KERNEL.HANDLE_DISPOSED');
  }
}

export class KernelRun {
  private disposed = false;

  constructor(private readonly binding: WasmKernelRunBinding) {}

  next(): KernelStep {
    this.ensureActive();
    return decodeEnvelope<KernelStep>(this.binding.next_step());
  }

  complete(
    callId: string,
    result: KernelCallResult,
    observedAt: Date = new Date(),
  ): void {
    this.ensureActive();
    decodeEnvelope(
      this.binding.complete(callId, encodeJson(result), toIsoTime(observedAt)),
    );
  }

  advanceTime(now: Date): void {
    this.ensureActive();
    decodeEnvelope(this.binding.advance_time(toIsoTime(now)));
  }

  cancel(): void {
    this.ensureActive();
    decodeEnvelope(this.binding.cancel());
  }

  inspect(): KernelInspection {
    this.ensureActive();
    return decodeEnvelope<KernelInspection>(this.binding.inspect());
  }

  dispose(): void {
    if (this.disposed) return;
    this.binding.dispose();
    this.disposed = true;
  }

  private ensureActive(): void {
    if (this.disposed) throw new KernelError('FLEKTOR.KERNEL.HANDLE_DISPOSED');
  }
}

export async function compileDefinition(
  document: unknown,
  options: KernelDefinitionOptions = { operators: [] },
): Promise<KernelDefinition> {
  return KernelDefinition.compile(document, options);
}

export async function runToCompletion(
  definition: KernelDefinition,
  input: KernelJsonValue,
  options: KernelRunOptions,
): Promise<KernelStep> {
  if (definition.disposedHandle)
    throw new KernelError('FLEKTOR.KERNEL.HANDLE_DISPOSED');
  const maxConcurrency = options.maxConcurrency ?? 8;
  if (!Number.isSafeInteger(maxConcurrency) || maxConcurrency < 1)
    throw new KernelError('FLEKTOR.KERNEL.INVALID_LIMIT');
  for (const operation of definition.requiredOperations) {
    if (definition.operation(operation) === undefined)
      throw new KernelError('FLEKTOR.KERNEL.HANDLER_MISSING');
  }

  const now = options.now ?? new Date();
  let observedAt = now;
  const run = definition.start(input, { ...options, now });
  const cancellation = new AbortController();
  const active = new Map<string, number>();
  const abort = (): void => cancellation.abort();
  options.signal?.addEventListener('abort', abort, { once: true });
  if (options.signal?.aborted) cancellation.abort();
  try {
    if (cancellation.signal.aborted) {
      run.cancel();
      return { type: 'cancelled' };
    }
    while (true) {
      const step = run.next();
      if (step.type !== 'pending') return step;
      if (step.calls.length === 0)
        throw new KernelError('FLEKTOR.KERNEL.TRANSITION_FAILED');
      for (
        let offset = 0;
        offset < step.calls.length;
        offset += maxConcurrency
      ) {
        const calls = step.calls.slice(offset, offset + maxConcurrency);
        const results = await Promise.all(
          calls.map((call) => {
            const operator = definition.operation(call.operation);
            if (operator === undefined)
              return {
                call,
                result: failure(
                  'APP.HOST_OPERATOR.UNKNOWN',
                  `no handler is registered for ${call.operation}`,
                ),
              };
            return invokeOperator(
              operator,
              call,
              options,
              cancellation.signal,
              observedAt,
              active,
            ).then((result) => ({ call, result }));
          }),
        );
        if (cancellation.signal.aborted) {
          run.cancel();
          return { type: 'cancelled' };
        }
        for (const { call, result } of results) {
          observedAt = new Date(Math.max(observedAt.getTime(), Date.now()));
          run.complete(call.callId, result, observedAt);
        }
      }
    }
  } finally {
    options.signal?.removeEventListener('abort', abort);
    run.dispose();
  }
}

export {
  CompiledExpression,
  compileExpression,
  evaluateExpression,
  resolveTemplate,
} from './expression.js';
