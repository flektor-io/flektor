import { loadKernelBindings } from './bindings.js';
import {
  callBinding,
  constructBinding,
  decodeJson,
  encodeJson,
} from './codec.js';
import { standaloneEnvironmentValue, wasmFunctionSet } from './functions.js';
import { KernelError } from './types.js';
import type {
  KernelJsonValue,
  KernelLimits,
  StandaloneEnvironment,
} from './types.js';

export async function resolveTemplate(
  template: KernelJsonValue,
  environment: StandaloneEnvironment = {},
): Promise<KernelJsonValue> {
  const module = await loadKernelBindings();
  return decodeJson<KernelJsonValue>(
    callBinding(() =>
      module.resolve_template(
        encodeJson(template),
        encodeJson(standaloneEnvironmentValue(environment)),
        wasmFunctionSet(environment.functions),
      ),
    ),
  );
}

export async function compileExpression(
  expression: KernelJsonValue,
  limits: Partial<KernelLimits> = {},
): Promise<CompiledExpression> {
  const module = await loadKernelBindings();
  const binding = constructBinding(
    () =>
      new module.WasmStandaloneExpression(
        encodeJson(expression),
        limits.maxDepth ?? 64,
        limits.maxOutputBytes ?? 1_048_576,
      ),
  );
  return new CompiledExpression(binding);
}

export async function evaluateExpression(
  expression: KernelJsonValue,
  environment: StandaloneEnvironment = {},
  limits: Partial<KernelLimits> = {},
): Promise<KernelJsonValue> {
  const compiled = await compileExpression(expression, limits);
  try {
    return compiled.evaluate(environment);
  } finally {
    compiled.dispose();
  }
}

export class CompiledExpression {
  private disposed = false;

  constructor(
    private readonly binding: import('./bindings.js').WasmStandaloneExpressionBinding,
  ) {}

  evaluate(environment: StandaloneEnvironment = {}): KernelJsonValue {
    this.ensureActive();
    return decodeJson<KernelJsonValue>(
      callBinding(() =>
        this.binding.evaluate(
          encodeJson(standaloneEnvironmentValue(environment)),
          wasmFunctionSet(environment.functions),
        ),
      ),
    );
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
